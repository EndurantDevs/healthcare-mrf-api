# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

from __future__ import annotations

import importlib
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import UUID

import pytest

source = importlib.import_module("process.entity_address_snapshot_source")
receipt = importlib.import_module("process.entity_address_snapshot_receipt")
ownership = importlib.import_module("process.entity_address_snapshot_ownership")
restore = importlib.import_module("process.entity_address_snapshot_restore")


def _session(snapshot: str | None = None):
    session = SimpleNamespace(execute=AsyncMock())

    @asynccontextmanager
    async def transaction():
        yield

    session.begin = transaction
    if snapshot is not None:
        session.execute.side_effect = [None] * 8 + [SimpleNamespace(scalar_one=lambda: snapshot)]
    return session


def _session_factory(*sessions):
    remaining = iter(sessions)

    @asynccontextmanager
    async def scope():
        yield next(remaining)

    return scope


def _recording_session_factory(*sessions, exits: list[tuple[object, BaseException | None]]):
    remaining = iter(sessions)

    @asynccontextmanager
    async def scope():
        session = next(remaining)
        failure = None
        try:
            yield session
        except BaseException as exception:
            failure = exception
            raise
        finally:
            exits.append((session, failure))

    return scope


def test_stage_schema_is_derived_only_from_a_uuid_dataset_owner():
    dataset_id = UUID("550e8400-e29b-41d4-a716-446655440000")

    assert source.entity_address_archive_stage_schema(dataset_id) == (
        "entity_address_archive_550e8400e29b41d4a716446655440000"
    )
    with pytest.raises(ValueError, match="UUID"):
        source.entity_address_archive_stage_schema(str(dataset_id))


@pytest.mark.asyncio
async def test_stage_export_clones_pinned_family(monkeypatch):
    dataset_id = UUID("550e8400-e29b-41d4-a716-446655440000")
    stage_schema = source.entity_address_archive_stage_schema(dataset_id)
    live, clone, stage = _session("00000003-0000001B-1"), _session(), _session("00000004-0000001C-1")
    copied = AsyncMock()
    native_copy = AsyncMock(return_value=0)
    created = AsyncMock()
    models = (source.entity_address_unified.EntityAddressUnified, *source.entity_address_unified.SUPPORT_TABLE_MODELS)
    monkeypatch.setattr(
        source,
        "_legacy_source_catalog",
        AsyncMock(return_value=[{"model": model, "source_ref": f'"mrf"."{model.__tablename__}"'} for model in models]),
    )
    monkeypatch.setattr(source, "_legacy_source_indexes", AsyncMock(return_value=[]))
    layout = AsyncMock()
    close_grants = AsyncMock()
    monkeypatch.setattr(source, "_require_legacy_target_layout", layout)
    monkeypatch.setattr(source.family_archive, "_native_model_copy_driver", AsyncMock(return_value=object()))
    monkeypatch.setattr(source, "_close_clone_grants", close_grants)
    monkeypatch.setattr(source.family_archive, "_is_model_table_equal", AsyncMock(return_value=True))

    manifest = await source.export_entity_address_archive_stage(
        _session_factory(live, clone, stage),
        schema_name="mrf",
        dataset_id=dataset_id,
        archive_copy=copied,
        stage_created=created,
        source_copy=source.EntityAddressSourceCopy(native_copy, 1024, 10),
    )

    copied.assert_awaited_once()
    capture = copied.await_args.args[0]
    assert capture.schema_name == stage_schema
    assert capture.dataset_id == dataset_id
    assert manifest.schema_name == stage_schema
    assert manifest.relations == source.entity_address_archive_relations()
    clone_statements = [str(call.args[0]) for call in clone.execute.await_args_list]
    assert clone_statements[:3] == [
        "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ",
        "SET TRANSACTION SNAPSHOT '00000003-0000001B-1'",
        f'CREATE SCHEMA "{stage_schema}"',
    ]
    assert not any("INSERT INTO" in statement for statement in clone_statements)
    assert len([statement for statement in clone_statements if "EXCLUDING INDEXES" in statement]) == 7
    assert native_copy.await_count == 7
    created.assert_awaited_once_with(clone)
    layout.assert_awaited_once()
    assert layout.await_args.args[0] is clone and layout.await_args.args[2] == stage_schema
    close_grants.assert_awaited_once()
    assert close_grants.await_args.args[1] == stage_schema
    assert tuple(close_grants.await_args.args[2]) == tuple(model.__tablename__ for model in models)
    stage_statements = [str(call.args[0]) for call in stage.execute.await_args_list]
    assert all(f'LOCK TABLE "{stage_schema}".' in statement for statement in stage_statements[1:-1])


@pytest.mark.asyncio
async def test_stage_export_rejects_non_uuid_owner_before_opening_any_session():
    factory = AsyncMock()

    with pytest.raises(ValueError, match="UUID"):
        await source.export_entity_address_archive_stage(
            factory,
            schema_name="mrf",
            dataset_id="550e8400-e29b-41d4-a716-446655440000",
            archive_copy=AsyncMock(),
        )

    factory.assert_not_called()


@pytest.mark.asyncio
async def test_stage_callback_failure_releases_pins(monkeypatch):
    dataset_id = UUID("550e8400-e29b-41d4-a716-446655440000")
    live, clone, stage = _session("00000003-0000001B-1"), _session(), _session("00000004-0000001C-1")
    exits: list[tuple[object, BaseException | None]] = []
    failure = RuntimeError("native dump failed")
    monkeypatch.setattr(source, "_clone_entity_address_archive_source", AsyncMock())

    async def fail_archive_copy(_capture):
        raise failure

    with pytest.raises(RuntimeError, match="native dump failed"):
        await source.export_entity_address_archive_stage(
            _recording_session_factory(live, clone, stage, exits=exits),
            schema_name="mrf",
            dataset_id=dataset_id,
            archive_copy=fail_archive_copy,
            stage_created=AsyncMock(),
            source_copy=source.native_entity_address_source_copy(max_bytes=1024, timeout=10),
        )

    assert exits == [(clone, None), (live, None), (stage, failure)]
    assert not any("DROP SCHEMA" in str(call.args[0]) for call in clone.execute.await_args_list)


def _receipt() -> dict:
    tables = tuple(
        receipt.EntityAddressArchiveTableReceipt(model.__name__, model.__tablename__, "a" * 64, 0, "b" * 64)
        for model in receipt._models()
    )
    main_input_sha256 = "c" * 64
    return receipt.EntityAddressArchiveReceipt(
        tables,
        receipt._canonical_digest(
            [
                {"model_name": table.model_name, "table_name": table.table_name, "schema_sha256": table.schema_sha256}
                for table in tables
            ]
        ),
        receipt._content_identity(tables, main_input_sha256),
        main_input_sha256,
    ).as_dict()


def test_stage_receipt_accepts_only_the_model_derived_seven_table_family():
    value = _receipt()

    observed = receipt.validate_entity_address_archive_receipt(value)

    assert observed.as_dict() == value
    assert len(observed.tables) == 7


@pytest.mark.parametrize("mutation", ["old_version", "missing_main_input"])
def test_archive_receipt_rejects_pre_invariant_contracts(mutation: str) -> None:
    """Require the v2 main-input identity rather than accepting old receipts."""

    value = _receipt()
    if mutation == "old_version":
        value["receipt_version"] = "entity_address_archive_receipt.v1"
    else:
        value.pop("main_input_sha256")
    with pytest.raises(receipt.EntityAddressArchiveReceiptError, match="receipt is invalid"):
        receipt.validate_entity_address_archive_receipt(value)


@pytest.mark.parametrize("mutation", ["old_version", "missing_main_input"])
def test_stage_integrity_receipt_rejects_pre_invariant_contracts(mutation: str) -> None:
    """Require the v2 main-input identity on destination-local stage receipts."""

    archive_value = _receipt()
    stage_name_by_source = {table["table_name"]: table["table_name"] + "_20260913" for table in archive_value["tables"]}
    stage_tables = tuple(
        receipt.EntityAddressArchiveTableReceipt(
            table["model_name"],
            stage_name_by_source[table["table_name"]],
            table["schema_sha256"],
            table["row_count"],
            table["row_sha256"],
        )
        for table in archive_value["tables"]
    )
    stage_value = receipt.EntityAddressStageIntegrityReceipt(
        stage_tables,
        receipt._canonical_digest(
            [
                {"model_name": table.model_name, "table_name": table.table_name, "schema_sha256": table.schema_sha256}
                for table in stage_tables
            ]
        ),
        receipt._content_identity(stage_tables, archive_value["main_input_sha256"]),
        archive_value["main_input_sha256"],
    ).as_dict()
    if mutation == "old_version":
        stage_value["receipt_version"] = "entity_address_stage_integrity_receipt.v1"
    else:
        stage_value.pop("main_input_sha256")
    with pytest.raises(receipt.EntityAddressArchiveReceiptError, match="receipt is invalid"):
        receipt.validate_entity_address_stage_integrity_receipt(
            stage_value,
            stage_table_names=stage_name_by_source,
        )


def test_stage_ownership_token_is_closed_to_the_uuid_model_family():
    dataset_id = UUID("550e8400-e29b-41d4-a716-446655440000")
    relation_oids = tuple(
        (model.__tablename__, ordinal)
        for ordinal, model in enumerate(sorted(receipt._models(), key=lambda item: item.__tablename__), start=1)
    )
    owner = ownership.EntityAddressArchiveStageOwnership(
        dataset_id=dataset_id,
        schema_name=ownership.entity_address_archive_stage_schema(dataset_id),
        schema_oid=99,
        relation_oids=relation_oids,
    )

    assert ownership.validate_entity_address_archive_stage_ownership(owner.as_dict()) == owner
    tampered = owner.as_dict()
    tampered["relation_oids"][0]["table_name"] = "foreign"
    with pytest.raises(ownership.EntityAddressArchiveOwnershipError, match="token is invalid"):
        ownership.validate_entity_address_archive_stage_ownership(tampered)


@pytest.mark.asyncio
async def test_stage_ownership_cleanup_ignores_only_an_absent_rolled_back_schema():
    dataset_id = UUID("550e8400-e29b-41d4-a716-446655440000")
    owner = ownership.EntityAddressArchiveStageOwnership(
        dataset_id=dataset_id,
        schema_name=ownership.entity_address_archive_stage_schema(dataset_id),
        schema_oid=99,
        relation_oids=tuple(
            (model.__tablename__, ordinal)
            for ordinal, model in enumerate(sorted(receipt._models(), key=lambda item: item.__tablename__), start=1)
        ),
    )
    session = SimpleNamespace(in_transaction=lambda: True, scalar=AsyncMock(return_value=None), execute=AsyncMock())

    await ownership.cleanup_entity_address_archive_stage(session, owner=owner)

    session.execute.assert_not_awaited()


@pytest.mark.asyncio
async def test_stage_receipt_uses_family_locks_without_late_transaction_isolation_change():
    session = SimpleNamespace(in_transaction=lambda: True, execute=AsyncMock())

    await receipt._normalize_receipt_session(session, "address_stage")

    statements = [str(call.args[0]) for call in session.execute.await_args_list]
    assert statements
    assert all("SET TRANSACTION" not in statement for statement in statements)


def test_restore_uses_native_safe_stage_mapping_for_all_seven_models():
    _schema, _import_date, stage_table_by_name = restore._stage_plan(
        db_schema="mrf",
        import_date="20260913",
    )

    assert set(stage_table_by_name) == {model.__tablename__ for model in receipt._models()}
    assert set(stage_table_by_name.values()) == {f"{model.__tablename__}_20260913" for model in receipt._models()}


@pytest.mark.asyncio
async def test_stage_receipt_pins_the_closed_family_and_rejects_unsafe_relations():
    session = SimpleNamespace(execute=AsyncMock(), scalar=AsyncMock(side_effect=["off", "repeatable read"]))
    transaction_calls = Mock()
    transaction_calls.attach_mock(session.scalar, "scalar")
    transaction_calls.attach_mock(session.execute, "execute")

    await receipt._lock_model_family(session, "address_stage", receipt._models())

    assert [call[0] for call in transaction_calls.mock_calls] == ["scalar", "scalar", "execute"]
    assert [str(call.args[0]) for call in session.scalar.await_args_list] == [
        "SHOW transaction_read_only",
        "SHOW transaction_isolation",
    ]
    statement = str(session.execute.await_args.args[0])
    assert statement == (
        'LOCK TABLE "address_stage"."entity_address_evidence", '
        '"address_stage"."entity_address_medication_bridge", '
        '"address_stage"."entity_address_network_bridge", '
        '"address_stage"."entity_address_plan_bridge", '
        '"address_stage"."entity_address_procedure_bridge", '
        '"address_stage"."entity_address_unified", '
        '"address_stage"."facility_anchor_npi_candidate" IN SHARE MODE'
    )

    class _Rows:
        def __init__(self, row):
            self._row = row

        def one_or_none(self):
            return self._row

    class _Result:
        def __init__(self, row):
            self._row = row

        def mappings(self):
            return _Rows(self._row)

    for catalog_row in (
        None,
        {"oid": 1, "relkind": b"v", "relpersistence": b"p"},
        {"oid": 1, "relkind": b"r", "relpersistence": b"u"},
    ):
        catalog_session = SimpleNamespace(execute=AsyncMock(return_value=_Result(catalog_row)))
        with pytest.raises(receipt.EntityAddressArchiveReceiptError, match="relation is unavailable"):
            await receipt._relation_oid(catalog_session, "address_stage", "entity_address_unified")
        sql = str(catalog_session.execute.await_args.args[0])
        assert "relrowsecurity" not in sql and "relforcerowsecurity" not in sql


@pytest.mark.parametrize("tamper", ["content", "schema", "row_count", "table_order", "extra_table"])
def test_stage_receipt_rejects_tampered_or_nonclosed_model_family(tamper: str):
    value = _receipt()
    if tamper == "content":
        value["content_sha256"] = "c" * 64
    elif tamper == "schema":
        value["tables"][0]["schema_sha256"] = "c" * 64
    elif tamper == "row_count":
        value["tables"][0]["row_count"] = -1
    elif tamper == "table_order":
        value["tables"][0], value["tables"][1] = value["tables"][1], value["tables"][0]
    else:
        value["tables"].append(dict(value["tables"][0]))

    with pytest.raises(receipt.EntityAddressArchiveReceiptError):
        receipt.validate_entity_address_archive_receipt(value)

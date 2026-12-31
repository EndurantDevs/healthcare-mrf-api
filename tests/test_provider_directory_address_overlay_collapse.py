# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Unit contracts for lossless overlay collapse, migration, rekey, and API member expansion."""

from __future__ import annotations

import contextlib
import importlib
import importlib.util
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from api import provider_detail_network_metadata as detail_metadata
from api import provider_directory_overlay_members as overlay_members
from api.endpoint import npi as npi_module
from process import provider_directory_address_overlay_collapse as overlay_collapse
from process import provider_directory_address_overlay_rekey as overlay_rekey
from process import provider_directory_address_overlay_schema as overlay_schema

directory = importlib.import_module("process.provider_directory_fhir")
ROOT = Path(__file__).resolve().parents[1]
MIGRATION_PATH = ROOT / "alembic/versions/20261214140000_provider_directory_address_overlay_member_ids.py"


def _load_member_ids_migration():
    module_spec = importlib.util.spec_from_file_location(
        "overlay_member_ids_migration",
        MIGRATION_PATH,
    )
    assert module_spec is not None and module_spec.loader is not None
    migration = importlib.util.module_from_spec(module_spec)
    module_spec.loader.exec_module(migration)
    return migration


class _OperationsRecorder:
    def __init__(self) -> None:
        self.statements: list[str] = []
        self.as_sql = True

    def execute(self, statement) -> None:
        self.statements.append(str(statement))

    def get_context(self):
        return self


class _LockTimeoutError(RuntimeError):
    pgcode = "55P03"


def test_member_ids_migration_offline_sql_uses_short_lock_timeout(monkeypatch):
    """Migration adds nullable member_record_ids varchar[] under a sub-second lock_timeout."""
    migration = _load_member_ids_migration()
    recorder = _OperationsRecorder()
    monkeypatch.setattr(migration, "op", recorder)
    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", "overlay_test")
    monkeypatch.delenv("DB_SCHEMA", raising=False)

    migration.upgrade()

    assert migration.revision == "20261214140000_provider_directory_address_overlay_member_ids"
    assert migration.down_revision == "20261214010000_platform_coverage_summary"
    assert recorder.statements == [
        "SET LOCAL lock_timeout = '500ms';",
        'ALTER TABLE IF EXISTS "overlay_test"."provider_directory_address_overlay" '
        "ADD COLUMN IF NOT EXISTS member_record_ids varchar[];",
    ]

    recorder.statements.clear()
    migration.downgrade()
    assert len(recorder.statements) == 3
    assert "cannot downgrade while collapsed member_record_ids rows exist" in recorder.statements[0]
    assert recorder.statements[1:] == [
        "SET LOCAL lock_timeout = '500ms';",
        'ALTER TABLE IF EXISTS "overlay_test"."provider_directory_address_overlay" '
        "DROP COLUMN IF EXISTS member_record_ids;",
    ]


class _FakeMigrationConnection:
    """In-memory connection double enforcing savepoint rollback after 55P03 lock timeout."""

    def __init__(self, existing_type=None, *, has_collapsed: bool = False) -> None:
        self.existing_type = existing_type
        self.has_collapsed = has_collapsed
        self.alter_attempts = 0
        self.is_aborted = False
        self.executed_statements: list[str] = []

    def scalar(self, statement, _params=None):
        if "WHERE member_record_ids IS NOT NULL" in str(statement):
            return self.has_collapsed
        return self.existing_type

    @contextlib.contextmanager
    def begin_nested(self):
        try:
            yield
        except Exception:
            self.is_aborted = False
            raise

    def execute(self, statement):
        sql = str(statement)
        if self.is_aborted:
            raise RuntimeError("current transaction is aborted, commands ignored until end of transaction block")
        self.executed_statements.append(sql)
        if sql.startswith("ALTER TABLE"):
            self.alter_attempts += 1
            if self.alter_attempts == 1:
                self.is_aborted = True
                raise _LockTimeoutError("canceling statement due to lock timeout")


def test_member_ids_migration_retries_lock_timeout_and_validates_type(monkeypatch):
    """Online migration retries 55P03 inside a savepoint and guards upgrade/downgrade safety."""
    migration = _load_member_ids_migration()
    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", "overlay_test")
    monkeypatch.delenv("DB_SCHEMA", raising=False)
    monkeypatch.setattr(migration.time, "sleep", lambda _seconds: None)

    fake_conn = _FakeMigrationConnection(existing_type=None)
    fake_op = SimpleNamespace(get_context=lambda: SimpleNamespace(as_sql=False), get_bind=lambda: fake_conn)
    monkeypatch.setattr(migration, "op", fake_op)
    migration.upgrade()
    assert fake_conn.alter_attempts == 2
    assert fake_conn.executed_statements.count("SET LOCAL lock_timeout = '500ms';") == 2

    bad_conn = _FakeMigrationConnection(existing_type="text")
    monkeypatch.setattr(
        migration, "op", SimpleNamespace(get_context=lambda: SimpleNamespace(as_sql=False), get_bind=lambda: bad_conn)
    )
    with pytest.raises(RuntimeError, match="incompatible type"):
        migration.upgrade()

    collapsed_conn = _FakeMigrationConnection(existing_type="character varying[]", has_collapsed=True)
    monkeypatch.setattr(
        migration,
        "op",
        SimpleNamespace(get_context=lambda: SimpleNamespace(as_sql=False), get_bind=lambda: collapsed_conn),
    )
    with pytest.raises(RuntimeError, match="cannot downgrade while collapsed member_record_ids rows exist"):
        migration.downgrade()
    assert collapsed_conn.alter_attempts == 0


@pytest.mark.asyncio
async def test_overlay_schema_repair_retries_short_lock_timeout(monkeypatch):
    """Compatibility ALTER TABLE uses sub-second lock_timeout and retries on 55P03."""
    monkeypatch.setattr(overlay_schema.asyncio, "sleep", AsyncMock())
    executed_statements: list[str] = []
    alter_calls: list[str] = []

    async def fake_execute(statement):
        executed_statements.append(str(statement))

    @contextlib.asynccontextmanager
    async def fake_transaction():
        yield SimpleNamespace(execute=fake_execute)

    async def fake_status(statement, **_kwargs):
        executed_statements.append(statement)
        if "ADD COLUMN IF NOT EXISTS member_record_ids" in statement:
            alter_calls.append(statement)
            if len(alter_calls) == 1:
                raise _LockTimeoutError("canceling statement due to lock timeout")
        return "OK"

    columns = set(directory._provider_directory_address_overlay_columns()) - {"member_record_ids"}
    indexes = [
        directory._address_overlay_index_name(directory.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE, suffix)
        for suffix in directory.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_INDEX_SUFFIXES
        if suffix not in {"npi_premise_key_idx", "source_run_resource_idx"}
    ]
    expected_indexes = [
        directory._address_overlay_index_name(directory.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE, suffix)
        for suffix in directory.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_INDEX_SUFFIXES
        if suffix not in {"npi_premise_key_idx", "source_run_resource_idx"}
    ]
    fake_db = SimpleNamespace(
        engine=object(),
        first=AsyncMock(side_effect=[(columns, indexes), (columns, expected_indexes)]),
        status=fake_status,
        transaction=fake_transaction,
        _transaction_binding=lambda: None,
    )
    fake_dir = SimpleNamespace(
        PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE=directory.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE,
        PROVIDER_DIRECTORY_ADDRESS_OVERLAY_INDEX_SUFFIXES=directory.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_INDEX_SUFFIXES,
        db=fake_db,
        _qt=directory._qt,
        _provider_directory_address_overlay_columns=directory._provider_directory_address_overlay_columns,
        _address_overlay_index_name=directory._address_overlay_index_name,
        address_overlay_coordinate_columns_sql=directory.address_overlay_coordinate_columns_sql,
        address_overlay_formatted_address_columns_sql=directory.address_overlay_formatted_address_columns_sql,
        address_overlay_premise_key_column_sql=directory.address_overlay_premise_key_column_sql,
        address_overlay_member_column_sql=directory.address_overlay_member_column_sql,
        _create_provider_directory_address_overlay_indexes=AsyncMock(),
    )

    await overlay_schema.ensure_address_overlay_table(fake_dir, "mrf")

    assert len(alter_calls) == 2
    assert executed_statements.count("SET LOCAL lock_timeout = '500ms';") == 2


def test_overlay_schema_and_rekey_include_member_record_ids():
    """Storage columns, table DDL, and rekey SQL include nullable member_record_ids."""
    storage_columns = directory._provider_directory_address_overlay_columns()
    source_columns = directory._provider_directory_address_overlay_source_columns()
    table_sql = directory.provider_directory_address_overlay_table_sql("mrf")
    alter_sql = directory.address_overlay_member_column_sql("mrf")
    rekey_sql = overlay_rekey.rekey_stage_insert_sql(
        directory,
        "mrf",
        '"mrf"."stage_rekey"',
        '"mrf"."provider_directory_address_overlay"',
        batch_relation=None,
        archive_refs=None,
    )

    assert storage_columns[-2:] == ("member_record_ids", "is_telehealth_only")
    assert "member_record_ids" not in source_columns
    assert "member_record_ids varchar[]" in table_sql
    assert "ADD COLUMN IF NOT EXISTS member_record_ids varchar[]" in alter_sql
    assert "member_record_ids" in overlay_rekey._OVERLAY_COLUMNS
    assert "CROSS JOIN LATERAL unnest(" in rekey_sql
    assert "GROUP BY " in rekey_sql
    assert "ARRAY_AGG(member.member_record_id) AS raw_members" in rekey_sql
    assert "ARRAY(SELECT DISTINCT m FROM unnest(grouped.raw_members) AS m ORDER BY m)::varchar[]" in rekey_sql
    assert "NULLIF(split_part(" in rekey_sql


def test_collapse_component_select_dedupes_by_source_record_id_before_grouping():
    """Component collapse wraps raw SQL with DISTINCT ON (source_record_id) inside GROUP BY."""
    collapsed_sql = overlay_collapse.collapse_component_select_sql(
        "SELECT * FROM raw_table",
        "source_updated_at DESC NULLS LAST, published_at DESC, npi, address_key",
    )
    assert collapsed_sql.index("GROUP BY ") > collapsed_sql.index("SELECT DISTINCT ON (source_record_id)")
    assert "MIN(deduped_overlay.source_record_id)::varchar AS source_record_id" in collapsed_sql
    assert (
        "(MIN(ARRAY[deduped_overlay.source_record_id, deduped_overlay.resource_id]))[2]::varchar AS resource_id"
        in collapsed_sql
    )
    assert (
        "CASE WHEN COUNT(*) > 1 THEN ARRAY_AGG(deduped_overlay.source_record_id ORDER BY deduped_overlay.source_record_id)::varchar[] ELSE NULL::varchar[] END AS member_record_ids"
        in collapsed_sql
    )
    for key_column in overlay_collapse.OVERLAY_CONTENT_KEY_COLUMNS:
        assert key_column in collapsed_sql.split("GROUP BY ", 1)[1]


def test_overlay_detail_and_geo_sql_support_member_fallback():
    """Overlay detail and geo queries unnest member_record_ids when present and omit it when absent."""
    with_members = npi_module._provider_directory_overlay_query_sql({"lat", "long", "member_record_ids"})
    without_members = npi_module._provider_directory_overlay_query_sql({"lat", "long"})
    assert "overlay.member_record_ids" in with_members
    assert "split_part(member.source_record_id, ':', 4)" in with_members
    assert "expanded_source_record_id" in with_members
    assert "member_record_ids" not in without_members
    assert "resource.resource_id = overlay.resource_id" in without_members

    geo_with_members = npi_module._current_provider_directory_geo_evidence_sql(has_member_record_ids=True)
    geo_without_members = npi_module._current_provider_directory_geo_evidence_sql(has_member_record_ids=False)
    assert "overlay.member_record_ids" in geo_with_members
    assert "DISTINCT member.source_record_id" in geo_with_members
    assert geo_with_members.index("unnest(") < geo_with_members.index("AS membership")
    assert "split_part(member.source_record_id, ':', 4)" in geo_with_members
    assert "dataset_resource.resource_id = overlay.resource_id" in geo_without_members
    assert "member_record_ids" not in geo_without_members


@pytest.mark.asyncio
async def test_expand_member_record_ids_expands_roles_and_affiliations_for_evidence(monkeypatch):
    """Shared expansion populates all collapsed role and affiliation keys across detail, search, and batch."""
    source_id = "pdfhir_demo"
    role_rep = f"provider_directory_fhir:practitioner_role:{source_id}:role-1:loc-1"
    role_sib = f"provider_directory_fhir:practitioner_role:{source_id}:role-2:loc-1"
    aff_rep = f"provider_directory_fhir:organization_affiliation:{source_id}:aff-1:loc-1"
    aff_sib = f"provider_directory_fhir:organization_affiliation:{source_id}:aff-2:loc-1"
    addresses = [
        {"source_record_ids": ["nppes:1000000001:practice", role_rep, aff_rep]},
    ]
    executed_params: list[dict] = []

    async def fake_execute(_stmt, *, session=None, params=None):
        del session
        executed_params.append(dict(params or {}))
        return SimpleNamespace(
            all=lambda: [
                {"source_record_id": role_rep, "member_record_ids": [role_rep, role_sib]},
                {"source_record_id": aff_rep, "member_record_ids": [aff_rep, aff_sib]},
            ]
        )

    fetch_roles = AsyncMock(return_value={})
    fetch_affiliations = AsyncMock(return_value={})
    monkeypatch.setattr(npi_module, "_execute_stmt", fake_execute)
    monkeypatch.setattr(
        npi_module,
        "_fetch_provider_directory_source_detail_map",
        AsyncMock(return_value={source_id: {"source_id": source_id, "endpoint_id": "ep-1"}}),
    )
    monkeypatch.setattr(npi_module, "_fetch_provider_directory_role_evidence_map", fetch_roles)
    monkeypatch.setattr(npi_module, "_fetch_provider_directory_affiliation_evidence_map", fetch_affiliations)

    await detail_metadata.attach_provider_source_details(
        addresses,
        include_sources=False,
        include_role_evidence=True,
        session=None,
    )

    assert executed_params == [{"source_record_ids": sorted([role_rep, aff_rep]), "overlay_source_ids": [source_id]}]
    assert addresses[0]["source_record_ids"] == [
        "nppes:1000000001:practice",
        role_rep,
        role_sib,
        aff_rep,
        aff_sib,
    ]
    fetch_roles.assert_awaited_once_with([(source_id, "role-1"), (source_id, "role-2")], session=None)
    fetch_affiliations.assert_awaited_once_with([(source_id, "aff-1"), (source_id, "aff-2")], session=None)


@pytest.mark.asyncio
async def test_apply_location_statuses_preserves_unknown_semantics_for_collapsed_members(monkeypatch):
    """An invisible collapsed member blocks 'inactive' and forces 'unknown'."""
    rep_id = "provider_directory_fhir:practitioner_role:src:role-1:loc-1"
    sib_id = "provider_directory_fhir:practitioner_role:src:role-2:loc-1"
    active_rep = "provider_directory_fhir:practitioner_role:src:role-3:loc-1"
    active_sib = "provider_directory_fhir:practitioner_role:src:role-4:loc-1"

    rows_by_rep = {
        rep_id: [
            {
                "source_record_id": rep_id,
                "representative_record_id": rep_id,
                "location_status": "inactive",
                "is_visible": True,
            },
            {
                "source_record_id": sib_id,
                "representative_record_id": rep_id,
                "location_status": "unknown",
                "is_visible": False,
            },
        ],
        active_rep: [
            {
                "source_record_id": active_rep,
                "representative_record_id": active_rep,
                "location_status": "inactive",
                "is_visible": True,
            },
            {
                "source_record_id": active_sib,
                "representative_record_id": active_rep,
                "location_status": "active",
                "is_visible": True,
            },
        ],
    }

    async def fake_execute(_query, *, session=None, params=None):
        del session
        matched_rows = [row for key in (params or {}).get("source_record_ids", ()) for row in rows_by_rep.get(key, ())]
        return SimpleNamespace(all=lambda: matched_rows)

    reader = SimpleNamespace(info={}, begin_nested=lambda: contextlib.nullcontext())
    monkeypatch.setattr(npi_module, "_named_directory_editions", AsyncMock(return_value=()))
    monkeypatch.setattr(npi_module, "_execute_stmt", fake_execute)

    offices = [
        {"source_record_ids": [rep_id], "address_sources": ["provider_directory_fhir"]},
        {"source_record_ids": [active_rep], "address_sources": ["provider_directory_fhir"]},
    ]
    await npi_module._apply_location_statuses(offices, session=reader, use_request_session=True)

    assert offices[0]["source_record_ids"] == [rep_id]
    assert offices[0]["location_status"] == "unknown"
    assert offices[1]["source_record_ids"] == [active_rep]
    assert offices[1]["location_status"] == "active"


@pytest.mark.asyncio
async def test_undefined_member_column_fallback_caches_absence_and_retries(monkeypatch):
    """A 42703 UndefinedColumnError falls back and caches only within a verified reader snapshot."""

    class _UndefinedColumnError(RuntimeError):
        pgcode = "42703"

    calls: list[str] = []

    async def fake_execute(statement, *, session=None, params=None):
        del session, params
        sql = str(statement)
        calls.append(sql)
        if "member_record_ids" in sql:
            raise _UndefinedColumnError("column overlay.member_record_ids does not exist")
        return SimpleNamespace(all=lambda: [{"source_record_id": "id-1", "location_status": "active"}])

    verified_reader = SimpleNamespace(info={"api_reader_verified": True}, begin_nested=lambda: contextlib.nullcontext())
    monkeypatch.setattr(npi_module, "_named_directory_editions", AsyncMock(return_value=()))
    monkeypatch.setattr(npi_module, "_execute_stmt", fake_execute)

    statuses = await npi_module._fetch_location_status_by_record_id(
        ["provider_directory_fhir:practitioner_role:src:r1:loc1"],
        session=verified_reader,
        use_request_session=True,
    )
    assert statuses == {"id-1": "active"}
    assert len(calls) == 2
    assert "member_record_ids" in calls[0]
    assert "member_record_ids" not in calls[1]
    assert (
        overlay_members.has_cached_overlay_member_column("mrf.provider_directory_address_overlay", verified_reader)
        is False
    )
    assert overlay_members.has_cached_overlay_member_column("mrf.provider_directory_address_overlay") is True

    class _MissingTableError(RuntimeError):
        pgcode = "42P01"

    missing_table_err = _MissingTableError(
        'relation "mrf.other_table" does not exist\n[SQL: SELECT overlay.member_record_ids FROM mrf.other_table]'
    )
    wrapped_sql_err = RuntimeError(
        'relation "mrf.other_table" does not exist [SQL: SELECT overlay.member_record_ids FROM mrf.other_table]'
    )
    assert overlay_members.is_undefined_member_column_error(missing_table_err) is False
    assert overlay_members.is_undefined_member_column_error(wrapped_sql_err) is False


@pytest.mark.asyncio
async def test_read_office_statuses_short_circuits_when_collapsed_member_is_active(monkeypatch):
    """Batch 1 stops before batch 2 when an expanded member of the representative is active."""
    role_ids = [f"provider_directory_fhir:practitioner_role:src:r-{index}:loc-1" for index in range(1024)]
    rep_id, second_id = role_ids[0], role_ids[1]
    expanded_sib = "provider_directory_fhir:practitioner_role:src:r-sib:loc-1"
    requested_batches: list[list[str]] = []

    async def fake_execute(query, *, session=None, params=None):
        del session
        if "transaction_isolation" in str(query):
            return SimpleNamespace(scalar_one=lambda: "repeatable read")
        requested_ids = list((params or {}).get("source_record_ids") or ())
        requested_batches.append(requested_ids)
        return SimpleNamespace(
            all=lambda: [
                {
                    "source_record_id": rep_id,
                    "representative_record_id": rep_id,
                    "location_status": "inactive",
                    "is_visible": True,
                },
                {
                    "source_record_id": expanded_sib,
                    "representative_record_id": rep_id,
                    "location_status": "active",
                    "is_visible": True,
                },
            ]
        )

    reader = SimpleNamespace(info={}, begin_nested=lambda: contextlib.nullcontext())
    monkeypatch.setattr(npi_module, "_named_directory_editions", AsyncMock(return_value=()))
    monkeypatch.setattr(npi_module, "_execute_stmt", fake_execute)

    offices = [{"source_record_ids": role_ids, "address_sources": ["provider_directory_fhir"]}]
    await npi_module._apply_location_statuses(offices, session=reader, use_request_session=True)

    assert requested_batches == [[rep_id]]
    assert second_id not in requested_batches[0]
    assert offices[0]["source_record_ids"] == role_ids
    assert offices[0]["location_status"] == "active"


@pytest.mark.asyncio
async def test_non_geo_match_candidates_expands_member_ids_when_include_evidence(monkeypatch):
    """Non-geo match candidates expand collapsed FHIR record IDs before returning evidence."""
    rep_id = "provider_directory_fhir:practitioner_role:src:r1:loc-1"
    sib_id = "provider_directory_fhir:practitioner_role:src:r2:loc-1"
    candidate_rows = [{"npi": 1000000001, "source_record_ids": [rep_id]}]

    async def fake_execute(_stmt, *, session=None, params=None):
        del session, params
        return SimpleNamespace(all=lambda: [{"source_record_id": rep_id, "member_record_ids": [rep_id, sib_id]}])

    monkeypatch.setattr(npi_module, "_execute_stmt", fake_execute)
    monkeypatch.setattr(npi_module, "_attach_selected_address_source_details", AsyncMock())

    await npi_module._attach_match_candidate_source_details(
        candidate_rows,
        {"lat": None, "long": None, "include_sources": False, "include_evidence": True},
        session=None,
    )

    assert candidate_rows[0]["source_record_ids"] == [rep_id, sib_id]


@pytest.mark.asyncio
async def test_overlay_detail_ignores_stale_column_cache_with_savepoint_fallback(monkeypatch):
    """Detail query attempts member-aware SQL even when _table_columns is stale, falling back on 42703."""
    executed_queries: list[str] = []
    tx_state = SimpleNamespace(is_aborted=False)

    class _MissingMemberColError(RuntimeError):
        pgcode = "42703"

    @contextlib.asynccontextmanager
    async def fake_begin_nested():
        try:
            yield
        except Exception:
            tx_state.is_aborted = False
            raise

    async def fake_execute(stmt, *, session=None, params=None):
        del session, params
        if tx_state.is_aborted:
            raise RuntimeError("current transaction is aborted")
        sql = str(stmt)
        executed_queries.append(sql)
        if "overlay.member_record_ids" in sql:
            tx_state.is_aborted = True
            raise _MissingMemberColError("column overlay.member_record_ids does not exist")
        return SimpleNamespace(
            all=lambda: [
                {
                    "npi": 1000000001,
                    "first_line": "100 Main St",
                    "source_record_ids": ["provider_directory_fhir:practitioner_role:src:r1:loc-1"],
                    "location_status": "active",
                    "_has_missing_collapsed_member": False,
                }
            ]
        )

    reader = SimpleNamespace(info={"api_reader_verified": True}, begin_nested=fake_begin_nested)
    monkeypatch.setattr(npi_module, "_is_table_available", AsyncMock(return_value=True))
    # Stale column cache missing member_record_ids, still carrying lat/long.
    monkeypatch.setattr(npi_module, "_table_columns", AsyncMock(return_value={"lat", "long"}))
    monkeypatch.setattr(npi_module, "_should_exclude_superseded_overlay_datasets", AsyncMock(return_value=False))
    monkeypatch.setattr(npi_module, "_named_directory_editions", AsyncMock(return_value=()))
    monkeypatch.setattr(npi_module, "_execute_stmt", fake_execute)

    rows_by_npi = await npi_module._fetch_provider_directory_address_overlay_map([1000000001], session=reader)

    assert len(executed_queries) == 2
    assert "overlay.member_record_ids" in executed_queries[0]
    assert "lat" in executed_queries[0] and "long" in executed_queries[0]
    assert "overlay.member_record_ids" not in executed_queries[1]
    assert "lat" in executed_queries[1] and "long" in executed_queries[1]
    assert len(rows_by_npi[1000000001]) == 1


@pytest.mark.asyncio
async def test_missing_collapsed_member_flag_keeps_inactive_address_unknown_and_is_stripped(monkeypatch):
    """_has_missing_collapsed_member prevents inactive override on FHIR-only addresses and stays internal."""
    role_expired = "provider_directory_fhir:practitioner_role:src:r-expired:loc-1"
    monkeypatch.setattr(
        npi_module,
        "_fetch_location_status_by_record_id",
        AsyncMock(return_value={role_expired: "inactive"}),
    )
    address_by_field = {
        "address_key": "00000000-0000-0000-0000-000000000001",
        "address_sources": ["provider_directory_fhir"],
        "source_record_ids": [role_expired],
        "_has_missing_collapsed_member": True,
    }
    await npi_module._apply_location_statuses([address_by_field])
    assert address_by_field["location_status"] == "unknown"
    assert "_has_missing_collapsed_member" in npi_module.PUBLIC_ADDRESS_EXCLUDED_COLUMNS

    # When a visible role is active, active still wins despite a missing sibling.
    monkeypatch.setattr(
        npi_module,
        "_fetch_location_status_by_record_id",
        AsyncMock(return_value={role_expired: "active"}),
    )
    await npi_module._apply_location_statuses([address_by_field])
    assert address_by_field["location_status"] == "active"


@pytest.mark.asyncio
async def test_expand_member_record_ids_reraises_non_undefined_column_errors():
    """Database timeouts or operational errors must propagate instead of silently dropping members."""

    class _StatementTimeoutError(RuntimeError):
        pgcode = "57014"

    async def failing_execute(_stmt, *, session=None, params=None):
        del session, params
        raise _StatementTimeoutError("canceling statement due to statement timeout")

    rep_id = "provider_directory_fhir:practitioner_role:src:role-1:loc-1"
    with pytest.raises(_StatementTimeoutError, match="statement timeout"):
        await overlay_members.expand_member_record_ids(
            [{"source_record_ids": [rep_id]}],
            execute_stmt=failing_execute,
            overlay_table_sql="mrf.provider_directory_address_overlay",
            schema="mrf",
            session=None,
        )


@pytest.mark.asyncio
async def test_match_candidates_phone_retries_without_member_column_on_42703():
    """Phone-only match queries retry once without member_record_ids when cache is cold and column is absent."""

    class _MissingMemberColError(RuntimeError):
        pgcode = "42703"

    seen_flags: list[bool] = []

    def build_query(params_by_name, **_kwargs):
        seen_flags.append(bool(params_by_name.get("_has_overlay_member_record_ids")))
        return "SELECT 1", {}

    async def execute_query(_query, _params, _session):
        if seen_flags[-1]:
            raise _MissingMemberColError("column overlay.member_record_ids does not exist")
        return ["ok"]

    runner = overlay_members.MatchCandidateRunner(
        overlay_cache_key="mrf.provider_directory_address_overlay",
        fallback_columns=None,
        resolve_columns=lambda *_args: None,
        build_query=build_query,
        match_clinicians=AsyncMock(),
        execute_query=execute_query,
    )
    match_rows, rules = await overlay_members.execute_match_candidates_with_overlay_fallback(
        {"phone_digits": "5125550100"},
        runner,
        session=None,
    )
    assert seen_flags == [True, False]
    assert match_rows == ["ok"]
    assert rules is None

# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Closed compact loading bindings reuse existing source admission and controls."""

import asyncio
from copy import deepcopy
from unittest.mock import AsyncMock

import pytest

from process import native_copy_cleanup as copy_cleanup
from process import provider_directory_compact_payload as compact
from process import provider_directory_generic_source_storage as storage
from tests.test_provider_directory_generic_source_policy import _named_factory
from tests.test_provider_directory_generic_source_storage import (
    _bind_named_publisher,
    _named_candidate_context,
    _rows,
)
from tests.test_provider_directory_generic_source_storage import (
    harness as harness,
)


def ordinary_metadata(harness):
    directory = storage.import_module("process.provider_directory_fhir")
    metadata = harness.header["publication_metadata_json"]
    metadata.update(
        source_ids=[directory._stable_source_id(directory.anthem.seed_rows()[0])],
        selected_resources=list(directory.anthem.RESOURCES),
        expected_resources=list(directory.anthem.RESOURCES),
    )
    harness.candidate.selected_resources = directory.anthem.RESOURCES
    return metadata


async def prepare(harness, database, **kwargs):
    return await storage.prepare_generic_source_candidate(database, harness.directory, harness.candidate, **kwargs)


def data_sql(harness):
    return [statement for statement in harness.sql if not statement.startswith(("SET LOCAL ROLE", "RESET ROLE"))]


@pytest.mark.asyncio
async def test_compact_prepare_resumes_only_its_persisted_explicit_format(harness, monkeypatch):
    factory = _named_factory()
    database, completion, _savepoints, capture = _named_candidate_context(harness, monkeypatch, factory, "temporary")
    ordinary_metadata(harness)
    async with _bind_named_publisher(harness, factory, AsyncMock()):
        binding = await prepare(harness, database, payload_format=compact.FORMAT)
        assert binding["contract"] == storage.NAMED_COMPACT_CONTRACT
        assert binding["payload_format"] == compact.FORMAT
        assert set(binding["tables"]) == set(storage._COMPACT_SUFFIXES)
        assert all(
            set(table) == {"schema", "name"} and table["schema"] == binding["storage"]["storage_schema"]
            for table in binding["tables"].values()
        )
        before = data_sql(harness)
        assert await prepare(harness, database) == binding
        assert await prepare(harness, database, payload_format=compact.FORMAT) == binding
        replay_statements = data_sql(harness)
        assert replay_statements[: len(before)] == before
        expected_reads = [
            f'SELECT 1 FROM "{table["schema"]}"."{table["name"]}" LIMIT 0' for table in binding["tables"].values()
        ]
        assert sorted(replay_statements[len(before) :]) == sorted(expected_reads * 2)
        with pytest.raises(ValueError, match="payload_format_changed"):
            await prepare(harness, database, payload_format="different")
        with pytest.raises(ValueError, match="original_storage_publisher_required"):
            await completion.prepare_generic_source_handoff(None, binding)
        assert harness.header["candidate_storage_json"] == binding and data_sql(harness) == replay_statements
    capture.assert_not_awaited()
    assert any(statement.startswith("CREATE VIEW") for statement in harness.sql)
    assert set(binding["storage"]) == {"catalog_schema", "storage_schema"}


@pytest.mark.asyncio
async def test_old_named_format_is_unchanged_and_cannot_hot_switch(harness, monkeypatch):
    factory = _named_factory()
    database, _completion, _savepoints, _capture = _named_candidate_context(harness, monkeypatch, factory, "temporary")
    ordinary_metadata(harness)
    async with _bind_named_publisher(harness, factory, AsyncMock()):
        binding = await prepare(harness, database)
        assert binding["contract"] == storage.NAMED_ISOLATED_CONTRACT
        assert "payload_format" not in binding
        with pytest.raises(ValueError, match="payload_format_changed"):
            await prepare(harness, database, payload_format=compact.FORMAT)
        assert harness.header["candidate_storage_json"] == binding


@pytest.mark.asyncio
@pytest.mark.parametrize("source_id", [storage.VSP_SOURCE_ID, "cms-npd", "different"])
async def test_compact_wrong_source_refuses_before_creation(harness, monkeypatch, source_id):
    factory = _named_factory()
    database, _completion, _savepoints, _capture = _named_candidate_context(harness, monkeypatch, factory, source_id)
    metadata = ordinary_metadata(harness)
    metadata["source_ids"] = [source_id]
    async with _bind_named_publisher(harness, factory, AsyncMock()):
        with pytest.raises(ValueError, match="unsupported|isolated_cms_release_invalid"):
            await prepare(harness, database, payload_format=compact.FORMAT)
    assert data_sql(harness) == [] and harness.header["candidate_storage_json"] is None


@pytest.mark.asyncio
async def test_compact_binding_and_witnesses_are_closed_before_copy(harness, monkeypatch):
    factory = _named_factory()
    database, _completion, _savepoints, _capture = _named_candidate_context(harness, monkeypatch, factory, "temporary")
    ordinary_metadata(harness)
    async with _bind_named_publisher(harness, factory, AsyncMock()):
        binding = await prepare(harness, database, payload_format=compact.FORMAT)
        before = deepcopy(binding)
        writes = data_sql(harness)
        with pytest.raises(ValueError, match="compact_witness_unsupported"):
            await storage.append_generic_source_batch(
                database,
                harness.directory,
                harness.candidate,
                _rows(1),
                [{"dataset_id": "dataset", "resource_type": "PractitionerRole"}],
            )
        assert harness.header["candidate_storage_json"] == before
        assert all(
            statement.startswith("SELECT pg_advisory_xact_lock") for statement in data_sql(harness)[len(writes) :]
        )
        for damage in ("payload_format", "physical", "extra", "missing", "wrong-schema", "unknown-field"):
            malformed = damaged_binding(binding, damage)
            with pytest.raises(ValueError):
                storage._validate_binding(malformed, binding["identity"], phases=("loading",))
    harness.connection.copy_records_to_table.assert_not_awaited()


def damaged_binding(binding, damage):
    malformed = deepcopy(binding)
    if damage == "payload_format":
        malformed["payload_format"] = "different"
    if damage == "physical":
        malformed["tables"]["resource_aliases"]["oid"] = 1
    if damage == "extra":
        malformed["tables"]["unexpected"] = {"name": "extra"}
    if damage == "wrong-schema":
        malformed["tables"]["resource_aliases"]["schema"] = "other_schema"
    if damage == "unknown-field":
        malformed["tables"]["resource_aliases"]["unexpected"] = "value"
    if damage == "missing":
        malformed["tables"].pop("resource_body_blocks")
    return malformed


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", [asyncio.CancelledError, TimeoutError])
async def test_compact_copy_uses_existing_cancel_cleanup(monkeypatch, failure):
    events = []
    monkeypatch.setattr(compact, "append_compact_payload_batch", AsyncMock(side_effect=failure))
    monkeypatch.setattr(
        copy_cleanup, "close_interrupted_copy", AsyncMock(side_effect=lambda _c: events.append("close"))
    )
    monkeypatch.setattr(
        copy_cleanup, "invalidate_copy_owner", AsyncMock(side_effect=lambda *_args: events.append("invalidate"))
    )
    monkeypatch.setattr(storage, "source_copy_session", lambda: object())
    from types import SimpleNamespace

    tables_by_root = {
        root: {"name": "pdgs_" + "a" * 32 + "_" + suffix} for root, suffix in storage._COMPACT_SUFFIXES.items()
    }
    binding_by_field = {
        "tables": tables_by_root,
        "identity": {"dataset_id": "dataset"},
        "payload_format": compact.FORMAT,
    }
    with pytest.raises(failure):
        await storage._append_compact_resources(
            object(), SimpleNamespace(schema="source"), binding_by_field, _rows(1), 1
        )
    assert events == ["close", "invalidate"]


def _fake_v2_append_stub(seen_caches, events):
    async def append_stub(
        _connection, _tables, batch_rows, *, dataset_id, batch_ordinal, format_id, cache=None, prepared=None
    ):
        assert format_id == compact.COMPACT_V2_FORMAT
        assert prepared is not None and prepared.batch_ordinals == (batch_ordinal,)
        seen_caches.append(cache)
        events.append(f"append_v2_{batch_ordinal}")
        return {
            "rows": len(batch_rows),
            "is_replay": False,
            "pending_cache": {
                "tokens_loaded": True,
                "tokens_complete": True,
                "token_id_by_ref": {f"Organization/net-{batch_ordinal}": batch_ordinal},
                "next_token_id": batch_ordinal + 1,
            },
        }

    return append_stub


def _setup_compact_v2_live_intake(harness, monkeypatch):
    """Build a compact-v2 named factory with tracked pre-lock preparation and ordinal sequence."""
    from contextlib import asynccontextmanager
    from types import SimpleNamespace

    from process import provider_directory_compact_v2 as compact_v2
    from process import provider_directory_generic_source_policy as policy
    from process.provider_directory_source_storage_binding import CompactV2FHIRSourceStorage

    factory = _named_factory()
    factory.storage_binding = CompactV2FHIRSourceStorage("catalog_schema", "source_schema")
    database, _completion, _savepoints, _capture = _named_candidate_context(harness, monkeypatch, factory, "temporary")
    ordinary_metadata(harness)
    events, seen_caches = [], []
    original_prepare, original_locked = compact_v2.prepare_v2_batch_rows, storage._locked
    session = SimpleNamespace(in_transaction=lambda: True)

    @asynccontextmanager
    async def tx(actual_db, *, isolation):
        assert actual_db is database and isolation == "read committed"
        async with policy.bind_generic_source_publisher(
            harness.connection, factory.policy, verify_role_profile=AsyncMock(), transaction_isolation=isolation
        ):
            yield session

    factory.transaction = tx
    monkeypatch.setattr(
        compact_v2,
        "prepare_v2_batch_rows",
        lambda ds_id, rows, **kw: (events.append("prepare_v2"), original_prepare(ds_id, rows, **kw))[1],
    )

    async def tracked_locked(connection, active_policy, identity, **kwargs):
        if kwargs.get("lock") == "NO KEY UPDATE":
            events.append("lock_no_key_update")
        return await original_locked(connection, active_policy, identity, **kwargs)

    next_ordinal, original_fetchval = iter((1, 2, 3)), harness.connection.fetchval
    monkeypatch.setattr(storage, "_locked", tracked_locked)
    monkeypatch.setattr(compact, "append_compact_payload_batch", _fake_v2_append_stub(seen_caches, events))
    monkeypatch.setattr(
        harness.connection,
        "fetchval",
        lambda sql, *args: (
            asyncio.sleep(0, result=next(next_ordinal)) if "nextval(" in sql else original_fetchval(sql, *args)
        ),
    )
    return policy, factory, database, events, seen_caches


@pytest.mark.asyncio
async def test_compact_v2_live_intake_cache_lifecycle(harness, monkeypatch):
    """Prepare compact-v2 rows before FOR NO KEY UPDATE and promote live cache only after commit."""
    policy, factory, database, events, seen_caches = _setup_compact_v2_live_intake(harness, monkeypatch)

    async with policy.bind_generic_source_transaction_factory(factory):
        async with policy.source_transaction(database):
            await prepare(harness, database, payload_format=compact.COMPACT_V2_FORMAT)
        events.clear()

        # Batch 1 commits -> live cache promotes after outer commit.
        async with policy.source_transaction(database):
            await storage.append_generic_source_batch(database, harness.directory, harness.candidate, _rows(1))
            assert seen_caches[0] is not None and not seen_caches[0].is_token_cache_loaded
        assert events[:3] == ["prepare_v2", "lock_no_key_update", "append_v2_1"]
        assert seen_caches[0].is_token_cache_loaded
        assert seen_caches[0].token_id_by_ref == {"Organization/net-1": 1}

        # Batch 2 rolls back -> live cache stays unchanged at ordinal 1.
        saved_header = deepcopy(harness.header["candidate_storage_json"])
        with pytest.raises(RuntimeError, match="abort_batch_2"):
            async with policy.source_transaction(database):
                await storage.append_generic_source_batch(database, harness.directory, harness.candidate, _rows(1))
                raise RuntimeError("abort_batch_2")
        harness.header["candidate_storage_json"] = saved_header
        assert seen_caches[1] is seen_caches[0]
        assert seen_caches[0].token_id_by_ref == {"Organization/net-1": 1}

        # Batch 3 reuses warm cache seamlessly and promotes ordinal 3 on commit.
        async with policy.source_transaction(database):
            await storage.append_generic_source_batch(database, harness.directory, harness.candidate, _rows(1))
        assert seen_caches[2] is seen_caches[0]
        assert seen_caches[0].token_id_by_ref == {"Organization/net-1": 1, "Organization/net-3": 3}

# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Focused unit tests for registry-publication-worker Phase 1 performance optimizations."""

import asyncio
import logging
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from process import network_factored_membership as factored
from process import network_fhir_typed_office_lookup as office_lookup
from process import network_membership_validation as validation
from process import registry_fhir_catalog_sync as catalog_sync
from process import registry_imported_source_preparation as source_prep
from process import registry_native_provider_source as native_source
from process import registry_network_import_progress as progress_mod
from process import registry_network_import_runtime as import_runtime


def test_progress_logs_neutral_elapsed_durations(caplog):
    progress = progress_mod.NetworkImportProgress()
    with caplog.at_level(logging.INFO, logger=progress_mod.__name__):
        progress.log_stage_transition("Source inventory")
        progress.log_stage_transition("Membership publication")
        progress.log_step_transition("Mapping sources")
        progress.log_step_transition("Building serving slices")
        progress.log_active_elapsed("succeeded")
    messages = [record.getMessage() for record in caplog.records]
    assert any("kind=stage label='Source inventory' elapsed_s=" in msg for msg in messages)
    assert any("kind=step label='Mapping sources' elapsed_s=" in msg for msg in messages)
    assert any("kind=step label='Building serving slices' outcome=succeeded elapsed_s=" in msg for msg in messages)
    assert any("kind=stage label='Membership publication' outcome=succeeded elapsed_s=" in msg for msg in messages)


@pytest.mark.asyncio
async def test_family_error_preserves_db_cause_without_self_chaining(monkeypatch):
    db_err = RuntimeError("db outage")
    outer = ValueError("wrapped failure")
    outer.__cause__ = db_err

    async def fail_fhir(*_args, **_kwargs):
        raise outer

    async def idle_native(*_args, **_kwargs):
        await asyncio.sleep(0.05)
        return ()

    @asynccontextmanager
    async def tx():
        yield object()

    runtime = SimpleNamespace(
        capture_source_exports=(object(),),
        catalog_bindings=SimpleNamespace(prepared_inventory_token="a" * 64),
    )
    monkeypatch.setattr(source_prep, "_prepare_fhir_recipes", fail_fhir)
    monkeypatch.setattr(source_prep, "_prepare_native_recipes", idle_native)
    with pytest.raises(ValueError) as caught:
        await source_prep._prepare_source_families(tx, runtime, "a" * 64, (), "2026-12-23T00:00:00Z", ())
    assert caught.value is outer
    assert caught.value.__cause__ is db_err


@pytest.mark.asyncio
async def test_needs_low_visibility_hash_scan_thresholds():
    class _Conn:
        def __init__(self, row):
            self.row = row
            self.calls = 0

        async def fetchrow(self, *_args):
            self.calls += 1
            return self.row

    small_keys = _Conn({"rel_pages": 500_000, "all_visible": 0})
    assert not await native_source._needs_low_visibility_hash_scan(small_keys, '"mrf"', 8)
    assert small_keys.calls == 0

    cold_big = _Conn({"rel_pages": 5_000_000, "all_visible": 0})
    assert await native_source._needs_low_visibility_hash_scan(cold_big, '"mrf"', 100)

    warm_big = _Conn({"rel_pages": 5_000_000, "all_visible": 4_500_000})
    assert not await native_source._needs_low_visibility_hash_scan(warm_big, '"mrf"', 100)


@pytest.mark.asyncio
async def test_copy_consumer_buffers_off_loop_and_preserves_order_and_errors():
    received_chunks = []

    class _FakeConn:
        def __init__(self, packets):
            self.packets = packets

        async def copy_from_query(self, _query, *_args, output, **options):
            assert options["format"] == "binary"
            for packet in self.packets:
                await output(packet)

    chunk = b"x" * ((office_lookup._COPY_CONSUMER_BUFFER_BYTES * 3) // 5)
    await office_lookup.copy_from_query_to_consumer(
        _FakeConn([chunk, chunk, b"tail"]), "SELECT 1", consume=received_chunks.append
    )
    assert b"".join(received_chunks) == chunk + chunk + b"tail"
    assert len(received_chunks) == 2

    def boom(_payload):
        raise ValueError("consumer_failed")

    with pytest.raises(ValueError, match="consumer_failed"):
        await office_lookup.copy_from_query_to_consumer(_FakeConn([b"abc", b"def"]), "SELECT 1", consume=boom)


@pytest.mark.asyncio
async def test_factored_native_accounting_uses_verified_membership_rows_without_rescan():
    queries = []
    cid = str(uuid4())

    class _Conn:
        async def fetch(self, query, *_args):
            queries.append(query)
            return []

        async def execute(self, *_args):
            return "SELECT 1"

        async def fetchval(self, query, *_args):
            queries.append(query)
            return 0

        async def fetchrow(self, query, *_args):
            queries.append(query)
            return {"raw_rows": 42, "unknown_network_rows": 0, "batch_rows": 0, "batch_count": 0}

    row = await factored.factored_native_accounting(_Conn(), '"cand"', "registry", cid, verified_membership_rows=42)
    assert row["raw_rows"] == 42
    assert not any("network_office_membership" in sql for sql in queries)


@pytest.mark.asyncio
async def test_vacuum_freeze_skips_analyze_for_clean_already_analyzed_tables():
    executed_cmds = []

    class _Conn:
        def is_in_transaction(self):
            return False

        async def fetch(self, query, *_args):
            if "pg_stat_user_tables" in query:
                return [{"schema_name": "cand", "table_name": "already_clean"}]
            return []

        async def fetchval(self, *_args):
            return "0"

        async def execute(self, query, *_args):
            executed_cmds.append(query)
            return "VACUUM"

    handoff_by_field = {
        "tables": [
            {"schema": "cand", "name": "already_clean"},
            {"schema": "cand", "name": "needs_analyze"},
        ]
    }
    await import_runtime.vacuum_freeze_handoff_tables(_Conn(), handoff_by_field)
    vac_cmds = [cmd for cmd in executed_cmds if cmd.startswith("VACUUM")]
    assert vac_cmds == [
        'VACUUM (FREEZE, INDEX_CLEANUP OFF, TRUNCATE OFF, BUFFER_USAGE_LIMIT \'512MB\') "cand"."already_clean"',
        'VACUUM (FREEZE, ANALYZE, INDEX_CLEANUP OFF, TRUNCATE OFF, BUFFER_USAGE_LIMIT \'512MB\') "cand"."needs_analyze"',
    ]


def test_vacuum_freeze_tuning_budgets():
    """Verify handoff vacuum freeze parallelism and buffer usage limit budgets."""
    assert import_runtime._VACUUM_PARALLEL_WORKERS == 6
    assert import_runtime._VACUUM_BUFFER_USAGE_LIMIT == "512MB"


@pytest.mark.asyncio
async def test_family_error_preserves_db_cause_when_budget_abort_arrives_first(monkeypatch):
    db_err = RuntimeError("db outage")
    chosen = ValueError("wrapped failure")
    chosen.__cause__ = db_err

    async def fail_fhir(*_args, **_kwargs):
        raise source_prep._BudgetAbortedError("aborted")

    async def fail_native(*_args, **_kwargs):
        raise chosen

    @asynccontextmanager
    async def tx():
        yield object()

    runtime = SimpleNamespace(
        capture_source_exports=(object(),),
        catalog_bindings=SimpleNamespace(prepared_inventory_token="a" * 64),
    )
    monkeypatch.setattr(source_prep, "_prepare_fhir_recipes", fail_fhir)
    monkeypatch.setattr(source_prep, "_prepare_native_recipes", fail_native)
    with pytest.raises(ValueError) as caught:
        await source_prep._prepare_source_families(tx, runtime, "a" * 64, (), "2026-12-23T00:00:00Z", ())
    assert caught.value is chosen
    assert caught.value.__cause__ is db_err


@pytest.mark.asyncio
async def test_copy_consumer_drains_in_flight_thread_on_copy_error():
    import threading
    import time

    finished = threading.Event()

    def slow_consume(_payload):
        time.sleep(0.08)
        finished.set()

    class _FailingConn:
        async def copy_from_query(self, _query, *_args, output, **_options):
            await output(b"x" * (office_lookup._COPY_CONSUMER_BUFFER_BYTES + 100 * 1024))
            raise RuntimeError("copy_failed")

    with pytest.raises(RuntimeError, match="copy_failed"):
        await office_lookup.copy_from_query_to_consumer(_FailingConn(), "SELECT 1", consume=slow_consume)
    assert finished.is_set()


@pytest.mark.asyncio
async def test_native_counts_for_candidate_forwards_prepared_factored_rows(monkeypatch):
    queries = []
    cid = str(uuid4())
    candidate_by_field = {"source_generations": {}}
    prepared = (factored.PreparedFactoredSlices('"cand"', object(), {}, membership_rows=42), {})

    class _Conn:
        async def fetch(self, query, *_args):
            queries.append(query)
            return []

        async def execute(self, *_args):
            return "SELECT 1"

        async def fetchval(self, query, *_args):
            queries.append(query)
            return 0

        async def fetchrow(self, query, *_args):
            queries.append(query)
            return {"raw_rows": 42, "unknown_network_rows": 0, "batch_rows": 0, "batch_count": 0}

    monkeypatch.setattr(factored, "is_factored_membership_candidate", lambda _cand: True)
    row = await validation._native_counts_for_candidate(
        _Conn(), candidate_by_field, '"cand".network_membership', '"cand"', "registry", cid, prepared
    )
    assert row["raw_rows"] == 42
    assert not any("network_office_membership" in sql for sql in queries)


@pytest.mark.asyncio
async def test_commit_provider_fact_rejects_oversized_metadata_before_comment(monkeypatch):
    class _Spool:
        def seek(self, _pos):
            return 0

    class _Writer:
        def __init__(self):
            self.commented = False

        async def execute(self, query, *_args):
            if query.startswith("COMMENT ON SCHEMA"):
                self.commented = True
            return "OK"

        async def copy_to_table(self, *_args, **_kwargs):
            return "COPY 1"

    oversized_source_by_field = {"pad": "a" * 270_000}
    spec = native_source._NativeCaptureSpec(
        0,
        {"input": {"source_system": "aca"}},
        oversized_source_by_field,
        "registry_native_provider_" + "0" * 32,
        SimpleNamespace(),
    )
    writer = _Writer()
    monkeypatch.setattr(native_source, "freeze_native_provider_snapshot", AsyncMock())
    with pytest.raises(ValueError, match="registry_native_provider_capture_changed"):
        await native_source._commit_provider_fact_capture(
            writer, spec, _Spool(), (1, "b" * 64), owner_role="owner", runtime_roles=("reader",)
        )
    assert not writer.commented


@pytest.mark.asyncio
async def test_catalog_relationship_projection_coalesces_batches(monkeypatch):
    edge_pages = [
        [SimpleNamespace(id=f"e{i}") for i in range(100)],
        [SimpleNamespace(id=f"e{i}") for i in range(100, 200)],
        [SimpleNamespace(id=f"e{i}") for i in range(200, 250)],
    ]
    batch_writes = []

    async def fake_pages(_conn, _ns, _gen):
        for page in edge_pages:
            yield page

    async def fake_write(_conn, _target, table, projected_rows, **_kwargs):
        assert table == "registry_fhir_catalog_relationship"
        batch_writes.append(list(projected_rows))

    monkeypatch.setattr(catalog_sync, "fhir_catalog_source_generation", lambda _d: "a" * 64)
    monkeypatch.setattr(catalog_sync, "replace_fhir_catalog_relationships", AsyncMock())
    monkeypatch.setattr(catalog_sync, "_approved_maps", AsyncMock(return_value=({}, {})))
    monkeypatch.setattr(
        catalog_sync,
        "_source_projection_context",
        lambda *_a: SimpleNamespace(coordinates=SimpleNamespace(source_id="src")),
    )
    monkeypatch.setattr(catalog_sync, "_relationship_edge_pages", fake_pages)
    monkeypatch.setattr(catalog_sync, "_edge_organizations", AsyncMock(return_value=((), ())))
    monkeypatch.setattr(catalog_sync, "enrich_fhir_catalog_edges", lambda _o, edges, _c: edges)
    monkeypatch.setattr(
        catalog_sync,
        "format_fhir_catalog_projection",
        lambda _o, rels, _i, _c: SimpleNamespace(relationship_rows=[(r.id,) for r in rels]),
    )
    monkeypatch.setattr(catalog_sync, "write_fhir_catalog_rows", fake_write)
    monkeypatch.setattr(catalog_sync, "supports_plan_tiers", lambda _d: False)

    descriptor_by_field = {"endpoint_id": "ep", "source_uri": "https://example.test/fhir"}
    projected_count = await catalog_sync.project_fhir_catalog_relationships(
        object(),
        SimpleNamespace(schema_name="cand"),
        SimpleNamespace(descriptor=descriptor_by_field),
        {"as_of": "2026-12-23", "metadata_approved_revision": 1},
        grant=SimpleNamespace(control_schema="registry", crosswalk_for=lambda _s: {}),
        loader_role="loader",
        status="current",
    )
    assert projected_count == 250
    assert len(batch_writes) == 1
    assert [entry[0] for entry in batch_writes[0]] == [f"e{i}" for i in range(250)]

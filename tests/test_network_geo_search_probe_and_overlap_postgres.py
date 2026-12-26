# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PostgreSQL integration tests for geo staged probe fusion, overlapped NPI enrichment, and index worker clamping."""

from __future__ import annotations

import asyncio
import os
from contextlib import asynccontextmanager
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import asyncpg
import pytest

from process import network_compact_preparation as compact_prep
from process import network_geo_search as geo_search
from process import network_geo_search_loo as geo_loo
from process import network_geo_search_office as geo_office
from process import network_geo_search_office_parallel as office_parallel
from process import network_geo_search_parallel as geo_parallel
from process import network_geo_search_staged_parallel as staged_parallel
from process import network_phase_transactions as phases
from process import network_stats, network_stats_native
from process.network_compact_layout import CompactAddressRelation, CompactNetworkLayout

pytestmark = pytest.mark.asyncio


def _test_dsn() -> str:
    dsn = os.environ.get("NETWORK_REGISTRY_TEST_DSN")
    if not dsn:
        pytest.skip("NETWORK_REGISTRY_TEST_DSN is not configured")
    return dsn


def _pool_factory(
    dsn: str,
    *,
    fixed_max_size: int | None = None,
    metrics_by_name: dict[str, int] | None = None,
    events: list[str] | None = None,
):
    @asynccontextmanager
    async def _factory(*, max_workers: int = 2):
        size = fixed_max_size if fixed_max_size is not None else max(1, max_workers)
        if metrics_by_name is not None:
            metrics_by_name["active"] = metrics_by_name.get("active", 0) + 1
            metrics_by_name["peak"] = max(metrics_by_name.get("peak", 0), metrics_by_name["active"])
            metrics_by_name["created"] = metrics_by_name.get("created", 0) + 1
        if events is not None:
            events.append(f"pool_open:{max_workers}")
        pool = await asyncpg.create_pool(dsn, min_size=1, max_size=size)
        try:
            yield pool
        finally:
            await pool.close()
            if events is not None:
                events.append(f"pool_close:{max_workers}")
            if metrics_by_name is not None:
                metrics_by_name["active"] -= 1

    return _factory


async def _seed_staged_probe_table(conn: asyncpg.Connection, schema_name: str, staged_entries: list[tuple]) -> str:
    staged = f'"{schema_name}"."network_geo_search_staged"'
    await conn.execute(
        f"CREATE UNLOGGED TABLE {staged} ("
        "location_key text NOT NULL, confidence_score integer, "
        "_loo_npi bigint, _loo_inferred_npi bigint, _loo_type text, "
        "_loo_address_source_mask bigint, _loo_global_logit real, "
        "_loo_building_key varchar(128), _loo_distinct_payer_count integer, "
        "_loo_payer_positive_logits jsonb)"
    )
    if staged_entries:
        await conn.executemany(f"INSERT INTO {staged} VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)", staged_entries)
    return staged


async def _assert_probe_case_parity(
    conn: asyncpg.Connection,
    schema: str,
    staged: str,
    spec: staged_parallel._StagedProjectionSpec,
    pool_factory,
    staged_entries: list[tuple],
    monkeypatch,
) -> staged_parallel.StagedGeoSearchCount:
    await conn.execute(f"TRUNCATE {staged}")
    if staged_entries:
        await conn.executemany(f"INSERT INTO {staged} VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)", staged_entries)
    fake_outcome = SimpleNamespace(
        used_parallel=True,
        total_rows=len(staged_entries),
        final_base=CompactAddressRelation(schema, "base"),
        waves=1,
        shards=1,
    )
    monkeypatch.setattr(staged_parallel, "run_address_ctid_waves", AsyncMock(return_value=fake_outcome))
    monkeypatch.setattr(staged_parallel, "wave_timing_metrics", lambda _o: {"waves": 1})
    async with conn.transaction():
        count = await staged_parallel._execute_staged_waves_and_custom(
            conn, CompactAddressRelation(schema, "base"), spec, pool_factory
        )
    assert isinstance(count, staged_parallel.StagedGeoSearchCount)
    assert int(count) == len(staged_entries)
    expected_scores = await geo_search._has_staged_populated_scores(conn, staged, len(staged_entries))
    expected_legacy = await geo_parallel._has_legacy_null_logit_rows(conn, staged)
    assert count.has_populated_scores is expected_scores
    assert count.has_legacy_null_logits is expected_legacy
    return count


async def test_staged_parallel_probe_fusion_matches_legacy_helpers(monkeypatch):
    """Fused geo_staged_count matches legacy helpers across single-row, empty, and mixed multi-row tables."""
    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    schema = f"geo_probe_{uuid4().hex[:10]}"
    try:
        await conn.execute(f'CREATE SCHEMA "{schema}"')
        staged = await _seed_staged_probe_table(conn, schema, [])
        spec = staged_parallel._StagedProjectionSpec(
            staged_table=staged,
            net_source="",
            networks_col="network_ids",
            custom_rel=None,
            required_cols_sql="",
            display_cols=("location_key", "confidence_score"),
            staged_columns=("location_key", "confidence_score", *geo_parallel.LOO_CARRY_COLUMNS),
            geo_expr="",
        )
        pool_factory = _pool_factory(dsn)
        inline_row = ("lk-inline", 80, 1000000001, None, "practice", 1, 1.5, "bk-1", 1, '{"p": 1.0}')
        null_conf_row = ("lk-null-conf", None, 1000000003, None, "practice", 1, 1.2, "bk-3", 1, '{"p": 1.0}')
        legacy_row = ("lk-legacy", 70, 1000000004, None, "practice", 1, 1.2, "bk-4", 1, None)
        cases = (
            ([], True, False),
            ([inline_row], True, False),
            ([("lk-null-bk", 70, 1000000002, None, "practice", 1, 1.2, None, 1, None)], True, False),
            ([null_conf_row], False, False),
            ([legacy_row], True, True),
            ([inline_row, null_conf_row], True, False),
            ([inline_row, legacy_row], True, True),
        )
        for entries, want_scores, want_legacy in cases:
            probe_count = await _assert_probe_case_parity(
                conn, schema, staged, spec, pool_factory, entries, monkeypatch
            )
            assert (probe_count.has_populated_scores, probe_count.has_legacy_null_logits) == (want_scores, want_legacy)
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_staged_parallel_probe_fusion_includes_custom_pass_rows(monkeypatch):
    """Fused probes run after the custom pass so custom-only legacy rows are reflected."""
    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    schema = f"geo_custom_{uuid4().hex[:10]}"
    try:
        await conn.execute(f'CREATE SCHEMA "{schema}"')
        staged = await _seed_staged_probe_table(conn, schema, [])
        spec = staged_parallel._StagedProjectionSpec(
            staged_table=staged,
            net_source="",
            networks_col="network_ids",
            custom_rel=f'"{schema}".custom_addr',
            required_cols_sql="",
            display_cols=("location_key", "confidence_score"),
            staged_columns=("location_key", "confidence_score", *geo_parallel.LOO_CARRY_COLUMNS),
            geo_expr="",
        )
        fake_outcome = SimpleNamespace(
            used_parallel=True, total_rows=0, final_base=CompactAddressRelation(schema, "base"), waves=1, shards=1
        )
        monkeypatch.setattr(staged_parallel, "run_address_ctid_waves", AsyncMock(return_value=fake_outcome))
        monkeypatch.setattr(staged_parallel, "wave_timing_metrics", lambda _o: {"waves": 1})
        monkeypatch.setattr(
            staged_parallel,
            "_custom_pass_insert_sql",
            lambda *_args: (
                f"INSERT INTO {staged} VALUES ('lk-custom', 75, 1000000005, NULL, 'practice', 1, 1.1, 'bk-c', 1, NULL)"
            ),
        )
        async with phases.phased_transaction(conn, isolation="repeatable_read"):
            count = await staged_parallel._execute_staged_waves_and_custom(
                conn, CompactAddressRelation(schema, "base"), spec, _pool_factory(dsn)
            )
        assert isinstance(count, staged_parallel.StagedGeoSearchCount)
        assert (int(count), count.has_populated_scores, count.has_legacy_null_logits) == (1, True, True)
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def _seed_real_loo_plan_tables(conn: asyncpg.Connection, schema: str) -> str:
    await conn.execute(
        f'CREATE TABLE "{schema}".retired_base('
        "location_key text PRIMARY KEY, global_logit real, building_key text, payer_positive_logits jsonb)"
    )
    await conn.execute(
        f'CREATE TABLE "{schema}".npi_building_payer_credit('
        "npi bigint, building_key text, parent_key text, pos_logit real)"
    )
    await conn.execute(
        f'CREATE TABLE "{schema}".provider_directory_source(source_id text PRIMARY KEY, org_name text, api_base text)'
    )
    await conn.execute(
        f"INSERT INTO \"{schema}\".provider_directory_source VALUES ('s1', 'Acme Health', 'https://acme.example')"
    )
    await conn.execute(
        f'CREATE TABLE "{schema}".registry_network_binding('
        "network_id integer, source_id text, archived boolean, created_at timestamptz)"
    )
    await conn.execute(
        f"INSERT INTO \"{schema}\".registry_network_binding VALUES (10, 's1', false, '2026-01-01T00:00:00Z')"
    )
    return await _seed_staged_probe_table(
        conn, schema, [("lk-1", 80, 1000000001, None, "practice", 1, 1.5, "bk-1", 1, None)]
    )


def _install_real_loo_lock_spies(monkeypatch, schema: str, observed_by_stage: dict[str, object]) -> None:
    rotated_base = CompactAddressRelation(schema, "retired_base")
    real_load = geo_loo._load_network_parent_candidates
    real_export = geo_parallel._export_repeatable_snapshot_id

    async def _repin_and_lock(connection, _current):
        await connection.execute(f'LOCK TABLE ONLY "{schema}".retired_base IN ACCESS SHARE MODE')
        return rotated_base

    async def _is_base_locked(connection) -> bool:
        return bool(
            await connection.fetchval(
                "SELECT EXISTS (SELECT 1 FROM pg_locks "
                "WHERE pid = pg_backend_pid() AND relation = to_regclass($1::text))",
                f'"{schema}".retired_base',
            )
        )

    async def _spied_load(connection, binding_table, source_table, **kw):
        observed_by_stage["plan_vxid"] = await connection.fetchval(
            "SELECT virtualtransaction FROM pg_locks WHERE pid = pg_backend_pid() AND locktype = 'virtualxid'"
        )
        observed_by_stage["plan_base_locked"] = await _is_base_locked(connection)
        return await real_load(connection, binding_table, source_table, **kw)

    async def _spied_export(connection, credit_table=None):
        observed_by_stage["export_vxid"] = await connection.fetchval(
            "SELECT virtualtransaction FROM pg_locks WHERE pid = pg_backend_pid() AND locktype = 'virtualxid'"
        )
        observed_by_stage["export_base_locked"] = await _is_base_locked(connection)
        return await real_export(connection, credit_table)

    monkeypatch.setattr(geo_parallel, "phase_address_heap", _repin_and_lock)
    monkeypatch.setattr(geo_loo, "_load_network_parent_candidates", _spied_load)
    monkeypatch.setattr(geo_parallel, "_export_repeatable_snapshot_id", _spied_export)
    monkeypatch.setattr(
        geo_parallel, "_has_legacy_null_logit_rows", AsyncMock(side_effect=AssertionError("unexpected scan"))
    )


async def test_parallel_loo_releases_base_lock_and_keeps_legacy_snapshot_atomic(monkeypatch):
    """_prepare_parallel_loo_run releases base lock after shape probe, then resolves plan and legacy snapshot in one tx."""
    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    schema = f"loo_repin_{uuid4().hex[:10]}"
    observed_by_stage: dict[str, object] = {}
    try:
        await conn.execute(f'CREATE SCHEMA "{schema}"')
        staged = await _seed_real_loo_plan_tables(conn, schema)
        _install_real_loo_lock_spies(monkeypatch, schema, observed_by_stage)
        layout = CompactNetworkLayout(
            CompactAddressRelation(schema, "network_slice_ref"), CompactAddressRelation(schema, "live_base"), ()
        )
        options = geo_parallel._ParallelLooPrepareOptions(
            schema_name=schema,
            control_schema=schema,
            total_pages=64,
            expected_staged_rows=1,
            has_legacy_null_logits=True,
        )
        async with phases.phased_transaction(conn, isolation="repeatable_read"):
            prepared = await geo_parallel._prepare_parallel_loo_run(
                conn, staged, layout, f'"{schema}"."{geo_parallel.LOO_SCORES_TABLE}"', options
            )
        assert prepared is not None and prepared[0].has_legacy_rows is True
        assert observed_by_stage["plan_base_locked"] is False
        assert observed_by_stage["export_base_locked"] is False
        assert observed_by_stage["plan_vxid"] is not None
        assert observed_by_stage["plan_vxid"] == observed_by_stage["export_vxid"]
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_serial_loo_fallback_repins_base_heap(monkeypatch):
    """_resolve_staged_loo_context repins layout.base before serial _resolve_loo_score_plan fallback."""
    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    schema = f"loo_fb_{uuid4().hex[:10]}"
    rotated_base = CompactAddressRelation(schema, "retired_base")
    seen_tables: list[str] = []
    try:
        await conn.execute(f'CREATE SCHEMA "{schema}"')
        staged = await _seed_staged_probe_table(conn, schema, [])

        async def _fake_repin(_connection, _current):
            return rotated_base

        async def _fake_resolve(_connection, base_rel, **_kwargs):
            seen_tables.append(base_rel.table_name)
            return None

        monkeypatch.setattr(phases, "phase_address_heap", _fake_repin)
        monkeypatch.setattr(geo_loo, "_resolve_loo_score_plan", _fake_resolve)
        layout = CompactNetworkLayout(
            CompactAddressRelation(schema, "network_slice_ref"), CompactAddressRelation(schema, "live_base"), ()
        )
        await geo_loo._resolve_staged_loo_context(conn, staged, layout, control_schema=None)
        assert seen_tables == ["retired_base"]
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def _seed_npi_enrichment_schema(conn: asyncpg.Connection, schema: str) -> geo_loo._GeoSearchEnrichmentInputs:
    await conn.execute(f'CREATE TABLE "{schema}".npi(npi bigint PRIMARY KEY, entity_type_code integer)')
    await conn.execute(f'INSERT INTO "{schema}".npi VALUES (1000000001, 1), (1000000002, 2)')
    await conn.execute(
        f'CREATE TABLE "{schema}".npi_taxonomy('
        "npi bigint, healthcare_provider_taxonomy_code text, healthcare_provider_primary_taxonomy_switch text)"
    )
    await conn.execute(
        f'INSERT INTO "{schema}".npi_taxonomy VALUES '
        "(1000000001, '207Q00000X', 'Y'), (1000000001, '207Q00000X', 'y'), (1000000002, '208D00000X', 'N')"
    )
    await conn.execute(f'CREATE TABLE "{schema}".nucc_taxonomy(code text PRIMARY KEY, int_code integer)')
    await conn.execute(f"INSERT INTO \"{schema}\".nucc_taxonomy VALUES ('207Q00000X', 11), ('208D00000X', 22)")
    await conn.execute(
        f'CREATE TABLE "{schema}".npi_result_generation('
        "origin_lineage_id text, origin_generation integer, published_at timestamptz)"
    )
    await conn.execute(
        f"INSERT INTO \"{schema}\".npi_result_generation VALUES ('lineage-1', 7, '2026-01-01T00:00:00Z')"
    )
    return geo_loo._GeoSearchEnrichmentInputs(
        npi_table=f'"{schema}".npi',
        npi_taxonomy_table=f'"{schema}".npi_taxonomy',
        nucc_table=f'"{schema}".nucc_taxonomy',
        npi_generation_table=f'"{schema}".npi_result_generation',
        zcta_table=None,
    )


async def _seed_real_office_overlap_tables(conn: asyncpg.Connection, schema: str) -> tuple[str, CompactNetworkLayout]:
    premise_id = str(uuid4())
    ak_one = str(uuid4())
    ak_two = str(uuid4())
    await conn.execute(
        f'CREATE TABLE "{schema}".base('
        "location_key text PRIMARY KEY, npi bigint, inferred_npi bigint, premise_key uuid, address_key uuid, "
        "type text, address_precision text, confidence_score smallint, first_line text, second_line text)"
    )
    await conn.execute(
        f'INSERT INTO "{schema}".base VALUES '
        f"('lk1', 1000000001, NULL, '{premise_id}'::uuid, '{ak_one}'::uuid, 'practice', 'street', 90, '100 Main St', 'Ste 1'),"
        f"('lk2', 1000000001, NULL, '{premise_id}'::uuid, '{ak_two}'::uuid, 'practice', 'street', 90, '100 Main St', 'Ste 2')"
    )
    staged = f'"{schema}".network_geo_search_staged'
    await conn.execute(
        f"CREATE UNLOGGED TABLE {staged} ("
        "location_key text NOT NULL, npi bigint, address_key uuid, _office_premise_key uuid, "
        "lat double precision, long double precision, type text, address_precision text, "
        "max_network_score smallint, confidence_score smallint, source_count integer)"
    )
    await conn.execute(
        f"INSERT INTO {staged} VALUES "
        f"('lk1', 1000000001, '{ak_one}'::uuid, '{premise_id}'::uuid, 40.7, -74.0, 'practice', 'street', 90, 90, 2),"
        f"('lk2', 1000000001, '{ak_two}'::uuid, '{premise_id}'::uuid, 40.7, -74.0, 'practice', 'street', 90, 90, 2)"
    )
    layout = CompactNetworkLayout(
        CompactAddressRelation(schema, "network_slice_ref"), CompactAddressRelation(schema, "base"), ()
    )
    return staged, layout


def _install_real_parallel_overlap_sync(monkeypatch, pool_events: list[str]):
    worker_started = asyncio.Event()
    coordinator_snapshotted = asyncio.Event()
    orig_post = geo_office._run_postcommit_office_planning
    orig_worker = geo_parallel.materialize_npi_enrichment_on_worker

    async def _post_with_older_rr_snapshot(connection, ctx, rel_by_stage):
        pool_events.append("post_extract_start")
        await asyncio.wait_for(worker_started.wait(), timeout=5.0)
        await connection.fetchval("SELECT 1")
        coordinator_snapshotted.set()
        await orig_post(connection, ctx, rel_by_stage)

    async def _synced_worker(pool_factory, target_schema, target_enrichment, **kwargs):
        assert pool_events[:2] == ["pool_open:1", "pool_close:1"]
        pool_events.append("worker_entered")
        worker_started.set()
        await asyncio.wait_for(coordinator_snapshotted.wait(), timeout=5.0)
        return await orig_worker(pool_factory, target_schema, target_enrichment, **kwargs)

    monkeypatch.setattr(
        office_parallel,
        "OFFICE_EXTRACT_WAVE_CONFIG",
        replace(office_parallel.OFFICE_EXTRACT_WAVE_CONFIG, min_pages=0),
    )
    monkeypatch.setattr(geo_office, "_run_postcommit_office_planning", _post_with_older_rr_snapshot)
    monkeypatch.setattr(geo_parallel, "materialize_npi_enrichment_on_worker", _synced_worker)


async def test_overlapped_npi_enrichment_real_parallel_extract_boundary_and_snapshot_refresh(monkeypatch):
    """Real parallel office extractor closes its pool before enrichment opens, and refresh reveals worker rows."""
    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    schema = f"npi_real_{uuid4().hex[:10]}"
    pool_metrics_by_name: dict[str, int] = {}
    pool_events: list[str] = []
    try:
        await conn.execute(f'CREATE SCHEMA "{schema}"')
        enrichment = await _seed_npi_enrichment_schema(conn, schema)
        staged, layout = await _seed_real_office_overlap_tables(conn, schema)
        _install_real_parallel_overlap_sync(monkeypatch, pool_events)
        pool_factory = _pool_factory(dsn, metrics_by_name=pool_metrics_by_name, events=pool_events)
        with phases.network_worker_pool_factory(pool_factory):
            async with phases.phased_transaction(conn, isolation="repeatable_read"):
                _, office_map_rel, _, prebuilt = await geo_loo._prepare_optional_office_map(
                    conn,
                    layout,
                    staged,
                    has_office_target=True,
                    loo_context=(("location_key",), False, True, None, None),
                    enrichment=enrichment,
                )
                assert office_map_rel == f'"{schema}"."{geo_office.OFFICE_MAP_TABLE}"'
                assert prebuilt is not None and prebuilt[1] is not None and prebuilt[1]["origin_generation"] == 7
                enrichment_rows = await conn.fetch(
                    f"SELECT npi, entity_type_code, primary_taxonomy_array, npi_exists FROM {prebuilt[0]} ORDER BY npi"
                )
        assert pool_metrics_by_name["peak"] == 1
        assert pool_events == [
            "pool_open:1",
            "pool_close:1",
            "post_extract_start",
            "worker_entered",
            "pool_open:1",
            "pool_close:1",
        ]
        assert [tuple(entry) for entry in enrichment_rows] == [(1000000001, 1, [11], True)]
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_overlapped_npi_enrichment_fails_closed_when_snapshot_refresh_declined(monkeypatch):
    """Snapshot refresh after overlapped enrichment raises rather than continuing with an invisible table."""
    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    schema = f"npi_fc_{uuid4().hex[:10]}"
    try:
        await conn.execute(f'CREATE SCHEMA "{schema}"')
        enrichment = await _seed_npi_enrichment_schema(conn, schema)
        staged, layout = await _seed_real_office_overlap_tables(conn, schema)

        async def _fake_office_trigger(_conn, _schema, _staged, _layout, **_kw):
            hooks = geo_office._OFFICE_OVERLAP_HOOKS.get()
            assert hooks is not None and hooks.on_post_extract is not None
            hooks.on_post_extract()
            return f'"{schema}"."{geo_office.OFFICE_MAP_TABLE}"'

        monkeypatch.setattr(geo_office, "build_network_geo_office_map", _fake_office_trigger)
        monkeypatch.setattr(phases, "commit_phase_delta", AsyncMock(return_value=0))
        with phases.network_worker_pool_factory(_pool_factory(dsn)):
            with pytest.raises(RuntimeError, match="refreshed coordinator snapshot"):
                async with phases.phased_transaction(conn, isolation="repeatable_read"):
                    await geo_loo._prepare_optional_office_map(
                        conn,
                        layout,
                        staged,
                        has_office_target=True,
                        loo_context=(("location_key",), False, True, None, None),
                        enrichment=enrichment,
                    )
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_overlapped_npi_enrichment_rollback_drops_worker_committed_table(monkeypatch):
    """Coordinator rollback cleanup removes a real worker-committed enrichment table on office failure."""
    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    observer = await asyncpg.connect(dsn)
    schema = f"npi_rb_{uuid4().hex[:10]}"
    worker_committed = asyncio.Event()
    orig_worker = geo_parallel.materialize_npi_enrichment_on_worker
    try:
        await conn.execute(f'CREATE SCHEMA "{schema}"')
        enrichment = await _seed_npi_enrichment_schema(conn, schema)
        staged, layout = await _seed_real_office_overlap_tables(conn, schema)
        enr_rel = f'"{schema}"."{geo_parallel.NPI_ENRICHMENT_TABLE}"'

        async def _signaling_worker(pool_factory, target_schema, target_enrichment, **kwargs):
            built = await orig_worker(pool_factory, target_schema, target_enrichment, **kwargs)
            worker_committed.set()
            return built

        async def _fail_after_commit(_conn, _schema, _staged, _layout, **_kw):
            hooks = geo_office._OFFICE_OVERLAP_HOOKS.get()
            assert hooks is not None and hooks.on_post_extract is not None
            hooks.on_post_extract()
            await asyncio.wait_for(worker_committed.wait(), timeout=5.0)
            assert await observer.fetchval("SELECT to_regclass($1::text)", enr_rel) is not None
            raise ValueError("office planning boom")

        monkeypatch.setattr(geo_parallel, "materialize_npi_enrichment_on_worker", _signaling_worker)
        monkeypatch.setattr(geo_office, "build_network_geo_office_map", _fail_after_commit)
        with phases.network_worker_pool_factory(_pool_factory(dsn)):
            with pytest.raises(ValueError, match="office planning boom"):
                async with phases.phased_transaction(conn, isolation="repeatable_read"):
                    phases.register_phase_rollback_cleanup(
                        conn, lambda: geo_loo._cleanup_geo_search_scratch_tables(conn, schema, has_office_target=True)
                    )
                    await geo_loo._prepare_optional_office_map(
                        conn,
                        layout,
                        staged,
                        has_office_target=True,
                        loo_context=(("location_key",), False, True, None, None),
                        enrichment=enrichment,
                    )
        assert await observer.fetchval("SELECT to_regclass($1::text)", enr_rel) is None
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await observer.close()
        await conn.close()


async def test_overlapped_npi_enrichment_cancels_inflight_worker_and_drains_pool(monkeypatch):
    """Office error cancels an active pooled enrichment query and drains the worker pool before raising."""
    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    schema = f"npi_cn_{uuid4().hex[:10]}"
    pool_metrics_by_name: dict[str, int] = {}
    worker_in_query = asyncio.Event()
    worker_cancel_events: list[str] = []
    try:
        await conn.execute(f'CREATE SCHEMA "{schema}"')
        enrichment = await _seed_npi_enrichment_schema(conn, schema)
        staged, layout = await _seed_real_office_overlap_tables(conn, schema)

        async def _blocking_worker(pool_factory, _target_schema, _target_enrichment, **_kwargs):
            try:
                async with pool_factory(max_workers=1) as pool:
                    async with pool.acquire() as worker_conn:
                        worker_in_query.set()
                        await worker_conn.execute("SELECT pg_sleep(5)")
            except asyncio.CancelledError:
                worker_cancel_events.append("cancelled")
                raise
            return f'"{schema}"."{geo_parallel.NPI_ENRICHMENT_TABLE}"', None

        async def _fail_mid_worker(_conn, _schema, _staged, _layout, **_kw):
            hooks = geo_office._OFFICE_OVERLAP_HOOKS.get()
            assert hooks is not None and hooks.on_post_extract is not None
            hooks.on_post_extract()
            await asyncio.wait_for(worker_in_query.wait(), timeout=5.0)
            raise ValueError("coordinator boom")

        monkeypatch.setattr(geo_parallel, "materialize_npi_enrichment_on_worker", _blocking_worker)
        monkeypatch.setattr(geo_office, "build_network_geo_office_map", _fail_mid_worker)
        with phases.network_worker_pool_factory(_pool_factory(dsn, metrics_by_name=pool_metrics_by_name)):
            with pytest.raises(ValueError, match="coordinator boom"):
                async with phases.phased_transaction(conn, isolation="repeatable_read"):
                    await geo_loo._prepare_optional_office_map(
                        conn,
                        layout,
                        staged,
                        has_office_target=True,
                        loo_context=(("location_key",), False, True, None, None),
                        enrichment=enrichment,
                    )
        assert worker_cancel_events == ["cancelled"]
        assert pool_metrics_by_name.get("created", 0) == 1
        assert pool_metrics_by_name.get("active", 0) == 0
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_overlapped_npi_enrichment_skips_when_extract_empty():
    """Empty candidate extract never launches an overlapped enrichment worker pool."""
    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    schema = f"npi_emp_{uuid4().hex[:10]}"
    pool_metrics_by_name: dict[str, int] = {}
    try:
        await conn.execute(f'CREATE SCHEMA "{schema}"')
        enrichment = await _seed_npi_enrichment_schema(conn, schema)
        staged, layout = await _seed_real_office_overlap_tables(conn, schema)
        await conn.execute(f"TRUNCATE {staged}")
        with phases.network_worker_pool_factory(_pool_factory(dsn, metrics_by_name=pool_metrics_by_name)):
            async with phases.phased_transaction(conn, isolation="repeatable_read"):
                _, _office_map, _, prebuilt = await geo_loo._prepare_optional_office_map(
                    conn,
                    layout,
                    staged,
                    has_office_target=True,
                    loo_context=(("location_key",), False, True, None, None),
                    enrichment=enrichment,
                )
        assert prebuilt is None and pool_metrics_by_name.get("created", 0) == 0
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


def _minimal_aba_select_sql(staged_table, _loo, _cols, _enr, **kw) -> str:
    enr_tbl = kw["npi_enrichment_table"]
    om_tbl = kw["office_map_table"]
    return (
        "SELECT g.location_key, g.address_key, "
        "ARRAY[1]::integer[] AS canonical_network_ids, _enr.entity_type_code, _enr.primary_taxonomy_array, "
        "COALESCE(_enr.npi_exists, false) AS npi_exists, "
        "true AS zip5_valid, COALESCE(om.office_key, g.address_key) AS office_key, "
        "(om.npi IS NOT NULL) AS shares_office, om.office_location_keys::text[] AS office_location_keys "
        f"FROM {staged_table} g "
        f"LEFT JOIN {om_tbl} om ON om.npi = g.npi AND om.address_key = g.address_key "
        f"LEFT JOIN {enr_tbl} _enr ON _enr.npi = g.npi"
    )


async def test_overlapped_npi_enrichment_catches_aba_generation_drift(monkeypatch):
    """A real 7->8->7 generation transition through _execute_parallel_geo_ctas suppresses provider_facts_populated."""
    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    side_conn = await asyncpg.connect(dsn)
    schema = f"npi_aba_{uuid4().hex[:10]}"
    orig_worker = geo_parallel.materialize_npi_enrichment_on_worker
    try:
        await conn.execute(f'CREATE SCHEMA "{schema}"')
        await _seed_npi_enrichment_schema(conn, schema)
        staged, layout = await _seed_real_office_overlap_tables(conn, schema)
        target_table = f'"{schema}".network_geo_search'
        await conn.execute(
            f"CREATE TABLE {target_table} ("
            "location_key text NOT NULL, address_key uuid, canonical_network_ids integer[] NOT NULL, "
            "entity_type_code integer, primary_taxonomy_array integer[], "
            "npi_exists boolean NOT NULL, zip5_valid boolean NOT NULL, "
            "office_key uuid, shares_office boolean NOT NULL, office_location_keys text[])"
        )

        async def _aba_worker(pool_factory, target_schema, target_enrichment, **kwargs):
            await side_conn.execute(f'UPDATE "{schema}".npi_result_generation SET origin_generation = 8')
            built_enrichment = await orig_worker(pool_factory, target_schema, target_enrichment, **kwargs)
            await side_conn.execute(f'UPDATE "{schema}".npi_result_generation SET origin_generation = 7')
            return built_enrichment

        monkeypatch.setattr(geo_parallel, "materialize_npi_enrichment_on_worker", _aba_worker)
        monkeypatch.setattr(geo_parallel, "render_parallel_geo_select_sql", _minimal_aba_select_sql)
        monkeypatch.setattr(
            geo_loo,
            "_resolve_staged_loo_context",
            AsyncMock(return_value=(("location_key", "address_key", "canonical_network_ids"), False, True, None, None)),
        )
        with phases.network_worker_pool_factory(_pool_factory(dsn)):
            async with phases.phased_transaction(conn, isolation="repeatable_read"):
                copy_status, enrichment_receipt = await geo_loo.copy_geo_search_with_loo_scores(
                    conn, target_table, staged, layout
                )
        assert copy_status == "INSERT 0 2"
        assert enrichment_receipt["provider_facts_populated"] is False and enrichment_receipt["npi_input"] is None
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await side_conn.close()
        await conn.close()


async def test_geo_index_queue_clamps_small_pool_checkouts_and_unwraps_failure():
    """Index queue spawns only 1 worker checkout on a 1-slot pool and raises bare worker exceptions."""
    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    schema = f"geo_idx_q_{uuid4().hex[:10]}"
    try:
        await conn.execute(f'CREATE SCHEMA "{schema}"')
        await conn.execute(f'CREATE TABLE "{schema}".sample(id integer NOT NULL, label text NOT NULL)')
        await conn.execute(f"INSERT INTO \"{schema}\".sample VALUES (1, 'a'), (2, 'b')")
        jobs = (
            geo_parallel.GeoIndexJob("idx_id", f'CREATE UNIQUE INDEX idx_id ON "{schema}".sample (id)', ()),
            geo_parallel.GeoIndexJob("idx_label", f'CREATE INDEX idx_label ON "{schema}".sample (label)', ()),
        )
        checkout_counts_by_name = {"calls": 0, "active": 0, "peak": 0}
        async with _pool_factory(dsn, fixed_max_size=1)(max_workers=4) as real_pool:

            class _InstrumentedPool:
                def get_max_size(self) -> int:
                    return real_pool.get_max_size()

                @asynccontextmanager
                async def acquire(self):
                    checkout_counts_by_name["calls"] += 1
                    checkout_counts_by_name["active"] += 1
                    checkout_counts_by_name["peak"] = max(
                        checkout_counts_by_name["peak"], checkout_counts_by_name["active"]
                    )
                    try:
                        async with real_pool.acquire() as acquired:
                            yield acquired
                    finally:
                        checkout_counts_by_name["active"] -= 1

            await geo_parallel._run_index_queue(_InstrumentedPool(), jobs, worker_count=4)
        assert checkout_counts_by_name["calls"] == 1 and checkout_counts_by_name["peak"] == 1

        bad_jobs = (geo_parallel.GeoIndexJob("bad_idx", f'CREATE INDEX bad_idx ON "{schema}".missing_table (id)', ()),)
        with pytest.raises(asyncpg.UndefinedTableError):
            async with _pool_factory(dsn, fixed_max_size=1)(max_workers=4) as small_pool:
                await geo_parallel._run_index_queue(small_pool, bad_jobs, worker_count=4)
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def test_prepare_geo_search_and_stats_defers_redundant_address_repin(monkeypatch):
    """_prepare_geo_search_and_stats skips eager base repin on both overlapped and sequential stats paths."""
    repin_calls: list[str] = []

    async def _fail_repin(_connection, _current):
        repin_calls.append("called")
        raise AssertionError("Should not eagerly repin layout.base before stats")

    monkeypatch.setattr(compact_prep, "phase_address_heap", _fail_repin)
    monkeypatch.setattr(network_stats, "populate_network_stats_tables", AsyncMock(return_value=None))
    monkeypatch.setattr(network_stats, "finalize_network_stats", AsyncMock(return_value={"contract": "stats"}))
    monkeypatch.setattr(network_stats, "prepare_network_stats", AsyncMock(return_value={"contract": "stats_seq"}))

    async def _overlapped_geo(_c, _ct, _l, **kw):
        if "concurrent_index_work" in kw:
            await kw["concurrent_index_work"](lambda: None)
        return {"contract": "geo"}

    monkeypatch.setattr(geo_search, "prepare_network_geo_search", _overlapped_geo)
    fake_conn = SimpleNamespace(is_in_transaction=lambda: True)
    layout = CompactNetworkLayout(
        CompactAddressRelation("cand", "network_slice_ref"), CompactAddressRelation("mrf", "entity_address_unified"), ()
    )
    with phases.network_worker_pool_factory(lambda *, max_workers=1: None):
        with phases.restartable_phase(fake_conn, AsyncMock()):
            geo_desc, stats_desc = await compact_prep._prepare_geo_search_and_stats(
                fake_conn, SimpleNamespace(schema_name="cand"), layout, control_schema="mrf", has_independent_stats=True
            )
    seq_geo, seq_stats = await compact_prep._prepare_geo_search_and_stats(
        fake_conn, SimpleNamespace(schema_name="cand"), layout, control_schema="mrf", has_independent_stats=True
    )
    assert (geo_desc, stats_desc, seq_geo, seq_stats, repin_calls) == (
        {"contract": "geo"},
        {"contract": "stats"},
        {"contract": "geo"},
        {"contract": "stats_seq"},
        [],
    )


async def test_deferred_stats_repin_handles_rotated_base_with_and_without_county_fips(monkeypatch):
    """Stats skips base repin when geo_search has county_fips, and lazily repins legacy geo tables."""
    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    schema = f"stats_repin_{uuid4().hex[:10]}"
    repin_calls: list[str] = []
    try:
        await conn.execute(f'CREATE SCHEMA "{schema}"')
        await conn.execute(f'CREATE TABLE "{schema}".retired_base(location_key text PRIMARY KEY, county_fips text)')
        await conn.execute(f"INSERT INTO \"{schema}\".retired_base VALUES ('lk1', '36061')")
        await conn.execute(
            f'CREATE TABLE "{schema}".network_geo_search(location_key text PRIMARY KEY, county_fips text)'
        )
        await conn.execute(f"INSERT INTO \"{schema}\".network_geo_search VALUES ('lk1', '36061')")
        layout = CompactNetworkLayout(
            CompactAddressRelation(schema, "network_slice_ref"), CompactAddressRelation(schema, "live_base"), ()
        )

        async def _fake_repin(_connection, current):
            repin_calls.append(current.table_name)
            return CompactAddressRelation(schema, "retired_base")

        monkeypatch.setattr(network_stats, "phase_address_heap", _fake_repin)
        monkeypatch.setattr(network_stats_native, "phase_address_heap", _fake_repin)
        expr_sql, join_sql = await network_stats._office_county_projection(conn, schema, layout)
        raw_expr, raw_join, did_pin = await network_stats_native._raw_county_projection(
            conn, schema, layout, network_stats._has_column
        )
        assert (join_sql, raw_join, did_pin, repin_calls) == ("", "", False, [])
        assert "g.county_fips" in expr_sql and "g.county_fips" in raw_expr

        await conn.execute(f'ALTER TABLE "{schema}".network_geo_search DROP COLUMN county_fips')
        legacy_expr, legacy_join = await network_stats._office_county_projection(conn, schema, layout)
        raw_legacy_expr, raw_legacy_join, raw_did_pin = await network_stats_native._raw_county_projection(
            conn, schema, layout, network_stats._has_column
        )
        assert raw_did_pin is True and repin_calls == ["live_base", "live_base"]
        fetched = await conn.fetchval(f'SELECT {legacy_expr} FROM ONLY "{schema}".network_geo_search g {legacy_join}')
        raw_fetched = await conn.fetchval(
            f'SELECT {raw_legacy_expr} FROM ONLY "{schema}".network_geo_search g {raw_legacy_join}'
        )
        assert (fetched, raw_fetched) == ("36061", "36061")
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()

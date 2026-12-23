# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Verify Network Gen 18 geo-search parallel LOO, Gather Merge CTAS, LPT indexes, and prep speedups."""

from __future__ import annotations

import asyncio
import json
import os
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import asyncpg
import pytest

from db.models import EntityAddressUnified
from process import network_geo_search as search
from process import network_geo_search_loo as loo
from process import network_geo_search_parallel as geo_parallel
from process import network_phase_transactions as phases
from process import registry_network_import_runtime as import_runtime
from process import registry_publication_worker as pub_worker
from process.address_corroboration_scoring import normalize_payer_parent_key
from process.network_membership_copy import MembershipCopyTarget
from tests.test_network_compact_address_postgres import compact_db as compact_db
from tests.test_network_geo_search_loo_postgres import _create_loo_support_tables, _ensure_v5_columns
from tests.test_network_membership_slices_postgres import slice_db as slice_db


def _test_dsn() -> str:
    dsn = os.getenv("NETWORK_REGISTRY_TEST_DSN")
    if not dsn:
        pytest.skip("NETWORK_REGISTRY_TEST_DSN must explicitly select an isolated database")
    return dsn.replace("postgresql+asyncpg://", "postgresql://")


def _dsn_pool_factory(dsn: str):
    """Build a test worker-pool factory opening short-lived asyncpg pools against dsn."""

    @asynccontextmanager
    async def open_pool(max_workers: int = 4):
        pool = await asyncpg.create_pool(dsn, min_size=1, max_size=max(1, int(max_workers)))
        try:
            yield pool
        finally:
            await pool.close()

    return open_pool


async def _target_for_compact_db(conn, compact_fixture) -> MembershipCopyTarget:
    layout = compact_fixture.second_layout
    entry = await conn.fetchrow(
        f'SELECT * FROM "{compact_fixture.source_schema}".network_membership_candidate WHERE schema_name=$1',
        layout.ref_map.schema_name,
    )
    for relation in (layout.base, layout.custom):
        if relation is not None:
            await conn.execute(
                f"UPDATE {search._qualified(relation)} "
                "SET lat=0,long=0,address_key='00000000-0000-0000-0000-000000000001',"
                "taxonomy_array=ARRAY[1],state_name='AA'"
            )
    return MembershipCopyTarget(**{field: str(entry[field]) for field in search._SCOPE_FIELDS})


async def _seed_provenance_rows(conn, base_rel: str, custom_rel: str, base_schema: str, keys, parents):
    """Populate base and custom carrier rows covering legacy credit, float4 boundary, and unweighted fallback."""
    parent_alpha, parent_beta = parents
    col_names = [col.name for col in EntityAddressUnified.__table__.columns]
    cols_sql = ",".join(f'"{name}"' for name in col_names)
    base_from_custom_sql = ",".join("'network_custom'" if name == "row_origin" else f'"{name}"' for name in col_names)
    await conn.execute(
        f"INSERT INTO {base_rel} ({cols_sql}) "
        f"SELECT {base_from_custom_sql} FROM ONLY {custom_rel} WHERE location_key = $1 "
        "ON CONFLICT (location_key) DO NOTHING",
        keys[2],
    )
    # Key 0 exercises float4 subtraction rounding (-0.2108::real - 0.010093825::real -> 45, not 44)
    # and high-bit bigint address_source_mask (1 << 33).
    await conn.execute(
        f"UPDATE {base_rel} SET confidence_score = 45, address_precision = 'rooftop', "
        "global_logit = -0.2108::real, building_key = 'bldg_legacy', distinct_payer_count = 2, "
        "address_source_mask = $2::bigint, payer_positive_logits = NULL WHERE location_key = $1",
        keys[0],
        1 << 33,
    )
    await conn.execute(
        f"UPDATE {custom_rel} SET confidence_score = 45, address_precision = 'rooftop', "
        "payer_positive_logits = NULL WHERE location_key = $1",
        keys[0],
    )
    key0_npi = await conn.fetchval(
        f"SELECT COALESCE(npi, inferred_npi) FROM ONLY {base_rel} WHERE location_key = $1", keys[0]
    )
    await conn.execute(
        f'INSERT INTO "{base_schema}".npi_building_payer_credit (npi, building_key, parent_key, pos_logit) '
        "VALUES ($1, 'bldg_legacy', $2, 0.010093825::real)",
        int(key0_npi),
        parent_alpha,
    )
    await conn.execute(
        f"UPDATE {custom_rel} SET confidence_score = 79, address_precision = 'street', "
        "global_logit = 9.0::real, building_key = 'custom_ignored', distinct_payer_count = 9, "
        "address_source_mask = 20, payer_positive_logits = NULL WHERE location_key = $1",
        keys[2],
    )
    await conn.execute(
        f"UPDATE {base_rel} SET confidence_score = 79, address_precision = 'street', "
        "global_logit = 1.3::real, building_key = 'bldg_fallback', distinct_payer_count = 1, "
        "address_source_mask = 0, payer_positive_logits = jsonb_build_object($2::text, 1.1) "
        "WHERE location_key = $1",
        keys[2],
        parent_beta,
    )


async def _setup_provenance_fixture(conn, compact_fixture):
    """Seed base, custom, bindings, and credit rows covering all LOO provenance cases."""
    layout = compact_fixture.second_layout
    copy_target = await _target_for_compact_db(conn, compact_fixture)
    base_rel, custom_rel = search._qualified(layout.base), search._qualified(layout.custom)
    base_schema = layout.base.schema_name
    control_schema = f"ctrl_gen18_{uuid4().hex[:8]}"
    compact_fixture.schemas.append(control_schema)
    await conn.execute(f'CREATE SCHEMA "{control_schema}"')
    await _create_loo_support_tables(conn, base_schema, control_schema)
    await _ensure_v5_columns(conn, base_rel)
    await _ensure_v5_columns(conn, custom_rel)
    await conn.execute(f"ALTER TABLE {base_rel} ADD COLUMN IF NOT EXISTS payer_positive_logits jsonb")
    await conn.execute(f"ALTER TABLE {custom_rel} ADD COLUMN IF NOT EXISTS payer_positive_logits jsonb")
    await conn.execute(
        f'INSERT INTO "{base_schema}".provider_directory_source (source_id, org_name, api_base) VALUES '
        "('src_alpha', 'Synthetic Carrier Alpha', 'https://alpha.example.test/fhir'), "
        "('src_beta', 'Synthetic Carrier Beta', 'https://beta.example.test/fhir')"
    )
    await conn.execute(
        f'INSERT INTO "{control_schema}".registry_network_binding (network_id, source_id, archived) VALUES '
        "(7, 'src_alpha', false), (99, 'src_beta', false)"
    )
    parent_alpha = normalize_payer_parent_key("Synthetic Carrier Alpha", "https://alpha.example.test/fhir", None)
    parent_beta = normalize_payer_parent_key("Synthetic Carrier Beta", "https://beta.example.test/fhir", None)
    assert parent_alpha and parent_beta
    await _seed_provenance_rows(
        conn, base_rel, custom_rel, base_schema, compact_fixture.keys, (parent_alpha, parent_beta)
    )
    return copy_target, control_schema


async def _run_geo_build_snapshot(conn, copy_target, layout, control_schema: str, *, use_parallel: bool):
    """Run one phased geo-search build and capture descriptor, rows, signature, and index records."""
    geo_table = f'"{copy_target.schema_name}".{search.TABLE}'
    if use_parallel:
        with phases.network_worker_pool_factory(_dsn_pool_factory(_test_dsn())):
            async with phases.phased_transaction(conn, isolation="repeatable_read"):
                descriptor = await search.prepare_network_geo_search(
                    conn, copy_target, layout, control_schema=control_schema
                )
    else:
        async with phases.phased_transaction(conn, isolation="repeatable_read"):
            descriptor = await search.prepare_network_geo_search(
                conn, copy_target, layout, control_schema=control_schema
            )
    rows = [dict(entry) for entry in await conn.fetch(f"SELECT * FROM {geo_table}")]
    signature = await geo_parallel.table_column_signature(conn, geo_table)
    indexes = await search._index_records(conn, geo_table)
    return descriptor, rows, signature, indexes


@pytest.mark.asyncio
async def test_parallel_loo_ctas_and_lpt_indexes_match_sequential_bit_for_bit(compact_db, monkeypatch):
    """Parallel ctid LOO + Gather Merge CTAS + lazy LPT indexes match sequential baseline identically."""
    conn = compact_db.connection
    layout = compact_db.second_layout
    copy_target, control_schema = await _setup_provenance_fixture(conn, compact_db)
    monkeypatch.setattr(geo_parallel, "_MIN_PARALLEL_LOO_PAGES", 1)

    seq_snapshot = await _run_geo_build_snapshot(conn, copy_target, layout, control_schema, use_parallel=False)
    par_snapshot = await _run_geo_build_snapshot(conn, copy_target, layout, control_schema, use_parallel=True)
    assert par_snapshot == seq_snapshot and seq_snapshot[0] is not None
    loo_reg = await conn.fetchval(
        "SELECT to_regclass($1)", f'"{copy_target.schema_name}".{geo_parallel.LOO_SCORES_TABLE}'
    )
    assert loo_reg is None

    # Verify float4 boundary rounding preserved (score stays 45, not 44) and unweighted custom fell back to base.
    key0_entry = next(entry for entry in par_snapshot[1] if entry["location_key"] == compact_db.keys[0])
    assert key0_entry["network_scores"][list(key0_entry["canonical_network_ids"]).index(7)] == 45
    key2_entry = next(entry for entry in seq_snapshot[1] if entry["location_key"] == compact_db.keys[2])
    assert key2_entry["network_scores"][list(key2_entry["canonical_network_ids"]).index(99)] < 79

    # Empty '{}' JSONB on custom carrier overrides base all-or-nothing (no fallback).
    await conn.execute(
        f"UPDATE {search._qualified(layout.custom)} SET global_logit = 4.0::real, building_key = 'empty_json', "
        "payer_positive_logits = '{}'::jsonb WHERE location_key = $1",
        compact_db.keys[2],
    )
    empty_seq = await _run_geo_build_snapshot(conn, copy_target, layout, control_schema, use_parallel=False)
    empty_par = await _run_geo_build_snapshot(conn, copy_target, layout, control_schema, use_parallel=True)
    assert empty_par == empty_seq
    key2_empty = next(entry for entry in empty_par[1] if entry["location_key"] == compact_db.keys[2])
    assert key2_empty["network_scores"][list(key2_empty["canonical_network_ids"]).index(99)] == 79


@pytest.mark.asyncio
async def test_geo_search_location_key_not_null_before_index_build(compact_db, monkeypatch):
    """location_key is NOT NULL before PK attachment on both initial and parallel CTAS paths."""
    conn = compact_db.connection
    layout = compact_db.second_layout
    copy_target, control_schema = await _setup_provenance_fixture(conn, compact_db)
    pre_pk_not_null_flags: list[bool] = []
    original_build = search.build_geo_search_indexes_parallel

    async def _inspect_before_indexes(connection, qualified_table, jobs, *, table_name, index_pool=None):
        is_not_null = await connection.fetchval(
            "SELECT attnotnull FROM pg_catalog.pg_attribute "
            "WHERE attrelid = to_regclass($1::text) AND attname = 'location_key' AND NOT attisdropped",
            qualified_table,
        )
        pre_pk_not_null_flags.append(bool(is_not_null))
        return await original_build(connection, qualified_table, jobs, table_name=table_name, index_pool=index_pool)

    monkeypatch.setattr(search, "build_geo_search_indexes_parallel", _inspect_before_indexes)
    monkeypatch.setattr(geo_parallel, "_MIN_PARALLEL_LOO_PAGES", 1)
    await _run_geo_build_snapshot(conn, copy_target, layout, control_schema, use_parallel=False)
    await _run_geo_build_snapshot(conn, copy_target, layout, control_schema, use_parallel=True)
    assert pre_pk_not_null_flags == [True, True]


@pytest.mark.asyncio
async def test_held_phase_falls_back_to_sequential_without_deadlock(compact_db, monkeypatch):
    """Under held_phase, commit_phase_delta returns 0 and parallel workers never touch uncommitted DDL."""
    conn = compact_db.connection
    layout = compact_db.second_layout
    copy_target, control_schema = await _setup_provenance_fixture(conn, compact_db)
    monkeypatch.setattr(geo_parallel, "_MIN_PARALLEL_LOO_PAGES", 1)
    open_attempts: list[int] = []

    @asynccontextmanager
    async def forbidden_pool_factory(max_workers: int = 4):
        open_attempts.append(max_workers)
        raise AssertionError(f"Worker pool must not open under held_phase (max_workers={max_workers})")
        yield  # pragma: no cover

    with phases.network_worker_pool_factory(forbidden_pool_factory):
        async with phases.phased_transaction(conn, isolation="repeatable_read"):
            with phases.held_phase(conn):
                assert await phases.commit_phase_delta(conn) == 0
                descriptor = await search.prepare_network_geo_search(
                    conn, copy_target, layout, control_schema=control_schema
                )
    assert descriptor is not None and descriptor["row_count"] == 2
    assert open_attempts == []


@pytest.mark.asyncio
async def test_npi_input_change_detected_across_phased_repeatable_read_copy(compact_db, monkeypatch):
    """Concurrent npi_result_generation update during CTAS clears provider_facts_populated in phased mode."""
    conn = compact_db.connection
    copy_target = await _target_for_compact_db(conn, compact_db)
    layout = compact_db.second_layout
    base_schema = layout.base.schema_name

    await conn.execute(f'CREATE TABLE "{base_schema}".npi (npi bigint PRIMARY KEY, entity_type_code integer)')
    await conn.execute(
        f'CREATE TABLE "{base_schema}".npi_taxonomy '
        "(npi bigint, healthcare_provider_taxonomy_code text, healthcare_provider_primary_taxonomy_switch text)"
    )
    await conn.execute(f'CREATE TABLE "{base_schema}".nucc_taxonomy (code text PRIMARY KEY, int_code integer)')
    await conn.execute(
        f'CREATE TABLE "{base_schema}".npi_result_generation '
        "(origin_lineage_id text, origin_generation integer, published_at timestamptz)"
    )
    await conn.execute(
        f'INSERT INTO "{base_schema}".npi_result_generation VALUES '
        "('npi-lineage-a', 1, '2026-01-01T00:00:00Z'::timestamptz)"
    )

    original_ctas = loo._execute_parallel_geo_ctas

    async def mutate_npi_generation_during_ctas(*args, **kwargs):
        status = await original_ctas(*args, **kwargs)
        side_conn = await asyncpg.connect(_test_dsn())
        try:
            await side_conn.execute(f'UPDATE "{base_schema}".npi_result_generation SET origin_generation = 2')
        finally:
            await side_conn.close()
        return status

    monkeypatch.setattr(loo, "_execute_parallel_geo_ctas", mutate_npi_generation_during_ctas)
    async with phases.phased_transaction(conn, isolation="repeatable_read"):
        descriptor = await search.prepare_network_geo_search(conn, copy_target, layout)
    assert descriptor is not None
    assert "provider_facts_populated" not in descriptor
    assert "npi_input" not in descriptor


@pytest.mark.asyncio
async def test_parallel_loo_worker_error_drops_scratch_table_across_rollback(compact_db, monkeypatch):
    """Worker failure drops network_geo_search_loo_scores via autocommit even when phase tx rolls back."""
    conn = compact_db.connection
    layout = compact_db.second_layout
    copy_target, control_schema = await _setup_provenance_fixture(conn, compact_db)
    monkeypatch.setattr(geo_parallel, "_MIN_PARALLEL_LOO_PAGES", 1)
    close_events: list[str] = []

    @asynccontextmanager
    async def tracked_pool_factory(max_workers: int = 4):
        async with _dsn_pool_factory(_test_dsn())(max_workers=max_workers) as pool:
            try:
                yield pool
            finally:
                close_events.append("closed")

    async def fail_workers(*_args, **_kwargs):
        raise RuntimeError("synthetic_loo_worker_failure")

    monkeypatch.setattr(geo_parallel, "_run_loo_worker_queue", fail_workers)
    with pytest.raises(RuntimeError, match="synthetic_loo_worker_failure"):
        with phases.network_worker_pool_factory(tracked_pool_factory):
            async with phases.phased_transaction(conn, isolation="repeatable_read"):
                await search.prepare_network_geo_search(conn, copy_target, layout, control_schema=control_schema)
    assert close_events == ["closed"]
    loo_reg = await conn.fetchval(
        "SELECT to_regclass($1)", f'"{copy_target.schema_name}".{geo_parallel.LOO_SCORES_TABLE}'
    )
    assert loo_reg is None


@pytest.mark.asyncio
async def test_ctas_sql_error_propagates_unmasked_and_drops_loo_scratch(compact_db, monkeypatch):
    """SQL failure during CTAS propagates the original PostgresError and removes committed scratch table."""
    conn = compact_db.connection
    layout = compact_db.second_layout
    copy_target, control_schema = await _setup_provenance_fixture(conn, compact_db)
    monkeypatch.setattr(geo_parallel, "_MIN_PARALLEL_LOO_PAGES", 1)

    async def fail_ctas_with_pg_error(connection, *_args, **_kwargs):
        await connection.execute("SELECT 1 / 0")

    monkeypatch.setattr(loo, "_execute_parallel_geo_ctas", fail_ctas_with_pg_error)
    with pytest.raises(asyncpg.DivisionByZeroError):
        with phases.network_worker_pool_factory(_dsn_pool_factory(_test_dsn())):
            async with phases.phased_transaction(conn, isolation="repeatable_read"):
                await search.prepare_network_geo_search(conn, copy_target, layout, control_schema=control_schema)
    loo_reg = await conn.fetchval(
        "SELECT to_regclass($1)", f'"{copy_target.schema_name}".{geo_parallel.LOO_SCORES_TABLE}'
    )
    assert loo_reg is None


@pytest.mark.asyncio
async def test_independent_worker_cancellation_raises_instead_of_dropping_shards():
    """Independently cancelled queue worker surfaces CancelledError instead of silently losing work."""

    class _CancellingConn:
        def transaction(self, **_kwargs):
            @asynccontextmanager
            async def _tx():
                yield

            return _tx()

        async def execute(self, statement):
            if statement == "SHARD_1":
                raise asyncio.CancelledError

    class _CancellingPool:
        @asynccontextmanager
        async def acquire(self):
            yield _CancellingConn()

    with pytest.raises((asyncio.CancelledError, RuntimeError)):
        await geo_parallel._run_loo_worker_queue(
            _CancellingPool(), ("SHARD_1", "SHARD_2"), worker_count=1, snapshot_id=None
        )


@pytest.mark.asyncio
async def test_parallel_geo_ctas_sql_avoids_lateral_and_materialized_ctes(compact_db):
    """EXPLAIN on rendered parallel CTAS query confirms no LATERAL or MATERIALIZED CTE blocks Gather Merge."""
    conn = compact_db.connection
    copy_target = await _target_for_compact_db(conn, compact_db)
    layout = compact_db.second_layout
    async with phases.phased_transaction(conn, isolation="repeatable_read"):
        await search.prepare_network_geo_search(conn, copy_target, layout)
    geo_table = f'"{copy_target.schema_name}".{search.TABLE}'
    sql = geo_parallel.render_parallel_geo_ctas_sql(
        f'"{copy_target.schema_name}".geo_ctas_probe',
        geo_table,
        None,
        search._COLUMNS,
        None,
    )
    assert "LATERAL" not in sql
    assert "MATERIALIZED" not in sql
    select_part = sql.split("AS\n", 1)[1]
    plan_json = json.loads(await conn.fetchval(f"EXPLAIN (FORMAT JSON) {select_part}"))
    assert plan_json[0]["Plan"]["Node Type"] in {"Sort", "Gather Merge", "Result"}


@pytest.mark.asyncio
async def test_parallel_vacuum_freeze_matches_sequential_return_tuple():
    """Parallel autocommit VACUUM FREEZE freezes all handoff tables and matches sequential sorted output."""
    schema_name = f"vac_par_{uuid4().hex[:10]}"
    conn = await asyncpg.connect(_test_dsn())
    try:
        await conn.execute(f'CREATE SCHEMA "{schema_name}"')
        for table_name in ("tbl_small", "tbl_medium", "tbl_large"):
            await conn.execute(f'CREATE TABLE "{schema_name}"."{table_name}" (id integer, payload text)')
        await conn.execute(
            f"INSERT INTO \"{schema_name}\".tbl_large SELECT g, repeat('x', 200) FROM generate_series(1, 500) g"
        )
        handoff_by_field = {
            "tables": [
                {"schema": schema_name, "name": "tbl_small"},
                {"schema": schema_name, "name": "tbl_medium"},
                {"schema": schema_name, "name": "tbl_large"},
            ]
        }
        seq_frozen = await import_runtime.vacuum_freeze_handoff_tables(conn, handoff_by_field)
        with phases.network_worker_pool_factory(_dsn_pool_factory(_test_dsn())):
            par_frozen = await import_runtime.vacuum_freeze_handoff_tables(conn, handoff_by_field)
        assert (
            par_frozen
            == seq_frozen
            == (
                (schema_name, "tbl_large"),
                (schema_name, "tbl_medium"),
                (schema_name, "tbl_small"),
            )
        )
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.close()


@pytest.mark.asyncio
async def test_lazy_worker_pool_factory_enforces_sql_limits_verifier_and_bounds(monkeypatch):
    """_lazy_worker_pool_factory installs sql_limits.verify on init/setup and caps max_size at 6."""
    captured_options_by_name: dict[str, object] = {}
    close_events: list[str] = []

    class _FakePool:
        async def close(self):
            close_events.append("closed")

    async def fake_create_pool(**kwargs):
        captured_options_by_name.update(kwargs)
        return _FakePool()

    monkeypatch.setattr(pub_worker.asyncpg, "create_pool", fake_create_pool)
    verifier = AsyncMock()
    limits = SimpleNamespace(
        connect_timeout_seconds=15,
        statement_timeout_ms=60_000,
        server_settings=lambda: {"statement_timeout": "60000"},
        verify=verifier,
    )
    fake_url = SimpleNamespace(host="127.0.0.1", port=5432, username="worker", password="", database="app", query={})
    factory = pub_worker._lazy_worker_pool_factory(fake_url, limits)
    async with factory(max_workers=12) as pool:
        assert pool.timeout == 15
    assert captured_options_by_name["max_size"] == 6
    assert captured_options_by_name["init"] is verifier
    assert captured_options_by_name["setup"] is verifier
    assert close_events == ["closed"]

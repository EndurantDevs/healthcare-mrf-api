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


_INVERTED_LOO_EDGE_ROWS: tuple[tuple, ...] = (
    # Opposing priority winner: fallback B gives lower score than direct A on net 10, direct A must win.
    (
        "lk_prio_oppose",
        [10, 20, 10, 99],
        95,
        "rooftop",
        101,
        None,
        "primary",
        21,
        2.0,
        "bk1",
        2,
        '{"PARENT_A": 0.1, "PARENT_B": 1.6, "_raw_logit": 2.2, "_anchored": 1}',
    ),
    # Opposing cardinality winner: direct A (card 2) gives higher score than direct B (card 3) on net 20, A must win.
    (
        "lk_card_oppose",
        [20, 30],
        95,
        "rooftop",
        102,
        None,
        "primary",
        21,
        2.0,
        "bk2",
        2,
        '{"PARENT_A": 0.1, "PARENT_B": 1.6}',
    ),
    # Equal priority & equal cardinality tie-break by lowest loo_score (A card 2 vs C card 2 on net 10).
    (
        "lk_score_tie",
        [10],
        95,
        "rooftop",
        103,
        None,
        "primary",
        21,
        2.0,
        "bk3",
        2,
        '{"PARENT_A": 0.1, "PARENT_C": 1.5}',
    ),
    # Finite complete_debit credit distinguishable from 1.50 penalty, plus NULL confidence_score asymmetry.
    (
        "lk_complete_debit",
        [10, 99],
        None,
        "rooftop",
        104,
        None,
        "primary",
        0,
        1.5,
        "bk4",
        1,
        '{"PARENT_A": 0.4, "_complete_debit": 1}',
    ),
    # JSON null value on a matched parent key yields [100, 0] (PostgreSQL LEAST(15.0, NULL) = 15.0 -> 100).
    (
        "lk_null_credit",
        [10, 99],
        None,
        "rooftop",
        105,
        None,
        "primary",
        0,
        1.0,
        "bk5",
        1,
        '{"PARENT_A": null}',
    ),
    # Credited fallback parent beats uncredited direct parent on net 10.
    ("lk_fallback_only", [10], 95, "rooftop", 118, None, "primary", 21, 2.0, "bk18", 2, '{"PARENT_B": 1.6}'),
    # Inline-vs-credit precedence: non-NULL inline logits must suppress legacy credit fallback even for {} or _-only.
    ("lk_inline_over_credit", [10], 90, "rooftop", 1001, None, "primary", 21, 2.1, "bk_leg1", 2, '{"PARENT_A": 0.7}'),
    ("lk_inline_empty_over_credit", [10], 90, "rooftop", 1001, None, "primary", 21, 2.1, "bk_leg1", 2, "{}"),
    (
        "lk_inline_meta_over_credit",
        [10, 20],
        90,
        "rooftop",
        None,
        1002,
        "primary",
        21,
        2.2,
        "bk_leg2",
        2,
        '{"_anchored": 0}',
    ),
    # Uncapped rooftop suite_pivotal_parent (44 vs 69) and city_zip cap.
    (
        "lk_pivotal_rooftop",
        [10, 30],
        90,
        "rooftop",
        106,
        None,
        "primary",
        0,
        2.5,
        "bk6",
        1,
        '{"PARENT_A": 0.2, "_suite_pivotal_parent": "PARENT_A"}',
    ),
    (
        "lk_pivotal_city_zip",
        [10, 30],
        90,
        "city_zip",
        107,
        None,
        "primary",
        0,
        2.5,
        "bk7",
        1,
        '{"PARENT_A": 0.2, "_suite_pivotal_parent": "PARENT_A"}',
    ),
    ("lk_unknown", [10], 70, "unknown", 108, None, "primary", 0, 2.5, "bk8", 2, '{"PARENT_A": 0.2}'),
    # Ignored invalid JSON metadata when credited parent does not overlap row networks, and unmapped non-objects.
    (
        "lk_unrelated_bad_meta",
        [10],
        85,
        "rooftop",
        109,
        None,
        "primary",
        21,
        2.0,
        "bk9",
        2,
        '{"PARENT_D": 0.5, "_raw_logit": "bad"}',
    ),
    ("lk_unmapped_arr", [99], 80, "rooftop", 110, None, "primary", 21, 2.0, "bk10", 2, "[]"),
    ("lk_unmapped_jnull", [99], 80, "rooftop", 111, None, "primary", 21, 2.0, "bk11", 2, "null"),
    ("lk_empty_obj", [10], 80, "rooftop", 112, None, "primary", 21, 2.0, "bk12", 2, "{}"),
    ("lk_anchored0", [10], 80, "rooftop", 113, None, "primary", 21, 2.0, "bk13", 2, '{"_anchored": 0}'),
    ("lk_empty_arr", [], 80, "rooftop", 114, None, "primary", 21, 2.0, "bk14", 2, '{"PARENT_A": 0.5}'),
    ("lk_null_arr", None, 80, "rooftop", 115, None, "primary", 21, 2.0, "bk15", 2, '{"PARENT_A": 0.5}'),
    ("lk_null_gl", [10], 80, "rooftop", 116, None, "primary", 21, None, "bk16", 2, '{"PARENT_A": 0.5}'),
    ("lk_null_bk", [10], 80, "rooftop", 117, None, "primary", 21, 2.0, None, 2, '{"PARENT_A": 0.5}'),
)

_INVERTED_LOO_LEGACY_ROWS: tuple[tuple, ...] = (
    ("lk_leg_basic", [10, 99], 82, "rooftop", 1001, None, "primary", 0, 2.1, "bk_leg1", 1, None),
    ("lk_leg_inferred_multi", [10, 20, 99], 92, "rooftop", None, 1002, "primary", 21, 2.2, "bk_leg2", 2, None),
    ("lk_leg_city_zip", [10], None, "city_zip", 1001, None, "secondary", 0, 2.1, "bk_leg1", 2, None),
    ("lk_leg_unknown", [10], 75, "unknown", 1001, None, "primary", 0, 2.1, "bk_leg1", 1, None),
)


async def _seed_inverted_loo_parity_tables(
    conn, schema_name: str, *, include_legacy: bool, pad_pages: bool = False
) -> tuple[str, str]:
    """Create and seed staged geo-search plus legacy credit tables covering inverted LOO edge cases."""
    staged = f'"{schema_name}".network_geo_search_staged'
    credit = f'"{schema_name}".npi_building_payer_credit'
    await conn.execute(f'CREATE SCHEMA "{schema_name}"')
    await conn.execute(
        f"CREATE TABLE {credit}(npi bigint NOT NULL, building_key varchar(128) NOT NULL, "
        "parent_key text NOT NULL, pos_logit real NOT NULL, PRIMARY KEY (npi, building_key, parent_key))"
    )
    await conn.executemany(
        f"INSERT INTO {credit} VALUES ($1, $2, $3, $4::real)",
        [
            (1001, "bk_leg1", "PARENT_A", 0.9),
            (1002, "bk_leg2", "PARENT_A", 0.2),
            (1002, "bk_leg2", "PARENT_B", 1.4),
        ],
    )
    await conn.execute(
        f"CREATE TABLE {staged}("
        "location_key text NOT NULL, canonical_network_ids integer[], confidence_score integer, "
        "address_precision text, _loo_npi bigint, _loo_inferred_npi bigint, _loo_type text, "
        "_loo_address_source_mask bigint, _loo_global_logit real, _loo_building_key varchar(128), "
        "_loo_distinct_payer_count integer, _loo_payer_positive_logits jsonb)"
    )
    staged_rows = list(_INVERTED_LOO_EDGE_ROWS) + (list(_INVERTED_LOO_LEGACY_ROWS) if include_legacy else [])
    if pad_pages:
        padding_text = "p" * 1600
        staged_rows.extend(
            (
                f"lk_pad_{idx}_{padding_text}",
                [10, 99],
                85,
                "rooftop",
                2000 + idx,
                None,
                "primary",
                21,
                2.0,
                "bkp",
                2,
                '{"PARENT_A": 0.3}',
            )
            for idx in range(200)
        )
    await conn.executemany(
        f"INSERT INTO {staged} VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9::real,$10,$11,$12::jsonb)", staged_rows
    )
    return staged, credit


async def _run_reference_loo_sql(conn, schema_name: str, staged: str, plan, *, suffix: str = "ref") -> str:
    """Execute the authoritative lateral LOO SQL for exact EXCEPT ALL parity comparison."""
    ref_table = f'"{schema_name}".loo_reference_{suffix}'
    has_priority = bool(plan.fallback_networks_by_parent)
    await conn.execute(
        f"CREATE UNLOGGED TABLE {ref_table}(location_key text NOT NULL, "
        "network_scores smallint[] NOT NULL, max_network_score smallint NOT NULL)"
    )
    parent_vals_sql, all_ids_sql = loo._parent_nets_cte_and_all_ids(
        plan.direct_networks_by_parent,
        fallback_networks_by_parent=plan.fallback_networks_by_parent if has_priority else None,
    )
    cols = "parent_key, net_ids, match_priority" if has_priority else "parent_key, net_ids"
    lateral_sql = loo._loo_lateral_subquery_sql(
        plan.credit_table, has_inline_logits=plan.has_inline_logits, has_priority_column=has_priority
    )
    await conn.execute(
        f"""WITH parent_nets({cols}) AS (VALUES {parent_vals_sql})
        INSERT INTO {ref_table} (location_key, network_scores, max_network_score)
        SELECT g.location_key, loo_out.scores, loo_out.max_score
          FROM ONLY {staged} AS g
          {geo_parallel.carried_score_lateral_sql(all_ids_sql)}
          JOIN LATERAL {lateral_sql} AS loo_out ON a.location_key IS NOT NULL
         WHERE g._loo_global_logit IS NOT NULL AND g._loo_building_key IS NOT NULL
           AND g.canonical_network_ids && {all_ids_sql}
           AND loo_out.scores IS NOT NULL AND loo_out.max_score IS NOT NULL"""
    )
    return ref_table


async def _assert_loo_tables_equal(conn, actual_table: str, reference_table: str) -> int:
    """Assert two LOO score tables are multiset-identical and return the row count."""
    diff_count = await conn.fetchval(
        f"SELECT count(*) FROM ("
        f"(SELECT * FROM {actual_table} EXCEPT ALL SELECT * FROM {reference_table}) "
        f"UNION ALL "
        f"(SELECT * FROM {reference_table} EXCEPT ALL SELECT * FROM {actual_table})) d"
    )
    assert diff_count == 0
    return int(await conn.fetchval(f"SELECT count(*) FROM {actual_table}") or 0)


def _inverted_loo_parity_plans(credit: str) -> list[tuple[str, loo._LooScorePlan]]:
    """Build mixed-priority, no-priority, and legacy-only score plans for parity verification."""
    return [
        (
            "mixed_prio",
            loo._LooScorePlan(
                credit_table=credit,
                direct_networks_by_parent={
                    "PARENT_A": (10, 20, 10),
                    "PARENT_B": (20, 30, 40),
                    "PARENT_C": (10, 50),
                    "PARENT_D": (60,),
                },
                fallback_networks_by_parent={"PARENT_B": (10, 20)},
                has_inline_logits=True,
            ),
        ),
        (
            "no_prio",
            loo._LooScorePlan(
                credit_table=credit,
                direct_networks_by_parent={"PARENT_A": (10, 20), "PARENT_C": (10, 50)},
                fallback_networks_by_parent={},
                has_inline_logits=True,
            ),
        ),
        (
            "legacy_only",
            loo._LooScorePlan(
                credit_table=credit,
                direct_networks_by_parent={"PARENT_A": (10, 20), "PARENT_B": (20, 30, 40)},
                fallback_networks_by_parent={"PARENT_B": (10, 20)},
                has_inline_logits=False,
            ),
        ),
    ]


@pytest.mark.asyncio
async def test_inverted_loo_matches_legacy_lateral_parity_across_edge_cases(monkeypatch):
    """Inverted parallel LOO matches authoritative lateral SQL across mixed, priority-off, and legacy-only modes."""
    schema_name = f"loo_inv_par_{uuid4().hex[:10]}"
    conn = await asyncpg.connect(_test_dsn())
    monkeypatch.setattr(geo_parallel, "_MIN_PARALLEL_LOO_PAGES", 1)
    try:
        staged, credit = await _seed_inverted_loo_parity_tables(conn, schema_name, include_legacy=True, pad_pages=True)
        assert "&&" not in geo_parallel._loo_inline_shard_insert_sql("t_out", staged, "")
        assert "&&" not in geo_parallel._loo_legacy_shard_insert_sql("t_out", staged, credit, require_null_logits=True)
        fake_layout = SimpleNamespace(base=None, custom=None)
        for suffix, plan in _inverted_loo_parity_plans(credit):
            monkeypatch.setattr(loo, "_resolve_loo_score_plan", AsyncMock(return_value=plan))
            ref_table = await _run_reference_loo_sql(conn, schema_name, staged, plan, suffix=suffix)
            async with phases.phased_transaction(conn, isolation="repeatable_read"):
                _resolved, loo_table = await geo_parallel.compute_parallel_loo_scores(
                    conn,
                    schema_name,
                    staged,
                    fake_layout,
                    control_schema=None,
                    pool_factory=_dsn_pool_factory(_test_dsn()),
                )
                assert loo_table is not None
                row_count = await _assert_loo_tables_equal(conn, loo_table, ref_table)
                assert row_count > 0
                if suffix == "mixed_prio":
                    pivotal = await conn.fetchrow(
                        f"SELECT network_scores FROM {loo_table} WHERE location_key = 'lk_pivotal_rooftop'"
                    )
                    null_credit = await conn.fetchrow(
                        f"SELECT network_scores FROM {loo_table} WHERE location_key = 'lk_null_credit'"
                    )
                    assert pivotal is not None and pivotal["network_scores"][0] == 44
                    assert null_credit is not None and list(null_credit["network_scores"]) == [100, 0]
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.close()


@pytest.mark.asyncio
async def test_parallel_loo_skips_credit_lock_and_rejects_non_object_jsonb(monkeypatch, caplog):
    """Pure-inline staged rows never lock credit_table, reject overlapping non-objects, and clean up scratch."""
    schema_name = f"loo_inv_snap_{uuid4().hex[:10]}"
    conn, probe = await asyncpg.connect(_test_dsn()), await asyncpg.connect(_test_dsn())
    monkeypatch.setattr(geo_parallel, "_MIN_PARALLEL_LOO_PAGES", 1)
    real_export, real_queue = geo_parallel._export_repeatable_snapshot_id, geo_parallel._run_loo_worker_queue
    credit_args: list[str | None] = []
    credit_tables: list[str] = []
    lock_probes: list[int] = []

    async def capture_export(connection, credit_table=None):
        credit_args.append(credit_table)
        return await real_export(connection, credit_table)

    async def probe_unlocked_queue(*args, **kwargs):
        async with probe.transaction():
            await probe.execute(f"LOCK TABLE {credit_tables[0]} IN ACCESS EXCLUSIVE MODE NOWAIT")
        lock_probes.append(1)
        return await real_queue(*args, **kwargs)

    try:
        staged, credit = await _seed_inverted_loo_parity_tables(conn, schema_name, include_legacy=False)
        credit_tables.append(credit)
        plan = loo._LooScorePlan(credit, {"PARENT_A": (10, 20)}, {}, True)
        monkeypatch.setattr(loo, "_resolve_loo_score_plan", AsyncMock(return_value=plan))
        monkeypatch.setattr(geo_parallel, "_export_repeatable_snapshot_id", capture_export)
        monkeypatch.setattr(geo_parallel, "_run_loo_worker_queue", probe_unlocked_queue)
        fake_layout, pool_factory = SimpleNamespace(base=None, custom=None), _dsn_pool_factory(_test_dsn())
        with caplog.at_level("INFO", logger="process.registry_network_import_progress"):
            async with phases.phased_transaction(conn, isolation="repeatable_read"):
                _res, loo_table = await geo_parallel.compute_parallel_loo_scores(
                    conn, schema_name, staged, fake_layout, control_schema=None, pool_factory=pool_factory
                )
                assert loo_table is not None and credit_args == [None] and lock_probes == [1]
        messages = [log_record.getMessage() for log_record in caplog.records]
        assert any("label='loo_inline_workers'" in msg for msg in messages)
        assert not any("label='loo_legacy_tail'" in msg for msg in messages)
        await conn.execute(
            f"INSERT INTO {staged} VALUES "
            "('lk_bad_json', ARRAY[10], 80, 'rooftop', 119, NULL, 'primary', 21, 2.0::real, 'bk19', 2, '[]'::jsonb)"
        )
        with pytest.raises(asyncpg.InvalidParameterValueError):
            async with phases.phased_transaction(conn, isolation="repeatable_read"):
                await geo_parallel.compute_parallel_loo_scores(
                    conn, schema_name, staged, fake_layout, control_schema=None, pool_factory=pool_factory
                )
        qualified_loo = f'"{schema_name}"."{geo_parallel.LOO_SCORES_TABLE}"'
        assert await conn.fetchval("SELECT to_regclass($1)", qualified_loo) is None
    finally:
        await probe.close()
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.close()


@pytest.mark.asyncio
async def test_parallel_loo_releases_credit_lock_before_inline_error(monkeypatch):
    """Legacy tail holds credit lock; inline pass sees it released and error cleans up scratch."""
    schema_name = f"loo_inv_fail_{uuid4().hex[:10]}"
    conn = await asyncpg.connect(_test_dsn())
    probe = await asyncpg.connect(_test_dsn())
    monkeypatch.setattr(geo_parallel, "_MIN_PARALLEL_LOO_PAGES", 1)
    real_queue = geo_parallel._run_loo_worker_queue
    queue_calls: list[int] = []
    credit_tables: list[str] = []

    async def fail_inline_pass(*args, **kwargs):
        queue_calls.append(1)
        if len(queue_calls) == 1:
            with pytest.raises(asyncpg.LockNotAvailableError):
                async with probe.transaction():
                    await probe.execute(f"LOCK TABLE {credit_tables[0]} IN ACCESS EXCLUSIVE MODE NOWAIT")
            return await real_queue(*args, **kwargs)
        async with probe.transaction():
            await probe.execute(f"LOCK TABLE {credit_tables[0]} IN ACCESS EXCLUSIVE MODE NOWAIT")
        raise RuntimeError("inline_shard_boom")

    try:
        staged, credit = await _seed_inverted_loo_parity_tables(conn, schema_name, include_legacy=True)
        credit_tables.append(credit)
        plan = loo._LooScorePlan(
            credit_table=credit,
            direct_networks_by_parent={"PARENT_A": (10, 20)},
            fallback_networks_by_parent={},
            has_inline_logits=True,
        )
        monkeypatch.setattr(loo, "_resolve_loo_score_plan", AsyncMock(return_value=plan))
        monkeypatch.setattr(geo_parallel, "_run_loo_worker_queue", fail_inline_pass)
        fake_layout = SimpleNamespace(base=None, custom=None)
        with pytest.raises(RuntimeError, match="inline_shard_boom"):
            async with phases.phased_transaction(conn, isolation="repeatable_read"):
                await geo_parallel.compute_parallel_loo_scores(
                    conn,
                    schema_name,
                    staged,
                    fake_layout,
                    control_schema=None,
                    pool_factory=_dsn_pool_factory(_test_dsn()),
                )
        qualified_loo = f'"{schema_name}"."{geo_parallel.LOO_SCORES_TABLE}"'
        assert await conn.fetchval("SELECT to_regclass($1)", qualified_loo) is None
    finally:
        await probe.close()
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.close()


@pytest.mark.asyncio
async def test_parallel_loo_guards_unscored_legacy_missing_credit_and_closed_coord(monkeypatch):
    """Verify inline null-logit guard, legacy missing-credit early exit, and detached-proxy cleanup safety."""
    schema_name = f"loo_inv_grd_{uuid4().hex[:10]}"
    conn = await asyncpg.connect(_test_dsn())
    monkeypatch.setattr(geo_parallel, "_MIN_PARALLEL_LOO_PAGES", 1)
    try:
        staged, credit = await _seed_inverted_loo_parity_tables(conn, schema_name, include_legacy=True)
        qualified_loo = f'"{schema_name}"."{geo_parallel.LOO_SCORES_TABLE}"'
        fake_layout = SimpleNamespace(base=None, custom=None)
        mixed_plan = loo._LooScorePlan(
            credit_table=credit,
            direct_networks_by_parent={"PARENT_A": (10, 20)},
            fallback_networks_by_parent={},
            has_inline_logits=True,
        )
        monkeypatch.setattr(loo, "_resolve_loo_score_plan", AsyncMock(return_value=mixed_plan))
        monkeypatch.setattr(geo_parallel, "_has_legacy_null_logit_rows", AsyncMock(return_value=False))
        with pytest.raises(RuntimeError, match="unscored legacy NULL-logit"):
            async with phases.phased_transaction(conn, isolation="repeatable_read"):
                await geo_parallel.compute_parallel_loo_scores(
                    conn,
                    schema_name,
                    staged,
                    fake_layout,
                    control_schema=None,
                    pool_factory=_dsn_pool_factory(_test_dsn()),
                )
        assert await conn.fetchval("SELECT to_regclass($1)", qualified_loo) is None

        no_credit_plan = loo._LooScorePlan(
            credit_table=None,
            direct_networks_by_parent={"PARENT_A": (10, 20)},
            fallback_networks_by_parent={},
            has_inline_logits=False,
        )
        monkeypatch.setattr(loo, "_resolve_loo_score_plan", AsyncMock(return_value=no_credit_plan))
        async with phases.phased_transaction(conn, isolation="repeatable_read"):
            resolved_plan, resolved_table = await geo_parallel.compute_parallel_loo_scores(
                conn,
                schema_name,
                staged,
                fake_layout,
                control_schema=None,
                pool_factory=_dsn_pool_factory(_test_dsn()),
            )
            assert resolved_plan is None and resolved_table is None
        assert await conn.fetchval("SELECT to_regclass($1)", qualified_loo) is None

        await conn.execute(f"CREATE UNLOGGED TABLE {qualified_loo} (x int)")
        detached_proxy = SimpleNamespace(is_closed=lambda: (_ for _ in ()).throw(asyncpg.InterfaceError("released")))
        await geo_parallel._drop_table_on_coordinator(detached_proxy, qualified_loo)
        await geo_parallel.drop_table_best_effort(
            _dsn_pool_factory(_test_dsn()), qualified_loo, coordinator=detached_proxy
        )
        assert await conn.fetchval("SELECT to_regclass($1)", qualified_loo) is not None
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.close()


_CTAS_PUBLIC_COLS: tuple[str, ...] = (
    "location_key",
    "npi",
    "address_key",
    "geo",
    "canonical_network_ids",
    "max_network_score",
    "network_scores",
    "entity_type_code",
    "primary_taxonomy_array",
    "npi_exists",
    "zip5_valid",
)


async def _seed_enrichment_order_tables(conn: asyncpg.Connection, schema_name: str):
    """Create NPI, taxonomy, NUCC, LOO, and staged tables for enrichment and sort parity checks."""
    await conn.execute(f'CREATE SCHEMA "{schema_name}"')
    npi_tbl = f'"{schema_name}".npi'
    tax_tbl = f'"{schema_name}".npi_taxonomy'
    nucc_tbl = f'"{schema_name}".nucc_taxonomy'
    staged = f'"{schema_name}".network_geo_search_staged'
    loo_tbl = f'"{schema_name}".network_geo_search_loo_scores'
    await conn.execute(
        f"""
        CREATE TABLE {nucc_tbl} (code text PRIMARY KEY, int_code integer);
        INSERT INTO {nucc_tbl} VALUES ('A', 200), ('B', -50), ('C', 10), ('D', NULL);
        CREATE TABLE {npi_tbl} (npi bigint PRIMARY KEY, entity_type_code integer);
        INSERT INTO {npi_tbl} VALUES (1001, 1), (1002, NULL), (1003, 2);
        CREATE TABLE {tax_tbl} (
            npi bigint, healthcare_provider_taxonomy_code text, healthcare_provider_primary_taxonomy_switch text
        );
        INSERT INTO {tax_tbl} VALUES
            (1001, 'A', 'Y'), (1001, 'B', 'y'), (1001, 'A', 'Y'), (1001, 'C', 'N'), (1001, 'D', 'Y'),
            (1002, 'D', 'Y'), (1004, 'A', 'Y'), (1004, 'B', 'Y'), (NULL, 'A', 'Y');
        CREATE UNLOGGED TABLE {staged} (
            location_key text NOT NULL, npi bigint, address_key uuid, geo public.geography,
            canonical_network_ids integer[] NOT NULL, max_network_score smallint, network_scores smallint[]
        );
        CREATE UNLOGGED TABLE {loo_tbl} (
            location_key text NOT NULL, network_scores smallint[] NOT NULL, max_network_score smallint NOT NULL
        );
        """
    )
    return staged, loo_tbl, loo._GeoSearchEnrichmentInputs(npi_tbl, tax_tbl, nucc_tbl)


async def _populate_enrichment_order_rows(conn: asyncpg.Connection, staged: str, loo_tbl: str, enrichment) -> None:
    """Populate NULL/high/low scores, LOO crossings, nearby prefix-colliding coordinates, and 4 NPI quadrants."""
    geo_fn = "public.Geography(public.ST_MakePoint({}, {}))"
    row_literals = [
        f"('lk_null_score_geo', 1001, NULL, {geo_fn.format(-122.4194, 37.7749)}, ARRAY[1], NULL, ARRAY[0]::smallint[])",
        "('lk_null_score_nogeo', 1002, NULL, NULL, ARRAY[1], NULL, ARRAY[0]::smallint[])",
        f"('lk_hi_p2', 1001, NULL, {geo_fn.format(-122.41940002, 37.7749)}, ARRAY[1], 80, ARRAY[80]::smallint[])",
        f"('lk_hi_p1', 1003, NULL, {geo_fn.format(-122.41940001, 37.7749)}, ARRAY[1], 45, ARRAY[45]::smallint[])",
        f"('lk_hi_tie_b', 1004, NULL, {geo_fn.format(-122.41940001, 37.7749)}, ARRAY[1], 90, ARRAY[90]::smallint[])",
        f"('lk_hi_tie_a', 1005, NULL, {geo_fn.format(-122.41940001, 37.7749)}, ARRAY[1], 45, ARRAY[45]::smallint[])",
        "('lk_hi_nogeo_b', NULL, NULL, NULL, ARRAY[1], 60, ARRAY[60]::smallint[])",
        "('lk_hi_nogeo_a', 1004, NULL, NULL, ARRAY[1], 70, ARRAY[70]::smallint[])",
        f"('lk_loo_drop', 1001, NULL, {geo_fn.format(-122.4194, 37.7749)}, ARRAY[1], 50, ARRAY[50]::smallint[])",
        f"('lk_lo_geo', 1002, NULL, {geo_fn.format(-73.9857, 40.7484)}, ARRAY[1], 44, ARRAY[44]::smallint[])",
        "('lk_lo_nogeo', 1005, NULL, NULL, ARRAY[1], 0, ARRAY[0]::smallint[])",
    ]
    await conn.execute(f"INSERT INTO {staged} VALUES " + ",".join(row_literals))
    await conn.execute(f"INSERT INTO {loo_tbl} VALUES ('lk_loo_drop', ARRAY[44]::smallint[], 44)")
    for rel in (enrichment.npi_table, enrichment.npi_taxonomy_table, enrichment.nucc_table, staged, loo_tbl):
        await conn.execute(f"ANALYZE {rel}")


def _legacy_inline_ctas_sql(target_table: str, staged: str, loo_tbl: str, enrichment) -> str:
    """Render the independent legacy inline-enrichment 3-key ORDER BY oracle query."""
    return f"""
        CREATE TABLE {target_table} AS
        SELECT g.location_key, g.npi, g.address_key, g.geo, g.canonical_network_ids,
               COALESCE(lo.max_network_score, g.max_network_score)::smallint AS max_network_score,
               COALESCE(lo.network_scores, g.network_scores)::smallint[] AS network_scores,
               _npi.entity_type_code::integer AS entity_type_code,
               _pt.int_codes::integer[] AS primary_taxonomy_array,
               (_npi.npi IS NOT NULL)::boolean AS npi_exists,
               true::boolean AS zip5_valid
          FROM {staged} AS g
          LEFT JOIN {loo_tbl} AS lo ON lo.location_key = g.location_key
          LEFT JOIN {enrichment.npi_table} AS _npi ON _npi.npi = g.npi
          LEFT JOIN (
              SELECT t.npi,
                     array_agg(DISTINCT n.int_code ORDER BY n.int_code)
                       FILTER (WHERE n.int_code IS NOT NULL) AS int_codes
                FROM {enrichment.npi_taxonomy_table} AS t
                JOIN {enrichment.nucc_table} AS n ON n.code = t.healthcare_provider_taxonomy_code
               WHERE UPPER(COALESCE(t.healthcare_provider_primary_taxonomy_switch, '')) = 'Y'
                 AND t.healthcare_provider_taxonomy_code IS NOT NULL
               GROUP BY t.npi
          ) AS _pt ON _pt.npi = g.npi
         ORDER BY (COALESCE(lo.max_network_score, g.max_network_score) >= 45) DESC,
                  public.ST_GeoHash(g.geo::public.geometry) COLLATE "C", g.location_key COLLATE "C"
    """


def _iter_plan_nodes(root_node: dict):
    """Yield every PostgreSQL JSON EXPLAIN plan node depth-first."""
    pending_nodes = [root_node]
    while pending_nodes:
        node = pending_nodes.pop()
        yield node
        pending_nodes.extend(node.get("Plans", ()))


async def _assert_ctas_enrichment_plan(conn: asyncpg.Connection, ctas_sql: str) -> None:
    """Assert the CTAS plan joins materialized enrichment without Memoize or raw taxonomy scans."""
    await conn.execute(
        "SET LOCAL enable_nestloop = off; "
        "SET LOCAL max_parallel_workers_per_gather = 4; "
        "SET LOCAL parallel_setup_cost = 0; "
        "SET LOCAL parallel_tuple_cost = 0; "
        "SET LOCAL min_parallel_table_scan_size = 0;"
    )
    select_sql = ctas_sql.split("AS\n", 1)[1]
    plan_doc = json.loads(await conn.fetchval(f"EXPLAIN (FORMAT JSON) {select_sql}"))
    nodes = list(_iter_plan_nodes(plan_doc[0]["Plan"]))
    assert not any(node.get("Node Type") == "Memoize" for node in nodes)
    assert not any(node.get("Relation Name") == "npi_taxonomy" for node in nodes)
    enr_hashes = [
        node
        for node in nodes
        if node.get("Node Type") == "Hash"
        and any(child.get("Relation Name") == geo_parallel.NPI_ENRICHMENT_TABLE for child in _iter_plan_nodes(node))
    ]
    assert enr_hashes and any(node.get("Parallel Aware") is True for node in enr_hashes)


@pytest.mark.asyncio
async def test_materialized_npi_enrichment_and_abbreviated_sort_parity():
    """Pre-materialized FULL JOIN enrichment and 1-key sort match inline SQL and 3-key order."""
    schema_name = f"geo_enr_ord_{uuid4().hex[:10]}"
    conn = await asyncpg.connect(_test_dsn())
    try:
        staged, loo_tbl, enrichment = await _seed_enrichment_order_tables(conn, schema_name)
        await _populate_enrichment_order_rows(conn, staged, loo_tbl, enrichment)
        enr_tbl = f'"{schema_name}"."{geo_parallel.NPI_ENRICHMENT_TABLE}"'
        new_tbl, old_tbl = f'"{schema_name}".out_new', f'"{schema_name}".out_old'

        async with conn.transaction():
            await conn.execute("SET LOCAL search_path = 'pg_catalog'")
            await conn.execute(geo_parallel.render_npi_enrichment_table_sql(enr_tbl, enrichment))
            await conn.execute(f"ANALYZE {enr_tbl}")
            new_sql = geo_parallel.render_parallel_geo_ctas_sql(
                new_tbl, staged, loo_tbl, _CTAS_PUBLIC_COLS, enrichment, npi_enrichment_table=enr_tbl
            )
            await conn.execute(new_sql)
            await conn.execute(_legacy_inline_ctas_sql(old_tbl, staged, loo_tbl, enrichment))

            diff_count = await conn.fetchval(
                f"SELECT count(*) FROM ((SELECT * FROM {new_tbl} EXCEPT ALL SELECT * FROM {old_tbl}) "
                f"UNION ALL (SELECT * FROM {old_tbl} EXCEPT ALL SELECT * FROM {new_tbl})) d"
            )
            assert diff_count == 0
            new_order = await conn.fetchval(f"SELECT array_agg(location_key ORDER BY ctid) FROM {new_tbl}")
            old_order = await conn.fetchval(f"SELECT array_agg(location_key ORDER BY ctid) FROM {old_tbl}")
            assert new_order == old_order and new_order[:2] == ["lk_null_score_geo", "lk_null_score_nogeo"]
            assert new_order.index("lk_hi_p2") < new_order.index("lk_hi_p1")
            assert new_order.index("lk_hi_tie_a") < new_order.index("lk_hi_tie_b")
            assert new_order.index("lk_hi_nogeo_b") < new_order.index("lk_loo_drop")
            assert new_order[-1] == "lk_lo_nogeo"

            rows_by_key = {entry["location_key"]: dict(entry) for entry in await conn.fetch(f"SELECT * FROM {new_tbl}")}
            assert rows_by_key["lk_null_score_geo"]["primary_taxonomy_array"] == [-50, 200]
            assert rows_by_key["lk_null_score_nogeo"]["npi_exists"] is True
            assert rows_by_key["lk_null_score_nogeo"]["primary_taxonomy_array"] is None
            assert rows_by_key["lk_hi_tie_b"]["npi_exists"] is False
            assert rows_by_key["lk_hi_tie_b"]["primary_taxonomy_array"] == [-50, 200]
            assert rows_by_key["lk_hi_tie_a"]["npi_exists"] is False
            assert rows_by_key["lk_hi_nogeo_b"]["npi_exists"] is False
            await _assert_ctas_enrichment_plan(conn, new_sql)
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.close()


async def _seed_enrichment_source_tables(conn: asyncpg.Connection, base_schema: str) -> None:
    """Create NPI, taxonomy, NUCC, generation, and ZCTA source tables in base_schema."""
    await conn.execute(
        f"""
        CREATE TABLE "{base_schema}".npi (npi bigint PRIMARY KEY, entity_type_code integer);
        CREATE TABLE "{base_schema}".npi_taxonomy (
            npi bigint, healthcare_provider_taxonomy_code text, healthcare_provider_primary_taxonomy_switch text
        );
        CREATE TABLE "{base_schema}".nucc_taxonomy (code text PRIMARY KEY, int_code integer);
        CREATE TABLE "{base_schema}".npi_result_generation (
            origin_lineage_id text, origin_generation integer, published_at timestamptz
        );
        CREATE TABLE "{base_schema}".zcta5 (zcta5ce varchar(5) NOT NULL);
        INSERT INTO "{base_schema}".nucc_taxonomy VALUES ('207Q00000X', 1);
        INSERT INTO "{base_schema}".npi VALUES (1111111111, 1);
        INSERT INTO "{base_schema}".npi_taxonomy VALUES (1111111111, '207Q00000X', 'Y');
        INSERT INTO "{base_schema}".npi_result_generation
        VALUES ('npi-lineage-a', 1, '2026-01-01T00:00:00Z'::timestamptz);
        INSERT INTO "{base_schema}".zcta5 VALUES ('60601');
        """
    )


@pytest.mark.asyncio
async def test_phased_ctas_lock_release_and_scratch_reclaim(compact_db, monkeypatch):
    """Phased target load releases NPI locks before load, reclaims scratch before signature check, and restores GUCs."""
    from process import network_geo_search_copy_freeze as copy_freeze

    conn, probe = compact_db.connection, await asyncpg.connect(_test_dsn())
    copy_target, layout = await _target_for_compact_db(conn, compact_db), compact_db.second_layout
    base_schema, cand_schema = layout.base.schema_name, copy_target.schema_name
    enr_qualified = f'"{cand_schema}"."{geo_parallel.NPI_ENRICHMENT_TABLE}"'
    staged_qualified = f'"{cand_schema}".{search.TABLE}_staged'
    npi_qualified = f'"{base_schema}".npi'
    await _seed_enrichment_source_tables(conn, base_schema)

    npi_lock_release_events: list[bool] = []
    reclaim_events: list[tuple[bool, bool]] = []
    real_populate, real_drop_scratch = copy_freeze.populate_geo_target_copy_freeze, loo._drop_geo_ctas_scratch_tables

    async def probe_npi_lock_on_populate(
        connection, target_schema, target_table, public_columns, stream_specs, *, input_lock_tables, log_label
    ):
        select_sql = stream_specs[0].select_sql
        assert geo_parallel.NPI_ENRICHMENT_TABLE in select_sql and npi_qualified not in select_sql
        assert await connection.fetchval("SELECT to_regclass($1)", enr_qualified) is not None
        if phases.can_commit_phase(connection):
            assert await probe.fetchval("SELECT to_regclass($1)", enr_qualified) is not None
            async with probe.transaction():
                await probe.execute(f"LOCK TABLE {npi_qualified} IN ACCESS EXCLUSIVE MODE NOWAIT")
            npi_lock_release_events.append(True)
        return await real_populate(
            connection,
            target_schema,
            target_table,
            public_columns,
            stream_specs,
            input_lock_tables=input_lock_tables,
            log_label=log_label,
        )

    async def probe_scratch_reclaimed(connection, scratch_tables):
        await real_drop_scratch(connection, scratch_tables)
        is_enr_dropped = (await probe.fetchval("SELECT to_regclass($1)", enr_qualified)) is None
        is_staged_dropped = (await probe.fetchval("SELECT to_regclass($1)", staged_qualified)) is None
        reclaim_events.append((is_enr_dropped, is_staged_dropped))

    try:
        monkeypatch.setattr(copy_freeze, "populate_geo_target_copy_freeze", probe_npi_lock_on_populate)
        monkeypatch.setattr(loo, "_drop_geo_ctas_scratch_tables", probe_scratch_reclaimed)
        async with phases.phased_transaction(conn, isolation="repeatable_read"):
            descriptor = await search.prepare_network_geo_search(conn, copy_target, layout)
        assert descriptor is not None and descriptor["provider_facts_populated"] is True
        assert npi_lock_release_events == [True] and reclaim_events == [(True, True)]
        async with conn.transaction():
            single_descriptor = await search.prepare_network_geo_search(conn, copy_target, layout)
            assert await conn.fetchval("SHOW enable_nestloop") == "on" and single_descriptor is not None
    finally:
        await probe.close()


@pytest.mark.asyncio
async def test_ctas_error_cleans_committed_enrichment_and_allows_rebuild(compact_db, monkeypatch):
    """Target load and post-drop verification failures clean up committed enrichment scratch and allow rebuild."""
    from process import network_geo_search_copy_freeze as copy_freeze

    conn, copy_target, layout = (
        compact_db.connection,
        await _target_for_compact_db(compact_db.connection, compact_db),
        compact_db.second_layout,
    )
    cand_schema = copy_target.schema_name
    enr_qualified = f'"{cand_schema}"."{geo_parallel.NPI_ENRICHMENT_TABLE}"'
    await _seed_enrichment_source_tables(conn, layout.base.schema_name)
    real_populate = copy_freeze.populate_geo_target_copy_freeze
    real_sig = geo_parallel.table_column_signature

    async def fail_on_populate(connection, *_args, **_kwargs):
        await connection.execute("SELECT 1 / 0")
        return 0

    monkeypatch.setattr(copy_freeze, "populate_geo_target_copy_freeze", fail_on_populate)
    with pytest.raises(asyncpg.DivisionByZeroError):
        async with phases.phased_transaction(conn, isolation="repeatable_read"):
            await search.prepare_network_geo_search(conn, copy_target, layout)
    assert await conn.fetchval("SELECT to_regclass($1)", enr_qualified) is None

    monkeypatch.setattr(copy_freeze, "populate_geo_target_copy_freeze", real_populate)
    sig_calls = [0]

    async def fail_second_sig(connection, table_name):
        sig_calls[0] += 1
        if sig_calls[0] == 2:
            raise RuntimeError("synthetic_alter_boom")
        return await real_sig(connection, table_name)

    monkeypatch.setattr(geo_parallel, "table_column_signature", fail_second_sig)
    with pytest.raises(RuntimeError, match="synthetic_alter_boom"):
        async with phases.phased_transaction(conn, isolation="repeatable_read"):
            await search.prepare_network_geo_search(conn, copy_target, layout)

    monkeypatch.setattr(geo_parallel, "table_column_signature", real_sig)
    async with phases.phased_transaction(conn, isolation="repeatable_read"):
        recovered = await search.prepare_network_geo_search(conn, copy_target, layout)
    assert recovered is not None and recovered["row_count"] == 2


@pytest.mark.asyncio
async def test_ctas_detects_npi_aba_rollback_and_zcta_truncation(compact_db, monkeypatch):
    """Detect A->B->A NPI generation rollback during materialization and ZCTA truncation before CTAS."""
    conn, probe = compact_db.connection, await asyncpg.connect(_test_dsn())
    copy_target, layout = await _target_for_compact_db(conn, compact_db), compact_db.second_layout
    base_schema = layout.base.schema_name
    await _seed_enrichment_source_tables(conn, base_schema)
    await conn.execute(f"UPDATE {search._qualified(layout.base)} SET zip5 = '60601'")
    await conn.execute(f"UPDATE {search._qualified(layout.custom)} SET zip5 = '60601'")
    real_materialize = loo._materialize_npi_enrichment_table
    real_confirm_zcta = loo._confirm_ctas_zcta_enrichment

    async def flip_npi_aba_before_materialize(connection, schema_name, enrichment, **kwargs):
        await probe.execute(f'UPDATE "{base_schema}".npi_result_generation SET origin_generation = 2')
        materialized = await real_materialize(connection, schema_name, enrichment, **kwargs)
        await probe.execute(f'UPDATE "{base_schema}".npi_result_generation SET origin_generation = 1')
        return materialized

    async def truncate_zcta_before_ctas(connection, enrichment):
        await probe.execute(f'TRUNCATE "{base_schema}".zcta5')
        return await real_confirm_zcta(connection, enrichment)

    try:
        monkeypatch.setattr(loo, "_materialize_npi_enrichment_table", flip_npi_aba_before_materialize)
        monkeypatch.setattr(loo, "_confirm_ctas_zcta_enrichment", truncate_zcta_before_ctas)
        async with phases.phased_transaction(conn, isolation="repeatable_read"):
            descriptor = await search.prepare_network_geo_search(conn, copy_target, layout)
        assert descriptor is not None
        assert "provider_facts_populated" not in descriptor
        assert "zip5_valid_populated" not in descriptor
        geo_table = f'"{copy_target.schema_name}".{search.TABLE}'
        zip_flags = [entry["zip5_valid"] for entry in await conn.fetch(f"SELECT zip5_valid FROM {geo_table}")]
        assert zip_flags and all(zip_flags)
    finally:
        await probe.close()

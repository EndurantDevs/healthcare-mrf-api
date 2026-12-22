# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit and PostgreSQL tests for snapshot-pinned partial replacement copying."""

from __future__ import annotations

import asyncio
import importlib
import itertools
import json
import os
from dataclasses import dataclass
from typing import Any
from uuid import uuid4

import pytest
from sqlalchemy import MetaData, text

from db.models.entity_address_unified import EntityAddressUnified
from process import address_corroboration_parallel_io as parallel_io
from process import entity_address_replacement as replacement
from process import entity_address_result_generation as result_generation
from process import provider_directory_generic_source_policy as source_policy
from tests.ptg2_v4_stale_metadata_postgres_support import database_for_dsn
from tests.test_entity_address_snapshot_stage_postgres import _native_test_connection

native = importlib.import_module("process.entity_address_unified")


def _resolve_test_dsn() -> str:
    dsn = os.getenv("NETWORK_REGISTRY_TEST_DSN", "").strip()
    if dsn:
        return dsn
    native_dsn, _ = _native_test_connection()
    return native_dsn


async def _connect_test_schema(monkeypatch: pytest.MonkeyPatch):
    database = database_for_dsn(_resolve_test_dsn())
    await database.connect()
    schema = f"test_rep_copy_{uuid4().hex[:10]}"
    await database.status(f"CREATE SCHEMA {schema}")
    monkeypatch.setattr(native, "db", database)
    return database, schema


async def _create_unified_table(database: Any, schema: str, table_name: str, *, include_logits: bool = True) -> None:
    local_meta = MetaData()
    table_copy = EntityAddressUnified.__table__.to_metadata(local_meta, schema=schema, name=table_name)
    async with database.engine.begin() as conn:
        await conn.execute(text(f"SET search_path TO {schema}, public"))
        await conn.run_sync(table_copy.create)
    if include_logits:
        await database.status(f'ALTER TABLE "{schema}"."{table_name}" ADD COLUMN payer_positive_logits jsonb')


async def _seed_unified_rows(
    database: Any,
    schema: str,
    table_name: str,
    *,
    key_prefix: str,
    count: int,
    start_index: int = 0,
    pad_bytes: int = 2400,
    include_logits: bool = True,
) -> None:
    if count <= 0:
        return
    filler = "x" * pad_bytes
    logits_col = ", payer_positive_logits" if include_logits else ""
    logits_val = f", jsonb_build_object('p', g, 'pad', '{filler}')" if include_logits else ""
    await database.status(
        f"""
        INSERT INTO "{schema}"."{table_name}" (
            entity_type, entity_id, npi, location_key, checksum, type,
            taxonomy_array, plans_network_array, procedures_array, medications_array,
            first_line, city_name, state_name, postal_code, formatted_address,
            source_record_ids{logits_col}
        )
        SELECT
            'npi',
            (1000000000 + g)::text,
            1000000000 + g,
            '{key_prefix}_' || lpad(g::text, 6, '0'),
            (100000 + g)::bigint,
            'practice',
            ARRAY[1], ARRAY[2], ARRAY[3], ARRAY[4],
            (100 + g)::text || ' Main St',
            'Austin', 'TX', '78701',
            '{filler}' || g::text,
            ARRAY['provider_directory_fhir:src:' || g::text]{logits_val}
          FROM generate_series(CAST(:start_i AS integer), CAST(:end_i AS integer)) AS g
        """,
        start_i=start_index,
        end_i=start_index + count - 1,
    )


async def _fetch_all_columns_snapshot(
    database: Any,
    schema: str,
    table_name: str,
    *,
    include_logits: bool = True,
) -> list[tuple[Any, ...]]:
    """Fetch every projected replacement column ordered by location_key for full-row parity checks."""
    columns = replacement.address_copy_columns(include_payer_logits=include_logits)
    select_exprs = ", ".join(f"{col}::text" if col == "payer_positive_logits" else col for col in columns)
    rows = await database.all(f'SELECT {select_exprs} FROM "{schema}"."{table_name}" ORDER BY location_key')
    return [tuple(row) for row in rows]


def _collect_plan_nodes(plan_node: dict[str, Any]) -> list[dict[str, Any]]:
    nodes = [plan_node]
    for child in plan_node.get("Plans", []):
        nodes.extend(_collect_plan_nodes(child))
    return nodes


def test_unaffected_copy_plan_hash_budget_and_gates():
    """Plan selection caps worst-case PG hash RAM at 6 GiB, enforces index/memoize guards, and bounds admission."""
    medium = replacement.build_unaffected_copy_plan(
        7_500_000, requested_workers=4, is_admitted=False, is_parallel_worker=True
    )
    medium_map = dict(medium.statement_settings)
    assert medium.mode == "hash" and medium.worker_limit == 4
    assert medium_map["work_mem"] == "512MB" and medium_map["hash_mem_multiplier"] == "2"

    # At 9M keys, hash_mem_multiplier=4 gives 2 GiB/worker, so 6 GiB total caps concurrency at 3 (not 4 or 5).
    large_hash = replacement.build_unaffected_copy_plan(
        9_000_000, requested_workers=6, is_admitted=False, is_parallel_worker=True
    )
    assert large_hash.mode == "hash" and large_hash.worker_limit == 3
    assert dict(large_hash.statement_settings)["hash_mem_multiplier"] == "4"

    huge = replacement.build_unaffected_copy_plan(
        25_000_000, requested_workers=4, is_admitted=False, is_parallel_worker=True, has_affected_index=True
    )
    huge_map = dict(huge.statement_settings)
    assert huge.mode == "nestloop" and huge_map["enable_hashjoin"] == "off" and huge_map["enable_memoize"] == "off"

    # Missing index on affected table refuses nestloop and falls back to hash mode.
    huge_unindexed = replacement.build_unaffected_copy_plan(
        25_000_000, requested_workers=4, is_admitted=False, is_parallel_worker=True, has_affected_index=False
    )
    assert huge_unindexed.mode == "hash" and huge_unindexed.worker_limit == 3

    admitted_small = replacement.build_unaffected_copy_plan(
        3_000_000, requested_workers=4, is_admitted=True, is_parallel_worker=False
    )
    admitted_large = replacement.build_unaffected_copy_plan(
        7_500_000, requested_workers=4, is_admitted=True, is_parallel_worker=False
    )
    assert admitted_small.mode == "hash" and "work_mem" not in dict(admitted_small.statement_settings)
    assert admitted_large.mode == "nestloop" and dict(admitted_large.statement_settings)["enable_memoize"] == "off"


def test_validate_ctid_ranges_and_lowercase_identifiers():
    """Strictly monotonic unbounded ranges and canonical lowercase identifiers are enforced."""
    replacement._validate_ctid_ranges([(None, None)])
    replacement._validate_ctid_ranges([(None, 10), (10, 20), (20, None)])
    for bad_ranges in (
        [],
        [(0, 10), (10, None)],
        [(None, 10), (10, 20)],
        [(None, 10), (12, None)],
        [(None, 10), (10, 5), (5, None)],
        [(None, 0), (0, None)],
    ):
        with pytest.raises(RuntimeError):
            replacement._validate_ctid_ranges(bad_ranges)
    bad_req = replacement.ReplacementComposeRequest("mrf", "LiveMixed", "stg", "rep", "aff", 0, False, False)
    with pytest.raises(ValueError, match="lowercase"):
        replacement._validate_request_identifiers(bad_req)


@pytest.mark.asyncio
async def test_parallel_copy_blocks_source_policy_and_admission(monkeypatch: pytest.MonkeyPatch):
    """Active source_policy (_FACTORY/_PUBLISHER/_OWNER) or _ADMISSION forces sequential fallback."""
    database, schema = await _connect_test_schema(monkeypatch)
    try:
        assert replacement._can_use_parallel_copy(native) is True
        for var in (source_policy._FACTORY, source_policy._PUBLISHER, source_policy._OWNER):
            token = var.set(object())
            try:
                assert replacement._can_use_parallel_copy(native) is False
            finally:
                var.reset(token)
        admitted_token = native.preparation_admission._ADMISSION.set(object())
        try:
            assert replacement._can_use_parallel_copy(native) is False
        finally:
            native.preparation_admission._ADMISSION.reset(admitted_token)
    finally:
        await database.status(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await database.disconnect()


@dataclass(frozen=True)
class _ParityScenario:
    case_name: str
    live_count: int
    affected_slice: tuple[int, int]
    stage_count: int
    pad_bytes: int
    logits_flags: tuple[bool, bool] = (True, True)
    expected_mode_prefix: str = "parallel_ctid_"


async def _seed_parity_tables(
    database: Any,
    schema: str,
    scenario: _ParityScenario,
) -> tuple[str, str, str, str, str, int]:
    """Create and seed live, stage, affected, and replacement tables for one parity scenario."""
    has_live_logits, has_stage_logits = scenario.logits_flags
    case_name = scenario.case_name
    live_tbl, stage_tbl, affected_tbl = f"live_{case_name}", f"stage_{case_name}", f"affected_{case_name}"
    seq_rep, par_rep = f"rep_seq_{case_name}", f"rep_par_{case_name}"
    await _create_unified_table(database, schema, live_tbl, include_logits=has_live_logits)
    await _create_unified_table(database, schema, stage_tbl, include_logits=has_stage_logits)
    await _seed_unified_rows(
        database,
        schema,
        live_tbl,
        key_prefix="loc",
        count=scenario.live_count,
        pad_bytes=scenario.pad_bytes,
        include_logits=has_live_logits,
    )
    await _seed_unified_rows(
        database,
        schema,
        stage_tbl,
        key_prefix="stg",
        count=scenario.stage_count,
        pad_bytes=scenario.pad_bytes,
        include_logits=has_stage_logits,
    )
    await database.status(f'CREATE UNLOGGED TABLE "{schema}"."{affected_tbl}" (location_key varchar NOT NULL)')
    aff_start, aff_end = scenario.affected_slice
    if aff_end > aff_start:
        await database.status(
            f'INSERT INTO "{schema}"."{affected_tbl}" (location_key) '
            "SELECT 'loc_' || lpad(g::text, 6, '0') "
            "FROM generate_series(CAST(:s AS integer), CAST(:e AS integer)) AS g",
            s=aff_start,
            e=aff_end - 1,
        )
    await database.status(f'CREATE UNIQUE INDEX ON "{schema}"."{affected_tbl}" (location_key)')
    await database.status(f'ANALYZE "{schema}"."{live_tbl}";')
    await database.status(f'ANALYZE "{schema}"."{affected_tbl}";')
    affected_total = int(await database.scalar(f'SELECT COUNT(*) FROM "{schema}"."{affected_tbl}"') or 0)
    for target_tbl in (seq_rep, par_rep):
        await database.status(
            replacement.create_replacement_stage_sql(schema, replacement_stage_table=target_tbl, stage_table=stage_tbl)
        )
        if has_live_logits and not has_stage_logits:
            await database.status(f'ALTER TABLE "{schema}"."{target_tbl}" ADD COLUMN payer_positive_logits jsonb')
    return live_tbl, stage_tbl, affected_tbl, seq_rep, par_rep, affected_total


async def _run_parity_case(
    database: Any,
    schema: str,
    monkeypatch: pytest.MonkeyPatch,
    scenario: _ParityScenario,
) -> None:
    """Assert full-column parity between sequential and parallel ctid replacement copies."""
    has_live_logits, has_stage_logits = scenario.logits_flags
    live_tbl, stage_tbl, affected_tbl, seq_rep, par_rep, affected_total = await _seed_parity_tables(
        database, schema, scenario
    )
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_REPLACEMENT_COPY_MIN_PAGES", "1")
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_REPLACEMENT_COPY_WORKERS", "1")
    seq_context_by_key: dict[str, Any] = {}
    seq_counts = await replacement.compose_replacement_stage_rows(
        native,
        replacement.ReplacementComposeRequest(
            schema, live_tbl, stage_tbl, seq_rep, affected_tbl, affected_total, has_live_logits, has_stage_logits
        ),
        context=seq_context_by_key,
    )
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_REPLACEMENT_COPY_WORKERS", "4")
    par_context_by_key: dict[str, Any] = {}
    par_counts = await replacement.compose_replacement_stage_rows(
        native,
        replacement.ReplacementComposeRequest(
            schema, live_tbl, stage_tbl, par_rep, affected_tbl, affected_total, has_live_logits, has_stage_logits
        ),
        context=par_context_by_key,
    )
    assert par_counts == seq_counts
    has_any_logits = has_live_logits or has_stage_logits
    assert await _fetch_all_columns_snapshot(
        database, schema, par_rep, include_logits=has_any_logits
    ) == await _fetch_all_columns_snapshot(database, schema, seq_rep, include_logits=has_any_logits)
    assert par_context_by_key["partial_provider_directory_replacement_copy_mode"].startswith(
        scenario.expected_mode_prefix
    )
    timings = par_context_by_key["phase_timings"]
    live_timing = timings["entity-address-unified copying unaffected live rows"]
    stage_timing = timings["entity-address-unified copying affected stage rows"]
    assert live_timing["rows"] == par_counts[0] and stage_timing["rows"] == par_counts[1]
    assert live_timing["last_finished_at"] <= stage_timing["last_finished_at"]


@pytest.mark.asyncio
async def test_parallel_replacement_full_column_parity(monkeypatch: pytest.MonkeyPatch):
    """Parallel ctid replacement matches sequential output across all columns and edge cases."""
    database, schema = await _connect_test_schema(monkeypatch)
    try:
        for scenario in (
            _ParityScenario("mixed", 180, (40, 95), 60, 2400),
            _ParityScenario("empty_aff", 90, (0, 0), 20, 2400),
            _ParityScenario("all_aff", 60, (0, 60), 15, 2400),
            _ParityScenario("single_page", 4, (1, 3), 2, 40),
            _ParityScenario("zero_pages", 0, (0, 0), 0, 40, expected_mode_prefix="sequential_"),
            _ParityScenario("live_logits_only", 60, (10, 25), 12, 800, logits_flags=(True, False)),
            _ParityScenario("stage_logits_only", 60, (10, 25), 12, 800, logits_flags=(False, True)),
        ):
            await _run_parity_case(database, schema, monkeypatch, scenario)
    finally:
        await database.status(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await database.disconnect()


async def _assert_explain_plan_shape(
    raw_conn: Any,
    schema: str,
    sql: str,
    plan_cfg: replacement.UnaffectedCopyPlan,
    *,
    expected_join: str,
    expected_live_scan: str,
) -> None:
    async with raw_conn.transaction():
        for key, value in plan_cfg.statement_settings:
            await raw_conn.execute("SELECT pg_catalog.set_config($1, $2, true)", key, value)
        raw_json = await raw_conn.fetchval(f"EXPLAIN (ANALYZE, FORMAT JSON) {sql}")
        await raw_conn.execute(f'TRUNCATE TABLE "{schema}"."rep_plan"')
    parsed_plan = raw_json if isinstance(raw_json, list) else json.loads(raw_json)
    nodes = _collect_plan_nodes(parsed_plan[0]["Plan"])
    node_types = {node["Node Type"] for node in nodes}
    assert "Merge Join" not in node_types
    assert expected_join in node_types
    live_scans = [node for node in nodes if node.get("Relation Name") == "live_plan"]
    assert live_scans and all(node["Node Type"] == expected_live_scan for node in live_scans)
    if plan_cfg.mode == "hash":
        hash_nodes = [node for node in nodes if node["Node Type"] == "Hash"]
        assert hash_nodes and all(int(node.get("Hash Batches", 0)) == 1 for node in hash_nodes)


async def _seed_plan_tables(database: Any, schema: str) -> None:
    """Seed multi-page live and affected tables for EXPLAIN plan verification."""
    await _create_unified_table(database, schema, "live_plan")
    await _create_unified_table(database, schema, "stage_plan")
    await _seed_unified_rows(database, schema, "live_plan", key_prefix="loc", count=1500, pad_bytes=200)
    await database.status(f'CREATE UNLOGGED TABLE "{schema}"."aff_plan" (location_key varchar NOT NULL)')
    await database.status(
        f'INSERT INTO "{schema}"."aff_plan" (location_key) '
        "SELECT 'loc_' || lpad(g::text, 6, '0') FROM generate_series(10, 299) AS g"
    )
    await database.status(f'CREATE UNIQUE INDEX ON "{schema}"."aff_plan" (location_key)')
    await database.status(f'ANALYZE "{schema}"."live_plan";')
    await database.status(f'ANALYZE "{schema}"."aff_plan";')
    await database.status(
        replacement.create_replacement_stage_sql(schema, replacement_stage_table="rep_plan", stage_table="stage_plan")
    )


@pytest.mark.asyncio
async def test_replacement_copy_plans_tid_scan_and_modes(monkeypatch: pytest.MonkeyPatch):
    """EXPLAIN (ANALYZE, FORMAT JSON) confirms Tid/Seq Scan, zero Merge Join, and Batches=1 in hash mode."""
    database, schema = await _connect_test_schema(monkeypatch)
    try:
        await _seed_plan_tables(database, schema)
        ctid_sql = replacement.copy_unaffected_rows_by_location_sql(
            schema,
            live_table="live_plan",
            target_stage_table="rep_plan",
            affected_location_table="aff_plan",
            include_payer_logits=True,
            ctid_predicate=parallel_io.ctid_predicate_sql("live", 5, 20),
        )
        seq_sql = replacement.copy_unaffected_rows_by_location_sql(
            schema,
            live_table="live_plan",
            target_stage_table="rep_plan",
            affected_location_table="aff_plan",
            include_payer_logits=True,
        )
        hash_plan = replacement.build_unaffected_copy_plan(
            290, requested_workers=4, is_admitted=False, is_parallel_worker=True
        )
        seq_hash_plan = replacement.build_unaffected_copy_plan(
            290, requested_workers=1, is_admitted=False, is_parallel_worker=False
        )
        nl_plan = replacement.build_unaffected_copy_plan(
            25_000_000, requested_workers=4, is_admitted=False, is_parallel_worker=True
        )
        async with database.acquire_driver() as raw_conn:
            await _assert_explain_plan_shape(
                raw_conn, schema, ctid_sql, hash_plan, expected_join="Hash Join", expected_live_scan="Tid Range Scan"
            )
            await _assert_explain_plan_shape(
                raw_conn, schema, seq_sql, seq_hash_plan, expected_join="Hash Join", expected_live_scan="Seq Scan"
            )
            await _assert_explain_plan_shape(
                raw_conn, schema, ctid_sql, nl_plan, expected_join="Nested Loop", expected_live_scan="Tid Range Scan"
            )
    finally:
        await database.status(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await database.disconnect()


@pytest.mark.asyncio
async def test_replacement_inherited_and_small_pool_fallback(monkeypatch: pytest.MonkeyPatch):
    """Inherited heaps and tight pools cleanly fall back to guarded sequential copying."""
    database, schema = await _connect_test_schema(monkeypatch)
    try:
        await _create_unified_table(database, schema, "live_inh")
        await database.status(f'CREATE TABLE "{schema}"."live_inh_child" () INHERITS ("{schema}"."live_inh")')
        await _create_unified_table(database, schema, "stage_inh")
        await _seed_unified_rows(database, schema, "live_inh", key_prefix="loc", count=40, pad_bytes=800)
        await _seed_unified_rows(database, schema, "stage_inh", key_prefix="stg", count=5, pad_bytes=800)
        await database.status(f'CREATE UNLOGGED TABLE "{schema}"."aff_inh" (location_key varchar NOT NULL)')
        await database.status(
            replacement.create_replacement_stage_sql(schema, replacement_stage_table="rep_inh", stage_table="stage_inh")
        )
        monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_REPLACEMENT_COPY_MIN_PAGES", "1")
        monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_REPLACEMENT_COPY_WORKERS", "4")
        inh_context_by_key: dict[str, Any] = {}
        counts = await replacement.compose_replacement_stage_rows(
            native,
            replacement.ReplacementComposeRequest(schema, "live_inh", "stage_inh", "rep_inh", "aff_inh", 0, True, True),
            context=inh_context_by_key,
        )
        assert counts == (40, 5)
        assert inh_context_by_key["partial_provider_directory_replacement_copy_mode"] == "sequential_hash"

        await _create_unified_table(database, schema, "live_pool")
        await _seed_unified_rows(database, schema, "live_pool", key_prefix="loc", count=40, pad_bytes=800)
        await database.status(
            replacement.create_replacement_stage_sql(
                schema, replacement_stage_table="rep_pool", stage_table="stage_inh"
            )
        )
        monkeypatch.setattr(parallel_io, "_available_pool_connections", lambda _db: 2)
        pool_context_by_key: dict[str, Any] = {}
        assert await replacement.compose_replacement_stage_rows(
            native,
            replacement.ReplacementComposeRequest(
                schema, "live_pool", "stage_inh", "rep_pool", "aff_inh", 0, True, True
            ),
            context=pool_context_by_key,
        ) == (40, 5)
        assert pool_context_by_key["partial_provider_directory_replacement_copy_mode"] == "sequential_hash"
    finally:
        await database.status(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await database.disconnect()


async def _seed_generation_fence_tables(database: Any, schema: str) -> replacement.LiveGenerationToken:
    """Seed minimal replacement tables and a singleton result-generation table for drift tests."""
    await _create_unified_table(database, schema, "live_gen")
    await _create_unified_table(database, schema, "stage_gen")
    await _seed_unified_rows(database, schema, "live_gen", key_prefix="loc", count=40, pad_bytes=800)
    await database.status(f'CREATE UNLOGGED TABLE "{schema}"."aff_gen" (location_key varchar NOT NULL)')
    await database.status(
        replacement.create_replacement_stage_sql(schema, replacement_stage_table="rep_gen", stage_table="stage_gen")
    )
    gen_tbl = result_generation.TABLE_NAME
    await database.status(
        f'CREATE TABLE "{schema}"."{gen_tbl}" ('
        "singleton boolean PRIMARY KEY, local_lineage_id uuid NOT NULL, local_generation bigint NOT NULL, "
        "origin_lineage_id uuid, origin_generation bigint, published_at timestamptz)"
    )
    lineage_id, origin_id = str(uuid4()), str(uuid4())
    await database.status(
        f'INSERT INTO "{schema}"."{gen_tbl}" '
        "(singleton, local_lineage_id, local_generation, origin_lineage_id, origin_generation, published_at) "
        "VALUES (TRUE, CAST(:lineage AS uuid), 7, CAST(:origin AS uuid), 3, '2026-12-22T12:00:00+00:00'::timestamptz)",
        lineage=lineage_id,
        origin=origin_id,
    )
    token = await replacement.read_live_generation_token(database, schema)
    assert token == replacement.LiveGenerationToken(lineage_id, 7, origin_id, 3, "2026-12-22T12:00:00.000000Z")
    return token


@pytest.mark.asyncio
async def test_replacement_live_generation_fence_rejects_drift(monkeypatch: pytest.MonkeyPatch):
    """Local publish drift, tracked snapshot adoption drift, and mid-copy drift all fail closed."""
    database, schema = await _connect_test_schema(monkeypatch)
    try:
        current = await _seed_generation_fence_tables(database, schema)
        stale_local = replacement.LiveGenerationToken(
            current.local_lineage_id, 6, current.origin_lineage_id, current.origin_generation, current.published_at
        )
        stale_adoption = replacement.LiveGenerationToken(
            current.local_lineage_id, 7, str(uuid4()), 2, "2026-12-22T11:00:00.000000Z"
        )
        monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_REPLACEMENT_COPY_MIN_PAGES", "1")
        for expected_token in (stale_local, stale_adoption):
            for workers in ("4", "1"):
                monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_REPLACEMENT_COPY_WORKERS", workers)
                with pytest.raises(RuntimeError, match="entity_address_replacement_live_generation_changed"):
                    await replacement.compose_replacement_stage_rows(
                        native,
                        replacement.ReplacementComposeRequest(
                            schema, "live_gen", "stage_gen", "rep_gen", "aff_gen", 0, True, True, expected_token
                        ),
                        context={},
                    )

        # Mid-copy adoption during sequential unaffected copy is caught by the post-unaffected fence.
        orig_tuned = native.preparation_admission.tuned_status
        gen_tbl = result_generation.TABLE_NAME

        async def _adopt_during_copy(statement: str, **kwargs):
            rowcount = await orig_tuned(statement, **kwargs)
            await database.status(f'UPDATE "{schema}"."{gen_tbl}" SET origin_generation = 4 WHERE singleton IS TRUE')
            return rowcount

        with monkeypatch.context() as mp:
            mp.setenv("HLTHPRT_ENTITY_ADDRESS_REPLACEMENT_COPY_WORKERS", "1")
            mp.setattr(native.preparation_admission, "tuned_status", _adopt_during_copy)
            with pytest.raises(RuntimeError, match="entity_address_replacement_live_generation_changed"):
                await replacement.compose_replacement_stage_rows(
                    native,
                    replacement.ReplacementComposeRequest(
                        schema, "live_gen", "stage_gen", "rep_gen", "aff_gen", 0, True, True, current
                    ),
                    context={},
                )
    finally:
        await database.status(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await database.disconnect()


async def _run_injected_abort(
    database: Any,
    schema: str,
    monkeypatch: pytest.MonkeyPatch,
    *,
    suffix: str,
    failure_exc: BaseException,
) -> None:
    """Verify worker error or cancellation drains siblings, drops partial heap, and preserves live."""
    live_tbl, stage_tbl, aff_tbl, rep_tbl = (
        f"live_{suffix}",
        f"stage_{suffix}",
        f"aff_{suffix}",
        f"rep_{suffix}",
    )
    await _create_unified_table(database, schema, live_tbl)
    await _create_unified_table(database, schema, stage_tbl)
    await _seed_unified_rows(database, schema, live_tbl, key_prefix="loc", count=140, pad_bytes=2400)
    await _seed_unified_rows(database, schema, stage_tbl, key_prefix="stg", count=10, pad_bytes=2400)
    await database.status(f'CREATE UNLOGGED TABLE "{schema}"."{aff_tbl}" (location_key varchar NOT NULL)')
    await database.status(f'CREATE UNIQUE INDEX ON "{schema}"."{aff_tbl}" (location_key)')
    await database.status(
        replacement.create_replacement_stage_sql(schema, replacement_stage_table=rep_tbl, stage_table=stage_tbl)
    )
    live_before = await _fetch_all_columns_snapshot(database, schema, live_tbl)

    orig_worker = replacement._run_snapshot_insert_worker
    first_committed = asyncio.Event()
    worker_sequence = itertools.count(1)

    async def _flaky_worker(db_arg, insert_sql, snapshot_id, statement_settings, semaphore, limits):
        if next(worker_sequence) == 1:
            inserted = await orig_worker(db_arg, insert_sql, snapshot_id, statement_settings, semaphore, limits)
            first_committed.set()
            return inserted
        await first_committed.wait()
        raise failure_exc

    with monkeypatch.context() as mp:
        mp.setattr(replacement, "_run_snapshot_insert_worker", _flaky_worker)
        mp.setenv("HLTHPRT_ENTITY_ADDRESS_REPLACEMENT_COPY_MIN_PAGES", "1")
        mp.setenv("HLTHPRT_ENTITY_ADDRESS_REPLACEMENT_COPY_WORKERS", "4")
        with pytest.raises(type(failure_exc)):
            await replacement.compose_replacement_stage_rows(
                native,
                replacement.ReplacementComposeRequest(schema, live_tbl, stage_tbl, rep_tbl, aff_tbl, 0, True, True),
                context={},
            )
    assert await database.scalar("SELECT to_regclass(:rel) IS NOT NULL", rel=f"{schema}.{rep_tbl}") is False
    assert await _fetch_all_columns_snapshot(database, schema, live_tbl) == live_before


@pytest.mark.asyncio
async def test_parallel_replacement_abort_drops_partial_heap(monkeypatch: pytest.MonkeyPatch):
    """Mid-copy worker RuntimeError and CancelledError both drain siblings and drop the partial heap."""
    database, schema = await _connect_test_schema(monkeypatch)
    try:
        await _run_injected_abort(
            database, schema, monkeypatch, suffix="err", failure_exc=RuntimeError("injected_worker_copy_crash")
        )
        await _run_injected_abort(database, schema, monkeypatch, suffix="cancel", failure_exc=asyncio.CancelledError())
    finally:
        await database.status(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await database.disconnect()

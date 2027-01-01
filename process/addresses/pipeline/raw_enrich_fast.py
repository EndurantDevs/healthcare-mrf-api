# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Append-only CTID-sharded raw stage enrichment avoiding random UPDATE heap bloat."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any
from uuid import uuid4

from process import address_corroboration_parallel_io as parallel_io
from process import address_corroboration_scoring as scoring
from process import entity_address_batch as address_batches
from process import entity_address_post_stage_fast as post_stage_fast
from process.addresses.compat import unified_module, unified_override
from process.addresses.pipeline.enrichment_sql import RawEnrichShardSpec, enrich_raw_insert_shard_sql
from process.addresses.pipeline.state import PipelineRunState
from process.addresses.runtime import record_phase_timing
from process.ext import address_alias_sql
from process.live_progress import enqueue_live_progress as default_enqueue_live_progress
from process.uhc_flex_practitioner_async_safety import drain_operation

_DEFAULT_RAW_ENRICH_MIN_PAGES = 256
_RAW_ENRICH_LOCK_TIMEOUT = "30s"
_RAW_ENRICH_MAX_WORKERS = 16


@dataclass(frozen=True)
class _RawEnrichPlan:
    db_schema: str
    raw_table: str
    target_table: str
    raw_columns: tuple[str, ...]
    snap_id: str
    archive_available: bool
    is_address_canon_available: bool
    has_evidence_alias_match: bool | None
    evidence_shards: int | None
    alias_generation: int | None


@dataclass(frozen=True)
class _RawEnrichSwapRequest:
    state: PipelineRunState
    raw_table: str
    target_table: str
    raw_columns: tuple[str, ...]
    total_pages: int
    enrich_shards: int
    worker_budget: int
    has_evidence_alias_match: bool
    evidence_shards: int | None


async def _probe_raw_enrich_target(
    database: Any,
    db_schema: str,
    raw_table: str,
) -> tuple[tuple[str, ...], int] | None:
    """Confirm raw_table is an unlogged, index-free heap above the CTID shard threshold."""
    async with database.acquire_driver() as conn:
        meta = await conn.fetchrow(
            """
            SELECT c.relkind::text AS relkind,
                   c.relpersistence::text AS persistence,
                   GREATEST(0, pg_relation_size(c.oid) / current_setting('block_size')::bigint) AS pages,
                   (SELECT count(*) FROM pg_catalog.pg_indexes
                     WHERE schemaname = $1 AND tablename = $2) AS idx_count,
                   (SELECT array_agg(column_name::text ORDER BY ordinal_position)
                      FROM information_schema.columns
                     WHERE table_schema = $1 AND table_name = $2) AS col_names
              FROM pg_catalog.pg_class AS c
              JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
             WHERE n.nspname = $1 AND c.relname = $2
            """,
            db_schema,
            raw_table,
        )
    if (
        not meta
        or meta["relkind"] != "r"
        or meta["persistence"] != "u"
        or int(meta["idx_count"] or 0) != 0
        or int(meta["pages"] or 0) < max(1, int(_DEFAULT_RAW_ENRICH_MIN_PAGES))
    ):
        return None
    col_names = tuple(meta["col_names"] or ())
    return (col_names, int(meta["pages"])) if col_names else None


async def _read_snapshot_alias_generation(
    coord_conn: Any,
    db_schema: str,
    *,
    is_address_canon_available: bool,
) -> int | None:
    if not is_address_canon_available:
        return None
    value = await coord_conn.fetchval(
        f'SELECT generation FROM "{db_schema}"."{address_alias_sql.ADDRESS_ALIAS_STATE_TABLE}" WHERE singleton = true'
    )
    return int(value) if value is not None else None


async def _run_raw_enrich_worker(
    database: Any,
    plan: _RawEnrichPlan,
    page_range: tuple[int | None, int | None],
    semaphore: asyncio.Semaphore,
) -> int:
    pred = parallel_io.ctid_predicate_sql("r", page_range[0], page_range[1])
    insert_sql = enrich_raw_insert_shard_sql(
        RawEnrichShardSpec(
            db_schema=plan.db_schema,
            raw_table=plan.raw_table,
            target_table=plan.target_table,
            raw_columns=plan.raw_columns,
            archive_available=plan.archive_available,
            is_address_canon_available=plan.is_address_canon_available,
            has_evidence_alias_match=plan.has_evidence_alias_match,
            ctid_predicate=pred,
            evidence_shards=plan.evidence_shards,
            alias_generation=plan.alias_generation,
        )
    )
    async with semaphore:
        async with database.acquire_driver() as worker_conn:
            async with worker_conn.transaction(isolation="repeatable_read"):
                await worker_conn.execute(f"SET TRANSACTION SNAPSHOT '{plan.snap_id}'")
                await worker_conn.execute(f"SET LOCAL lock_timeout = '{_RAW_ENRICH_LOCK_TIMEOUT}'")
                await worker_conn.execute("SET LOCAL synchronous_commit = off")
                await worker_conn.execute("SET LOCAL work_mem = '256MB'")
                await worker_conn.execute("SET LOCAL max_parallel_workers_per_gather = 0")
                await worker_conn.execute("SET LOCAL jit = off")
                status = await worker_conn.execute(insert_sql)
                return parallel_io.parse_insert_count(status)


async def _execute_raw_enrich_shards(
    database: Any,
    plan: _RawEnrichPlan,
    page_ranges: Sequence[tuple[int | None, int | None]],
    *,
    worker_budget: int,
    run_id: str | None,
) -> int:
    enqueue_progress = unified_override("enqueue_live_progress", default_enqueue_live_progress)
    semaphore = asyncio.Semaphore(max(1, min(worker_budget, len(page_ranges))))
    progress_lock = asyncio.Lock()
    completed = {"done": 0}
    total_shards = len(page_ranges)
    if run_id:
        enqueue_progress(
            run_id=run_id,
            importer="entity-address-unified",
            status="running",
            phase="entity-address-unified enriching raw",
            unit="shards",
            done=0,
            total=total_shards,
            message=f"enriching {total_shards} ctid raw shards",
        )

    async def _run_one(page_range: tuple[int | None, int | None]) -> int:
        count = await _run_raw_enrich_worker(database, plan, page_range, semaphore)
        if run_id:
            async with progress_lock:
                completed["done"] += 1
                enqueue_progress(
                    run_id=run_id,
                    importer="entity-address-unified",
                    status="running",
                    phase="entity-address-unified enriching raw",
                    unit="shards",
                    done=completed["done"],
                    total=total_shards,
                    message=f"enriched {completed['done']}/{total_shards} raw shards",
                )
        return count

    counts = await address_batches.gather(*(_run_one(page_range) for page_range in page_ranges))
    return sum(int(count) for count in counts)


async def _drop_scratch_raw_table(database: Any, db_schema: str, table_name: str) -> None:
    async with database.acquire_driver() as conn:
        await conn.execute(f"DROP TABLE IF EXISTS {db_schema}.{table_name}")


async def _open_snapshot_plan(coord_conn: Any, req: _RawEnrichSwapRequest) -> tuple[_RawEnrichPlan, int]:
    """Lock the raw heap, export the MVCC snapshot, and compute exact row count and alias generation."""
    state = req.state
    await coord_conn.execute(parallel_io._DISABLE_COORDINATOR_TIMEOUTS_SQL)
    await coord_conn.execute(f"SET LOCAL lock_timeout = '{_RAW_ENRICH_LOCK_TIMEOUT}'")
    await coord_conn.execute(f"LOCK TABLE {state.db_schema}.{req.raw_table} IN SHARE ROW EXCLUSIVE MODE NOWAIT")
    if state.is_address_canon_available:
        await coord_conn.execute(
            f'LOCK TABLE "{state.db_schema}"."{address_alias_sql.ADDRESS_ALIAS_STATE_TABLE}" IN ACCESS SHARE MODE'
        )
    snap_id = str(await coord_conn.fetchval("SELECT pg_export_snapshot()") or "")
    if not parallel_io._SNAPSHOT_ID_RE.fullmatch(snap_id):
        raise RuntimeError(f"Invalid PostgreSQL exported snapshot identifier: {snap_id!r}")
    alias_generation = await _read_snapshot_alias_generation(
        coord_conn, state.db_schema, is_address_canon_available=state.is_address_canon_available
    )
    await coord_conn.execute("SET LOCAL max_parallel_workers_per_gather = 8")
    await coord_conn.execute("SET LOCAL jit = off")
    expected_rows = int(await coord_conn.fetchval(f"SELECT COUNT(*) FROM {state.db_schema}.{req.raw_table}") or 0)
    plan = _RawEnrichPlan(
        db_schema=state.db_schema,
        raw_table=req.raw_table,
        target_table=req.target_table,
        raw_columns=req.raw_columns,
        snap_id=snap_id,
        archive_available=state.available_relation_map.get("address_archive_v2", False),
        is_address_canon_available=state.is_address_canon_available,
        has_evidence_alias_match=req.has_evidence_alias_match,
        evidence_shards=req.evidence_shards,
        alias_generation=alias_generation,
    )
    return plan, expected_rows


async def _run_locked_append_only_swap(database: Any, req: _RawEnrichSwapRequest) -> int:
    """Stream CTID-sharded enriched inserts under a pinned snapshot, verify row counts, and swap."""
    state = req.state
    async with database.acquire_driver() as coord_conn:
        async with coord_conn.transaction(isolation="repeatable_read"):
            plan, expected_rows = await _open_snapshot_plan(coord_conn, req)
            page_ranges = parallel_io.ctid_page_ranges(req.total_pages, max(int(req.enrich_shards), req.worker_budget))
            inserted_rows = await _execute_raw_enrich_shards(
                database,
                plan,
                page_ranges,
                worker_budget=req.worker_budget,
                run_id=state.run_id,
            )
            if inserted_rows != expected_rows:
                raise RuntimeError(
                    f"Append-only raw enrichment row count differs: expected {expected_rows}, inserted {inserted_rows}"
                )
            await coord_conn.execute(f"LOCK TABLE {state.db_schema}.{req.raw_table} IN ACCESS EXCLUSIVE MODE NOWAIT")
            await coord_conn.execute(f"DROP TABLE {state.db_schema}.{req.raw_table} RESTRICT")
            await coord_conn.execute(f"ALTER TABLE {state.db_schema}.{req.target_table} RENAME TO {req.raw_table}")
            return inserted_rows


async def _resolve_raw_enrich_setup(
    state: PipelineRunState,
    raw_table: str,
    enrich_concurrency: int,
) -> tuple[Any, tuple[str, ...], int, int] | None:
    native_mod = unified_module()
    if state.is_bounded_run or state.should_reuse_raw_stage or not post_stage_fast._can_use_fast_post_stage(native_mod):
        return None
    database = native_mod.db
    requested_workers = max(1, min(_RAW_ENRICH_MAX_WORKERS, int(enrich_concurrency)))
    worker_budget = min(
        parallel_io._pool_worker_budget(database, requested_workers),
        max(0, parallel_io._available_pool_connections(database) - 1),
    )
    if worker_budget < 1:
        return None
    scoring._validate_identifier(state.db_schema, "db_schema")
    scoring._validate_identifier(raw_table, "raw_table")
    probed = await _probe_raw_enrich_target(database, state.db_schema, raw_table)
    if probed is None:
        return None
    raw_columns, total_pages = probed
    return database, raw_columns, total_pages, worker_budget


async def has_enriched_raw_stage_append_only(
    state: PipelineRunState,
    raw_table: str,
    *,
    enrich_shards: int,
    enrich_concurrency: int,
    has_evidence_alias_match: bool,
    evidence_shards: int | None,
) -> bool:
    """Enrich an expendable unlogged raw heap via CTID-sharded append-only swap when eligible."""
    resolved = await _resolve_raw_enrich_setup(state, raw_table, enrich_concurrency)
    if resolved is None:
        return False
    database, raw_columns, total_pages, worker_budget = resolved
    target_table = f"raw_enr_{uuid4().hex[:12]}"
    started = time.monotonic()
    is_swapped = False
    try:
        async with database.acquire_driver() as setup_conn:
            await setup_conn.execute(
                f"CREATE UNLOGGED TABLE {state.db_schema}.{target_table} "
                f"(LIKE {state.db_schema}.{raw_table} INCLUDING ALL EXCLUDING INDEXES) "
                "WITH (autovacuum_enabled = false, toast.autovacuum_enabled = false);"
            )
        swap_req = _RawEnrichSwapRequest(
            state=state,
            raw_table=raw_table,
            target_table=target_table,
            raw_columns=raw_columns,
            total_pages=total_pages,
            enrich_shards=enrich_shards,
            worker_budget=worker_budget,
            has_evidence_alias_match=has_evidence_alias_match,
            evidence_shards=evidence_shards,
        )
        inserted_rows = await _run_locked_append_only_swap(database, swap_req)
        is_swapped = True
    finally:
        if not is_swapped:
            await drain_operation(
                _drop_scratch_raw_table(database, state.db_schema, target_table),
                preserve_cancellation=True,
            )
    state.context["raw_checksum_index_skipped"] = True
    unified_override("_record_phase_timing", record_phase_timing)(
        state.context,
        "entity-address-unified enriching raw",
        time.monotonic() - started,
        inserted_rows,
    )
    return True

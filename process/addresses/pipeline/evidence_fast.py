# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Parallel location_key-sorted evidence staging, overlap orchestration, and empty-bridge checks."""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass
from typing import Any

from db.models import (
    EntityAddressEvidence,
    EntityAddressMedicationBridge,
    EntityAddressNetworkBridge,
    EntityAddressPlanBridge,
    EntityAddressProcedureBridge,
)
from process import address_corroboration_parallel_io as parallel_io
from process import address_corroboration_scoring as scoring
from process import entity_address_candidate_preparation as candidate_preparation
from process import entity_address_post_stage_fast as post_stage_fast
from process.addresses.compat import unified_override
from process.addresses.runtime import record_phase_timing, sql_literal
from process.addresses.staging.stage_indexes import create_stage_indexes, ensure_stage_primary_key
from process.uhc_flex_practitioner_async_safety import drain_operation

_DEFAULT_PARALLEL_EVIDENCE_MIN_PAGES = 16
_DEFAULT_PARALLEL_EVIDENCE_SHARDS = 8
_DEFAULT_PARALLEL_EVIDENCE_WORKERS = 4
_EVIDENCE_LOCK_TIMEOUT = "30s"

_EVIDENCE_COLUMNS_SQL = """
    evidence_id,
    location_key,
    address_key,
    premise_key,
    archive_identity_version,
    entity_type,
    entity_id,
    npi,
    tin,
    source_id,
    source_record_key,
    source_run_id,
    source_snapshot_id,
    node_id,
    plan_id,
    network_id,
    ptg_plan_id,
    ptg_source_key,
    ptg_snapshot_id,
    market_type,
    address_role_id,
    location_confidence_id,
    address_precision,
    observed_at,
    last_seen_at,
    retired_at
"""


@dataclass(frozen=True)
class ParallelEvidencePlan:
    """Validated parameters for parallel hash-sharded evidence population."""

    db_schema: str
    evidence_stage_table: str
    raw_table: str
    source_run_id: str
    node_id: str | None
    shard_count: int = _DEFAULT_PARALLEL_EVIDENCE_SHARDS


def bridge_non_empty_probe_sql(db_schema: str, stage_table: str, model: Any) -> str | None:
    """Return a cheap EXISTS query that proves whether a support bridge can have any rows."""
    scoring._validate_identifier(db_schema, "db_schema")
    scoring._validate_identifier(stage_table, "stage_table")
    if model is EntityAddressPlanBridge:
        predicate = (
            "t.location_key IS NOT NULL "
            "AND t.aca_plan_array <> ARRAY[]::varchar[] "
            "AND COALESCE(CARDINALITY(t.aca_plan_array), 0) > 0"
        )
    elif model is EntityAddressNetworkBridge:
        predicate = (
            "t.location_key IS NOT NULL AND ("
            "(t.plans_network_array <> ARRAY[0]::int[] AND COALESCE(CARDINALITY(t.plans_network_array), 0) > 0) "
            "OR (t.aca_network_array <> ARRAY[]::varchar[] AND COALESCE(CARDINALITY(t.aca_network_array), 0) > 0))"
        )
    elif model is EntityAddressProcedureBridge:
        predicate = (
            "t.location_key IS NOT NULL AND t.npi IS NOT NULL "
            "AND t.procedures_array <> ARRAY[0]::int[] "
            "AND COALESCE(CARDINALITY(t.procedures_array), 0) > 0"
        )
    elif model is EntityAddressMedicationBridge:
        predicate = (
            "t.location_key IS NOT NULL AND t.npi IS NOT NULL "
            "AND t.medications_array <> ARRAY[0]::int[] "
            "AND COALESCE(CARDINALITY(t.medications_array), 0) > 0"
        )
    else:
        return None
    return f"SELECT EXISTS (SELECT 1 FROM {db_schema}.{stage_table} AS t WHERE {predicate} LIMIT 1);"


def evidence_bucket_expr(shard_count: int) -> str:
    """Build a non-negative deterministic hash bucket over location_key."""
    shards = max(1, int(shard_count))
    return f"(((hashtext(location_key) % {shards}) + {shards}) % {shards})"


def evidence_shard_insert_sql(
    plan: ParallelEvidencePlan,
    *,
    bucket: int,
    base_offset: int,
) -> str:
    """Build one location_key-sorted evidence shard INSERT with deterministic dense evidence_id values."""
    scoring._validate_identifier(plan.db_schema, "db_schema")
    scoring._validate_identifier(plan.evidence_stage_table, "evidence_stage_table")
    scoring._validate_identifier(plan.raw_table, "raw_table")
    sql_literal_fn = unified_override("_sql_literal", sql_literal)
    source_run_literal = sql_literal_fn(plan.source_run_id)
    node_literal = sql_literal_fn(plan.node_id)
    observed_at = candidate_preparation.source_observed_at_sql("updated_at")
    bucket_sql = evidence_bucket_expr(plan.shard_count)
    return f"""
    INSERT INTO {plan.db_schema}.{plan.evidence_stage_table} ({_EVIDENCE_COLUMNS_SQL})
    SELECT
        ({int(base_offset)}::bigint + ROW_NUMBER() OVER (
            ORDER BY location_key, source_id, source_record_id
        ))::bigint AS evidence_id,
        location_key,
        address_key,
        premise_key,
        archive_identity_version,
        entity_type,
        entity_id,
        npi,
        NULL::varchar AS tin,
        source_id,
        source_record_id AS source_record_key,
        {source_run_literal}::varchar AS source_run_id,
        CASE WHEN address_source = 'ptg' THEN NULLIF(split_part(source_record_id, ':', 3), '') ELSE NULL END::varchar
            AS source_snapshot_id,
        {node_literal}::varchar AS node_id,
        NULL::varchar AS plan_id,
        NULL::varchar AS network_id,
        CASE WHEN CARDINALITY(ptg_plan_array) = 1 THEN ptg_plan_array[1] ELSE NULL END::varchar AS ptg_plan_id,
        CASE WHEN address_source = 'ptg' THEN NULLIF(split_part(source_record_id, ':', 2), '') ELSE NULL END::varchar
            AS ptg_source_key,
        CASE WHEN address_source = 'ptg' THEN NULLIF(split_part(source_record_id, ':', 3), '') ELSE NULL END::varchar
            AS ptg_snapshot_id,
        NULL::varchar AS market_type,
        address_role_id,
        location_confidence_id,
        address_precision,
        {observed_at} AS observed_at,
        {observed_at} AS last_seen_at,
        NULL::timestamptz AS retired_at
      FROM {plan.db_schema}.{plan.raw_table}
     WHERE location_key IS NOT NULL
       AND {bucket_sql} = {int(bucket)};
    """


def is_eligible_for_parallel_evidence(native: Any, raw_table: str | None) -> bool:
    """Return True when parallel hash-sharded evidence loading can run safely on the live pool."""
    return bool(raw_table) and post_stage_fast._can_use_fast_post_stage(native)


async def _run_evidence_shard_worker(
    database: Any,
    semaphore: asyncio.Semaphore,
    snap_id: str,
    insert_sql: str,
) -> int:
    async with semaphore:
        async with database.acquire_driver() as raw_conn:
            async with raw_conn.transaction(isolation="repeatable_read"):
                await raw_conn.execute(f"SET TRANSACTION SNAPSHOT '{snap_id}'")
                await raw_conn.execute(f"SET LOCAL lock_timeout = '{_EVIDENCE_LOCK_TIMEOUT}'")
                await raw_conn.execute("SET LOCAL max_parallel_workers_per_gather = 0")
                await raw_conn.execute("SET LOCAL work_mem = '512MB'")
                await raw_conn.execute("SET LOCAL synchronous_commit = off")
                await raw_conn.execute("SET LOCAL jit = off")
                status = await raw_conn.execute(insert_sql)
                return parallel_io.parse_insert_count(status)


async def _count_evidence_buckets(
    coord_conn: Any,
    plan: ParallelEvidencePlan,
) -> list[tuple[int, int, int]]:
    """Compute exact disjoint dense evidence_id prefix offsets per location_key hash bucket."""
    bucket_sql = evidence_bucket_expr(plan.shard_count)
    await coord_conn.execute("SET LOCAL max_parallel_workers_per_gather = 8")
    await coord_conn.execute("SET LOCAL jit = off")
    records = await coord_conn.fetch(
        f"""
        SELECT {bucket_sql}::int AS bucket, COUNT(*)::bigint AS row_count
          FROM {plan.db_schema}.{plan.raw_table}
         WHERE location_key IS NOT NULL
         GROUP BY 1
         ORDER BY 1
        """
    )
    offsets: list[tuple[int, int, int]] = []
    running_offset = 0
    for rec in records:
        count = int(rec["row_count"] or 0)
        if count > 0:
            offsets.append((int(rec["bucket"]), running_offset, count))
            running_offset += count
    return offsets


async def _gather_evidence_shard_workers(
    native: Any,
    plan: ParallelEvidencePlan,
    bucket_offsets: list[tuple[int, int, int]],
    snap_id: str,
    worker_budget: int,
) -> list[int]:
    semaphore = asyncio.Semaphore(min(worker_budget, len(bucket_offsets)))
    worker_tasks = [
        asyncio.create_task(
            _run_evidence_shard_worker(
                native.db,
                semaphore,
                snap_id,
                evidence_shard_insert_sql(plan, bucket=bucket, base_offset=base_offset),
            )
        )
        for bucket, base_offset, _count in bucket_offsets
    ]
    try:
        return list(await asyncio.gather(*worker_tasks))
    except BaseException:
        for worker_task in worker_tasks:
            if not worker_task.done():
                worker_task.cancel()
        await drain_operation(
            asyncio.gather(*worker_tasks, return_exceptions=True),
            preserve_cancellation=True,
        )
        raise


async def _run_evidence_copy_coordinator(
    native: Any,
    plan: ParallelEvidencePlan,
    worker_budget: int,
    started: float,
    context: dict[str, Any] | None,
) -> int | None:
    async with native.db.acquire_driver() as coord_conn:
        async with coord_conn.transaction(isolation="repeatable_read", readonly=True):
            await coord_conn.execute(parallel_io._DISABLE_COORDINATOR_TIMEOUTS_SQL)
            await coord_conn.execute(f"SET LOCAL lock_timeout = '{_EVIDENCE_LOCK_TIMEOUT}'")
            await coord_conn.execute(f"LOCK TABLE {plan.db_schema}.{plan.raw_table} IN ACCESS SHARE MODE")
            raw_pages = await parallel_io._heap_page_count(coord_conn, plan.db_schema, plan.raw_table)
            if raw_pages < _DEFAULT_PARALLEL_EVIDENCE_MIN_PAGES:
                return None
            bucket_offsets = await _count_evidence_buckets(coord_conn, plan)
            snap_id = str(await coord_conn.fetchval("SELECT pg_export_snapshot()") or "")
            if not parallel_io._SNAPSHOT_ID_RE.fullmatch(snap_id):
                raise RuntimeError(f"Unexpected PostgreSQL snapshot id: {snap_id!r}")
            async with native.db.acquire_driver() as trunc_conn:
                await trunc_conn.execute(f"TRUNCATE TABLE {plan.db_schema}.{plan.evidence_stage_table}")
            expected_rows = sum(count for _, _, count in bucket_offsets)
            if expected_rows == 0:
                if context is not None:
                    record_phase_timing(
                        context, "entity-address-unified building evidence", time.monotonic() - started, 0
                    )
                return 0
            counts = await _gather_evidence_shard_workers(native, plan, bucket_offsets, snap_id, worker_budget)
    inserted_total = sum(counts)
    if inserted_total != expected_rows:
        raise RuntimeError(f"Parallel evidence load count mismatch: expected={expected_rows} inserted={inserted_total}")
    return inserted_total


async def populate_evidence_parallel(
    native: Any,
    plan: ParallelEvidencePlan,
    *,
    context: dict[str, Any] | None = None,
    max_workers: int = _DEFAULT_PARALLEL_EVIDENCE_WORKERS,
) -> int | None:
    """Populate entity_address_evidence in parallel location_key-sorted shards with dense IDs."""
    if not is_eligible_for_parallel_evidence(native, plan.raw_table):
        return None
    worker_budget = min(
        parallel_io._pool_worker_budget(native.db, max(1, int(max_workers))),
        max(0, parallel_io._available_pool_connections(native.db) - 1),
    )
    if worker_budget < 2:
        return None
    scoring._validate_identifier(plan.db_schema, "db_schema")
    scoring._validate_identifier(plan.evidence_stage_table, "evidence_stage_table")
    scoring._validate_identifier(plan.raw_table, "raw_table")
    started = time.monotonic()
    inserted_total = await _run_evidence_copy_coordinator(native, plan, worker_budget, started, context)
    if inserted_total is None:
        return None
    if inserted_total > 0 and context is not None:
        record_phase_timing(
            context, "entity-address-unified building evidence", time.monotonic() - started, inserted_total
        )
    return inserted_total


@dataclass
class OverlappedEvidenceHandle:
    """Tracks background evidence loading and indexing overlapped with corroboration."""

    task: asyncio.Task[int | None]
    raw_read_done: asyncio.Event
    evidence_stage_cls: Any
    is_indexed: bool = False


async def _run_overlapped_evidence_task(
    native: Any,
    plan: ParallelEvidencePlan,
    evidence_stage_cls: Any,
    raw_read_done: asyncio.Event,
    context: dict[str, Any],
) -> int | None:
    try:
        loaded_rows = await populate_evidence_parallel(native, plan, context=context)
    finally:
        raw_read_done.set()
    if loaded_rows is None:
        return None
    ensure_pk_fn = unified_override("_ensure_stage_primary_key", ensure_stage_primary_key)
    create_indexes_fn = unified_override("_create_stage_indexes", create_stage_indexes)
    await ensure_pk_fn(evidence_stage_cls, plan.db_schema, context=context)
    await create_indexes_fn(evidence_stage_cls, plan.db_schema, context=context)
    return loaded_rows


def start_overlapped_evidence_task(
    native: Any,
    *,
    db_schema: str,
    raw_table: str | None,
    support_stage_class_map: dict[Any, Any],
    source_run_id: str,
    node_id: str | None,
    context: dict[str, Any],
) -> OverlappedEvidenceHandle | None:
    """Launch overlapped evidence load and indexing if the live pool can run it safely."""
    evidence_stage_cls = support_stage_class_map.get(EntityAddressEvidence)
    if evidence_stage_cls is None or not is_eligible_for_parallel_evidence(native, raw_table):
        return None
    assert raw_table is not None
    plan = ParallelEvidencePlan(
        db_schema=db_schema,
        evidence_stage_table=evidence_stage_cls.__tablename__,
        raw_table=raw_table,
        source_run_id=source_run_id,
        node_id=node_id,
    )
    raw_read_done = asyncio.Event()
    task = asyncio.create_task(_run_overlapped_evidence_task(native, plan, evidence_stage_cls, raw_read_done, context))
    return OverlappedEvidenceHandle(task=task, raw_read_done=raw_read_done, evidence_stage_cls=evidence_stage_cls)


def resolve_overlapped_evidence_handle(
    native: Any,
    state: Any,
    *,
    node_id: str | None,
) -> OverlappedEvidenceHandle | None:
    """Return a pre-started Rust evidence handle or launch parallel SQL evidence overlap."""
    rust_evidence_handle = state.context.pop("rust_unified_evidence_handle", None)
    if rust_evidence_handle is not None:
        return rust_evidence_handle
    cached_support_counts = state.context.get("support_counts")
    should_overlap = (
        not state.serving_only_refresh
        and not state.partial_source_refresh
        and not (state.context.get("support_stage_populated") and isinstance(cached_support_counts, dict))
        and bool(state.raw_table)
    )
    if not should_overlap:
        return None
    return start_overlapped_evidence_task(
        native,
        db_schema=state.db_schema,
        raw_table=state.raw_table,
        support_stage_class_map=state.support_stage_class_map,
        source_run_id=state.import_date,
        node_id=node_id,
        context=state.context,
    )


async def wait_for_raw_read_release(handle: OverlappedEvidenceHandle | None) -> None:
    """Wait until background evidence loading has released its read snapshot on raw_table."""
    if handle is None:
        return
    await handle.raw_read_done.wait()
    if handle.task.done():
        # Propagate any load error immediately before dropping raw_table.
        handle.task.result()


async def cancel_overlapped_evidence(handle: OverlappedEvidenceHandle | None) -> None:
    """Cancel and drain an in-flight overlapped evidence task cleanly on failure."""
    if handle is None or handle.task.done():
        return
    handle.task.cancel()
    await drain_operation(asyncio.gather(handle.task, return_exceptions=True), preserve_cancellation=True)

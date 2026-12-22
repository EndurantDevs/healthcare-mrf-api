# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Partition-native zero-unnest compaction for a LIST (source_id) address overlay."""

from __future__ import annotations

import asyncio
import logging
import os
import time
from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Any

from process import provider_directory_address_overlay_alias_fast as overlay_alias_fast
from process import provider_directory_address_overlay_partitioning as overlay_partitioning
from process import provider_directory_address_overlay_rekey as overlay_rekey
from process import provider_directory_address_overlay_role_parallel as role_parallel
from process import provider_directory_address_overlay_verify as overlay_verify
from process.control_cancel import ImportCancelledError
from process.provider_directory_address_overlay_collapse import (
    COMPACT_CONTENT_KEY_COLUMNS,
    singleton_resource_guard_sql,
)

LOGGER = logging.getLogger(__name__)
DEFAULT_COMPACT_MAX_WORKERS = 2
MAX_COMPACT_MAX_WORKERS = 4
DEFAULT_COMPACT_WORK_MEM = "256MB"
DEFAULT_COMPACT_GATHER_WORKERS = 4
MAX_COMPACT_GATHER_WORKERS = 8
DEFAULT_COMPACT_INDEX_CONCURRENCY = 2
MAX_COMPACT_INDEX_CONCURRENCY = 4
DEFAULT_COMPACT_INDEX_WORKERS = 2
MAX_COMPACT_INDEX_WORKERS = 4


@dataclass(frozen=True)
class _CompactWorkerConfig:
    max_workers: int
    work_mem: str
    gather_workers: int
    index_concurrency: int
    index_workers: int


@dataclass
class _CompactBuildState:
    schema: str
    stage_table: str
    stage_ref: str
    owner_run_id: str | None
    config: _CompactWorkerConfig
    is_parent_created: bool = False
    is_cutover_started: bool = False
    created_leaves: list[str] = field(default_factory=list)
    attached_leaves: set[str] = field(default_factory=set)
    leaf_ctas_seconds: list[float] = field(default_factory=list)
    leaf_index_seconds: list[float] = field(default_factory=list)
    leaf_analyze_seconds: list[float] = field(default_factory=list)
    total_rows_written: int = 0
    colliding_rows_total: int = 0
    attach_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    index_semaphore: asyncio.Semaphore | None = None


@dataclass(frozen=True)
class _LeafSourcePlan:
    spec: overlay_partitioning.OverlayPartitionSpec
    source_rel_ref: str
    source_filter_sql: str
    include_tableoid: bool


def _env_int(env_name: str, default: int, *, minimum: int, maximum: int) -> int:
    raw = (os.getenv(env_name) or "").strip()
    if not raw:
        return default
    try:
        parsed = int(raw)
    except ValueError:
        return default
    return max(minimum, min(maximum, parsed))


def configured_compact_worker_settings(fhir: Any = None) -> _CompactWorkerConfig:
    """Resolve bounded concurrency and planner settings for partitioned compaction."""
    raw_work_mem = (os.getenv("HLTHPRT_OVERLAY_COMPACT_WORK_MEM") or "").strip()
    work_mem = raw_work_mem if overlay_alias_fast._WORK_MEM_RE.fullmatch(raw_work_mem) else DEFAULT_COMPACT_WORK_MEM
    max_workers = _env_int(
        "HLTHPRT_OVERLAY_COMPACT_MAX_WORKERS",
        DEFAULT_COMPACT_MAX_WORKERS,
        minimum=1,
        maximum=MAX_COMPACT_MAX_WORKERS,
    )
    index_concurrency = _env_int(
        "HLTHPRT_OVERLAY_COMPACT_INDEX_CONCURRENCY",
        DEFAULT_COMPACT_INDEX_CONCURRENCY,
        minimum=1,
        maximum=MAX_COMPACT_INDEX_CONCURRENCY,
    )
    if fhir is not None:
        available = overlay_verify._available_pool_worker_capacity(fhir)
        if available is not None:
            max_workers = min(max_workers, available)
            index_concurrency = min(index_concurrency, max(1, available - (max_workers - 1)))
    return _CompactWorkerConfig(
        max_workers=max_workers,
        work_mem=work_mem,
        gather_workers=_env_int(
            "HLTHPRT_OVERLAY_COMPACT_GATHER_WORKERS",
            DEFAULT_COMPACT_GATHER_WORKERS,
            minimum=1,
            maximum=MAX_COMPACT_GATHER_WORKERS,
        ),
        index_concurrency=index_concurrency,
        index_workers=_env_int(
            "HLTHPRT_OVERLAY_COMPACT_INDEX_WORKERS",
            DEFAULT_COMPACT_INDEX_WORKERS,
            minimum=0,
            maximum=MAX_COMPACT_INDEX_WORKERS,
        ),
    )


def _ctid_match_sql(*, include_tableoid: bool) -> str:
    if include_tableoid:
        return "ct.src_tableoid = src.tableoid AND ct.src_tid = src.ctid"
    return "ct.src_tid = src.ctid"


def compact_colliding_tids_create_sql(
    colliding_ref: str,
    source_rel_ref: str,
    *,
    source_filter_sql: str = "",
    include_tableoid: bool = False,
) -> str:
    """Create an unlogged relation of physical TIDs belonging to colliding content groups."""
    group_cols = ", ".join(f"src.{col}" for col in COMPACT_CONTENT_KEY_COLUMNS)
    guard_sql = singleton_resource_guard_sql("src")
    tableoid_select = "src.tableoid AS src_tableoid, " if include_tableoid else ""
    tableoid_group = ", src.tableoid" if include_tableoid else ""
    filter_clause = f" {source_filter_sql.strip()}" if source_filter_sql.strip() else ""
    return (
        f"CREATE UNLOGGED TABLE {colliding_ref} WITH (autovacuum_enabled = false) AS "
        f"SELECT {tableoid_select}unnest(ARRAY_AGG(src.ctid)) AS src_tid "
        f"FROM {source_rel_ref} AS src "
        f"WHERE src.address_key IS NOT NULL{filter_clause} "
        f"GROUP BY {group_cols}, {guard_sql}{tableoid_group} "
        "HAVING COUNT(*) > 1;"
    )


def compact_non_colliding_select_sql(
    source_rel_ref: str,
    *,
    source_filter_sql: str = "",
    colliding_ref: str | None = None,
    include_tableoid: bool = False,
) -> str:
    """Build typed SELECT emitting non-colliding rows raw and collapsing only colliding TIDs."""
    src_cols = ", ".join(f"src.{col}" for col in COMPACT_CONTENT_KEY_COLUMNS)
    outer_cols = ", ".join(f"grouped.{col}" for col in COMPACT_CONTENT_KEY_COLUMNS)
    filter_clause = f" {source_filter_sql.strip()}" if source_filter_sql.strip() else ""
    if colliding_ref is None:
        collapsed_sql = (
            f"SELECT src.source_record_id, {src_cols}, src.resource_id, "
            "src.source_updated_at, src.published_at, src.member_record_ids "
            f"FROM {source_rel_ref} AS src "
            f"WHERE src.address_key IS NOT NULL{filter_clause}"
        )
    else:
        ct_match = _ctid_match_sql(include_tableoid=include_tableoid)
        direct_branch = (
            f"SELECT src.source_record_id, {src_cols}, src.resource_id, "
            "src.source_updated_at, src.published_at, src.member_record_ids "
            f"FROM {source_rel_ref} AS src "
            f"WHERE src.address_key IS NOT NULL{filter_clause} "
            f"AND NOT EXISTS (SELECT 1 FROM {colliding_ref} AS ct WHERE {ct_match})"
        )
        colliding_source = (
            f"(SELECT src.* FROM {source_rel_ref} AS src "
            f"JOIN {colliding_ref} AS ct ON {ct_match} "
            f"WHERE src.address_key IS NOT NULL{filter_clause}) AS src"
        )
        collapse_branch = overlay_rekey._collapsed_existing_members_sql(colliding_source, src_cols, outer_cols)
        collapsed_sql = f"({direct_branch}) UNION ALL ({collapse_branch})"
    return overlay_rekey._typed_overlay_select_sql(
        collapsed_sql,
        archive_join_sql="",
        premise_expr="stage_row.premise_key",
        lat_expr="stage_row.lat",
        long_expr="stage_row.long",
    )


def compact_fallback_select_sql(
    source_rel_ref: str,
    *,
    source_filter_sql: str = "",
    has_existing_members: bool = True,
) -> str:
    """Build typed SELECT using full grouping for singleton or structurally invalid inputs."""
    filter_clause = f" {source_filter_sql.strip()}" if source_filter_sql.strip() else ""
    source_from_sql = (
        f"(SELECT src.* FROM {source_rel_ref} AS src WHERE src.address_key IS NOT NULL{filter_clause}) AS src"
    )
    collapsed_sql = overlay_rekey._collapsed_group_select_sql(
        source_from_sql,
        content_key_columns=COMPACT_CONTENT_KEY_COLUMNS,
        has_existing_members=has_existing_members,
    )
    return overlay_rekey._typed_overlay_select_sql(
        collapsed_sql,
        archive_join_sql="",
        premise_expr="stage_row.premise_key",
        lat_expr="stage_row.lat",
        long_expr="stage_row.long",
    )


def _combined_leaf_constraints_sql(
    fhir: Any,
    schema: str,
    leaf_table: str,
    bound_values: Sequence[str],
) -> str:
    leaf_ref = fhir._qt(schema, leaf_table)
    check_name = fhir._bounded_identifier(f"{leaf_table}_part_chk")
    check_expr = overlay_partitioning.overlay_partition_check_sql(bound_values)
    base_sql = overlay_rekey.rekey_stage_constraints_sql(leaf_ref).rstrip(";")
    return f"{base_sql}, ADD CONSTRAINT {fhir._q(check_name)} CHECK ({check_expr});"


async def _can_select_relation(fhir: Any, relation_ref: str) -> bool:
    return bool(
        await fhir.db.scalar(
            "SELECT COALESCE(has_table_privilege(current_user, to_regclass(:rel), 'SELECT'), FALSE);",
            rel=relation_ref,
        )
    )


async def _build_leaf_source_plans(
    fhir: Any,
    ctx: Any,
    specs: Sequence[overlay_partitioning.OverlayPartitionSpec],
    counts_by_source: dict[str, int],
) -> list[_LeafSourcePlan]:
    target_table = fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE
    live_partitions = await overlay_partitioning.read_live_overlay_partition_catalog(fhir, ctx.schema, target_table)
    leaf_by_bounds = {tuple(sorted(part.bound_values)): part.leaf_name for part in live_partitions}
    ordered_specs = sorted(
        specs,
        key=lambda spec: (-sum(counts_by_source.get(src_id, 0) for src_id in spec.bound_values), spec.leaf_name),
    )
    plans: list[_LeafSourcePlan] = []
    for spec in ordered_specs:
        sorted_bounds = tuple(sorted(spec.bound_values))
        incumbent_leaf = leaf_by_bounds.get(sorted_bounds)
        if incumbent_leaf:
            incumbent_ref = fhir._qt(ctx.schema, incumbent_leaf)
            if await _can_select_relation(fhir, incumbent_ref):
                plans.append(
                    _LeafSourcePlan(
                        spec=spec,
                        source_rel_ref=incumbent_ref,
                        source_filter_sql="",
                        include_tableoid=False,
                    )
                )
                continue
        bound_sql = overlay_partitioning.format_list_bound_values_sql(spec.bound_values)
        plans.append(
            _LeafSourcePlan(
                spec=spec,
                source_rel_ref=ctx.target_ref,
                source_filter_sql=f"AND src.source_id IN ({bound_sql})",
                include_tableoid=True,
            )
        )
    return plans


async def _apply_compact_planner_settings(fhir: Any, config: _CompactWorkerConfig) -> None:
    await fhir.db.status("SET LOCAL enable_indexscan = off;")
    await fhir.db.status("SET LOCAL enable_incremental_sort = off;")
    await fhir.db.status("SET LOCAL enable_nestloop = off;")
    if not role_parallel._is_admitted_overlay_build(fhir):
        await fhir.db.status(f"SET LOCAL work_mem = '{config.work_mem}';")
        await fhir.db.status(f"SET LOCAL max_parallel_workers_per_gather = {config.gather_workers};")


async def _create_leaf_via_collision_split(
    fhir: Any,
    state: _CompactBuildState,
    plan: _LeafSourcePlan,
    temp_leaf_name: str,
    temp_leaf_ref: str,
) -> tuple[int, int]:
    colliding_table = fhir._address_overlay_stage_table_name(state.owner_run_id)
    colliding_ref = fhir._unscoped_qt(state.schema, colliding_table)
    constraints_sql = _combined_leaf_constraints_sql(fhir, state.schema, temp_leaf_name, plan.spec.bound_values)
    async with fhir.db.transaction():
        await fhir.db.status("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ;")
        await _apply_compact_planner_settings(fhir, state.config)
        colliding_rows = fhir._coerce_rowcount(
            await fhir.db.status(
                compact_colliding_tids_create_sql(
                    colliding_ref,
                    plan.source_rel_ref,
                    source_filter_sql=plan.source_filter_sql,
                    include_tableoid=plan.include_tableoid,
                )
            )
        )
        if colliding_rows > 0:
            await fhir.db.status(f"ANALYZE {colliding_ref};")
            await fhir.db.status("SET LOCAL enable_nestloop = on;")
            select_sql = compact_non_colliding_select_sql(
                plan.source_rel_ref,
                source_filter_sql=plan.source_filter_sql,
                colliding_ref=colliding_ref,
                include_tableoid=plan.include_tableoid,
            )
        else:
            await fhir.db.status(f"DROP TABLE IF EXISTS {colliding_ref};")
            select_sql = compact_non_colliding_select_sql(
                plan.source_rel_ref,
                source_filter_sql=plan.source_filter_sql,
                colliding_ref=None,
                include_tableoid=plan.include_tableoid,
            )
        create_sql = f"CREATE TABLE {temp_leaf_ref} WITH (autovacuum_enabled = false) AS {select_sql};"
        rows_written = fhir._coerce_rowcount(await fhir.db.status(create_sql))
        await fhir.db.status(constraints_sql)
        if colliding_rows > 0:
            await fhir.db.status(f"DROP TABLE IF EXISTS {colliding_ref};")
        return rows_written, colliding_rows


async def _create_leaf_via_fallback(
    fhir: Any,
    state: _CompactBuildState,
    plan: _LeafSourcePlan,
    temp_leaf_name: str,
    temp_leaf_ref: str,
    *,
    has_existing_members: bool,
) -> int:
    select_sql = compact_fallback_select_sql(
        plan.source_rel_ref,
        source_filter_sql=plan.source_filter_sql,
        has_existing_members=has_existing_members,
    )
    create_sql = f"CREATE TABLE {temp_leaf_ref} WITH (autovacuum_enabled = false) AS {select_sql};"
    constraints_sql = _combined_leaf_constraints_sql(fhir, state.schema, temp_leaf_name, plan.spec.bound_values)
    async with fhir.db.transaction():
        await _apply_compact_planner_settings(fhir, state.config)
        rows_written = fhir._coerce_rowcount(await fhir.db.status(create_sql))
        await fhir.db.status(constraints_sql)
    return rows_written


async def _create_leaf_indexes_bounded(
    fhir: Any,
    state: _CompactBuildState,
    temp_leaf_name: str,
) -> None:
    from process import provider_directory_cms_preparation as cms_prep

    statements = overlay_partitioning.overlay_partition_index_statements(
        fhir, state.schema, temp_leaf_name, if_not_exists=False
    )
    is_admitted = role_parallel._is_admitted_overlay_build(fhir)
    is_sequential_index = (
        state.index_semaphore is None
        or not overlay_alias_fast._uses_real_database(fhir)
        or overlay_alias_fast._has_outer_transaction(fhir)
        or is_admitted
    )
    if is_sequential_index:
        for statement in statements:
            async with cms_prep.active_nonprofile_sql_transaction(fhir), fhir.db.transaction():
                if not is_admitted:
                    await fhir.db.status(f"SET LOCAL max_parallel_maintenance_workers = {state.config.index_workers};")
                await fhir.db.status(statement)
        return

    async def _run_index(statement: str) -> None:
        assert state.index_semaphore is not None
        async with state.index_semaphore:
            async with fhir.db.transaction():
                if not is_admitted:
                    await fhir.db.status(f"SET LOCAL max_parallel_maintenance_workers = {state.config.index_workers};")
                await fhir.db.status(statement)

    tasks: list[asyncio.Task[Any]] = []
    async with asyncio.TaskGroup() as group:
        for statement in statements:
            tasks.append(group.create_task(_run_index(statement)))
    if any(task.cancelled() for task in tasks):
        raise asyncio.CancelledError("overlay_compact_index_cancelled")


async def _attach_and_rename_leaf(
    fhir: Any,
    state: _CompactBuildState,
    spec: overlay_partitioning.OverlayPartitionSpec,
    temp_leaf_name: str,
    temp_leaf_ref: str,
) -> None:
    bound_sql = overlay_partitioning.format_list_bound_values_sql(spec.bound_values)
    async with state.attach_lock:
        await fhir.db.status(
            f"ALTER TABLE {state.stage_ref} ATTACH PARTITION {temp_leaf_ref} FOR VALUES IN ({bound_sql});"
        )
        state.attached_leaves.add(temp_leaf_name)
        await overlay_partitioning._assert_single_leaf_index_count(fhir, temp_leaf_ref)
        if spec.leaf_name != temp_leaf_name:
            await fhir.db.status(f"ALTER TABLE {temp_leaf_ref} RENAME TO {fhir._q(spec.leaf_name)};")


async def _build_single_compact_leaf(
    fhir: Any,
    state: _CompactBuildState,
    plan: _LeafSourcePlan,
    baseline: overlay_verify.OverlayIntegrityBaseline,
    cancel_check: Any,
) -> None:
    from process import provider_directory_address_overlay_schema as overlay_schema

    if cancel_check is not None:
        await cancel_check()
    temp_leaf_name = fhir._address_overlay_stage_table_name(state.owner_run_id)
    temp_leaf_ref = fhir._qt(state.schema, temp_leaf_name)
    state.created_leaves.append(temp_leaf_name)
    ctas_started = time.monotonic()
    can_use_collision_split = (
        baseline.is_structurally_valid is True
        and overlay_alias_fast._uses_real_database(fhir)
        and not overlay_alias_fast._has_outer_transaction(fhir)
        and not role_parallel._is_admitted_overlay_build(fhir)
    )
    if can_use_collision_split:
        rows_written, colliding_rows = await _create_leaf_via_collision_split(
            fhir, state, plan, temp_leaf_name, temp_leaf_ref
        )
    else:
        rows_written = await _create_leaf_via_fallback(
            fhir,
            state,
            plan,
            temp_leaf_name,
            temp_leaf_ref,
            has_existing_members=baseline.has_existing_members,
        )
        colliding_rows = 0
    state.leaf_ctas_seconds.append(time.monotonic() - ctas_started)
    state.total_rows_written += rows_written
    state.colliding_rows_total += colliding_rows
    if cancel_check is not None:
        await cancel_check()
    index_started = time.monotonic()
    await _create_leaf_indexes_bounded(fhir, state, temp_leaf_name)
    await overlay_partitioning.assert_leaf_indexes_match_parent(fhir, state.schema, state.stage_table, temp_leaf_name)
    state.leaf_index_seconds.append(time.monotonic() - index_started)
    analyze_started = time.monotonic()
    await fhir.db.status(f"ANALYZE {temp_leaf_ref};")
    state.leaf_analyze_seconds.append(time.monotonic() - analyze_started)
    if overlay_schema._has_transactional_alter_support(fhir.db):
        await overlay_partitioning._freeze_leaf_writes(fhir, state.schema, temp_leaf_name)
    await _attach_and_rename_leaf(fhir, state, plan.spec, temp_leaf_name, temp_leaf_ref)


def _first_leaf_exception(group: BaseExceptionGroup) -> BaseException:
    current: BaseException = group
    while isinstance(current, BaseExceptionGroup) and current.exceptions:
        current = current.exceptions[0]
    return current


def _unwrap_import_cancelled(exc_group: ExceptionGroup) -> ImportCancelledError | None:
    cancel_group, other_group = exc_group.split(ImportCancelledError)
    if cancel_group is not None and other_group is None:
        leaf = _first_leaf_exception(cancel_group)
        if isinstance(leaf, ImportCancelledError):
            return leaf
    return None


async def _populate_all_compact_leaves(
    fhir: Any,
    state: _CompactBuildState,
    plans: Sequence[_LeafSourcePlan],
    baseline: overlay_verify.OverlayIntegrityBaseline,
    cancel_check: Any,
) -> None:
    if not plans:
        return
    is_sequential = overlay_partitioning._should_build_leaves_sequentially(fhir, state.config.max_workers)
    state.index_semaphore = None if is_sequential else asyncio.Semaphore(state.config.index_concurrency)
    if is_sequential:
        for plan in plans:
            await _build_single_compact_leaf(fhir, state, plan, baseline, cancel_check)
        return
    leaf_semaphore = asyncio.Semaphore(state.config.max_workers)
    tasks: list[asyncio.Task[Any]] = []

    async def _run_leaf(plan: _LeafSourcePlan) -> None:
        async with leaf_semaphore:
            await _build_single_compact_leaf(fhir, state, plan, baseline, cancel_check)

    try:
        async with asyncio.TaskGroup() as group:
            for plan in plans:
                tasks.append(group.create_task(_run_leaf(plan)))
    except ExceptionGroup as exc_group:
        cancelled_exc = _unwrap_import_cancelled(exc_group)
        if cancelled_exc is not None:
            raise cancelled_exc from exc_group
        raise
    if any(task.cancelled() for task in tasks):
        raise asyncio.CancelledError("overlay_compact_leaf_cancelled")


async def _assert_global_source_record_uniqueness(fhir: Any, stage_ref: str, non_canonical_rows: int) -> None:
    if non_canonical_rows == 0:
        return
    duplicate_row = await fhir.db.first(
        f"SELECT source_record_id FROM {stage_ref} GROUP BY source_record_id HAVING COUNT(*) > 1 LIMIT 1;"
    )
    if duplicate_row is not None:
        raise RuntimeError(f"address_overlay_compact_duplicate_source_record_id:{duplicate_row[0]}")


async def _cleanup_failed_partitioned_compact(fhir: Any, state: _CompactBuildState) -> None:
    if state.is_parent_created:
        await fhir._drop_address_overlay_stage_best_effort(state.stage_ref)
    for leaf_name in state.created_leaves:
        if leaf_name in state.attached_leaves:
            continue
        await overlay_partitioning._drop_unattached_candidate_leaf(fhir, state.schema, leaf_name)


async def _validate_and_sample_stage(
    fhir: Any,
    ctx: Any,
    state: _CompactBuildState,
) -> tuple[overlay_verify.OverlayIntegrityBaseline, dict[str, Any], float, float, dict[str, int]]:
    target_table = fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE
    await fhir.db.status(f"ANALYZE ONLY {state.stage_ref};")
    await overlay_verify.preserve_overlay_stage_grants(fhir, ctx.schema, target_table, state.stage_table)
    if not await overlay_partitioning.has_exact_partitioned_overlay_indexes(fhir, state.stage_ref):
        raise RuntimeError(f"address_overlay_compact_indexes_invalid:{state.stage_ref}")
    if ctx.cancel_check is not None:
        await ctx.cancel_check()
    verify_started = time.monotonic()
    candidate, verification = await overlay_verify.verify_overlay_stage_lossless(
        fhir, state.stage_ref, ctx.baseline, strict_content=True
    )
    await _assert_global_source_record_uniqueness(fhir, state.stage_ref, candidate.non_canonical_source_id_rows)
    verify_seconds = round(time.monotonic() - verify_started, 3)
    sample_started = time.monotonic()
    sample_check_by_key = await overlay_verify.verify_collapsed_sample_against_rollback(
        fhir,
        state.stage_ref,
        ctx.target_ref,
        rollback_has_existing_members=ctx.baseline.has_existing_members,
        expected_candidate=candidate,
    )
    sample_seconds = round(time.monotonic() - sample_started, 3)
    stage_storage = await overlay_verify.relation_storage_bytes(fhir, state.stage_ref)
    verification_by_key = {
        **verification,
        "pre_cutover_sample_check": sample_check_by_key,
        "colliding_rows_recollapsed": state.colliding_rows_total,
    }
    return candidate, verification_by_key, verify_seconds, sample_seconds, stage_storage


async def _verify_and_swap_partitioned_compact(
    fhir: Any,
    ctx: Any,
    state: _CompactBuildState,
    specs: Sequence[overlay_partitioning.OverlayPartitionSpec],
    orphan_cleanup: dict[str, int],
    phase_seconds_by_name: dict[str, float],
) -> dict[str, Any]:
    """Validate stage parity, atomically swap, reset autovacuum, and assemble metrics."""
    candidate, verification, verify_seconds, sample_seconds, stage_storage = await _validate_and_sample_stage(
        fhir, ctx, state
    )
    stage_metrics = overlay_rekey._compact_stage_metric_by_name(
        candidate=candidate,
        compacted_rows=state.total_rows_written,
        ctas_seconds=phase_seconds_by_name["ctas_seconds"],
        alias_generation=ctx.alias_generation,
        verification=verification,
    )
    stage_metrics["orphan_stage_cleanup"] = orphan_cleanup
    await fhir.overlay_keys.report_step(
        f"verified partitioned compact stage seconds={verify_seconds:.0f} rows={candidate.row_count} "
        f"leaves={len(specs)} colliding_rows={state.colliding_rows_total}"
    )
    swap_ctx = overlay_rekey._OverlaySwapContext(
        ctx.schema, state.stage_table, state.stage_ref, ctx.target_ref, ctx.build_fence, ctx.baseline, True, ctx.run_id
    )
    if ctx.cancel_check is not None:
        await ctx.cancel_check()
    state.is_cutover_started = True
    post_swap_report, swap_seconds_by_phase = await overlay_rekey._swap_and_verify_overlay_stage(fhir, swap_ctx)
    return overlay_rekey._assemble_overlay_publish_metrics(
        fhir,
        operation=overlay_rekey.OVERLAY_COMPACT_TARGET,
        target_ref=ctx.target_ref,
        stage_metric_by_name=stage_metrics,
        post_swap_report=post_swap_report,
        phase_second_by_name={
            "baseline_seconds": ctx.baseline_seconds,
            **phase_seconds_by_name,
            "verify_stage_seconds": verify_seconds,
            "sample_verify_seconds": sample_seconds,
            **swap_seconds_by_phase,
            "total_seconds": round(time.monotonic() - ctx.total_started, 3),
        },
        extra_by_name={
            "partition_count": len(specs),
            "storage_bytes": {"incumbent": ctx.incumbent_storage, "compacted": stage_storage},
        },
    )


async def run_rolling_partitioned_compact(
    fhir: Any,
    *,
    schema: str,
    target_ref: str,
    total_started: float,
    run_id: str | None = None,
    cancel_check: Any = None,
) -> dict[str, Any]:
    """Delegate partitioned compaction to the rolling per-leaf in-place engine."""
    from process import provider_directory_address_overlay_compact_rolling as compact_rolling

    return await compact_rolling.run_rolling_partitioned_compact(
        fhir,
        schema=schema,
        target_ref=target_ref,
        total_started=total_started,
        run_id=run_id,
        cancel_check=cancel_check,
    )


async def run_compact_stage_and_swap(fhir: Any, ctx: Any, *, target_kind: str | None = None) -> dict[str, Any]:
    """Dispatch compaction to the direct partitioned builder or legacy heap path."""
    resolved_kind = (
        target_kind
        if target_kind is not None
        else await fhir._provider_directory_relation_attribute(
            ctx.schema, fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE, "relkind"
        )
    )
    if resolved_kind == "p":
        return await run_partitioned_compact_stage_and_swap(fhir, ctx)
    owner_run_id = fhir.overlay_keys._BUILD_SCOPE.get()[0] or ctx.run_id
    stage_table = fhir._address_overlay_stage_table_name(owner_run_id)
    stage_ref = fhir._qt(ctx.schema, stage_table)
    orphan_cleanup = await fhir._cleanup_orphan_address_overlay_stages(ctx.schema, current_stage_table=stage_table)
    is_stage_created = False
    try:
        stage_metrics, build_seconds_by_phase = await overlay_rekey._populate_compact_stage(
            fhir,
            ctx.schema,
            stage_table,
            stage_ref,
            ctx.target_ref,
            baseline=ctx.baseline,
            alias_generation=ctx.alias_generation,
            cancel_check=ctx.cancel_check,
        )
        is_stage_created = True
        stage_table, stage_ref = await overlay_rekey._maybe_partition_heap_stage(
            fhir, ctx.schema, stage_table, stage_ref, owner_run_id=owner_run_id
        )
        stage_storage = await overlay_verify.relation_storage_bytes(fhir, stage_ref)
        stage_metrics["orphan_stage_cleanup"] = orphan_cleanup
        swap_ctx = overlay_rekey._OverlaySwapContext(
            ctx.schema, stage_table, stage_ref, ctx.target_ref, ctx.build_fence, ctx.baseline, True, ctx.run_id
        )
        post_swap_report, swap_seconds_by_phase = await overlay_rekey._swap_and_verify_overlay_stage(fhir, swap_ctx)
        return overlay_rekey._assemble_overlay_publish_metrics(
            fhir,
            operation=overlay_rekey.OVERLAY_COMPACT_TARGET,
            target_ref=ctx.target_ref,
            stage_metric_by_name=stage_metrics,
            post_swap_report=post_swap_report,
            phase_second_by_name={
                "baseline_seconds": ctx.baseline_seconds,
                **build_seconds_by_phase,
                **swap_seconds_by_phase,
                "total_seconds": round(time.monotonic() - ctx.total_started, 3),
            },
            extra_by_name={"storage_bytes": {"incumbent": ctx.incumbent_storage, "compacted": stage_storage}},
        )
    except BaseException:
        if is_stage_created:
            await overlay_verify.drain_overlay_cleanup(fhir._drop_address_overlay_stage_best_effort(stage_ref))
        raise


async def run_partitioned_compact_stage_and_swap(fhir: Any, ctx: Any) -> dict[str, Any]:
    """Build a compacted LIST-partitioned overlay directly leaf-by-leaf, verify, and swap."""
    owner_run_id = fhir.overlay_keys._BUILD_SCOPE.get()[0] or ctx.run_id
    stage_table = fhir._address_overlay_stage_table_name(owner_run_id)
    stage_ref = fhir._qt(ctx.schema, stage_table)
    orphan_cleanup = await fhir._cleanup_orphan_address_overlay_stages(ctx.schema, current_stage_table=stage_table)
    counts_by_source = await overlay_partitioning._fetch_source_counts(fhir, ctx.target_ref)
    specs = overlay_partitioning.plan_initial_partition_assignments(counts_by_source)
    plans = await _build_leaf_source_plans(fhir, ctx, specs, counts_by_source)
    state = _CompactBuildState(
        schema=ctx.schema,
        stage_table=stage_table,
        stage_ref=stage_ref,
        owner_run_id=owner_run_id,
        config=configured_compact_worker_settings(fhir),
    )
    build_started = time.monotonic()
    try:
        async with fhir.db.transaction():
            await fhir.db.status(
                overlay_partitioning.create_partitioned_overlay_parent_sql(ctx.schema, stage_table, fhir)
            )
            state.is_parent_created = True
            for statement in overlay_partitioning.overlay_partition_index_statements(
                fhir, ctx.schema, stage_table, if_not_exists=False
            ):
                await fhir.db.status(statement)
        await _populate_all_compact_leaves(fhir, state, plans, ctx.baseline, ctx.cancel_check)
        build_wall = max(0.0, time.monotonic() - build_started)
        phase_seconds_by_name = {
            "ctas_seconds": round(max(state.leaf_ctas_seconds, default=0.0), 3),
            "index_seconds": round(max(state.leaf_index_seconds, default=0.0), 3),
            "analyze_seconds": round(max(state.leaf_analyze_seconds, default=0.0), 3),
            "build_partitioned_seconds": round(build_wall, 3),
        }
        return await _verify_and_swap_partitioned_compact(
            fhir, ctx, state, specs, orphan_cleanup, phase_seconds_by_name
        )
    except BaseException:
        if not state.is_cutover_started:
            await overlay_verify.drain_overlay_cleanup(_cleanup_failed_partitioned_compact(fhir, state))
        raise

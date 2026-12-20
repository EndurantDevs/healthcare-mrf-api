# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Bounded-memory hash-partitioned parallel insert for the PractitionerRole address overlay."""

from __future__ import annotations

import asyncio
import os
import re
import time
from dataclasses import dataclass
from typing import Any

from process import provider_directory_address_batch as overlay_batch
from process import provider_directory_address_overlay_keys as overlay_keys
from process import provider_directory_address_overlay_role_parallel_sql as role_sql
from process import provider_directory_address_overlay_verify as overlay_verify
from process import provider_directory_overlay_compact_staging as compact_staging

DEFAULT_ROLE_MIN_PAGES = 16_384
DEFAULT_ROLE_SCOPED_SMALL_MAX_ROWS = 250_000
DEFAULT_ROLE_PROGRESS_THROTTLE_SECONDS = 30.0
ROLE_CTID_MAX_CHUNK_PAGES = 100_000
ROLE_CTID_MIN_CHUNK_PAGES = 8_192
DEFAULT_SELECTIVE_LOC_MAX_ROWS = 100_000
DEFAULT_ROLE_WORK_MEM = "256MB"
_WORK_MEM_RE = re.compile(r"^[1-9][0-9]{0,5}(?:kB|MB|GB)$")
_ROLE_TABLE_NAME = "provider_directory_practitioner_role"
_LOCATION_TABLE_NAME = "provider_directory_location"
_ROLE_UNIQUE_KEY_COLUMNS = frozenset({"source_id", "resource_id"})
_STAGE1_PLANNER_SETTINGS = ("SET LOCAL enable_mergejoin = off;",)
_STAGE2B_PLANNER_SETTINGS = ("SET LOCAL enable_hashagg = off;",)
_PLANNER_GUC_BY_SETTING = {
    "SET LOCAL enable_mergejoin = off;": "enable_mergejoin",
    "SET LOCAL enable_hashagg = off;": "enable_hashagg",
}

build_stage1_insert_sql = role_sql.build_stage1_insert_sql
build_stage2_select_sql = role_sql.build_stage2_select_sql


@dataclass(frozen=True)
class ParallelRolePlan:
    """Resolved chunking, partitioning, and concurrency settings for PractitionerRole."""

    heap_pages: int
    concurrency: int
    partition_count: int
    ctid_predicates: tuple[str, ...]
    work_mem: str
    use_separate_transactions: bool
    final_partition_count: int = 8


@dataclass(frozen=True)
class _PartitionedScratch:
    parent_ref: str
    child_refs: tuple[str, ...]


@dataclass(frozen=True)
class _ParallelRunContext:
    schema: str
    owner_run_id: str | None
    context_by_name: dict[str, str]
    source_ids: list[str] | tuple[str, ...]
    location_key_table: str | None
    plan: ParallelRolePlan


def _env_non_negative_int(env_name: str, default: int) -> int:
    raw_value = os.getenv(env_name)
    if raw_value is None:
        return default
    try:
        parsed = int(raw_value.strip())
    except ValueError:
        return default
    return max(0, parsed)


def configured_role_work_mem() -> str:
    """Return a validated PostgreSQL work_mem setting for parallel role workers."""
    raw_value = (os.getenv("HLTHPRT_OVERLAY_ROLE_WORK_MEM") or "").strip()
    return raw_value if _WORK_MEM_RE.fullmatch(raw_value) else DEFAULT_ROLE_WORK_MEM


def partition_count_for_pages(heap_pages: int) -> int:
    """Select location hash partition count so Stage 2A hash tables fit bounded work_mem."""
    if heap_pages >= 1_000_000:
        return 64
    if heap_pages >= 100_000:
        return 16
    return 8


def final_partition_count_for_pages(heap_pages: int) -> int:
    """Select (address_key, npi) reduce partition count so Stage 2B collapse stays inside work_mem."""
    if heap_pages >= 1_000_000:
        return 128
    if heap_pages >= 100_000:
        return 16
    return 8


def ctid_predicates_for_pages(heap_pages: int, *, alias: str, concurrency: int) -> tuple[str, ...]:
    """Split a heap into contiguous, exhaustive Tid Range Scan predicates for ``alias``."""
    if heap_pages < ROLE_CTID_MIN_CHUNK_PAGES * 2:
        return ("",)
    target_chunks = max(concurrency * 4, 2)
    step = min(
        ROLE_CTID_MAX_CHUNK_PAGES,
        max(ROLE_CTID_MIN_CHUNK_PAGES, (heap_pages + target_chunks - 1) // target_chunks),
    )
    if step >= heap_pages:
        return ("",)
    predicates: list[str] = []
    start = 0
    while start < heap_pages:
        end = start + step
        if start == 0:
            predicates.append(f"{alias}.ctid < '({end},0)'::tid")
        elif end >= heap_pages:
            predicates.append(f"{alias}.ctid >= '({start},0)'::tid")
            break
        else:
            predicates.append(f"({alias}.ctid >= '({start},0)'::tid AND {alias}.ctid < '({end},0)'::tid)")
        start = end
    return tuple(predicates) if len(predicates) > 1 else ("",)


def role_ctid_predicates(heap_pages: int, *, concurrency: int) -> tuple[str, ...]:
    """Split the PractitionerRole heap into contiguous, exhaustive Tid Range Scan chunks."""
    return ctid_predicates_for_pages(heap_pages, alias="role", concurrency=concurrency)


def _is_staged_relation_override(fhir: Any, table_name: str) -> bool:
    """Return True when ``table_name`` resolves to an immutable edition-staged scratch heap."""
    overrides = getattr(fhir, "_PROVIDER_DIRECTORY_ARTIFACT_RELATION_OVERRIDES", None)
    if overrides is None:
        return False
    scoped_relation = overrides.get().get(table_name)
    return isinstance(scoped_relation, str) and scoped_relation != table_name


def _is_staged_role_override(fhir: Any) -> bool:
    """Return True when PractitionerRole resolves to a unique edition-staged scratch heap."""
    return _is_staged_relation_override(fhir, _ROLE_TABLE_NAME)


def _is_admitted_overlay_build(fhir: Any) -> bool:
    """Return True for admitted CMS or Profile builds whose scratch tables are pre-accounted."""
    from process.provider_directory_cms_preparation import _ACTIVE as nonprofile_admission

    return nonprofile_admission.get() is not None or fhir._provider_directory_profile_capacity_admission() is not None


async def _relation_heap_pages(fhir: Any, relation_ref: str) -> int | None:
    """Return heap page count for a plain table or partitioned root, or None for subqueries/views."""
    if not relation_ref or relation_ref.lstrip().startswith("("):
        return None
    meta_row = await fhir.db.first(
        """
        SELECT cls.relkind::text,
               CASE
                 WHEN cls.relkind = 'p' THEN COALESCE((
                     SELECT SUM(pg_catalog.pg_relation_size(pt.relid)) / current_setting('block_size')::bigint
                       FROM pg_catalog.pg_partition_tree(cls.oid) AS pt
                      WHERE pt.isleaf
                 ), 0)::bigint
                 ELSE (pg_catalog.pg_relation_size(cls.oid) / current_setting('block_size')::bigint)::bigint
               END
          FROM pg_catalog.pg_class AS cls
         WHERE cls.oid = to_regclass(:relation_ref)
        """,
        relation_ref=relation_ref,
    )
    if meta_row is None or meta_row[0] not in {"r", "p"} or meta_row[1] is None:
        return None
    return int(meta_row[1])


async def _has_unique_source_resource_index(fhir: Any, relation_ref: str) -> bool:
    """Return True when the physical role table enforces unique (source_id, resource_id)."""
    index_rows = await fhir.db.all(
        """
        SELECT ARRAY(
            SELECT att.attname::text
              FROM unnest(idx.indkey) WITH ORDINALITY AS key_col(attnum, ordinal)
              JOIN pg_catalog.pg_attribute AS att
                ON att.attrelid = idx.indrelid
               AND att.attnum = key_col.attnum
             WHERE key_col.ordinal <= idx.indnkeyatts
             ORDER BY key_col.ordinal
        ) AS key_columns
          FROM pg_catalog.pg_index AS idx
         WHERE idx.indrelid = to_regclass(:relation_ref)
           AND idx.indisunique
           AND idx.indisvalid
           AND NOT idx.indisexclusion
           AND idx.indexprs IS NULL
           AND idx.indpred IS NULL
        """,
        relation_ref=relation_ref,
    )
    for index_row in index_rows:
        key_columns = index_row[0] if index_row else None
        if key_columns and set(key_columns) == _ROLE_UNIQUE_KEY_COLUMNS and len(key_columns) == 2:
            return True
    return False


def _is_parallel_role_enabled(fhir: Any) -> bool:
    """Return True when the native overlay path is active and the build is not admitted."""
    return overlay_keys._native_location_batch(fhir) is not None and not _is_admitted_overlay_build(fhir)


async def _sample_scoped_role_rows(
    database: Any,
    sample_sql: str,
    source_ids: list[str],
    row_limit: int,
    *,
    preserve_outer_settings: bool,
) -> Any:
    """Execute bounded index-only probe with transaction-local planner guards."""
    from process.entity_address_cutover_contract import preserve_transaction_sql_settings
    from process.entity_address_unified import _sql_literal

    if preserve_outer_settings:
        async with preserve_transaction_sql_settings(
            database, ("enable_seqscan", "enable_bitmapscan", "statement_timeout"), _sql_literal
        ):
            await database.status("SET LOCAL enable_seqscan = off;")
            await database.status("SET LOCAL enable_bitmapscan = off;")
            await database.status("SET LOCAL statement_timeout = '5000ms';")
            return await database.scalar(sample_sql, source_ids=source_ids, row_limit=row_limit)
    await database.status("SET LOCAL enable_seqscan = off;")
    await database.status("SET LOCAL enable_bitmapscan = off;")
    await database.status("SET LOCAL statement_timeout = '5000ms';")
    return await database.scalar(sample_sql, source_ids=source_ids, row_limit=row_limit)


async def _run_scoped_role_probe(
    database: Any,
    role_relation: str,
    source_ids: list[str],
    row_limit: int,
    *,
    preserve_outer_settings: bool,
) -> Any:
    """Guard on a leading source_id btree index before executing the bounded probe."""
    has_index_sql = (
        "SELECT EXISTS ("
        "  SELECT 1 FROM pg_catalog.pg_index AS idx"
        "    JOIN pg_catalog.pg_class AS ic ON ic.oid = idx.indexrelid"
        "    JOIN pg_catalog.pg_am AS am ON am.oid = ic.relam"
        "    JOIN pg_catalog.pg_attribute AS att"
        "      ON att.attrelid = idx.indrelid AND att.attnum = idx.indkey[0]"
        "   WHERE idx.indrelid = to_regclass(:rel)"
        "     AND idx.indisvalid AND idx.indisready"
        "     AND idx.indpred IS NULL AND idx.indexprs IS NULL"
        "     AND am.amname = 'btree' AND att.attname = 'source_id'"
        ");"
    )
    sample_sql = (
        f"SELECT count(*) FROM (SELECT 1 FROM {role_relation}"
        " WHERE source_id = ANY(CAST(:source_ids AS varchar[]))"
        " LIMIT :row_limit) AS scoped_role_sample;"
    )
    if not await database.scalar(has_index_sql, rel=role_relation):
        return None
    if hasattr(database, "status"):
        return await _sample_scoped_role_rows(
            database, sample_sql, source_ids, row_limit, preserve_outer_settings=preserve_outer_settings
        )
    return await database.scalar(sample_sql, rel=role_relation, source_ids=source_ids, row_limit=row_limit)


async def _estimate_scoped_role_rows(
    fhir: Any,
    role_relation: str,
    source_ids: list[str] | tuple[str, ...],
    *,
    limit: int = DEFAULT_ROLE_SCOPED_SMALL_MAX_ROWS,
) -> int | None:
    """Count scoped PractitionerRole rows up to limit via a leading source_id btree index."""
    if not source_ids or limit <= 0:
        return None
    has_outer_tx = hasattr(fhir.db, "_transaction_binding") and fhir.db._transaction_binding() is not None
    can_open_tx = has_outer_tx or (hasattr(fhir.db, "transaction") and getattr(fhir.db, "engine", None) is not None)
    try:
        if can_open_tx:
            async with fhir.db.transaction():
                estimated_row_count = await _run_scoped_role_probe(
                    fhir.db, role_relation, list(source_ids), int(limit), preserve_outer_settings=has_outer_tx
                )
        else:
            estimated_row_count = await _run_scoped_role_probe(
                fhir.db, role_relation, list(source_ids), int(limit), preserve_outer_settings=False
            )
    except Exception:
        return None
    if isinstance(estimated_row_count, (int, float)) and not isinstance(estimated_row_count, bool):
        return int(estimated_row_count) if estimated_row_count >= 0 else None
    return None


async def inspect_parallel_role_plan(
    fhir: Any,
    schema: str,
    *,
    source_ids: list[str] | tuple[str, ...] = (),
) -> ParallelRolePlan | None:
    """Return an execution plan when PractitionerRole qualifies for parallel hash-partitioned insert."""
    if not _is_parallel_role_enabled(fhir) or getattr(fhir.db, "engine", None) is None:
        return None
    role_relation = fhir._qt(schema, _ROLE_TABLE_NAME)
    heap_pages = await _relation_heap_pages(fhir, role_relation)
    if heap_pages is None:
        return None
    min_pages = _env_non_negative_int("HLTHPRT_OVERLAY_ROLE_PARALLEL_MIN_PAGES", DEFAULT_ROLE_MIN_PAGES)
    if heap_pages < min_pages:
        return None
    if not _is_staged_role_override(fhir) and not await _has_unique_source_resource_index(fhir, role_relation):
        return None
    loc_pages = await _relation_heap_pages(fhir, fhir._qt(schema, _LOCATION_TABLE_NAME)) or 0
    partition_sizing_pages = max(heap_pages, loc_pages)
    has_outer_tx = hasattr(fhir.db, "_transaction_binding") and fhir.db._transaction_binding() is not None
    concurrency = 1 if has_outer_tx else compact_staging.staging_concurrency(fhir)
    scoped_small_max = _env_non_negative_int(
        "HLTHPRT_OVERLAY_ROLE_SCOPED_SMALL_MAX_ROWS", DEFAULT_ROLE_SCOPED_SMALL_MAX_ROWS
    )
    estimated_rows = (
        await _estimate_scoped_role_rows(fhir, role_relation, source_ids, limit=scoped_small_max)
        if source_ids and scoped_small_max > 0 and not _is_staged_role_override(fhir)
        else None
    )
    if estimated_rows is not None and estimated_rows < scoped_small_max:
        return ParallelRolePlan(
            heap_pages=heap_pages,
            concurrency=concurrency,
            partition_count=8,
            ctid_predicates=("",),
            work_mem=configured_role_work_mem(),
            use_separate_transactions=not has_outer_tx,
            final_partition_count=8,
        )
    return ParallelRolePlan(
        heap_pages=heap_pages,
        concurrency=concurrency,
        partition_count=partition_count_for_pages(partition_sizing_pages),
        ctid_predicates=role_ctid_predicates(heap_pages, concurrency=concurrency),
        work_mem=configured_role_work_mem(),
        use_separate_transactions=not has_outer_tx,
        final_partition_count=final_partition_count_for_pages(heap_pages),
    )


async def _create_partitioned_table(
    fhir: Any,
    schema: str,
    owner_run_id: str | None,
    *,
    columns_sql: str,
    partition_count: int,
    use_separate_transactions: bool,
) -> _PartitionedScratch:
    """Atomically create an owner-tagged LIST-partitioned table with UNLOGGED child partitions."""
    parent_ref = fhir._unscoped_qt(schema, fhir._address_overlay_stage_table_name(owner_run_id))
    child_refs = tuple(
        fhir._unscoped_qt(schema, fhir._address_overlay_stage_table_name(owner_run_id)) for _ in range(partition_count)
    )

    async def _create_all() -> None:
        await fhir.db.status(f"CREATE TABLE {parent_ref} ({columns_sql}) PARTITION BY LIST (part_id);")
        for part_id, child_ref in enumerate(child_refs):
            await fhir.db.status(
                f"CREATE UNLOGGED TABLE {child_ref} PARTITION OF {parent_ref} "
                f"FOR VALUES IN ({part_id}) WITH (autovacuum_enabled = false);"
            )

    if use_separate_transactions:
        async with fhir.db.transaction():
            await _create_all()
        return _PartitionedScratch(parent_ref=parent_ref, child_refs=child_refs)

    try:
        await _create_all()
    except BaseException:
        await fhir._drop_address_overlay_stage_best_effort(parent_ref)
        raise
    return _PartitionedScratch(parent_ref=parent_ref, child_refs=child_refs)


def _validated_planner_gucs(planner_settings: tuple[str, ...]) -> tuple[str, ...]:
    gucs: list[str] = []
    for setting_sql in planner_settings:
        guc_name = _PLANNER_GUC_BY_SETTING.get(setting_sql)
        if guc_name is None:
            raise ValueError(f"Unsupported planner setting: {setting_sql!r}")
        gucs.append(guc_name)
    return tuple(gucs)


async def _execute_worker_body(
    fhir: Any,
    sql_text: str,
    query_param_dict: dict[str, Any],
    *,
    plan: ParallelRolePlan,
    analyze_refs: tuple[str, ...],
    truncate_refs: tuple[str, ...],
    planner_settings: tuple[str, ...],
) -> int:
    await fhir.db.status(f"SET LOCAL work_mem = '{plan.work_mem}';")
    if plan.concurrency > 1:
        await fhir.db.status("SET LOCAL max_parallel_workers_per_gather = 0;")
    for setting_sql in planner_settings:
        await fhir.db.status(setting_sql)
    for analyze_ref in analyze_refs:
        await fhir.db.status(f"ANALYZE {analyze_ref};")
    inserted_count = fhir._coerce_rowcount(await fhir.db.status(sql_text, **query_param_dict))
    if truncate_refs:
        await fhir.db.status(f"TRUNCATE {', '.join(truncate_refs)};")
    return inserted_count


async def _execute_worker_statement(
    fhir: Any,
    sql_text: str,
    query_param_dict: dict[str, Any],
    *,
    plan: ParallelRolePlan,
    analyze_refs: tuple[str, ...] = (),
    truncate_refs: tuple[str, ...] = (),
    planner_settings: tuple[str, ...] = (),
) -> int:
    """Run one worker statement with scoped memory, allowlisted planner guards, ANALYZE, and TRUNCATE."""
    planner_gucs = _validated_planner_gucs(planner_settings)
    if plan.use_separate_transactions:
        async with fhir.db.transaction():
            return await _execute_worker_body(
                fhir,
                sql_text,
                query_param_dict,
                plan=plan,
                analyze_refs=analyze_refs,
                truncate_refs=truncate_refs,
                planner_settings=planner_settings,
            )
    preserved_gucs = ("work_mem", "max_parallel_workers_per_gather") if plan.concurrency > 1 else ("work_mem",)
    preserved_gucs = (*preserved_gucs, *planner_gucs)
    from process.entity_address_cutover_contract import preserve_transaction_sql_settings
    from process.entity_address_unified import _sql_literal

    async with preserve_transaction_sql_settings(fhir.db, preserved_gucs, _sql_literal):
        return await _execute_worker_body(
            fhir,
            sql_text,
            query_param_dict,
            plan=plan,
            analyze_refs=analyze_refs,
            truncate_refs=truncate_refs,
            planner_settings=planner_settings,
        )


def _format_progress_tick(
    progress_stage: str,
    completed: int,
    total: int,
    rows_done: int,
    started: float,
    progress_unit: str,
) -> str:
    elapsed = time.monotonic() - started
    if rows_done > 0:
        return f"{progress_stage} {completed}/{total} {progress_unit} rows={rows_done} seconds={elapsed:.0f}"
    return f"{progress_stage} {completed}/{total} {progress_unit} seconds={elapsed:.0f}"


async def _emit_progress_tick(
    tick_lock: asyncio.Lock,
    message: str,
) -> None:
    if tick_lock.locked():
        return
    async with tick_lock:
        try:
            await overlay_keys.report_step(message)
        except Exception:
            return


@dataclass
class _BoundedProgressTracker:
    """Mutable progress state for bounded worker execution without nonlocal closures."""

    progress_stage: str | None
    progress_unit: str
    total: int
    throttle_seconds: float
    started: float
    last_tick: float
    tick_lock: asyncio.Lock
    completed: int = 0
    rows_done: int = 0

    def record(self, worker_value: Any) -> None:
        """Advance completed job and row counters after one worker finishes."""
        self.completed += 1
        if isinstance(worker_value, int) and not isinstance(worker_value, bool):
            self.rows_done += worker_value

    async def maybe_tick(self, *, is_forced: bool = False) -> None:
        """Emit one throttled progress observation when the interval has elapsed."""
        if not self.progress_stage or self.total == 0:
            return
        if not is_forced and self.completed >= self.total:
            return
        now = time.monotonic()
        if not is_forced and (now - self.last_tick) < self.throttle_seconds:
            return
        if self.tick_lock.locked():
            return
        self.last_tick = now
        message = _format_progress_tick(
            self.progress_stage,
            self.completed,
            self.total,
            self.rows_done,
            self.started,
            self.progress_unit,
        )
        await _emit_progress_tick(self.tick_lock, message)

    async def heartbeat_loop(self) -> None:
        """Periodically emit progress ticks while long-running worker tasks execute."""
        interval = max(1.0, float(self.throttle_seconds))
        while True:
            await asyncio.sleep(interval)
            await self.maybe_tick()


async def _run_sequential_jobs(work_coros: list[Any], tracker: _BoundedProgressTracker) -> list[Any]:
    worker_values: list[Any] = []
    for work_coro in work_coros:
        worker_value = await work_coro()
        worker_values.append(worker_value)
        tracker.record(worker_value)
        await tracker.maybe_tick()
    return worker_values


async def _run_bounded(
    work_coros: list[Any],
    concurrency: int,
    *,
    progress_stage: str | None = None,
    progress_unit: str = "chunks",
    throttle_seconds: float = DEFAULT_ROLE_PROGRESS_THROTTLE_SECONDS,
    heartbeat_enabled: bool = False,
) -> list[Any]:
    """Execute worker coroutines with bounded concurrency, throttled progress, and shielded drain."""
    started = time.monotonic()
    tracker = _BoundedProgressTracker(
        progress_stage=progress_stage,
        progress_unit=progress_unit,
        total=len(work_coros),
        throttle_seconds=throttle_seconds,
        started=started,
        last_tick=started,
        tick_lock=asyncio.Lock(),
    )
    heartbeat_task = (
        asyncio.create_task(tracker.heartbeat_loop())
        if progress_stage and heartbeat_enabled and tracker.total > 0
        else None
    )
    try:
        if concurrency <= 1:
            return await _run_sequential_jobs(work_coros, tracker)
        semaphore = asyncio.Semaphore(concurrency)

        async def _guarded(work_coro: Any) -> Any:
            async with semaphore:
                worker_value = await work_coro()
            tracker.record(worker_value)
            await tracker.maybe_tick()
            return worker_value

        tasks = [asyncio.create_task(_guarded(work_coro)) for work_coro in work_coros]
        try:
            return list(await asyncio.gather(*tasks))
        except BaseException:
            for task in tasks:
                if not task.done() and not task.cancelling():
                    task.cancel()
            await overlay_verify.drain_overlay_cleanup(asyncio.gather(*tasks, return_exceptions=True))
            raise
    finally:
        if heartbeat_task is not None:
            heartbeat_task.cancel()
            await _drain_and_reraise_cancel(asyncio.gather(heartbeat_task, return_exceptions=True))


async def _run_role_stage_jobs(
    jobs: list[Any],
    plan: ParallelRolePlan,
    progress_stage: str,
    progress_unit: str,
) -> int:
    return sum(
        await _run_bounded(
            jobs,
            plan.concurrency,
            progress_stage=progress_stage,
            progress_unit=progress_unit,
            heartbeat_enabled=plan.use_separate_transactions,
        )
    )


def _build_role_context(
    fhir: Any,
    schema: str,
    stage_table: str,
    *,
    run_id: str | None,
    source_ids: list[str] | tuple[str, ...],
    location_key_table: str | None,
) -> dict[str, str]:
    """Assemble the exact SQL context dictionary shared with the standard overlay template."""
    context_by_name = fhir._address_overlay_sql_context(schema, stage_table, run_id)
    if location_key_table:
        context_by_name["location_key_table"] = fhir._unscoped_qt(schema, location_key_table)
        context_by_name.update(overlay_keys.ROW_VERSION_MATCH_SQL_BY_NAME)
    context_by_name["component_scope"] = fhir._provider_directory_overlay_scope_filter(
        "role",
        run_id=run_id,
        source_ids=source_ids,
    )
    return context_by_name


async def _partition_stage0_source(
    fhir: Any,
    *,
    relation_ref: str,
    alias: str,
    allow_ctid_chunking: bool,
    sql_builder: Any,
    source_params: dict[str, Any],
    plan: ParallelRolePlan,
) -> int:
    """Partition one Stage 0 input table across ctid chunks (only when immutable) or one statement."""
    heap_pages = await _relation_heap_pages(fhir, relation_ref) if allow_ctid_chunking else None
    predicates = (
        ctid_predicates_for_pages(heap_pages, alias=alias, concurrency=plan.concurrency)
        if heap_pages is not None
        else ("",)
    )
    jobs = [
        lambda ctid_predicate=ctid_predicate: _execute_worker_statement(
            fhir,
            sql_builder(ctid_predicate),
            source_params,
            plan=plan,
        )
        for ctid_predicate in predicates
    ]
    return sum(
        await _run_bounded(
            jobs,
            plan.concurrency,
            progress_stage=f"practitioner_role stage0 {alias}",
            progress_unit="chunks",
            heartbeat_enabled=plan.use_separate_transactions,
        )
    )


async def _run_stage0_partition_locations(
    fhir: Any,
    context_by_name: dict[str, str],
    *,
    source_ids: list[str] | tuple[str, ...],
    loc_scratch: _PartitionedScratch,
    keyed_scratch: _PartitionedScratch | None,
    plan: ParallelRolePlan,
) -> tuple[int, int]:
    """Partition active Location rows and staged location keys by (source_id, resource_id)."""
    started = time.monotonic()
    has_source_filter = bool(source_ids)
    source_params: dict[str, Any] = {"source_ids": list(source_ids)} if has_source_filter else {}
    loc_total = await _partition_stage0_source(
        fhir,
        relation_ref=context_by_name["location_table"],
        alias="loc",
        allow_ctid_chunking=_is_staged_relation_override(fhir, _LOCATION_TABLE_NAME),
        sql_builder=lambda ctid_predicate: role_sql.build_location_partition_insert_sql(
            context_by_name,
            partition_table_ref=loc_scratch.parent_ref,
            partition_count=plan.partition_count,
            ctid_predicate=ctid_predicate,
            has_source_filter=has_source_filter,
            has_location_key_table=keyed_scratch is not None,
        ),
        source_params=source_params,
        plan=plan,
    )
    keyed_total = 0
    if keyed_scratch is not None:
        keyed_total = await _partition_stage0_source(
            fhir,
            relation_ref=context_by_name["location_key_table"],
            alias="keyed",
            allow_ctid_chunking=True,
            sql_builder=lambda ctid_predicate: role_sql.build_key_partition_insert_sql(
                context_by_name,
                partition_table_ref=keyed_scratch.parent_ref,
                partition_count=plan.partition_count,
                ctid_predicate=ctid_predicate,
                has_source_filter=has_source_filter,
            ),
            source_params=source_params,
            plan=plan,
        )
    await overlay_keys.report_step(
        f"practitioner_role stage0 locations={loc_total} keys={keyed_total} "
        f"partitions={plan.partition_count} seconds={time.monotonic() - started:.0f}"
    )
    return loc_total, keyed_total


async def _run_stage0_selective_locations(
    fhir: Any,
    context_by_name: dict[str, str],
    *,
    role_scratch: _PartitionedScratch,
    loc_scratch: _PartitionedScratch,
    keyed_scratch: _PartitionedScratch | None,
    plan: ParallelRolePlan,
) -> tuple[int, int]:
    """Stage only the distinct (source_id, loc_res_id) rows mapped by small selective Stage 1 runs."""
    started = time.monotonic()
    loc_jobs = [
        lambda pid=part_idx, rc=role_ref, lc=loc_scratch.child_refs[part_idx]: _execute_worker_statement(
            fhir,
            role_sql.build_selective_location_insert_sql(
                context_by_name,
                part_id=pid,
                role_child_ref=rc,
                loc_child_ref=lc,
                has_location_key_table=keyed_scratch is not None,
            ),
            {},
            plan=plan,
        )
        for part_idx, role_ref in enumerate(role_scratch.child_refs)
    ]
    loc_total = await _run_role_stage_jobs(loc_jobs, plan, "practitioner_role stage0 locations", "partitions")
    keyed_total = 0
    if keyed_scratch is not None:
        key_jobs = [
            lambda pid=part_idx, rc=role_ref, kc=keyed_scratch.child_refs[part_idx]: _execute_worker_statement(
                fhir,
                role_sql.build_selective_key_insert_sql(
                    context_by_name,
                    part_id=pid,
                    role_child_ref=rc,
                    keyed_child_ref=kc,
                ),
                {},
                plan=plan,
            )
            for part_idx, role_ref in enumerate(role_scratch.child_refs)
        ]
        keyed_total = await _run_role_stage_jobs(key_jobs, plan, "practitioner_role stage0 keys", "partitions")
    await overlay_keys.report_step(
        f"practitioner_role stage0 mode=selective locations={loc_total} keys={keyed_total} "
        f"partitions={plan.partition_count} seconds={time.monotonic() - started:.0f}"
    )
    return loc_total, keyed_total


async def _run_role_stage_with_timing(
    jobs: list[Any],
    plan: ParallelRolePlan,
    progress_stage: str,
    progress_unit: str,
) -> tuple[int, float]:
    """Execute one role stage via _run_bounded and return (total_rows, max_worker_seconds)."""
    worker_durations: list[float] = []

    async def _timed_job(job_fn: Any) -> Any:
        job_started = time.monotonic()
        try:
            return await job_fn()
        finally:
            worker_durations.append(time.monotonic() - job_started)

    timed_jobs = [lambda job_fn=job_fn: _timed_job(job_fn) for job_fn in jobs]
    total_rows = sum(
        await _run_bounded(
            timed_jobs,
            plan.concurrency,
            progress_stage=progress_stage,
            progress_unit=progress_unit,
            heartbeat_enabled=plan.use_separate_transactions,
        )
    )
    return total_rows, max(worker_durations, default=0.0)


async def _run_stage1_map(
    fhir: Any,
    context_by_name: dict[str, str],
    query_param_dict: dict[str, Any],
    *,
    role_scratch: _PartitionedScratch,
    plan: ParallelRolePlan,
) -> int:
    """Populate the location-hash-partitioned PractitionerRole scratch table across ctid chunks."""
    started = time.monotonic()
    stage1_jobs = [
        lambda ctid_predicate=ctid_predicate: _execute_worker_statement(
            fhir,
            role_sql.build_stage1_insert_sql(
                context_by_name,
                partition_table_ref=role_scratch.parent_ref,
                partition_count=plan.partition_count,
                ctid_predicate=ctid_predicate,
            ),
            query_param_dict,
            plan=plan,
            planner_settings=_STAGE1_PLANNER_SETTINGS,
        )
        for ctid_predicate in plan.ctid_predicates
    ]
    stage1_total, max_worker_seconds = await _run_role_stage_with_timing(
        stage1_jobs,
        plan,
        "practitioner_role stage1",
        "chunks",
    )
    await overlay_keys.report_step(
        f"practitioner_role stage1 chunks={len(plan.ctid_predicates)} "
        f"rows={stage1_total} seconds={time.monotonic() - started:.0f} "
        f"max_worker_seconds={max_worker_seconds:.1f}"
    )
    return stage1_total


async def _run_stage2a_join(
    fhir: Any,
    context_by_name: dict[str, str],
    *,
    role_scratch: _PartitionedScratch,
    loc_scratch: _PartitionedScratch,
    keyed_scratch: _PartitionedScratch | None,
    final_scratch: _PartitionedScratch,
    plan: ParallelRolePlan,
) -> int:
    """Hash-join each location partition locally and route joined rows by (address_key, npi) partition."""
    started = time.monotonic()
    jobs = []
    for part_idx, role_child_ref in enumerate(role_scratch.child_refs):
        loc_child_ref = loc_scratch.child_refs[part_idx]
        keyed_child_ref = keyed_scratch.child_refs[part_idx] if keyed_scratch is not None else None
        analyze_refs = (
            (loc_child_ref, keyed_child_ref, role_child_ref)
            if keyed_child_ref is not None
            else (loc_child_ref, role_child_ref)
        )
        jobs.append(
            lambda rc=role_child_ref, lc=loc_child_ref, kc=keyed_child_ref, ar=analyze_refs: _execute_worker_statement(
                fhir,
                role_sql.build_stage2a_join_sql(
                    fhir,
                    context_by_name,
                    role_child_ref=rc,
                    loc_child_ref=lc,
                    keyed_child_ref=kc,
                    final_parent_ref=final_scratch.parent_ref,
                    final_partition_count=plan.final_partition_count,
                ),
                {},
                plan=plan,
                analyze_refs=ar,
                truncate_refs=ar,
            )
        )
    joined_total, max_worker_seconds = await _run_role_stage_with_timing(
        jobs,
        plan,
        "practitioner_role stage2a",
        "partitions",
    )
    await overlay_keys.report_step(
        f"practitioner_role stage2a partitions={plan.partition_count} "
        f"rows={joined_total} seconds={time.monotonic() - started:.0f} "
        f"max_worker_seconds={max_worker_seconds:.1f}"
    )
    return joined_total


async def _run_stage2b_reduce(
    fhir: Any,
    context_by_name: dict[str, str],
    *,
    final_scratch: _PartitionedScratch,
    plan: ParallelRolePlan,
) -> int:
    """Collapse each (address_key, npi) partition, attach archive/address fields, and insert into stage."""
    started = time.monotonic()
    published_at = await fhir.db.scalar("SELECT now()::timestamp without time zone;")
    reduce_param_by_name = {"published_at": published_at}
    stage2b_jobs = [
        lambda child_ref=child_ref: _execute_worker_statement(
            fhir,
            overlay_batch.component_insert_sql(
                fhir,
                context_by_name,
                role_sql.build_stage2_select_sql(
                    fhir,
                    context_by_name,
                    child_partition_ref=child_ref,
                    bind_published_at=True,
                ),
            ),
            reduce_param_by_name,
            plan=plan,
            analyze_refs=(child_ref,),
            truncate_refs=(child_ref,),
            planner_settings=_STAGE2B_PLANNER_SETTINGS,
        )
        for child_ref in final_scratch.child_refs
    ]
    inserted_total, max_worker_seconds = await _run_role_stage_with_timing(
        stage2b_jobs,
        plan,
        "practitioner_role stage2b",
        "partitions",
    )
    await overlay_keys.report_step(
        f"practitioner_role stage2b partitions={plan.final_partition_count} "
        f"rows={inserted_total} seconds={time.monotonic() - started:.0f} "
        f"max_worker_seconds={max_worker_seconds:.1f}"
    )
    return inserted_total


async def _drain_and_reraise_cancel(awaitable: Any) -> Any:
    """Shield cleanup to completion and re-raise CancelledError if cancellation arrived mid-cleanup."""
    cleanup_task = asyncio.ensure_future(awaitable)
    is_cancelled = False
    while True:
        try:
            outcome = await asyncio.shield(cleanup_task)
            break
        except asyncio.CancelledError:
            if cleanup_task.cancelled():
                raise
            is_cancelled = True
    if is_cancelled:
        raise asyncio.CancelledError
    return outcome


async def _drop_scratch_best_effort(
    fhir: Any,
    scratches: list[_PartitionedScratch],
    *,
    drain_cleanup: bool,
) -> None:
    """Drop all tracked scratch parent tables, draining and propagating cancellation outside outer tx."""

    async def _drop_all() -> None:
        while scratches:
            scratch = scratches.pop()
            await fhir._drop_address_overlay_stage_best_effort(scratch.parent_ref)

    if drain_cleanup:
        await _drain_and_reraise_cancel(_drop_all())
    else:
        await _drop_all()


async def _create_tracked_scratch(
    fhir: Any,
    run_context: _ParallelRunContext,
    *,
    columns_sql: str,
    partition_count: int,
    tracked_scratches: list[_PartitionedScratch],
) -> _PartitionedScratch:
    scratch = await _create_partitioned_table(
        fhir,
        run_context.schema,
        run_context.owner_run_id,
        columns_sql=columns_sql,
        partition_count=partition_count,
        use_separate_transactions=run_context.plan.use_separate_transactions,
    )
    tracked_scratches.append(scratch)
    return scratch


async def _create_downstream_scratches(
    fhir: Any,
    run_context: _ParallelRunContext,
    tracked_scratches: list[_PartitionedScratch],
) -> tuple[_PartitionedScratch, _PartitionedScratch | None, _PartitionedScratch]:
    loc_scratch = await _create_tracked_scratch(
        fhir,
        run_context,
        columns_sql=role_sql.LOCATION_SCRATCH_COLUMNS_SQL,
        partition_count=run_context.plan.partition_count,
        tracked_scratches=tracked_scratches,
    )
    keyed_scratch = (
        await _create_tracked_scratch(
            fhir,
            run_context,
            columns_sql=role_sql.KEYED_SCRATCH_COLUMNS_SQL,
            partition_count=run_context.plan.partition_count,
            tracked_scratches=tracked_scratches,
        )
        if run_context.location_key_table
        else None
    )
    final_scratch = await _create_tracked_scratch(
        fhir,
        run_context,
        columns_sql=role_sql.FINAL_SCRATCH_COLUMNS_SQL,
        partition_count=run_context.plan.final_partition_count,
        tracked_scratches=tracked_scratches,
    )
    return loc_scratch, keyed_scratch, final_scratch


async def _populate_stage0_locations(
    fhir: Any,
    run_context: _ParallelRunContext,
    *,
    stage1_total: int,
    role_scratch: _PartitionedScratch,
    loc_scratch: _PartitionedScratch,
    keyed_scratch: _PartitionedScratch | None,
) -> tuple[int, int]:
    selective_max = _env_non_negative_int("HLTHPRT_OVERLAY_ROLE_SELECTIVE_LOC_MAX_ROWS", DEFAULT_SELECTIVE_LOC_MAX_ROWS)
    if stage1_total <= selective_max:
        return await _run_stage0_selective_locations(
            fhir,
            run_context.context_by_name,
            role_scratch=role_scratch,
            loc_scratch=loc_scratch,
            keyed_scratch=keyed_scratch,
            plan=run_context.plan,
        )
    return await _run_stage0_partition_locations(
        fhir,
        run_context.context_by_name,
        source_ids=run_context.source_ids,
        loc_scratch=loc_scratch,
        keyed_scratch=keyed_scratch,
        plan=run_context.plan,
    )


async def _run_location_join_and_reduce(
    fhir: Any,
    run_context: _ParallelRunContext,
    *,
    stage1_total: int,
    role_scratch: _PartitionedScratch,
    tracked_scratches: list[_PartitionedScratch],
) -> int:
    """Create downstream scratches, run Stage 0 + Stage 2A + Stage 2B, and drop early inputs."""
    loc_scratch, keyed_scratch, final_scratch = await _create_downstream_scratches(
        fhir,
        run_context,
        tracked_scratches,
    )
    await _populate_stage0_locations(
        fhir,
        run_context,
        stage1_total=stage1_total,
        role_scratch=role_scratch,
        loc_scratch=loc_scratch,
        keyed_scratch=keyed_scratch,
    )
    await _run_stage2a_join(
        fhir,
        run_context.context_by_name,
        role_scratch=role_scratch,
        loc_scratch=loc_scratch,
        keyed_scratch=keyed_scratch,
        final_scratch=final_scratch,
        plan=run_context.plan,
    )
    early_scratches = [
        scratch_table for scratch_table in (role_scratch, loc_scratch, keyed_scratch) if scratch_table is not None
    ]
    for scratch in early_scratches:
        if scratch in tracked_scratches:
            tracked_scratches.remove(scratch)
    await _drop_scratch_best_effort(
        fhir,
        early_scratches,
        drain_cleanup=run_context.plan.use_separate_transactions,
    )
    return await _run_stage2b_reduce(
        fhir,
        run_context.context_by_name,
        final_scratch=final_scratch,
        plan=run_context.plan,
    )


async def insert_practitioner_role_parallel(
    fhir: Any,
    schema: str,
    stage_table: str,
    *,
    run_id: str | None,
    source_ids: list[str] | tuple[str, ...],
    query_param_dict: dict[str, Any],
    location_key_table: str | None,
) -> int | None:
    """Insert collapsed PractitionerRole rows via bounded hash-partitioned parallel map-reduce."""
    plan = await inspect_parallel_role_plan(fhir, schema, source_ids=source_ids)
    if plan is None:
        return None
    run_context = _ParallelRunContext(
        schema=schema,
        owner_run_id=overlay_keys._BUILD_SCOPE.get()[0] or run_id,
        context_by_name=_build_role_context(
            fhir,
            schema,
            stage_table,
            run_id=run_id,
            source_ids=source_ids,
            location_key_table=location_key_table,
        ),
        source_ids=source_ids,
        location_key_table=location_key_table,
        plan=plan,
    )
    tracked_scratches: list[_PartitionedScratch] = []
    try:
        role_scratch = await _create_tracked_scratch(
            fhir,
            run_context,
            columns_sql=role_sql.ROLE_SCRATCH_COLUMNS_SQL,
            partition_count=plan.partition_count,
            tracked_scratches=tracked_scratches,
        )
        stage1_total = await _run_stage1_map(
            fhir,
            run_context.context_by_name,
            query_param_dict,
            role_scratch=role_scratch,
            plan=plan,
        )
        if stage1_total == 0:
            return 0
        return await _run_location_join_and_reduce(
            fhir,
            run_context,
            stage1_total=stage1_total,
            role_scratch=role_scratch,
            tracked_scratches=tracked_scratches,
        )
    finally:
        await _drop_scratch_best_effort(fhir, tracked_scratches, drain_cleanup=plan.use_separate_transactions)

# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Rolling per-leaf in-place compaction for LIST (source_id) address overlays."""

from __future__ import annotations

import asyncio
import logging
import os
import random
import re
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from typing import Any

from process import provider_directory_address_overlay_alias_fast as overlay_alias_fast
from process import provider_directory_address_overlay_cutover as overlay_cutover
from process import provider_directory_address_overlay_partitioning as overlay_partitioning
from process import provider_directory_address_overlay_rekey as overlay_rekey
from process import provider_directory_address_overlay_rekey_partitioned as overlay_rekey_part
from process import provider_directory_address_overlay_role_parallel as role_parallel
from process import provider_directory_address_overlay_schema as overlay_schema
from process import provider_directory_address_overlay_stage_ops as overlay_stage_ops
from process import provider_directory_address_overlay_verify as overlay_verify
from process.provider_directory_address_overlay_collapse import (
    COMPACT_CONTENT_KEY_COLUMNS,
    singleton_resource_guard_sql,
)

LOGGER = logging.getLogger(__name__)
DEFAULT_SKIP_CLEAN_LEAVES = True
DEFAULT_SKIP_MAX_DEAD_RATIO = 0.10
RETIRED_LEAF_DROP_RETRY_SECONDS = 30.0
RETIRED_LEAF_DROP_POLL_SECONDS = 0.5
GUARD_ACQUIRE_RETRY_BUDGET_SECONDS = 30.0
ROLLBACK_STATEMENT_TIMEOUT = "5000ms"
AUTOVACUUM_PAUSE_LOCK_TIMEOUT = "3000ms"
AUTOVACUUM_PAUSE_RETRY_BUDGET_SECONDS = 15.0
AUTOVACUUM_RESTORE_LOCK_TIMEOUT = "500ms"
_GENERATED_LEAF_SUFFIX_RE = re.compile(r"^(pd_ovl_(?:s_[0-9a-f]{12}|b\d{2}(?:_s\d{2})?))_[0-9a-f]{8}$")
_SQL_STRING_LITERAL_RE = re.compile(r"'((?:''|[^'])*)'")
_SINGLE_BOUND_CHK_RE = re.compile(
    r"^CHECK \(\(\(source_id IS NOT NULL\) AND \(\(source_id\)::text = '((?:''|[^'])*)'::text\)\)\)$"
)
_MULTI_BOUND_CHK_RE = re.compile(
    r"^CHECK \(\(\(source_id IS NOT NULL\) AND \(\(source_id\)::text = ANY "
    r"\(\(ARRAY\[((?:'(?:''|[^'])*'::character varying(?:, )?)+)\]\)::text\[\]\)\)\)\)$"
)


@dataclass(frozen=True)
class _RollingCompactOptions:
    skip_clean_leaves: bool
    max_dead_ratio: float
    solo_verify_gather: int
    worker_config: overlay_rekey_part._CompactWorkerConfig


@dataclass
class _RollingCompactTotals:
    incumbent_baseline_by_leaf: dict[str, tuple[overlay_verify.OverlayIntegrityBaseline, Any]] = field(
        default_factory=dict
    )
    final_baseline_by_leaf: dict[str, tuple[overlay_verify.OverlayIntegrityBaseline, Any]] = field(default_factory=dict)
    incumbent_bytes_by_leaf: dict[str, dict[str, int]] = field(default_factory=dict)
    compacted_bytes_by_leaf: dict[str, dict[str, int]] = field(default_factory=dict)
    processed_leaf_names: set[str] = field(default_factory=set)
    unreclaimed_stage_tables: list[str] = field(default_factory=list)
    preserved_recovery_tables: list[str] = field(default_factory=list)
    rewritten_post_swap_reports: list[dict[str, Any]] = field(default_factory=list)
    has_committed_swap: bool = False
    rewritten_partition_count: int = 0
    skipped_clean_partition_count: int = 0
    stale_replaced_partition_count: int = 0
    total_rows_written: int = 0
    colliding_rows_total: int = 0
    baseline_seconds: float = 0.0
    ctas_seconds: float = 0.0
    index_seconds: float = 0.0
    analyze_seconds: float = 0.0
    verify_stage_seconds: float = 0.0
    sample_verify_seconds: float = 0.0
    cutover_seconds: float = 0.0
    post_swap_verify_seconds: float = 0.0
    cleanup_rollback_seconds: float = 0.0
    alias_generation: int = 0


@dataclass(frozen=True)
class _BuiltReplacementLeaf:
    temp_leaf_name: str
    rows_written: int
    colliding_rows: int
    candidate: overlay_verify.OverlayIntegrityBaseline
    verification_by_key: dict[str, Any]
    timing_seconds_by_phase: dict[str, float]
    compacted_storage: dict[str, int]
    sample_fingerprint: overlay_verify.OverlaySampleFingerprint | None
    is_frozen: bool


@dataclass(frozen=True)
class _LeafSwapArtifacts:
    old_leaf: overlay_partitioning.OverlayLivePartition
    temp_leaf_name: str
    final_leaf_name: str
    detached_cleanup_name: str
    candidate_parent: str
    swap_plan: overlay_partitioning.OverlayPartitionSwapPlan
    expected_parent_grantees: frozenset[str]
    is_frozen: bool


def _is_env_enabled(env_name: str, default: bool) -> bool:
    """Parse boolean env vars strictly: enabled by default when unset, unrecognized values disable."""
    raw = (os.getenv(env_name) or "").strip().lower()
    if not raw:
        return default
    return raw in {"1", "true", "yes", "on"}


def _env_float(env_name: str, default: float, *, minimum: float, maximum: float) -> float:
    raw = (os.getenv(env_name) or "").strip()
    if not raw:
        return default
    try:
        parsed = float(raw)
    except ValueError:
        return default
    return max(minimum, min(maximum, parsed))


async def _is_leaf_autovacuum_disabled(fhir: Any, leaf_ref: str) -> bool:
    """Check autovacuum_enabled using PostgreSQL's native boolean parser, failing closed on invalid options."""
    return bool(
        await fhir.db.scalar(
            """
            SELECT EXISTS (
                SELECT 1
                  FROM pg_catalog.pg_class AS c,
                       LATERAL unnest(COALESCE(c.reloptions, ARRAY[]::text[])) AS opt
                 WHERE c.oid = to_regclass(:rel)
                   AND lower(split_part(opt, '=', 1)) = 'autovacuum_enabled'
                   AND (
                        NOT pg_input_is_valid(split_part(opt, '=', 2), 'boolean')
                        OR NOT (split_part(opt, '=', 2)::boolean)
                   )
            );
            """,
            rel=leaf_ref,
        )
    )


def _resolve_rolling_compact_options(fhir: Any) -> _RollingCompactOptions:
    base_cfg = overlay_rekey_part.configured_compact_worker_settings(fhir)
    available = overlay_verify._available_pool_worker_capacity(fhir)
    index_concurrency = base_cfg.index_concurrency
    if available is not None:
        raw_idx_conc = overlay_rekey_part._env_int(
            "HLTHPRT_OVERLAY_COMPACT_INDEX_CONCURRENCY",
            overlay_rekey_part.DEFAULT_COMPACT_INDEX_CONCURRENCY,
            minimum=1,
            maximum=overlay_rekey_part.MAX_COMPACT_INDEX_CONCURRENCY,
        )
        index_concurrency = min(raw_idx_conc, available)
    worker_config = replace(base_cfg, max_workers=1, index_concurrency=max(1, index_concurrency))
    explicit_verify_gather = (os.getenv("HLTHPRT_OVERLAY_VERIFY_GATHER_WORKERS") or "").strip()
    solo_verify_gather = (
        overlay_verify._verify_worker_limits(fhir)[1]
        if explicit_verify_gather
        else min(overlay_verify.MAX_VERIFY_GATHER_WORKERS, 8)
    )
    return _RollingCompactOptions(
        skip_clean_leaves=_is_env_enabled("HLTHPRT_OVERLAY_COMPACT_SKIP_CLEAN_LEAVES", DEFAULT_SKIP_CLEAN_LEAVES),
        max_dead_ratio=_env_float(
            "HLTHPRT_OVERLAY_COMPACT_SKIP_MAX_DEAD_RATIO",
            DEFAULT_SKIP_MAX_DEAD_RATIO,
            minimum=0.0,
            maximum=1.0,
        ),
        solo_verify_gather=solo_verify_gather,
        worker_config=worker_config,
    )


def _sum_storage_bytes(storage_entries: list[dict[str, int]]) -> dict[str, int]:
    total_by_key = {"table_bytes": 0, "indexes_bytes": 0, "total_bytes": 0}
    for entry in storage_entries:
        for key in ("table_bytes", "indexes_bytes", "total_bytes"):
            total_by_key[key] += int(entry.get(key, 0))
    return total_by_key


def _sortable_timestamp(ts_text: str | None) -> tuple[int, Any] | None:
    if not ts_text:
        return None
    normalized = ts_text.strip().lower()
    if normalized == "-infinity":
        return (-1, "")
    if normalized == "infinity":
        return (2, "")
    try:
        parsed = datetime.fromisoformat(ts_text)
    except ValueError:
        return (1, ts_text)
    if parsed.tzinfo is not None:
        parsed = parsed.astimezone(timezone.utc).replace(tzinfo=None)
    return (0, parsed)


def _next_compacted_leaf_name(fhir: Any, old_leaf_name: str, existing_names: set[str]) -> str:
    match = _GENERATED_LEAF_SUFFIX_RE.match(old_leaf_name)
    prefix = match.group(1) if match else old_leaf_name[:48]
    while True:
        suffix = os.urandom(4).hex()
        candidate = fhir._bounded_identifier(f"{prefix}_{suffix}")
        if candidate != old_leaf_name and candidate not in existing_names:
            return candidate


def _is_bound_check_constraint_def(constraint_def: str, bound_values: tuple[str, ...]) -> bool:
    """Confirm a CHECK constraint matches PostgreSQL's exact NOT NULL and equality/ANY bound form."""
    single_match = _SINGLE_BOUND_CHK_RE.fullmatch(constraint_def)
    if single_match is not None:
        return len(bound_values) == 1 and single_match.group(1).replace("''", "'") == bound_values[0]
    multi_match = _MULTI_BOUND_CHK_RE.fullmatch(constraint_def)
    if multi_match is None:
        return False
    extracted_values = tuple(val.replace("''", "'") for val in _SQL_STRING_LITERAL_RE.findall(multi_match.group(1)))
    return bool(extracted_values) and set(extracted_values) == set(bound_values)


async def _ensure_incumbent_rollback_bound_check(
    fhir: Any,
    schema: str,
    old_leaf: overlay_partitioning.OverlayLivePartition,
) -> None:
    """Guarantee a validated bound CHECK on the incumbent so rollback ATTACH skips table scans."""
    leaf_ref = fhir._qt(schema, old_leaf.leaf_name)
    constraint_rows = await fhir.db.all(
        """
        SELECT conname::text, pg_get_constraintdef(oid)::text, convalidated
          FROM pg_catalog.pg_constraint
         WHERE conrelid = to_regclass(:rel)
           AND contype = 'c';
        """,
        rel=leaf_ref,
    )
    unvalidated_name: str | None = None
    for conname, condef, is_validated in constraint_rows:
        raw_def = str(condef or "")
        normalized_def = raw_def.removesuffix(" NOT VALID") if not bool(is_validated) else raw_def
        if _is_bound_check_constraint_def(normalized_def, old_leaf.bound_values):
            if bool(is_validated):
                return
            unvalidated_name = str(conname)
    check_name = unvalidated_name or fhir._bounded_identifier(f"{old_leaf.leaf_name}_rb_chk_{os.urandom(3).hex()}")
    if unvalidated_name is None:
        check_expr = overlay_partitioning.overlay_partition_check_sql(old_leaf.bound_values)

        async def _add_not_valid() -> None:
            async with fhir.db.transaction():
                await fhir.db.status(
                    f"SET LOCAL lock_timeout = '{fhir.PROVIDER_DIRECTORY_ARTIFACT_CUTOVER_LOCK_TIMEOUT}';"
                )
                await fhir.db.status(f"LOCK TABLE ONLY {leaf_ref} IN ACCESS EXCLUSIVE MODE NOWAIT;")
                await fhir.db.status(
                    f"ALTER TABLE {leaf_ref} ADD CONSTRAINT {fhir._q(check_name)} CHECK ({check_expr}) NOT VALID;"
                )

        await overlay_partitioning.retry_partition_swap_with_jitter(
            _add_not_valid,
            is_retryable=fhir._is_provider_directory_artifact_cutover_retryable,
        )
    await fhir.db.status(f"ALTER TABLE {leaf_ref} VALIDATE CONSTRAINT {fhir._q(check_name)};")


async def _pause_leaf_autovacuum_with_retry(fhir: Any, leaf_ref: str) -> None:
    """Disable autovacuum on a live leaf under bounded jittered retries without blocking API readers."""

    async def _attempt_pause() -> None:
        async with fhir.db.transaction():
            await fhir.db.status(f"SET LOCAL lock_timeout = '{AUTOVACUUM_PAUSE_LOCK_TIMEOUT}';")
            await fhir.db.status(f"ALTER TABLE {leaf_ref} SET (autovacuum_enabled = false);")

    await overlay_partitioning.retry_partition_swap_with_jitter(
        _attempt_pause,
        is_retryable=fhir._is_provider_directory_artifact_cutover_retryable,
        budget_seconds=AUTOVACUUM_PAUSE_RETRY_BUDGET_SECONDS,
    )


async def _restore_leaf_autovacuum_best_effort(fhir: Any, leaf_ref: str) -> None:
    """Best-effort restore autovacuum on an incumbent leaf when a rewrite does not complete."""
    try:
        async with fhir.db.transaction():
            await fhir.db.status(f"SET LOCAL lock_timeout = '{AUTOVACUUM_RESTORE_LOCK_TIMEOUT}';")
            await fhir.db.status(f"ALTER TABLE {leaf_ref} RESET (autovacuum_enabled);")
    except Exception:
        LOGGER.warning("Failed to restore autovacuum_enabled on %s after aborted rewrite", leaf_ref, exc_info=True)


async def _is_skipped_leaf_grant_safe(fhir: Any, schema: str, leaf_name: str) -> bool:
    """Freeze direct leaf write/read/MAINTAIN grants under SHARE ROW EXCLUSIVE without blocking API reads."""
    if not overlay_schema._has_transactional_alter_support(fhir.db):
        return True
    from sqlalchemy import text

    from process.entity_address_publication_permissions import make_relation_read_only
    from process.native_publication_read_access import _clear_read_grants
    from process.provider_directory_projection_stage import _copy_driver

    leaf_ref = fhir._qt(schema, leaf_name)

    async def _attempt_freeze() -> None:
        async with fhir.db.transaction() as session:
            await session.execute(text(f"SET LOCAL lock_timeout = '{AUTOVACUUM_PAUSE_LOCK_TIMEOUT}'"))
            await session.execute(text(f"LOCK TABLE {leaf_ref} IN SHARE ROW EXCLUSIVE MODE"))
            await make_relation_read_only(session, schema, leaf_name)
            driver = await _copy_driver(session)
            await _clear_read_grants(driver, leaf_ref)

    try:
        await overlay_partitioning.retry_partition_swap_with_jitter(
            _attempt_freeze,
            is_retryable=fhir._is_provider_directory_artifact_cutover_retryable,
            budget_seconds=AUTOVACUUM_PAUSE_RETRY_BUDGET_SECONDS,
        )
        return True
    except Exception as exc:
        if fhir._is_provider_directory_artifact_cutover_retryable(exc):
            LOGGER.warning(
                "Clean leaf %s.%s hit lock contention during grant freeze; falling back to rewrite",
                schema,
                leaf_name,
            )
            return False
        raise


async def _list_live_leaves_smallest_first(
    fhir: Any,
    schema: str,
    target_table: str,
) -> list[tuple[overlay_partitioning.OverlayLivePartition, int]]:
    live_partitions = await overlay_partitioning.read_live_overlay_partition_catalog(fhir, schema, target_table)
    sized_leaves: list[tuple[overlay_partitioning.OverlayLivePartition, int]] = []
    for part in live_partitions:
        size_bytes = int(
            await fhir.db.scalar(
                "SELECT COALESCE(pg_total_relation_size(to_regclass(:rel)), 0)::bigint;",
                rel=fhir._qt(schema, part.leaf_name),
            )
            or 0
        )
        sized_leaves.append((part, size_bytes))
    sized_leaves.sort(key=lambda item: (item[1], item[0].leaf_name))
    return sized_leaves


async def _assert_compact_alias_generation_current(fhir: Any, schema: str) -> int:
    alias_generation = await fhir._address_alias_generation(schema)
    artifact_generation = await fhir._address_alias_artifact_generation(
        schema, fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE
    )
    if artifact_generation != alias_generation:
        raise RuntimeError(
            "address_overlay_compact_alias_generation_stale: "
            f"artifact_generation={artifact_generation} alias_generation={alias_generation}"
        )
    return int(alias_generation)


async def _has_leaf_collisions(
    fhir: Any,
    leaf_ref: str,
    config: overlay_rekey_part._CompactWorkerConfig,
) -> bool:
    group_cols = ", ".join(f"src.{col}" for col in COMPACT_CONTENT_KEY_COLUMNS)
    guard_sql = singleton_resource_guard_sql("src")
    probe_sql = (
        "SELECT EXISTS ("
        f"SELECT 1 FROM {leaf_ref} AS src "
        "WHERE src.address_key IS NOT NULL "
        f"GROUP BY {group_cols}, {guard_sql} "
        "HAVING COUNT(*) > 1 LIMIT 1);"
    )
    if (
        overlay_alias_fast._uses_real_database(fhir)
        and not overlay_alias_fast._has_outer_transaction(fhir)
        and not role_parallel._is_admitted_overlay_build(fhir)
    ):
        async with fhir.db.transaction():
            await overlay_rekey_part._apply_compact_planner_settings(fhir, config)
            return bool(await fhir.db.scalar(probe_sql))
    return bool(await fhir.db.scalar(probe_sql))


async def _leaf_dead_tuple_ratio(fhir: Any, schema: str, leaf_name: str) -> float:
    stat_row = await fhir.db.first(
        """
        SELECT COALESCE(n_live_tup, 0)::bigint, COALESCE(n_dead_tup, 0)::bigint
          FROM pg_catalog.pg_stat_user_tables
         WHERE schemaname = :schema_name AND relname = :leaf_name;
        """,
        schema_name=schema,
        leaf_name=leaf_name,
    )
    if not stat_row:
        return 0.0
    live_count = max(0, int(stat_row[0] or 0))
    dead_count = max(0, int(stat_row[1] or 0))
    total_count = live_count + dead_count
    return (dead_count / total_count) if total_count > 0 else 0.0


async def _is_leaf_clean_skippable(
    fhir: Any,
    schema: str,
    target_table: str,
    old_leaf: overlay_partitioning.OverlayLivePartition,
    leaf_baseline: overlay_verify.OverlayIntegrityBaseline,
    options: _RollingCompactOptions,
) -> bool:
    if not options.skip_clean_leaves or leaf_baseline.is_structurally_valid is not True:
        return False
    if old_leaf.relpersistence != "p":
        return False
    leaf_ref = fhir._qt(schema, old_leaf.leaf_name)
    if await _is_leaf_autovacuum_disabled(fhir, leaf_ref):
        return False
    try:
        await overlay_partitioning.assert_leaf_indexes_match_parent(fhir, schema, target_table, old_leaf.leaf_name)
    except Exception:
        return False
    if await _leaf_dead_tuple_ratio(fhir, schema, old_leaf.leaf_name) > options.max_dead_ratio:
        return False
    return not await _has_leaf_collisions(fhir, leaf_ref, options.worker_config)


async def _assert_leaf_non_canonical_uniqueness(
    fhir: Any,
    target_ref: str,
    leaf_ref: str,
    bound_values: tuple[str, ...],
    non_canonical_rows: int,
    *,
    force_cross_leaf_check: bool = False,
) -> None:
    if non_canonical_rows == 0 and not force_cross_leaf_check:
        return
    if non_canonical_rows > 0:
        await overlay_rekey_part._assert_global_source_record_uniqueness(fhir, leaf_ref, non_canonical_rows)
    overlap_row = await fhir.db.first(
        f"""
        SELECT cand.source_record_id
          FROM {leaf_ref} AS cand
          JOIN {target_ref} AS live
            ON live.source_record_id = cand.source_record_id
         WHERE NOT (live.source_id = ANY(:bound_values))
         LIMIT 1;
        """,
        bound_values=list(bound_values),
    )
    if overlap_row is not None:
        raise RuntimeError(f"address_overlay_compact_duplicate_source_record_id:{overlap_row[0]}")


@dataclass(frozen=True)
class _LeafCompactContext:
    schema: str
    target_table: str
    owner_run_id: str | None
    options: _RollingCompactOptions
    cancel_check: Any


@asynccontextmanager
async def _acquire_leaf_build_guard(
    fhir: Any,
    schema: str,
    target_table: str,
    cancel_check: Any,
) -> Any:
    """Acquire the per-leaf build guard with bounded jittered retries on transient contention."""
    deadline = time.monotonic() + GUARD_ACQUIRE_RETRY_BUDGET_SECONDS
    attempt = 0
    while True:
        if cancel_check is not None:
            await cancel_check()
        guard_cm = fhir._provider_directory_artifact_build_guard(schema, target_table)
        try:
            fence = await guard_cm.__aenter__()
        except fhir.ProviderDirectoryArtifactCutoverConflict:
            attempt += 1
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise
            delay = min(remaining, min(2.0, 0.25 * attempt) * random.uniform(0.5, 1.0))
            await asyncio.sleep(delay)
            continue
        try:
            yield fence
        except BaseException as exc:
            suppress = await guard_cm.__aexit__(type(exc), exc, exc.__traceback__)
            if not suppress:
                raise
        else:
            await guard_cm.__aexit__(None, None, None)
        return


async def _run_leaf_ctas(
    fhir: Any,
    leaf_state: overlay_rekey_part._CompactBuildState,
    plan: overlay_rekey_part._LeafSourcePlan,
    temp_leaf_name: str,
    leaf_baseline: overlay_verify.OverlayIntegrityBaseline,
    *,
    is_real_unbounded: bool,
) -> tuple[int, int, float]:
    ctas_started = time.monotonic()
    temp_leaf_ref = fhir._qt(leaf_state.schema, temp_leaf_name)
    if leaf_baseline.is_structurally_valid is True and is_real_unbounded:
        rows_written, colliding_rows = await overlay_rekey_part._create_leaf_via_collision_split(
            fhir, leaf_state, plan, temp_leaf_name, temp_leaf_ref
        )
    else:
        rows_written = await overlay_rekey_part._create_leaf_via_fallback(
            fhir,
            leaf_state,
            plan,
            temp_leaf_name,
            temp_leaf_ref,
            has_existing_members=leaf_baseline.has_existing_members,
        )
        colliding_rows = 0
    return rows_written, colliding_rows, time.monotonic() - ctas_started


async def _materialize_and_index_leaf(
    fhir: Any,
    ctx: _LeafCompactContext,
    old_leaf: overlay_partitioning.OverlayLivePartition,
    temp_leaf_name: str,
    leaf_baseline: overlay_verify.OverlayIntegrityBaseline,
) -> tuple[int, int, dict[str, float], bool]:
    """Create, index, analyze, and freeze one replacement leaf before pre-swap verification."""
    temp_leaf_ref = fhir._qt(ctx.schema, temp_leaf_name)
    spec = overlay_partitioning.OverlayPartitionSpec(old_leaf.leaf_name, old_leaf.bound_values, old_leaf.leaf_name)
    plan = overlay_rekey_part._LeafSourcePlan(spec, fhir._qt(ctx.schema, old_leaf.leaf_name), "", False)
    is_real_unbounded = (
        overlay_alias_fast._uses_real_database(fhir)
        and not overlay_alias_fast._has_outer_transaction(fhir)
        and not role_parallel._is_admitted_overlay_build(fhir)
    )
    leaf_state = overlay_rekey_part._CompactBuildState(
        schema=ctx.schema,
        stage_table=ctx.target_table,
        stage_ref=fhir._qt(ctx.schema, ctx.target_table),
        owner_run_id=ctx.owner_run_id,
        config=ctx.options.worker_config,
        index_semaphore=asyncio.Semaphore(ctx.options.worker_config.index_concurrency) if is_real_unbounded else None,
    )
    if ctx.cancel_check is not None:
        await ctx.cancel_check()
    rows_written, colliding_rows, ctas_seconds = await _run_leaf_ctas(
        fhir, leaf_state, plan, temp_leaf_name, leaf_baseline, is_real_unbounded=is_real_unbounded
    )
    if ctx.cancel_check is not None:
        await ctx.cancel_check()
    index_started = time.monotonic()
    await overlay_rekey_part._create_leaf_indexes_bounded(fhir, leaf_state, temp_leaf_name)
    await overlay_partitioning.assert_leaf_indexes_match_parent(fhir, ctx.schema, ctx.target_table, temp_leaf_name)
    index_seconds = time.monotonic() - index_started
    analyze_started = time.monotonic()
    await fhir.db.status(f"ANALYZE {temp_leaf_ref};")
    analyze_seconds = time.monotonic() - analyze_started
    is_frozen = overlay_schema._has_transactional_alter_support(fhir.db)
    if is_frozen:
        await overlay_partitioning._freeze_leaf_writes(fhir, ctx.schema, temp_leaf_name)
    phase_seconds_by_name = {
        "ctas_seconds": ctas_seconds,
        "index_seconds": index_seconds,
        "analyze_seconds": analyze_seconds,
    }
    return rows_written, colliding_rows, phase_seconds_by_name, is_frozen


async def _verify_frozen_replacement_leaf(
    fhir: Any,
    ctx: _LeafCompactContext,
    old_leaf: overlay_partitioning.OverlayLivePartition,
    temp_leaf_name: str,
    leaf_baseline: overlay_verify.OverlayIntegrityBaseline,
) -> tuple[overlay_verify.OverlayIntegrityBaseline, dict[str, Any], float, float]:
    """Run exhaustive lossless parity and sample verification on a frozen replacement leaf."""
    if ctx.cancel_check is not None:
        await ctx.cancel_check()
    temp_leaf_ref = fhir._qt(ctx.schema, temp_leaf_name)
    old_leaf_ref = fhir._qt(ctx.schema, old_leaf.leaf_name)
    verify_started = time.monotonic()
    candidate, verification = await overlay_verify.verify_overlay_stage_lossless(
        fhir,
        temp_leaf_ref,
        leaf_baseline,
        strict_content=True,
        gather_workers=ctx.options.solo_verify_gather,
    )
    await _assert_leaf_non_canonical_uniqueness(
        fhir,
        fhir._qt(ctx.schema, ctx.target_table),
        temp_leaf_ref,
        old_leaf.bound_values,
        candidate.non_canonical_source_id_rows,
        force_cross_leaf_check=leaf_baseline.is_structurally_valid is not True,
    )
    verify_seconds = time.monotonic() - verify_started
    sample_started = time.monotonic()
    pre_sample = await overlay_verify.verify_collapsed_sample_against_rollback(
        fhir,
        temp_leaf_ref,
        old_leaf_ref,
        rollback_has_existing_members=leaf_baseline.has_existing_members,
        expected_candidate=candidate,
    )
    sample_seconds = time.monotonic() - sample_started
    return candidate, {**verification, "pre_cutover_sample_check": pre_sample}, verify_seconds, sample_seconds


async def _build_and_verify_replacement_leaf(
    fhir: Any,
    ctx: _LeafCompactContext,
    old_leaf: overlay_partitioning.OverlayLivePartition,
    leaf_baseline: overlay_verify.OverlayIntegrityBaseline,
) -> _BuiltReplacementLeaf:
    """Build, freeze, strictly verify, and measure one replacement leaf, dropping it on failure."""
    temp_leaf_name = fhir._address_overlay_stage_table_name(ctx.owner_run_id)
    temp_leaf_ref = fhir._qt(ctx.schema, temp_leaf_name)
    try:
        rows_written, colliding_rows, build_seconds_by_phase, is_frozen = await _materialize_and_index_leaf(
            fhir, ctx, old_leaf, temp_leaf_name, leaf_baseline
        )
        candidate, verification_by_key, verify_seconds, sample_seconds = await _verify_frozen_replacement_leaf(
            fhir, ctx, old_leaf, temp_leaf_name, leaf_baseline
        )
        sample_fingerprint = (
            await overlay_verify.capture_overlay_sample_fingerprint(fhir, temp_leaf_ref) if is_frozen else None
        )
        compacted_storage = await overlay_verify.relation_storage_bytes(fhir, temp_leaf_ref)
        timing_seconds_by_phase = {
            **build_seconds_by_phase,
            "verify_stage_seconds": verify_seconds,
            "sample_verify_seconds": sample_seconds,
        }
        return _BuiltReplacementLeaf(
            temp_leaf_name=temp_leaf_name,
            rows_written=rows_written,
            colliding_rows=colliding_rows,
            candidate=candidate,
            verification_by_key=verification_by_key,
            timing_seconds_by_phase=timing_seconds_by_phase,
            compacted_storage=compacted_storage,
            sample_fingerprint=sample_fingerprint,
            is_frozen=is_frozen,
        )
    except BaseException:
        await overlay_stage_ops.drain_overlay_cleanup_if_unbound(
            fhir, overlay_partitioning._drop_unattached_candidate_leaf(fhir, ctx.schema, temp_leaf_name)
        )
        raise


async def _drop_detached_leaf_nowait(fhir: Any, schema: str, cleanup_name: str) -> str:
    """Attempt one non-blocking NOWAIT drop of a provably detached leaf without misleading orphan logs."""
    leaf_ref = fhir._qt(schema, cleanup_name)
    try:
        async with fhir.db.transaction():
            await fhir.db.status(f"SET LOCAL lock_timeout = '{fhir.PROVIDER_DIRECTORY_ARTIFACT_CUTOVER_LOCK_TIMEOUT}';")
            is_leaf_present = await fhir.db.scalar("SELECT to_regclass(:rel) IS NOT NULL;", rel=leaf_ref)
            if not is_leaf_present:
                return "removed"
            await fhir.db.status(f"LOCK TABLE ONLY {leaf_ref} IN ACCESS EXCLUSIVE MODE NOWAIT;")
            is_attached_partition = await fhir.db.scalar(
                "SELECT c.relispartition FROM pg_catalog.pg_class AS c WHERE c.oid = to_regclass(:rel);",
                rel=leaf_ref,
            )
            if is_attached_partition is None:
                return "removed"
            if bool(is_attached_partition):
                LOGGER.warning("Refused to drop still-attached overlay partition %s", leaf_ref)
                return "skipped_attached"
            await fhir.db.status(f"DROP TABLE IF EXISTS {leaf_ref};")
        return "removed"
    except Exception as exc:
        if fhir._is_provider_directory_artifact_cutover_retryable(exc):
            return "busy"
        raise


async def _drop_retired_leaf_blocking(fhir: Any, schema: str, cleanup_name: str) -> float:
    """Reclaim retired leaf storage under NOWAIT retries before building the next replacement leaf."""
    started = time.monotonic()
    deadline = started + RETIRED_LEAF_DROP_RETRY_SECONDS
    while True:
        outcome = await _drop_detached_leaf_nowait(fhir, schema, cleanup_name)
        if outcome in {None, "removed"}:
            return time.monotonic() - started
        if outcome == "skipped_attached":
            raise RuntimeError(f"overlay_compact_retired_leaf_still_attached:{cleanup_name}")
        if time.monotonic() >= deadline:
            raise RuntimeError(f"overlay_compact_retired_leaf_drop_busy:{cleanup_name}")
        await asyncio.sleep(RETIRED_LEAF_DROP_POLL_SECONDS)


async def _drop_failed_leaf_bounded(
    fhir: Any,
    schema: str,
    failed_name: str,
    totals: _RollingCompactTotals,
) -> None:
    try:
        await _drop_retired_leaf_blocking(fhir, schema, failed_name)
    except Exception:
        totals.unreclaimed_stage_tables.append(failed_name)
        LOGGER.warning(
            "Failed replacement leaf %s.%s remained busy after rollback; retained under stage prefix for orphan sweep",
            schema,
            failed_name,
        )


async def _rollback_compact_leaf_swap(
    fhir: Any,
    ctx: _LeafCompactContext,
    artifacts: _LeafSwapArtifacts,
    totals: _RollingCompactTotals,
    *,
    restore_alias_generation: int | None,
    expected_publication_revision: tuple[int, str] | None,
    require_revision: bool,
) -> None:
    """Atomically restore a detached leaf back into the live partitioned overlay on post-swap failure."""
    schema, target_table = ctx.schema, ctx.target_table
    target_ref = fhir._qt(schema, target_table)
    final_ref = fhir._qt(schema, artifacts.final_leaf_name)
    detached_ref = fhir._qt(schema, artifacts.detached_cleanup_name)
    failed_name = fhir._address_overlay_stage_table_name(ctx.owner_run_id)
    bound_sql = overlay_partitioning.format_list_bound_values_sql(artifacts.old_leaf.bound_values)

    async def _attempt_rollback() -> None:
        async with fhir.db.transaction():
            await fhir.db.status(f"SET LOCAL lock_timeout = '{fhir.PROVIDER_DIRECTORY_ARTIFACT_CUTOVER_LOCK_TIMEOUT}';")
            await fhir.db.status(f"SET LOCAL statement_timeout = '{ROLLBACK_STATEMENT_TIMEOUT}';")
            await fhir._acquire_provider_directory_artifact_target_lock(schema, target_table)
            for relation in (target_table, artifacts.final_leaf_name, artifacts.detached_cleanup_name):
                await fhir.db.status(f"LOCK TABLE ONLY {fhir._qt(schema, relation)} IN ACCESS EXCLUSIVE MODE NOWAIT;")
            await overlay_verify._assert_expected_publication_revision(
                fhir,
                schema,
                target_table,
                expected_publication_revision,
                require_revision=require_revision,
            )
            await fhir.db.status(f"ALTER TABLE {target_ref} DETACH PARTITION {final_ref};")
            await fhir.db.status(f"ALTER TABLE {final_ref} RENAME TO {fhir._q(failed_name)};")
            await fhir.db.status(
                f"ALTER TABLE {target_ref} ATTACH PARTITION {detached_ref} FOR VALUES IN ({bound_sql});"
            )
            await fhir.db.status(f"ALTER TABLE {detached_ref} RENAME TO {fhir._q(artifacts.old_leaf.leaf_name)};")
            if restore_alias_generation is not None:
                await overlay_verify._restore_overlay_alias_generation(fhir, schema, restore_alias_generation)
            else:
                await overlay_verify._touch_overlay_alias_artifact_timestamp(fhir, schema)

    try:
        await overlay_partitioning.retry_partition_swap_with_jitter(
            _attempt_rollback,
            is_retryable=fhir._is_provider_directory_artifact_cutover_retryable,
        )
    except Exception as exc:
        totals.preserved_recovery_tables.append(artifacts.detached_cleanup_name)
        LOGGER.error(
            "Address overlay leaf rollback failed; leaf=%s recovery_copy=%s (protected rollback prefix) err=%s",
            artifacts.old_leaf.leaf_name,
            artifacts.detached_cleanup_name,
            exc,
        )
        raise
    await _drop_failed_leaf_bounded(fhir, schema, failed_name, totals)


async def _recover_leaf_after_swap_error(
    fhir: Any,
    ctx: _LeafCompactContext,
    artifacts: _LeafSwapArtifacts,
    totals: _RollingCompactTotals,
    *,
    incumbent_alias_generation: int | None,
    expected_revision: tuple[int, str] | None,
    require_revision: bool,
) -> None:
    """Roll back a committed leaf swap or clean up unpromoted swap candidate tables."""
    if await fhir._is_table_present(ctx.schema, artifacts.detached_cleanup_name):
        await _rollback_compact_leaf_swap(
            fhir,
            ctx,
            artifacts,
            totals,
            restore_alias_generation=incumbent_alias_generation,
            expected_publication_revision=expected_revision,
            require_revision=require_revision,
        )
    else:
        await overlay_cutover.cleanup_stage_candidates(fhir, ctx.schema, artifacts.swap_plan)


async def _execute_leaf_swap_and_post_verify(
    fhir: Any,
    schema: str,
    target_table: str,
    artifacts: _LeafSwapArtifacts,
    *,
    leaf_fence: Any,
    leaf_baseline: overlay_verify.OverlayIntegrityBaseline,
    built_leaf: _BuiltReplacementLeaf,
    captured_revisions: list[tuple[int, str]],
) -> tuple[dict[str, Any], float, float]:
    cutover_started = time.monotonic()
    with overlay_cutover.capture_overlay_promotion_revisions() as captured_local:
        try:
            await fhir._swap_address_overlay_stage(
                schema,
                artifacts.candidate_parent,
                fhir._qt(schema, artifacts.candidate_parent),
                fhir._qt(schema, target_table),
                leaf_fence,
                partition_swap_plan=artifacts.swap_plan,
            )
        finally:
            captured_revisions.extend(captured_local)
    cutover_seconds = time.monotonic() - cutover_started
    verify_started = time.monotonic()
    pre_verified = overlay_verify.PreVerifiedPostSwapContext(
        verified_report=built_leaf.verification_by_key if artifacts.is_frozen else None,
        probe_source_ids=artifacts.old_leaf.bound_values,
        expected_select_grantees=artifacts.expected_parent_grantees,
        verify_relation=artifacts.final_leaf_name,
        sample_fingerprint=built_leaf.sample_fingerprint if artifacts.is_frozen else None,
        expected_live_bounds=artifacts.swap_plan.expected_post_swap_bounds,
    )
    with overlay_verify.pre_verified_post_swap_scope(pre_verified):
        post_swap_report = await overlay_verify.verify_post_swap_against_rollback(
            fhir,
            schema,
            target_table,
            artifacts.detached_cleanup_name,
            leaf_baseline,
            strict_content=True,
            run_sample_check=False,
            expected_candidate=built_leaf.candidate,
        )
    return post_swap_report, cutover_seconds, time.monotonic() - verify_started


async def _swap_and_verify_leaf(
    fhir: Any,
    ctx: _LeafCompactContext,
    artifacts: _LeafSwapArtifacts,
    totals: _RollingCompactTotals,
    *,
    leaf_fence: Any,
    leaf_baseline: overlay_verify.OverlayIntegrityBaseline,
    built_leaf: _BuiltReplacementLeaf,
) -> tuple[dict[str, Any], float, float]:
    """Promote one verified leaf under NOWAIT and validate post-swap serving before finalization."""
    require_revision = overlay_alias_fast._uses_real_database(fhir)
    incumbent_alias_generation: int | None = None
    captured_revisions: list[tuple[int, str]] = []
    try:
        incumbent_alias_generation = await overlay_verify.capture_incumbent_alias_generation(
            fhir, ctx.schema, required=require_revision
        )
        return await _execute_leaf_swap_and_post_verify(
            fhir,
            ctx.schema,
            ctx.target_table,
            artifacts,
            leaf_fence=leaf_fence,
            leaf_baseline=leaf_baseline,
            built_leaf=built_leaf,
            captured_revisions=captured_revisions,
        )
    except BaseException as orig_exc:
        expected_revision = captured_revisions[-1] if captured_revisions else None
        try:
            await overlay_stage_ops.drain_overlay_cleanup_if_unbound(
                fhir,
                _recover_leaf_after_swap_error(
                    fhir,
                    ctx,
                    artifacts,
                    totals,
                    incumbent_alias_generation=incumbent_alias_generation,
                    expected_revision=expected_revision,
                    require_revision=require_revision,
                ),
            )
        except Exception as rollback_exc:
            raise rollback_exc from orig_exc
        raise


def _build_leaf_swap_artifacts(
    fhir: Any,
    old_leaf: overlay_partitioning.OverlayLivePartition,
    temp_leaf_name: str,
    live_partitions: list[overlay_partitioning.OverlayLivePartition],
    *,
    owner_run_id: str | None,
    expected_parent_grantees: frozenset[str],
    is_frozen: bool,
) -> _LeafSwapArtifacts:
    expected_live_bounds = tuple(sorted((part.leaf_name, part.bound_values) for part in live_partitions))
    live_names = {part.leaf_name for part in live_partitions}
    final_leaf_name = _next_compacted_leaf_name(fhir, old_leaf.leaf_name, live_names)
    detached_cleanup_name = overlay_rekey._overlay_rollback_table_name(fhir, owner_run_id)
    candidate_parent = fhir._address_overlay_stage_table_name(owner_run_id)
    slot = overlay_partitioning.OverlayPartitionSwapSlot(
        slot_label=old_leaf.leaf_name,
        old_leaf=old_leaf.leaf_name,
        old_bound_values=old_leaf.bound_values,
        new_leaf=temp_leaf_name,
        new_bound_values=old_leaf.bound_values,
        final_leaf_name=final_leaf_name,
        detached_cleanup_name=detached_cleanup_name,
    )
    swap_plan = overlay_partitioning.OverlayPartitionSwapPlan(
        candidate_parent=candidate_parent,
        expected_live_bounds=expected_live_bounds,
        slots=(slot,),
        owner_run_id=owner_run_id,
        scoped_sources=old_leaf.bound_values,
        leaves_pre_detached=True,
    )
    return _LeafSwapArtifacts(
        old_leaf=old_leaf,
        temp_leaf_name=temp_leaf_name,
        final_leaf_name=final_leaf_name,
        detached_cleanup_name=detached_cleanup_name,
        candidate_parent=candidate_parent,
        swap_plan=swap_plan,
        expected_parent_grantees=expected_parent_grantees,
        is_frozen=is_frozen,
    )


def _record_skipped_leaf(
    totals: _RollingCompactTotals,
    leaf_name: str,
    leaf_baseline: overlay_verify.OverlayIntegrityBaseline,
    incumbent_storage: dict[str, int],
) -> None:
    totals.skipped_clean_partition_count += 1
    totals.processed_leaf_names.add(leaf_name)
    sortable_ts = _sortable_timestamp(leaf_baseline.max_source_updated_at)
    totals.incumbent_baseline_by_leaf[leaf_name] = (leaf_baseline, sortable_ts)
    totals.final_baseline_by_leaf[leaf_name] = (leaf_baseline, sortable_ts)
    totals.incumbent_bytes_by_leaf[leaf_name] = dict(incumbent_storage)
    totals.compacted_bytes_by_leaf[leaf_name] = dict(incumbent_storage)


def _record_rewritten_leaf(
    totals: _RollingCompactTotals,
    final_leaf_name: str,
    leaf_baseline: overlay_verify.OverlayIntegrityBaseline,
    built_leaf: _BuiltReplacementLeaf,
    *,
    incumbent_storage: dict[str, int],
    post_swap_report: dict[str, Any],
    swap_seconds: tuple[float, float],
) -> None:
    totals.has_committed_swap = True
    totals.rewritten_partition_count += 1
    totals.processed_leaf_names.add(final_leaf_name)
    totals.total_rows_written += built_leaf.rows_written
    totals.colliding_rows_total += built_leaf.colliding_rows
    totals.ctas_seconds += built_leaf.timing_seconds_by_phase["ctas_seconds"]
    totals.index_seconds += built_leaf.timing_seconds_by_phase["index_seconds"]
    totals.analyze_seconds += built_leaf.timing_seconds_by_phase["analyze_seconds"]
    totals.verify_stage_seconds += built_leaf.timing_seconds_by_phase["verify_stage_seconds"]
    totals.sample_verify_seconds += built_leaf.timing_seconds_by_phase["sample_verify_seconds"]
    totals.cutover_seconds += swap_seconds[0]
    totals.post_swap_verify_seconds += swap_seconds[1]
    totals.rewritten_post_swap_reports.append(post_swap_report)
    totals.incumbent_baseline_by_leaf[final_leaf_name] = (
        leaf_baseline,
        _sortable_timestamp(leaf_baseline.max_source_updated_at),
    )
    totals.final_baseline_by_leaf[final_leaf_name] = (
        built_leaf.candidate,
        _sortable_timestamp(built_leaf.candidate.max_source_updated_at),
    )
    totals.incumbent_bytes_by_leaf[final_leaf_name] = dict(incumbent_storage)
    totals.compacted_bytes_by_leaf[final_leaf_name] = dict(built_leaf.compacted_storage)


async def _finalize_and_report_rewritten_leaf(
    fhir: Any,
    ctx: _LeafCompactContext,
    current_leaf: overlay_partitioning.OverlayLivePartition,
    artifacts: _LeafSwapArtifacts,
    built_leaf: _BuiltReplacementLeaf,
    totals: _RollingCompactTotals,
) -> None:
    """Reset autovacuum on the promoted leaf, reclaim retired storage, and report progress."""

    async def _finalize_promoted_leaf() -> float:
        await overlay_partitioning.reset_partition_leaves_autovacuum(fhir, ctx.schema, [artifacts.final_leaf_name])
        return await _drop_retired_leaf_blocking(fhir, ctx.schema, artifacts.detached_cleanup_name)

    try:
        cleanup_s = await overlay_stage_ops.drain_overlay_cleanup_if_unbound(fhir, _finalize_promoted_leaf())
    except Exception:
        totals.unreclaimed_stage_tables.append(artifacts.detached_cleanup_name)
        LOGGER.error(
            "Retired incumbent leaf %s.%s remained busy after verified promotion; manual cleanup required",
            ctx.schema,
            artifacts.detached_cleanup_name,
        )
        raise
    totals.cleanup_rollback_seconds += cleanup_s
    await fhir.overlay_keys.report_step(
        f"compacted leaf {current_leaf.leaf_name}->{artifacts.final_leaf_name} "
        f"rows={built_leaf.candidate.row_count} colliding_rows={built_leaf.colliding_rows}"
    )


async def _prepare_candidate_parent_for_swap(
    fhir: Any,
    ctx: _LeafCompactContext,
    current_leaf: overlay_partitioning.OverlayLivePartition,
    live_partitions: list[overlay_partitioning.OverlayLivePartition],
    built_leaf: _BuiltReplacementLeaf,
) -> _LeafSwapArtifacts:
    """Build swap artifacts before parent DDL so any CREATE failure cleans up both parent and leaf."""
    artifacts: _LeafSwapArtifacts | None = None
    try:
        if ctx.cancel_check is not None:
            await ctx.cancel_check()
        expected_parent_grantees = frozenset(
            await overlay_verify._table_select_grantees(fhir, ctx.schema, ctx.target_table)
        )
        artifacts = _build_leaf_swap_artifacts(
            fhir,
            current_leaf,
            built_leaf.temp_leaf_name,
            live_partitions,
            owner_run_id=ctx.owner_run_id,
            expected_parent_grantees=expected_parent_grantees,
            is_frozen=built_leaf.is_frozen,
        )
        await fhir.db.status(
            overlay_partitioning.create_partitioned_overlay_parent_sql(ctx.schema, artifacts.candidate_parent, fhir)
        )
        return artifacts
    except BaseException:
        cleanup = (
            overlay_cutover.cleanup_stage_candidates(fhir, ctx.schema, artifacts.swap_plan)
            if artifacts is not None
            else overlay_partitioning._drop_unattached_candidate_leaf(fhir, ctx.schema, built_leaf.temp_leaf_name)
        )
        await overlay_stage_ops.drain_overlay_cleanup_if_unbound(fhir, cleanup)
        raise


async def _rewrite_and_promote_leaf(
    fhir: Any,
    ctx: _LeafCompactContext,
    current_leaf: overlay_partitioning.OverlayLivePartition,
    live_partitions: list[overlay_partitioning.OverlayLivePartition],
    *,
    build_fence: Any,
    leaf_baseline: overlay_verify.OverlayIntegrityBaseline,
    incumbent_storage: dict[str, int],
    totals: _RollingCompactTotals,
) -> None:
    """Pause autovacuum, build, freeze, promote, verify, and reclaim storage for one live overlay leaf."""
    old_leaf_ref = fhir._qt(ctx.schema, current_leaf.leaf_name)
    should_restore_autovacuum = False
    is_leaf_replaced = False
    try:
        if not await _is_leaf_autovacuum_disabled(fhir, old_leaf_ref):
            should_restore_autovacuum = True
            await _pause_leaf_autovacuum_with_retry(fhir, old_leaf_ref)
        await _ensure_incumbent_rollback_bound_check(fhir, ctx.schema, current_leaf)
        built_leaf = await _build_and_verify_replacement_leaf(fhir, ctx, current_leaf, leaf_baseline)
        artifacts = await _prepare_candidate_parent_for_swap(fhir, ctx, current_leaf, live_partitions, built_leaf)
        post_swap_report, cutover_s, post_verify_s = await _swap_and_verify_leaf(
            fhir,
            ctx,
            artifacts,
            totals,
            leaf_fence=replace(build_fence, alias_generation=totals.alias_generation),
            leaf_baseline=leaf_baseline,
            built_leaf=built_leaf,
        )
        is_leaf_replaced = True
    finally:
        if should_restore_autovacuum and not is_leaf_replaced:
            await overlay_stage_ops.drain_overlay_cleanup_if_unbound(
                fhir, _restore_leaf_autovacuum_best_effort(fhir, old_leaf_ref)
            )
    _record_rewritten_leaf(
        totals,
        artifacts.final_leaf_name,
        leaf_baseline,
        built_leaf,
        incumbent_storage=incumbent_storage,
        post_swap_report=post_swap_report,
        swap_seconds=(cutover_s, post_verify_s),
    )
    await _finalize_and_report_rewritten_leaf(fhir, ctx, current_leaf, artifacts, built_leaf, totals)


async def _compact_single_live_leaf(
    fhir: Any,
    ctx: _LeafCompactContext,
    planned_leaf: overlay_partitioning.OverlayLivePartition,
    totals: _RollingCompactTotals,
) -> None:
    """Compact or cleanly skip one live partition leaf under a per-leaf artifact build guard."""
    async with _acquire_leaf_build_guard(fhir, ctx.schema, ctx.target_table, ctx.cancel_check) as build_fence:
        totals.alias_generation = await _assert_compact_alias_generation_current(fhir, ctx.schema)
        live_partitions = await overlay_partitioning.read_live_overlay_partition_catalog(
            fhir, ctx.schema, ctx.target_table
        )
        current_leaf = next(
            (
                part
                for part in live_partitions
                if part.leaf_name == planned_leaf.leaf_name and part.bound_values == planned_leaf.bound_values
            ),
            None,
        )
        if current_leaf is None:
            totals.stale_replaced_partition_count += 1
            return
        old_leaf_ref = fhir._qt(ctx.schema, current_leaf.leaf_name)
        incumbent_storage = await overlay_verify.relation_storage_bytes(fhir, old_leaf_ref)
        baseline_started = time.monotonic()
        leaf_baseline = await overlay_verify.capture_overlay_integrity_baseline(
            fhir,
            old_leaf_ref,
            assume_singleton_first=False,
            gather_workers=ctx.options.solo_verify_gather,
        )
        totals.baseline_seconds += time.monotonic() - baseline_started
        if leaf_baseline.null_address_key_count > 0:
            raise RuntimeError(
                f"address_overlay_compact_null_address_keys: count={leaf_baseline.null_address_key_count}"
            )
        if await _is_leaf_clean_skippable(fhir, ctx.schema, ctx.target_table, current_leaf, leaf_baseline, ctx.options):
            await _assert_leaf_non_canonical_uniqueness(
                fhir,
                fhir._qt(ctx.schema, ctx.target_table),
                old_leaf_ref,
                current_leaf.bound_values,
                leaf_baseline.non_canonical_source_id_rows,
            )
            if await _is_skipped_leaf_grant_safe(fhir, ctx.schema, current_leaf.leaf_name):
                _record_skipped_leaf(totals, current_leaf.leaf_name, leaf_baseline, incumbent_storage)
                return
        await _rewrite_and_promote_leaf(
            fhir,
            ctx,
            current_leaf,
            live_partitions,
            build_fence=build_fence,
            leaf_baseline=leaf_baseline,
            incumbent_storage=incumbent_storage,
            totals=totals,
        )


def _rolling_compact_phase_seconds(totals: _RollingCompactTotals, total_started: float) -> dict[str, float]:
    return {
        "baseline_seconds": round(totals.baseline_seconds, 3),
        "ctas_seconds": round(totals.ctas_seconds, 3),
        "index_seconds": round(totals.index_seconds, 3),
        "analyze_seconds": round(totals.analyze_seconds, 3),
        "verify_stage_seconds": round(totals.verify_stage_seconds, 3),
        "sample_verify_seconds": round(totals.sample_verify_seconds, 3),
        "cutover_seconds": round(totals.cutover_seconds, 3),
        "post_swap_verify_seconds": round(totals.post_swap_verify_seconds, 3),
        "cleanup_rollback_seconds": round(totals.cleanup_rollback_seconds, 3),
        "total_seconds": round(time.monotonic() - total_started, 3),
    }


def _rolling_verification_summary(
    incumbent: overlay_verify.OverlayIntegrityBaseline,
    final_candidate: overlay_verify.OverlayIntegrityBaseline,
    totals: _RollingCompactTotals,
) -> dict[str, Any]:
    return {
        "verified": True,
        "strict_content": True,
        "incumbent_rows": incumbent.row_count,
        "candidate_rows": final_candidate.row_count,
        "collapsed_groups": final_candidate.collapsed_groups,
        "expanded_member_rows": final_candidate.expanded_member_count,
        "member_id_digest_matched": True,
        "identity_mapping_digest_matched": True,
        "full_content_digest_matched": True,
        "colliding_rows_recollapsed": totals.colliding_rows_total,
        "rolling_per_leaf": True,
    }


def _aggregate_post_swap_reports(
    totals: _RollingCompactTotals,
    verification_by_key: dict[str, Any],
) -> dict[str, Any]:
    reports = totals.rewritten_post_swap_reports
    if not reports:
        return {
            "verified": True,
            "skipped": True,
            "reason": "no_leaves_rewritten",
            "pre_verified_frozen_stage": False,
            "leaves_verified_count": 0,
        }
    sampled_collapsed = sum(int(rep.get("sample_check", {}).get("sampled_collapsed_groups", 0)) for rep in reports)
    sampled_expanded = sum(int(rep.get("sample_check", {}).get("sampled_expanded_members", 0)) for rep in reports)
    sampled_singletons = sum(int(rep.get("sample_check", {}).get("sampled_singleton_rows", 0)) for rep in reports)
    return {
        **verification_by_key,
        "leaves_verified_count": len(reports),
        "candidate_content_verified": all(bool(rep.get("candidate_content_verified")) for rep in reports),
        "live_sample_fingerprint_matched": all(bool(rep.get("live_sample_fingerprint_matched")) for rep in reports),
        "pre_verified_frozen_stage": all(bool(rep.get("pre_verified_frozen_stage")) for rep in reports),
        "select_grantees_preserved": list(reports[-1].get("select_grantees_preserved", [])),
        "sample_check": {
            "sampled_collapsed_groups": sampled_collapsed,
            "sampled_expanded_members": sampled_expanded,
            "sampled_singleton_rows": sampled_singletons,
            "member_mismatches": 0,
            "timestamp_mismatches": 0,
        },
    }


def _assemble_rolling_compact_metrics(
    fhir: Any,
    target_ref: str,
    totals: _RollingCompactTotals,
    *,
    final_live_names: set[str],
    orphan_cleanup: dict[str, int],
    total_started: float,
) -> dict[str, Any]:
    """Assemble standard address-overlay compaction metrics reconciled to final live leaf identities."""
    matched_live_names = sorted(final_live_names & totals.processed_leaf_names)
    incumbent = overlay_verify._merge_baselines(
        [totals.incumbent_baseline_by_leaf[name] for name in matched_live_names],
        is_structurally_valid=True,
        digest_mode=overlay_verify.DIGEST_MODE_SEEDED,
    )
    final_candidate = overlay_verify._merge_baselines(
        [totals.final_baseline_by_leaf[name] for name in matched_live_names],
        is_structurally_valid=True,
        digest_mode=overlay_verify.DIGEST_MODE_SEEDED,
    )
    incumbent_storage = _sum_storage_bytes([totals.incumbent_bytes_by_leaf[name] for name in matched_live_names])
    compacted_storage = _sum_storage_bytes([totals.compacted_bytes_by_leaf[name] for name in matched_live_names])
    verification_by_key = _rolling_verification_summary(incumbent, final_candidate, totals)
    stage_metrics = overlay_rekey._compact_stage_metric_by_name(
        candidate=final_candidate,
        compacted_rows=totals.total_rows_written,
        ctas_seconds=round(totals.ctas_seconds, 3),
        alias_generation=totals.alias_generation,
        verification=verification_by_key,
        allow_zero_compacted_rows=True,
    )
    stage_metrics["orphan_stage_cleanup"] = orphan_cleanup
    unaccounted_leaves = sorted(final_live_names - totals.processed_leaf_names)
    extra_by_name = {
        "partition_count": len(final_live_names),
        "rewritten_partition_count": totals.rewritten_partition_count,
        "skipped_clean_partition_count": totals.skipped_clean_partition_count,
        "stale_replaced_partition_count": totals.stale_replaced_partition_count,
        "unaccounted_live_partition_count": len(unaccounted_leaves),
        "partial_observation": bool(unaccounted_leaves),
        "unreclaimed_stage_tables": list(totals.unreclaimed_stage_tables),
        "preserved_recovery_tables": list(totals.preserved_recovery_tables),
        "rewritten_rows": totals.total_rows_written,
        "storage_bytes": {"incumbent": incumbent_storage, "compacted": compacted_storage},
    }
    return overlay_rekey._assemble_overlay_publish_metrics(
        fhir,
        operation=overlay_rekey.OVERLAY_COMPACT_TARGET,
        target_ref=target_ref,
        stage_metric_by_name=stage_metrics,
        post_swap_report=_aggregate_post_swap_reports(totals, verification_by_key),
        phase_second_by_name=_rolling_compact_phase_seconds(totals, total_started),
        extra_by_name=extra_by_name,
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
    """Losslessly compact a LIST-partitioned address overlay one live leaf at a time."""
    if overlay_alias_fast._has_outer_transaction(fhir):
        raise RuntimeError("address_overlay_rolling_compact_requires_unbound_transaction")
    target_table = fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE
    owner_run_id = fhir.overlay_keys._BUILD_SCOPE.get()[0] or run_id
    probe_stage = fhir._address_overlay_stage_table_name(owner_run_id)
    orphan_cleanup = await fhir._cleanup_orphan_address_overlay_stages(schema, current_stage_table=probe_stage)
    options = _resolve_rolling_compact_options(fhir)
    totals = _RollingCompactTotals()
    sized_leaves = await _list_live_leaves_smallest_first(fhir, schema, target_table)
    if not sized_leaves:
        async with _acquire_leaf_build_guard(fhir, schema, target_table, cancel_check):
            totals.alias_generation = await _assert_compact_alias_generation_current(fhir, schema)
        return _assemble_rolling_compact_metrics(
            fhir,
            target_ref,
            totals,
            final_live_names=set(),
            orphan_cleanup=orphan_cleanup,
            total_started=total_started,
        )
    leaf_ctx = _LeafCompactContext(schema, target_table, owner_run_id, options, cancel_check)
    try:
        for planned_leaf, _size_bytes in sized_leaves:
            await _compact_single_live_leaf(fhir, leaf_ctx, planned_leaf, totals)
        catchup_leaves = [
            (live_part, leaf_size)
            for live_part, leaf_size in await _list_live_leaves_smallest_first(fhir, schema, target_table)
            if live_part.leaf_name not in totals.processed_leaf_names
        ]
        for planned_leaf, _size_bytes in catchup_leaves:
            await _compact_single_live_leaf(fhir, leaf_ctx, planned_leaf, totals)
    finally:
        if totals.has_committed_swap:
            try:
                analyze_started = time.monotonic()
                await fhir.db.status(f"ANALYZE ONLY {target_ref};")
                totals.analyze_seconds += time.monotonic() - analyze_started
            except Exception:
                LOGGER.warning("Final parent ANALYZE ONLY failed for %s", target_ref, exc_info=True)
    final_live = await overlay_partitioning.read_live_overlay_partition_catalog(fhir, schema, target_table)
    return _assemble_rolling_compact_metrics(
        fhir,
        target_ref,
        totals,
        final_live_names={part.leaf_name for part in final_live},
        orphan_cleanup=orphan_cleanup,
        total_started=total_started,
    )

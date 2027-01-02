# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""MRF generation finalization, archive resolution, staging vacuum, and publication."""

from __future__ import annotations

import os
import sys
import time
from collections.abc import Awaitable
from dataclasses import dataclass
from typing import Any

from sqlalchemy import func, select

from db.models import (
    ImportHistory,
    ImportLog,
    MRFAddress,
    MRFAddressEvidence,
    Plan,
    PlanNetworkTierRaw,
    PlanNPIRaw,
    db,
)
from process.ext.address_canon import (
    propagate_child_address_keys,
    resolve_into_archive,
    source_enabled,
    stamp_address_keys,
)
from process.ext.utils import ensure_database, flush_error_log, get_import_schema, make_class, print_time_info
from process.importers.mrf_initial.chunking import _cleanup_mrf_run_chunks
from process.importers.mrf_initial.compat import call_mark_control_run, initial_attr, initial_logger, initial_override
from process.importers.mrf_initial.constants import (
    DEFAULT_MRF_OPENADDRESSES_BACKFILL,
    DEFAULT_MRF_RECOVERY_FAILURE_WAITS,
    MRF_FINISH_QUEUE_NAME,
    _env_int,
    _is_truthy,
    _safe_int,
    is_test_mode,
)
from process.importers.mrf_initial.formulary_and_index import (
    _plan_summary_dependencies_ready,
    _refresh_all_plan_drug_statistics,
)
from process.importers.mrf_initial.run_state import (
    _cleanup_mrf_finalize_jobs,
    _get_mrf_run_progress,
    _has_claimed_mrf_finalize_lock,
    _mrf_run_state_id,
    _mrf_run_state_ttl_seconds,
    _mrf_state_key,
    _recover_missing_mrf_work,
)
from process.importers.mrf_initial.staging_tables import _create_named_indexes, _refresh_mrf_address_summary
from process.mrf_network_identity import publish_network_identities
from process.mrf_publication_receipt import begin_publication, retry_mrf_publication_lock
from process.openaddresses import refresh_archive_geocodes_from_openaddresses
from process.plan_summary import rebuild_plan_search_summary

_ADDRESS_FIELD_MAP = {
    "first_line": "first_line",
    "second_line": "second_line",
    "city": "city_name",
    "state": "state_name",
    "zip": "postal_code",
    "country": "COALESCE(NULLIF(country_code, ''), 'US')",
}


@dataclass(frozen=True)
class _FinalizerWorkSnapshot:
    run_id: str | None
    done_work: int
    total_work: int
    pct: int
    recovery: dict[str, Any]


@dataclass(frozen=True)
class _FinalizerMetricsBundle:
    plans_count: int
    summary_rows: int
    address_stats: Any


class _FinalizePhaseTracker:
    """Record monotonic elapsed timings for each MRF finalization phase."""

    def __init__(self) -> None:
        self.started = time.monotonic()
        self.timings: list[dict[str, Any]] = []

    def record(self, phase: str, started: float) -> None:
        """Append one successful MRF finalization timing."""
        elapsed = round(time.monotonic() - started, 3)
        self.timings.append({"phase": phase, "status": "succeeded", "elapsed_seconds": elapsed})
        initial_logger().info("MRF finalization phase complete: phase=%s elapsed_seconds=%s", phase, elapsed)

    async def timed[T](self, phase: str, awaitable: Awaitable[T]) -> T:
        """Await one MRF finalization phase and retain its elapsed time."""
        started = time.monotonic()
        outcome = await awaitable
        self.record(phase, started)
        return outcome


async def _vacuum_analyze_mrf_staging_tables(db_schema: str, stage_tables: tuple[str, ...]) -> None:
    """Populate visibility maps and planner stats on freshly indexed MRF staging tables."""
    db_handle = initial_override("db", db)
    for stage_table in stage_tables:
        vacuum_started = time.monotonic()
        await db_handle.execute_ddl(f"VACUUM (ANALYZE, TRUNCATE OFF) {db_schema}.{stage_table};")
        visibility = await db_handle.first(
            "SELECT relallvisible, relpages FROM pg_catalog.pg_class c "
            "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
            "WHERE n.nspname = :schema AND c.relname = :table",
            schema=db_schema,
            table=stage_table,
        )
        relallvisible, relpages = (visibility[0], visibility[1]) if visibility is not None else (None, None)
        initial_logger().info(
            "MRF staging table vacuum analyzed: table=%s.%s elapsed_seconds=%.3f relallvisible=%s relpages=%s",
            db_schema,
            stage_table,
            time.monotonic() - vacuum_started,
            relallvisible,
            relpages,
        )


async def _fail_mrf_finalizer(
    snapshot: _FinalizerWorkSnapshot,
    *,
    code: str,
    message: str,
    phase_detail: str,
    error_message: str,
    extra_error_fields: dict[str, Any] | None = None,
) -> None:
    error_dict: dict[str, Any] = {
        "code": code,
        "message": message,
        "done_work": snapshot.done_work,
        "total_work": snapshot.total_work,
        **(extra_error_fields or {}),
    }
    await call_mark_control_run(
        snapshot.run_id,
        status="failed",
        phase_detail=phase_detail,
        progress_message=message,
        error=error_dict,
        progress={
            "unit": "work_items",
            "total": snapshot.total_work,
            "done": snapshot.done_work,
            "pct": snapshot.pct,
            "message": message,
            "phase": phase_detail,
            "recovery": snapshot.recovery,
        },
    )
    raise RuntimeError(error_message)


async def _requeue_mrf_finalizer(
    redis: Any,
    ctx: dict[str, Any],
    state_run_id: str,
    wait_count: int,
    *,
    is_test_mode_enabled: bool,
    suffix: str,
    delay_seconds: int,
) -> None:
    finish_queue = initial_override("MRF_FINISH_QUEUE_NAME", MRF_FINISH_QUEUE_NAME)
    await redis.enqueue_job(
        "shutdown",
        {
            "context": ctx["context"],
            "test_mode": is_test_mode_enabled,
            "mrf_finalize_waits": wait_count + 1,
        },
        _job_id=f"shutdown_mrf_{state_run_id}_{suffix}_{wait_count + 1}",
        _queue_name=finish_queue,
        _defer_by=delay_seconds,
    )


async def _check_incomplete_work_failure(
    snapshot: _FinalizerWorkSnapshot,
    wait_count: int,
    max_waits: int,
) -> None:
    recovery = snapshot.recovery
    blocked_ids = [*recovery["unrecoverable"], *recovery["exhausted"]]
    failure_waits = initial_override("DEFAULT_MRF_RECOVERY_FAILURE_WAITS", DEFAULT_MRF_RECOVERY_FAILURE_WAITS)
    if blocked_ids and wait_count >= failure_waits:
        await _fail_mrf_finalizer(
            snapshot,
            code="mrf_parser_recovery_failed",
            message="MRF parser work could not be recovered",
            phase_detail="mrf parser recovery failed",
            error_message=f"MRF parser recovery failed: done={snapshot.done_work} total={snapshot.total_work}",
            extra_error_fields={
                "unrecoverable_work_ids": recovery["unrecoverable"][:20],
                "exhausted_work_ids": recovery["exhausted"][:20],
            },
        )
    if wait_count >= max_waits:
        await _fail_mrf_finalizer(
            snapshot,
            code="mrf_parser_jobs_incomplete",
            message="MRF finalization waited too long for parser jobs",
            phase_detail="mrf parser jobs incomplete",
            error_message=(
                f"MRF finalization waited too long for parser jobs: "
                f"done={snapshot.done_work} total={snapshot.total_work}"
            ),
        )


async def _handle_incomplete_parser_work(
    ctx: dict[str, Any],
    task: dict[str, Any],
    run_id: str | None,
    state_run_id: str,
    total_work: int,
    done_work: int,
    *,
    is_test_mode_enabled: bool,
) -> None:
    redis = ctx["redis"]
    wait_count = _safe_int(task.get("mrf_finalize_waits"), 0)
    max_waits = _env_int("HLTHPRT_MRF_FINISH_MAX_REQUEUES", 360)
    delay_seconds = _env_int("HLTHPRT_MRF_FINISH_REQUEUE_SECONDS", 60)
    recovery = await initial_override("_recover_missing_mrf_work", _recover_missing_mrf_work)(redis, state_run_id)
    pct = min(89, int((done_work / max(total_work, 1)) * 85))
    snapshot = _FinalizerWorkSnapshot(run_id, done_work, total_work, pct, recovery)
    await _check_incomplete_work_failure(snapshot, wait_count, max_waits)
    message = f"waiting for parser jobs {done_work}/{total_work}"
    if recovery["recovered"]:
        message += f"; requeued {recovery['recovered']} missing work item(s)"
    if recovery["active"]:
        message += f"; {recovery['active']} still active"
    phase = "mrf parser recovery queued" if recovery["recovered"] else "mrf parser jobs running"
    await call_mark_control_run(
        run_id,
        status="running",
        phase_detail=phase,
        progress_message=message,
        progress={
            "unit": "work_items",
            "total": total_work,
            "done": done_work,
            "pct": pct,
            "message": message,
            "phase": phase,
            "recovery": recovery,
        },
    )
    await _requeue_mrf_finalizer(
        redis,
        ctx,
        state_run_id,
        wait_count,
        is_test_mode_enabled=is_test_mode_enabled,
        suffix="wait",
        delay_seconds=delay_seconds,
    )


async def _should_proceed_with_finalization(
    ctx: dict[str, Any],
    task: dict[str, Any],
    run_id: str | None,
    state_run_id: str,
    *,
    is_test_mode_enabled: bool,
) -> bool:
    redis = ctx.get("redis")
    if not redis or not state_run_id:
        return True
    if await redis.get(_mrf_state_key(state_run_id, "finalized")):
        initial_logger().info("MRF run %s already finalized; skipping duplicate shutdown", state_run_id)
        await initial_override("_cleanup_mrf_finalize_jobs", _cleanup_mrf_finalize_jobs)(redis, state_run_id)
        return False
    total_work, done_work = await initial_override("_get_mrf_run_progress", _get_mrf_run_progress)(redis, state_run_id)
    if total_work and done_work < total_work:
        await _handle_incomplete_parser_work(
            ctx, task, run_id, state_run_id, total_work, done_work, is_test_mode_enabled=is_test_mode_enabled
        )
        return False
    claim_lock_fn = initial_override("_has_claimed_mrf_finalize_lock", _has_claimed_mrf_finalize_lock)
    if total_work and not await claim_lock_fn(redis, state_run_id):
        wait_count = _safe_int(task.get("mrf_finalize_waits"), 0)
        delay_seconds = _env_int("HLTHPRT_MRF_FINISH_REQUEUE_SECONDS", 60)
        await _requeue_mrf_finalizer(
            redis,
            ctx,
            state_run_id,
            wait_count,
            is_test_mode_enabled=is_test_mode_enabled,
            suffix="lock_wait",
            delay_seconds=delay_seconds,
        )
        return False
    return True


async def _prepare_finalizer_database(
    import_date: str,
    run_id: str | None,
    *,
    is_test_mode_enabled: bool,
) -> tuple[str, int]:
    await call_mark_control_run(
        run_id,
        status="running",
        phase_detail="mrf finalizing",
        progress_message="finalizing",
        progress={"unit": "phase", "total": 4, "done": 3, "pct": 90, "message": "finalizing"},
    )
    await initial_override("ensure_database", ensure_database)(is_test_mode_enabled)
    db_schema = initial_override("get_import_schema", get_import_schema)(
        "HLTHPRT_DB_SCHEMA", "mrf", is_test_mode_enabled
    )
    make_class_fn = initial_override("make_class", make_class)
    db_handle = initial_override("db", db)
    await initial_override("flush_error_log", flush_error_log)(
        make_class_fn(ImportLog, import_date, schema_override=db_schema)
    )
    await db_handle.status("CREATE EXTENSION IF NOT EXISTS pg_trgm;")
    await db_handle.status("CREATE EXTENSION IF NOT EXISTS btree_gin;")
    plan_stage = make_class_fn(Plan, import_date, schema_override=db_schema)
    plans_count = await db_handle.scalar(select(func.count(plan_stage.plan_id)))
    if is_test_mode_enabled:
        print(f"Test mode: imported {plans_count} plan rows (no minimum enforced).")
    elif not plans_count or plans_count < 500:
        print(f"Failed Import: Plans number:{plans_count}")
        sys.exit(1)
    return db_schema, plans_count


async def _run_mrf_stage_aggregates(
    import_date: str,
    db_schema: str,
    tracker: _FinalizePhaseTracker,
) -> tuple[Any, Any]:
    make_class_fn = initial_override("make_class", make_class)
    db_handle = initial_override("db", db)
    mrf_address_stage = make_class_fn(MRFAddress, import_date, schema_override=db_schema)
    mrf_evidence_stage = make_class_fn(MRFAddressEvidence, import_date, schema_override=db_schema)
    publish_net_fn = initial_override("publish_network_identities", publish_network_identities)
    network_identity = await tracker.timed(
        "mrf_network_identity",
        publish_net_fn(
            db_handle,
            db_schema,
            npi_cls=make_class_fn(PlanNPIRaw, import_date, schema_override=db_schema),
            tier_cls=make_class_fn(PlanNetworkTierRaw, import_date, schema_override=db_schema),
            evidence_cls=mrf_evidence_stage,
        ),
    )
    initial_logger().info("MRF network identities published: %s", network_identity)
    await tracker.timed(
        "plan_drug_statistics",
        initial_override("_refresh_all_plan_drug_statistics", _refresh_all_plan_drug_statistics)(
            import_date, db_schema
        ),
    )
    await tracker.timed(
        "mrf_address_summary",
        initial_override("_refresh_mrf_address_summary", _refresh_mrf_address_summary)(
            import_date, db_schema, rebuild_indexes=False
        ),
    )
    await tracker.timed(
        "mrf_address_summary_analyze",
        db_handle.status(f"ANALYZE {db_schema}.{mrf_address_stage.__tablename__};"),
    )
    fast_path_started = time.monotonic()
    create_indexes_fn = initial_override("_create_named_indexes", _create_named_indexes)
    await create_indexes_fn(mrf_address_stage, db_schema, names={"address_key"})
    await create_indexes_fn(mrf_evidence_stage, db_schema, names={"npi_type_checksum", "address_key"})
    tracker.record("mrf_address_fast_path_indexes", fast_path_started)
    return mrf_address_stage, mrf_evidence_stage


async def _resolve_mrf_archive_addresses(
    mrf_address_stage: Any,
    mrf_evidence_stage: Any,
    db_schema: str,
    tracker: _FinalizePhaseTracker,
    *,
    is_test_mode_enabled: bool,
) -> tuple[Any, bool]:
    source_enabled_fn = initial_override("source_enabled", source_enabled)
    if not (source_enabled_fn("mrf") and not is_test_mode_enabled):
        if is_test_mode_enabled:
            initial_logger().info("Skipping MRF archive address resolve in test mode")
        return None, False
    os_mod = initial_override("os", os)
    should_repair_existing = _is_truthy(
        os_mod.environ.get("HLTHPRT_ADDRESS_CANON_REPAIR_EXISTING"),
        ("yes", "y", "true", "1"),
    )
    resolve_started = time.monotonic()
    stamp_fn = initial_override("stamp_address_keys", stamp_address_keys)
    propagate_fn = initial_override("propagate_child_address_keys", propagate_child_address_keys)
    resolve_fn = initial_override("resolve_into_archive", resolve_into_archive)
    await stamp_fn(
        mrf_address_stage.__tablename__,
        _ADDRESS_FIELD_MAP,
        schema=db_schema,
        update_existing=should_repair_existing,
    )
    await propagate_fn(
        mrf_evidence_stage.__tablename__,
        mrf_address_stage.__tablename__,
        schema=db_schema,
        skip_when_child_fully_keyed=not should_repair_existing,
    )
    await stamp_fn(mrf_evidence_stage.__tablename__, _ADDRESS_FIELD_MAP, schema=db_schema, update_existing=False)
    address_stats = await resolve_fn(
        mrf_address_stage.__tablename__, _ADDRESS_FIELD_MAP, source_bit=16, priority=5, schema=db_schema
    )
    initial_logger().info("MRF canonical address resolve complete: %s", address_stats)
    if initial_override("DEFAULT_MRF_OPENADDRESSES_BACKFILL", DEFAULT_MRF_OPENADDRESSES_BACKFILL):
        oa_fn = initial_override(
            "refresh_archive_geocodes_from_openaddresses", refresh_archive_geocodes_from_openaddresses
        )
        oa_stats = await oa_fn(schema=db_schema)
        initial_logger().info(
            "OpenAddresses archive backfill after MRF canonical resolve: exact=%s fuzzy=%s relaxed=%s",
            oa_stats.exact_updates,
            oa_stats.fuzzy_updates,
            oa_stats.relaxed_updates,
        )
    else:
        initial_logger().info("Skipping OpenAddresses archive backfill during MRF publish")
    tracker.record("mrf_address_resolution", resolve_started)
    return address_stats, True


async def _build_serving_indexes_and_vacuum(
    import_date: str,
    db_schema: str,
    mrf_address_stage: Any,
    mrf_evidence_stage: Any,
    tracker: _FinalizePhaseTracker,
) -> None:
    serving_started = time.monotonic()
    make_class_fn = initial_override("make_class", make_class)
    create_indexes_fn = initial_override("_create_named_indexes", _create_named_indexes)
    npi_stage = make_class_fn(PlanNPIRaw, import_date, schema_override=db_schema)
    tier_stage = make_class_fn(PlanNetworkTierRaw, import_date, schema_override=db_schema)
    await create_indexes_fn(npi_stage, db_schema, names={"issuer_year_checksum_npi"})
    await create_indexes_fn(mrf_address_stage, db_schema)
    await create_indexes_fn(mrf_evidence_stage, db_schema)
    vacuum_fn = initial_override("_vacuum_analyze_mrf_staging_tables", _vacuum_analyze_mrf_staging_tables)
    await vacuum_fn(
        db_schema,
        (
            npi_stage.__tablename__,
            tier_stage.__tablename__,
            mrf_address_stage.__tablename__,
            mrf_evidence_stage.__tablename__,
        ),
    )
    tracker.record("mrf_serving_indexes", serving_started)


async def _record_history_and_summary(
    import_date: str,
    db_schema: str,
    tracker: _FinalizePhaseTracker,
    *,
    is_test_mode_enabled: bool,
    publication_tuple: tuple[Any, Any, bool],
) -> int:
    db_handle = initial_override("db", db)
    upsert_history = (
        db_handle.insert(ImportHistory)
        .values(import_id=import_date, when=db_handle.func.now())
        .on_conflict_do_update(
            index_elements=ImportHistory.__my_index_elements__,
            index_where=ImportHistory.import_id == import_date,
            set_={"when": db_handle.func.now()},
        )
    )
    await upsert_history.status()
    print("Plans in DB: ", await db_handle.scalar(select(func.count(Plan.plan_id))))
    rebuild_summary_fn = initial_override("rebuild_plan_search_summary", rebuild_plan_search_summary)
    if is_test_mode_enabled:
        deps_ready_fn = initial_override("_plan_summary_dependencies_ready", _plan_summary_dependencies_ready)
        is_summary_ready, missing_summary_tables = await deps_ready_fn(db_schema)
        if not is_summary_ready:
            print(
                "Skipping plan search summary rebuild in test mode; missing tables: "
                + ", ".join(missing_summary_tables)
            )
            summary_rows = 0
        else:
            summary_rows = await tracker.timed(
                "mrf_plan_search_summary",
                rebuild_summary_fn(test_mode=is_test_mode_enabled),
            )
    else:
        summary_rows = await tracker.timed(
            "mrf_plan_search_summary",
            rebuild_summary_fn(test_mode=is_test_mode_enabled, publication=publication_tuple),
        )
    print("Plan search summary rows: ", summary_rows)
    return summary_rows


async def _complete_mrf_finalization(
    ctx: dict[str, Any],
    run_id: str | None,
    state_run_id: str,
    metrics_bundle: _FinalizerMetricsBundle,
    tracker: _FinalizePhaseTracker,
) -> None:
    start_time = ctx.get("context", {}).get("start")
    if start_time:
        initial_override("print_time_info", print_time_info)(start_time)
    else:
        initial_logger().info("MRF finish context missing start time; skipping elapsed time output")
    tracker.record("mrf_finalize_total", tracker.started)
    redis = ctx.get("redis")
    if redis and state_run_id:
        await redis.set(_mrf_state_key(state_run_id, "finalized"), "1", ex=_mrf_run_state_ttl_seconds())
        initial_override("_cleanup_mrf_run_chunks", _cleanup_mrf_run_chunks)(ctx)
    await call_mark_control_run(
        run_id,
        status="succeeded",
        phase_detail="mrf import published",
        progress_message="succeeded",
        metrics={
            "plans_count": metrics_bundle.plans_count,
            "summary_rows": metrics_bundle.summary_rows,
            "mrf_finalize_phase_timings": tracker.timings,
            **({"address_resolve": metrics_bundle.address_stats.__dict__} if metrics_bundle.address_stats else {}),
        },
        progress={
            "unit": "phase",
            "total": 4,
            "done": 4,
            "pct": 100,
            "message": "succeeded",
            "phase": "mrf import published",
        },
    )
    if redis:
        await initial_override("_cleanup_mrf_finalize_jobs", _cleanup_mrf_finalize_jobs)(
            redis, state_run_id or ctx["context"]["import_date"]
        )


async def run_publish_initial_generation(ctx: dict[str, Any], task: dict[str, Any]) -> int | None:
    """Finalize staged MRF tables, resolve addresses, rotate live tables, and publish."""
    if "context" in task:
        ctx["context"] = task["context"]
    run_id = str(ctx.get("context", {}).get("control_run_id") or "").strip() or None
    import_date = ctx["context"]["import_date"]
    is_test_mode_enabled = initial_override("is_test_mode", is_test_mode)(ctx)
    state_run_id = _mrf_run_state_id(ctx)
    should_proceed = await _should_proceed_with_finalization(
        ctx, task, run_id, state_run_id, is_test_mode_enabled=is_test_mode_enabled
    )
    if not should_proceed:
        return 1

    db_schema, plans_count = await _prepare_finalizer_database(
        import_date, run_id, is_test_mode_enabled=is_test_mode_enabled
    )
    tracker = _FinalizePhaseTracker()
    mrf_address_stage, mrf_evidence_stage = await _run_mrf_stage_aggregates(import_date, db_schema, tracker)

    publication_attempt = None
    if not is_test_mode_enabled:
        publication_attempt = await initial_override("begin_publication", begin_publication)(db_schema, import_date)
    address_stats, has_address_resolution = await _resolve_mrf_archive_addresses(
        mrf_address_stage, mrf_evidence_stage, db_schema, tracker, is_test_mode_enabled=is_test_mode_enabled
    )
    await _build_serving_indexes_and_vacuum(import_date, db_schema, mrf_address_stage, mrf_evidence_stage, tracker)

    publish_generation_fn = initial_attr("_publish_mrf_table_generation")
    retry_lock_fn = initial_override("retry_mrf_publication_lock", retry_mrf_publication_lock)
    publication_generation = await tracker.timed(
        "mrf_table_publication",
        retry_lock_fn(publish_generation_fn, import_date, db_schema),
    )
    summary_rows = await _record_history_and_summary(
        import_date,
        db_schema,
        tracker,
        is_test_mode_enabled=is_test_mode_enabled,
        publication_tuple=(publication_attempt, publication_generation, has_address_resolution),
    )
    await _complete_mrf_finalization(
        ctx,
        run_id,
        state_run_id,
        _FinalizerMetricsBundle(plans_count=plans_count, summary_rows=summary_rows, address_stats=address_stats),
        tracker,
    )
    return None

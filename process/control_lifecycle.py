# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

from __future__ import annotations

import asyncio
import datetime as dt
import hashlib
import logging
import os
import uuid
import weakref
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass, field
from functools import lru_cache
from importlib import import_module
from inspect import signature
from typing import Any, AsyncIterator

import redis
from arq.worker import Retry as ArqRetry
from redis.backoff import NoBackoff
from redis.retry import Retry
from sqlalchemy import func, or_, select, text, update

from db.models import ImportRun, db
from process.control_cancel import ImportCancelledError, _where_control_attempt, _where_newer_control_attempt_claim
from process.import_free_space import run_above_free_space_floor
from process.import_status_events import (
    bind_status_event_loop,
    flush_terminal_status_event,
    isoformat_utc,
)
from process.live_progress import (
    current_live_progress_context,
    enqueue_live_progress,
    progress_payload_from_live,
    read_live_progress,
    reset_live_progress_context,
    set_live_progress_context,
    write_live_progress,
)
from process.plan_pricing_control import where_pricing_worker_can_write
from process.ptg_parts.frozen_rate_privacy import (
    project_frozen_status_event,
)
from process.redis_config import build_redis_settings
from process.registry_network_import_progress import NetworkImportFailure

_TERMINAL_STATUSES = {"succeeded", "failed", "canceled", "cancelled", "dead_letter"}
_CONTROL_RUN_MARKED = True
_CONTROL_RUN_NOT_MARKED = False
_SOURCE_PROFILE_IMPORTERS_BY_MODULE = {
    "process.massachusetts_profile": "massachusetts-borim-profile",
    "process.kentucky_profile": "kentucky-kbml-profile",
    "process.tennessee_profile": "tennessee-tdh-profile",
    "process.rhode_island_profile": "rhode-island-doh-profile",
    "process.new_york_profile": "new-york-nypp-profile",
    "process.illinois_profile": "illinois-idfpr-profile",
    "process.texas_profile": "texas-tmb-profile",
    "process.washington_profile": "washington-doh-profile",
    "process.connecticut_profile": "connecticut-dcp-profile",
    "process.colorado_profile": "colorado-dora-profile",
    "process.virginia_profile": "virginia-bom-profile",
    "process.new_jersey_profile": "new-jersey-njhcp-profile",
    "process.maryland_profile": "maryland-mbp-profile",
    "process.alabama_profile": "alabama-albme-profile",
    "process.delaware_profile": "delaware-dpr-profile",
    "process.oregon_profile": "oregon-omb-profile",
    "process.kansas_profile": "kansas-ksbha-profile",
    "process.cms_order_referring": "cms-order-referring",
    "process.cms_open_payments_trials": "cms-open-payments-trials",
    "process.florida_mqa_profile": "florida-mqa-profile",
}
_HANDOFF_MODULES = {
    "process.places_zcta",
    "process.entity_address_unified",
    "process.nucc",
    "process.code_sets",
    "process.ms_drg",
    "process.clinical_reference",
} | _SOURCE_PROFILE_IMPORTERS_BY_MODULE.keys()
logger = logging.getLogger(__name__)


async def acquire_control_run_worker_action_lock(
    executor: Any,
    run_id: str,
) -> None:
    """Serialize worker creation and terminal-loss reconciliation per run."""

    normalized_run_id = str(run_id or "").strip()
    if not normalized_run_id:
        raise ValueError("run_id is required for the worker action lock")
    await executor.scalar(
        text("SELECT pg_catalog.pg_advisory_xact_lock(pg_catalog.hashtextextended(:lock_name, 0))"),
        lock_name=f"control-run-worker-action:v1:{normalized_run_id}",
    )


def _committed_target_result(
    control_context: dict[str, Any],
    *,
    target_module: str,
) -> dict[str, Any] | None:
    """Return a supported importer's result committed with its database state."""

    context = control_context.get("context")
    if (
        target_module in _HANDOFF_MODULES
        and isinstance(context, dict)
        and context.get("control_run_handoff_committed") is True
    ):
        return context.get("_control_committed_result")
    if (
        target_module
        not in {
            "process.code_sets",
            "process.nucc",
            "process.npi",
            "process.entity_address_unified",
            "process.massachusetts_profile",
            "process.kentucky_profile",
            "process.tennessee_profile",
            "process.rhode_island_profile",
            "process.new_york_profile",
            "process.illinois_profile",
        }
        or not isinstance(context, dict)
        or context.get("control_run_terminal_committed") is not True
    ):
        return None
    committed_result = context.get("_control_committed_result")
    return committed_result if type(committed_result) is dict else None


@dataclass
class _ControlRunHeartbeatPersistenceGate:
    """Coordinate heartbeat persistence and exact-run suppression."""

    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    suppression_depth: int = 0
    users: int = 0


_CONTROL_RUN_HEARTBEAT_PERSISTENCE_GATES: weakref.WeakKeyDictionary[
    asyncio.AbstractEventLoop,
    dict[str, _ControlRunHeartbeatPersistenceGate],
] = weakref.WeakKeyDictionary()


def _control_run_heartbeat_persistence_gate(
    run_id: str,
) -> tuple[
    asyncio.AbstractEventLoop,
    dict[str, _ControlRunHeartbeatPersistenceGate],
    _ControlRunHeartbeatPersistenceGate,
]:
    loop = asyncio.get_running_loop()
    gates_by_run_id = _CONTROL_RUN_HEARTBEAT_PERSISTENCE_GATES.setdefault(
        loop,
        {},
    )
    gate = gates_by_run_id.get(run_id)
    if gate is None:
        gate = _ControlRunHeartbeatPersistenceGate()
        gates_by_run_id[run_id] = gate
    gate.users += 1
    return loop, gates_by_run_id, gate


def _release_control_run_heartbeat_persistence_gate(
    loop: asyncio.AbstractEventLoop,
    gates_by_run_id: dict[str, _ControlRunHeartbeatPersistenceGate],
    run_id: str,
    gate: _ControlRunHeartbeatPersistenceGate,
) -> None:
    gate.users -= 1
    if gate.users or gate.suppression_depth:
        return
    if gates_by_run_id.get(run_id) is gate:
        gates_by_run_id.pop(run_id)
    if not gates_by_run_id:
        _CONTROL_RUN_HEARTBEAT_PERSISTENCE_GATES.pop(loop, None)


@asynccontextmanager
async def _locked_control_run_heartbeat_persistence_gate(
    run_id: str,
) -> AsyncIterator[_ControlRunHeartbeatPersistenceGate]:
    loop, gates_by_run_id, gate = _control_run_heartbeat_persistence_gate(run_id)
    try:
        async with gate.lock:
            yield gate
    finally:
        _release_control_run_heartbeat_persistence_gate(
            loop,
            gates_by_run_id,
            run_id,
            gate,
        )


@asynccontextmanager
async def suppress_control_run_heartbeat_persistence(
    run_id: str,
) -> AsyncIterator[None]:
    """Temporarily suppress persistent heartbeat writes for one exact run.

    Entry waits for an in-flight heartbeat write for the same run to finish.
    Nested scopes remain suppressed until their outermost scope exits. Live
    progress heartbeats continue to be emitted while only the database write
    is paused.
    """

    normalized_run_id = str(run_id or "").strip()
    if not normalized_run_id:
        raise ValueError("run_id is required for heartbeat persistence suppression")
    async with _locked_control_run_heartbeat_persistence_gate(normalized_run_id) as gate:
        gate.suppression_depth += 1
    try:
        yield
    finally:
        async with _locked_control_run_heartbeat_persistence_gate(normalized_run_id) as gate:
            if gate.suppression_depth <= 0:
                raise RuntimeError("control-run heartbeat persistence suppression underflow")
            gate.suppression_depth -= 1


async def _project_control_target_success(
    run_id: str,
    *,
    target_module: str,
    target_function: str,
    target_result: Any,
    control_context: dict[str, Any],
    attempt_id: str | None,
    attempt_started_at: str | None,
) -> None:
    """Project one successful target result through the terminal status seam."""

    committed_result = _committed_target_result(control_context, target_module=target_module)
    job_context_by_field = control_context.get("context")
    if committed_result is not None:
        target_result = committed_result
    terminal_metrics = _terminal_metrics_from_result(target_result, context=job_context_by_field)
    terminal_progress = _terminal_progress_from_result(
        target_function,
        target_result,
    ) or _terminal_progress_from_result(target_function, terminal_metrics)
    is_database_state_committed = committed_result is not None
    default_phase_detail = f"{target_function} succeeded"
    if (
        target_function == "build_plan_pricing_projection"
        and isinstance(job_context_by_field, dict)
        and "_pricing_factor_rebuilt" in job_context_by_field
    ):
        from api.plan_pricing_projection_completion import REBUILT_SUCCESS_PHASE, REUSED_SUCCESS_PHASE

        default_phase_detail = (
            REBUILT_SUCCESS_PHASE if job_context_by_field["_pricing_factor_rebuilt"] else REUSED_SUCCESS_PHASE
        )
    terminal_projection = _mark_and_flush_terminal_control_run(
        run_id,
        phase_detail=(str(terminal_progress["phase"]) if terminal_progress is not None else default_phase_detail),
        progress_message=(str(terminal_progress["message"]) if terminal_progress is not None else "succeeded"),
        metrics=terminal_metrics,
        progress=terminal_progress,
        preserve_finished_at=bool(
            isinstance(job_context_by_field, dict) and job_context_by_field.get("preserve_control_run_finished_at")
        ),
        attempt_id=attempt_id,
        attempt_started_at=attempt_started_at,
        snapshot_id=_terminal_snapshot_id(terminal_metrics),
        database_state_committed=is_database_state_committed,
        database_heartbeat_at=(
            job_context_by_field.get("_control_committed_heartbeat_at") if is_database_state_committed else None
        ),
        database_finished_at=(
            job_context_by_field.get("_control_committed_finished_at") if is_database_state_committed else None
        ),
    )
    if is_database_state_committed:
        await _drain_committed_terminal_projection(terminal_projection)
    else:
        await terminal_projection


def _success_control_context(
    ctx: dict[str, Any],
    *,
    target_function: str,
    run_shutdown: bool,
    committed_result: Any,
) -> dict[str, Any]:
    if run_shutdown or committed_result is not None:
        return ctx
    job_ctx = ctx.get("context") if isinstance(ctx, dict) else None
    if (
        target_function == "build_plan_pricing_projection"
        and isinstance(job_ctx, dict)
        and "_pricing_factor_rebuilt" in job_ctx
    ):
        return {"context": {"_pricing_factor_rebuilt": bool(job_ctx["_pricing_factor_rebuilt"])}}
    return {}


async def control_single_job_start(
    ctx: dict[str, Any],
    task: dict[str, Any] | None = None,
    **_arq_metadata: Any,
) -> dict[str, Any]:
    """Run a single-job importer while updating the unified import_run registry."""
    control_task_by_field = task if isinstance(task, dict) else {}
    bind_status_event_loop()
    run_id = str(control_task_by_field.get("run_id") or "").strip()
    importer = str(
        control_task_by_field.get("importer") or control_task_by_field.get("target_function") or "unknown"
    ).strip()
    target_module = str(control_task_by_field.get("target_module") or "").strip()
    target_function = str(control_task_by_field.get("target_function") or "").strip()
    call_style = str(control_task_by_field.get("call_style") or "ctx_task").strip()
    run_shutdown = bool(control_task_by_field.get("run_shutdown"))
    target_task_by_field = (
        control_task_by_field.get("task") if isinstance(control_task_by_field.get("task"), dict) else {}
    )
    ctx = _isolated_control_job_context(ctx, run_id)

    if run_id:
        target_task_by_field = {**target_task_by_field, "run_id": run_id}

    started_at = dt.datetime.now(dt.UTC).isoformat(timespec="microseconds")
    attempt_id = f"{run_id}:{uuid.uuid4().hex}" if run_id else None
    if run_id:
        job_context_by_field = ctx.setdefault("context", {})
        job_context_by_field["_control_attempt_id"] = attempt_id
        job_context_by_field["_control_attempt_started_at"] = started_at
    live_token = None
    heartbeat_task = None
    if run_id:
        live_token = set_live_progress_context(
            run_id=run_id,
            importer=importer,
            status="running",
            started_at=started_at,
            attempt_id=attempt_id,
            attempt_started_at=started_at,
        )

    try:
        attempt_claimed = await mark_control_run(
            run_id,
            status="running",
            phase_detail=f"{target_function} running",
            progress_message="running",
            attempt_id=attempt_id,
            attempt_started_at=started_at if run_id else None,
            pricing_claim_task=control_task_by_field,
        )
    except BaseException:
        if live_token is not None:
            reset_live_progress_context(live_token)
        raise
    if run_id and attempt_claimed is not True:
        if live_token is not None:
            reset_live_progress_context(live_token)
        if importer == "nucc" and isinstance(attempt_claimed, dict):
            return await _project_acknowledged_nucc_claim(attempt_claimed)
        return {
            "status": "skipped",
            "run_id": run_id,
            "reason": "newer_attempt_active",
        }
    if not target_module or not target_function:
        try:
            await mark_control_run(
                run_id,
                status="failed",
                phase_detail="control wrapper target missing",
                progress_message="target missing",
                error={
                    "code": "control_target_missing",
                    "message": ("target_module and target_function are required"),
                },
                attempt_id=attempt_id,
                attempt_started_at=started_at if run_id else None,
            )
            await _flush_terminal_status_events(run_id)
        finally:
            if live_token is not None:
                reset_live_progress_context(live_token)
        raise RuntimeError("target_module and target_function are required")
    if run_id:
        heartbeat_task = asyncio.create_task(
            _live_progress_heartbeat(
                run_id,
                importer,
                target_function,
                started_at,
                attempt_id=attempt_id,
                attempt_started_at=started_at,
            )
        )
    try:
        if "cms_registry_source_runtime" in ctx:
            from process.provider_directory_cms_source_runtime import (
                bind_claimed_cms_registry_source_runtime,
            )

            await bind_claimed_cms_registry_source_runtime(ctx, control_task_by_field, target_task_by_field)
        module = import_module(target_module)
        target_result = await run_above_free_space_floor(
            importer,
            lambda: _invoke_control_target(
                module,
                target_function=target_function,
                call_style=call_style,
                control_context=ctx,
                target_task_by_field=target_task_by_field,
            ),
        )
        if run_shutdown:
            shutdown = getattr(module, "shutdown", None)
            if shutdown is None:
                raise RuntimeError(f"{target_module} does not expose shutdown(ctx)")
            shutdown_result = await shutdown(ctx)
            if shutdown_result is not None:
                target_result = shutdown_result
            ctx.setdefault("context", {})["run"] = 0
    except ImportCancelledError:
        if _has_unknown_native_commit(ctx, target_module):
            raise
        committed_result = _committed_target_result(
            ctx,
            target_module=target_module,
        )
        if committed_result is None:
            await mark_control_run(
                run_id,
                status="canceled",
                phase_detail=f"{target_function} canceled",
                progress_message="canceled",
                metrics=_terminal_metrics_from_context(ctx.get("context")),
                attempt_id=attempt_id,
                attempt_started_at=started_at if run_id else None,
            )
            await _flush_terminal_status_events(run_id)
            return {"status": "canceled", "run_id": run_id}
        target_result = committed_result
    except asyncio.CancelledError as exc:
        if _has_unknown_native_commit(ctx, target_module):
            raise
        committed_result = _committed_target_result(
            ctx,
            target_module=target_module,
        )
        if committed_result is None:
            await mark_control_run(
                run_id,
                status="failed",
                phase_detail=f"{target_function} interrupted",
                progress_message="interrupted",
                error={
                    "code": "import_interrupted",
                    "message": "worker task was cancelled",
                },
                metrics=_terminal_metrics_from_context(ctx.get("context")),
                attempt_id=attempt_id,
                attempt_started_at=started_at if run_id else None,
            )
            await _flush_terminal_status_events(run_id)
            return {"status": "failed", "run_id": run_id, "error": str(exc)}
        target_result = committed_result
        current_task = asyncio.current_task()
        while current_task is not None and current_task.cancelling():
            current_task.uncancel()
    except Exception as exc:
        if _has_unknown_native_commit(ctx, target_module):
            raise
        committed_result = _committed_target_result(
            ctx,
            target_module=target_module,
        )
        if committed_result is None:
            progress = exc.progress if isinstance(exc, NetworkImportFailure) else {}
            await mark_control_run(
                run_id,
                status="failed",
                phase_detail=progress.get("phase", f"{target_function} failed"),
                progress_message=progress.get("message", "failed"),
                progress=progress or None,
                error=_control_failure_error(exc),
                metrics=_terminal_metrics_from_context(ctx.get("context")),
                attempt_id=attempt_id,
                attempt_started_at=started_at if run_id else None,
            )
            await _flush_terminal_status_events(run_id)
            raise
        target_result = committed_result
    finally:
        await _stop_live_progress_heartbeat(heartbeat_task)
        if live_token is not None:
            reset_live_progress_context(live_token)
    committed_result = _committed_target_result(ctx, target_module=target_module)
    if committed_result is not None:
        target_result = committed_result
    if target_module in _HANDOFF_MODULES and ctx["context"].get("control_run_handoff_committed") is True:
        return {"status": "finalizing", "run_id": run_id, "result": target_result}
    await _project_control_target_success(
        run_id,
        target_module=target_module,
        target_function=target_function,
        target_result=target_result,
        control_context=_success_control_context(
            ctx,
            target_function=target_function,
            run_shutdown=run_shutdown,
            committed_result=committed_result,
        ),
        attempt_id=attempt_id,
        attempt_started_at=started_at if run_id else None,
    )
    return {
        "status": "succeeded",
        "run_id": run_id,
        "result": target_result,
    }


async def _invoke_control_target(
    module: Any,
    *,
    target_function: str,
    call_style: str,
    control_context: dict[str, Any],
    target_task_by_field: dict[str, Any],
) -> Any:
    """Invoke one configured importer using its declared calling convention."""

    target_callable = getattr(module, target_function)
    if call_style != "kwargs":
        return await target_callable(control_context, target_task_by_field)
    accepted_parameters = signature(target_callable).parameters
    accepted_kwargs_by_name = {
        field_name: field_value
        for field_name, field_value in target_task_by_field.items()
        if field_name in accepted_parameters
    }
    if "_control_context" in accepted_parameters:
        accepted_kwargs_by_name["_control_context"] = control_context
    return await target_callable(**accepted_kwargs_by_name)


def _has_unknown_native_commit(ctx, target_module):
    context = ctx.get("context") or {}
    return (
        target_module == "process.nucc"
        and context.get("nucc_native_commit_unknown") is True
        or target_module in _SOURCE_PROFILE_IMPORTERS_BY_MODULE
        and context.get("source_profile_commit_unknown") is True
        or target_module in {"process.code_sets", "process.ms_drg", "process.clinical_reference"}
        and context.get("scoped_catalog_commit_unknown") is True
    )


async def _live_progress_heartbeat(
    run_id: str,
    importer: str,
    target_function: str,
    started_at: str,
    *,
    attempt_id: str | None = None,
    attempt_started_at: str | None = None,
) -> None:
    interval = float(os.getenv("HLTHPRT_IMPORT_LIVE_PROGRESS_HEARTBEAT_SECONDS", "15"))
    if interval <= 0:
        return
    phase = f"{target_function} running"
    while True:
        await asyncio.sleep(interval)
        has_heartbeat_ownership = False
        is_persistence_suppressed = False
        try:
            async with _locked_control_run_heartbeat_persistence_gate(run_id) as gate:
                is_persistence_suppressed = gate.suppression_depth > 0
                if not is_persistence_suppressed:
                    has_heartbeat_ownership = await _is_control_run_heartbeat_persisted(
                        run_id,
                        target_function,
                        attempt_id=attempt_id,
                        attempt_started_at=attempt_started_at,
                    )
        except Exception:
            logger.debug("Failed to persist live import heartbeat for run %s", run_id, exc_info=True)
        if not (has_heartbeat_ownership or is_persistence_suppressed):
            continue
        enqueue_live_progress(
            run_id=run_id,
            importer=importer,
            status="running",
            phase=phase,
            unit="run",
            done=0,
            total=1,
            pct=0,
            message="running",
            started_at=started_at,
            attempt_id=attempt_id,
            attempt_started_at=attempt_started_at,
            source="engine-heartbeat",
            confidence="heartbeat",
        )


async def _is_control_run_heartbeat_persisted(
    run_id: str,
    target_function: str,
    *,
    attempt_id: str | None = None,
    attempt_started_at: str | None = None,
) -> bool:
    live = read_live_progress(run_id)
    if (
        attempt_id
        and attempt_started_at
        and not _is_progress_from_attempt(
            live,
            attempt_id=attempt_id,
            attempt_started_at=attempt_started_at,
        )
    ):
        live = None
    now = dt.datetime.now(dt.UTC).replace(tzinfo=None)
    update_values_by_field = _control_run_heartbeat_update_values(
        target_function,
        live,
        now,
        attempt_id=attempt_id,
        attempt_started_at=attempt_started_at,
    )
    blocked_statuses = sorted(_TERMINAL_STATUSES | {"canceling"})
    stmt = update(ImportRun).where(ImportRun.run_id == run_id).where(ImportRun.status.notin_(blocked_statuses))
    stmt = where_pricing_worker_can_write(_where_no_places_handoff(stmt), ImportRun, "running")
    if attempt_id and attempt_started_at:
        stmt = _where_control_attempt(
            stmt,
            attempt_id=attempt_id,
            attempt_started_at=attempt_started_at,
        )
    affected_rows = await _execute_control_run_update(stmt.values(**update_values_by_field).returning(ImportRun.run_id))
    return affected_rows == 1


_persist_control_run_heartbeat = _is_control_run_heartbeat_persisted


def _where_no_places_handoff(stmt):
    """Leave durable native handoffs exclusively with their trusted publishers."""
    return _where_no_profile_handoff(stmt).where(
        or_(
            ImportRun.importer != "places-zcta",
            ImportRun.metrics["places_handoff"].as_string().is_(None),
        ),
        or_(
            ImportRun.importer != "entity-address-unified",
            ImportRun.metrics["address_handoff"].as_string().is_(None),
        ),
        or_(
            ImportRun.importer != "nucc",
            ImportRun.metrics["nucc_handoff"].as_string().is_(None),
        ),
    )


def _where_no_profile_handoff(stmt):
    """Fence profile publisher handoffs shared by worker and cancellation updates."""
    return stmt.where(
        or_(
            ImportRun.importer.not_in(tuple(_SOURCE_PROFILE_IMPORTERS_BY_MODULE.values())),
            ImportRun.metrics["source_profile_handoff"].as_string().is_(None),
        ),
        or_(
            ImportRun.importer.not_in(
                ("code-sets", "ms-drg", "claims-pricing", "claims-procedures", "drug-claims", "clinical-reference")
            ),
            ImportRun.metrics["scoped_catalog_handoff"].as_string().is_(None),
        ),
        or_(
            ImportRun.importer != "code-sets",
            ImportRun.metrics["code_sets_mutable_publication"].as_string().is_(None),
        ),
    )


def _attach_attempt_ownership_fields(
    progress_by_field: dict[str, Any],
    *,
    attempt_id: str | None,
    attempt_started_at: str | None,
) -> dict[str, Any]:
    if attempt_id and attempt_started_at:
        progress_by_field["attempt_id"] = attempt_id
        progress_by_field["attempt_started_at"] = attempt_started_at
        worker_pod_uid = os.getenv("HLTHPRT_WORKER_POD_UID", "").strip()
        if worker_pod_uid:
            progress_by_field["worker_pod_uid"] = worker_pod_uid
    return progress_by_field


def _control_run_heartbeat_update_values(
    target_function: str,
    live: dict[str, Any] | None,
    now: dt.datetime,
    *,
    attempt_id: str | None = None,
    attempt_started_at: str | None = None,
) -> dict[str, Any]:
    fallback_phase = f"{target_function} running"
    if live:
        progress_by_field = progress_payload_from_live(live) or {
            "unit": "run",
            "done": 0,
            "total": 1,
            "pct": 0,
            "message": "running",
            "phase": fallback_phase,
        }
        phase_detail = str(live.get("phase") or progress_by_field.get("phase") or fallback_phase)[:128]
    else:
        phase_detail = fallback_phase
        progress_by_field = {
            "unit": "run",
            "done": 0,
            "total": 1,
            "pct": 0,
            "message": "running",
            "phase": fallback_phase,
        }
    progress_by_field = _attach_attempt_ownership_fields(
        dict(progress_by_field),
        attempt_id=attempt_id,
        attempt_started_at=attempt_started_at,
    )
    return {
        "status": "running",
        "phase_detail": phase_detail,
        "heartbeat_at": now,
        "progress": progress_by_field,
        "finished_at": None,
    }


async def _stop_live_progress_heartbeat(task: asyncio.Task | None) -> None:
    if task is None or task.done():
        return
    task.cancel()
    with suppress(asyncio.CancelledError):
        await task


def _explicit_terminal_progress(
    terminal_result: dict[str, Any],
) -> dict[str, Any] | None:
    """Validate one importer-owned terminal progress projection."""

    progress_by_field = terminal_result.get("terminal_progress")
    if not isinstance(progress_by_field, dict):
        return None
    done = progress_by_field.get("done")
    total = progress_by_field.get("total")
    pct = progress_by_field.get("pct")
    unit = progress_by_field.get("unit")
    message = progress_by_field.get("message")
    phase = progress_by_field.get("phase")
    is_valid = (
        isinstance(done, int)
        and not isinstance(done, bool)
        and isinstance(total, int)
        and not isinstance(total, bool)
        and 0 <= done <= total
        and pct == 100
        and isinstance(unit, str)
        and bool(unit.strip())
        and isinstance(message, str)
        and bool(message.strip())
        and isinstance(phase, str)
        and bool(phase.strip())
    )
    if not is_valid:
        raise ValueError("terminal progress result is invalid")
    return {
        "unit": unit.strip(),
        "done": done,
        "total": total,
        "pct": 100,
        "message": message.strip(),
        "phase": phase.strip(),
    }


def _terminal_progress_from_result(
    target_function: str,
    terminal_result: Any,
) -> dict[str, Any] | None:
    """Return explicit or count-derived terminal progress."""

    if isinstance(terminal_result, int):
        return {
            "unit": "items",
            "done": terminal_result,
            "total": terminal_result,
            "pct": 100,
            "message": "succeeded",
            "phase": f"{target_function} succeeded",
        }
    if not isinstance(terminal_result, dict):
        return None
    if (explicit_progress := _explicit_terminal_progress(terminal_result)) is not None:
        return explicit_progress
    count_keys = (
        "rows",
        "row_count",
        "rows_imported",
        "count",
        "processed",
        "code_rows",
        "synonym_rows",
        "relationship_rows",
        "clinical_area_rows",
    )
    count_value = next(
        (
            candidate_count
            for key in count_keys
            if isinstance(
                (candidate_count := terminal_result.get(key)),
                int,
            )
            and candidate_count >= 0
        ),
        None,
    )
    if count_value is None:
        return None
    return {
        "unit": "items",
        "done": count_value,
        "total": count_value,
        "pct": 100,
        "message": "succeeded",
        "phase": f"{target_function} succeeded",
    }


def _terminal_metrics_from_result(result: Any, *, context: Any = None) -> dict[str, Any] | None:
    metrics = (
        {key: value for key, value in result.items() if key != "terminal_progress"}
        if isinstance(result, dict)
        else ({"result": result} if isinstance(result, (int, float, str, bool)) else None)
    )
    context_metrics = _terminal_metrics_from_context(context)
    if metrics is None:
        return context_metrics
    if context_metrics:
        return {**context_metrics, **metrics}
    return metrics


def _terminal_metrics_from_context(context: Any) -> dict[str, Any] | None:
    if not isinstance(context, dict):
        return None
    keys = (
        "staged_rows",
        "rows",
        "npi_rows",
        "inferred_rows",
        "multi_source_rows",
        "support_counts",
        "refresh_mode",
        "serving_only_refresh",
        "serving_recovery",
        "support_stage_skipped",
        "inline_source_evidence",
        "split_array_aggregates",
        "source_table_shards",
        "source_select_count",
        "source_concurrency",
        "raw_stage_reused",
        "raw_stage_reused_rows",
        "raw_location_key_index_skipped",
        "enrich_shards",
        "enrich_concurrency",
        "aggregate_shards",
        "aggregate_concurrency",
        "stage_index_concurrency",
        "stage_index_profile",
        "post_publish_index_profile",
        "post_publish_index_concurrency",
        "post_publish_index_concurrently",
        "post_publish_index_pending",
        "post_publish_index_total",
        "post_publish_index_completed",
        "post_publish_index_timings",
        "post_publish_index_error",
        "post_publish_skipped_indexes",
        "raw_group_index_profile",
        "stage_index_timings",
        "aggregate_source_record_ids",
        "unlogged_stage",
        "published_elapsed_seconds",
        "publish_validation",
        "phase_timings",
        "hospital_price_metrics",
        "audit",
        "skipped_stage_indexes",
    )
    metrics_by_name = {key: context[key] for key in keys if key in context}
    staged_rows = metrics_by_name.get("staged_rows")
    if "rows" not in metrics_by_name and isinstance(staged_rows, int):
        metrics_by_name["rows"] = staged_rows
    return metrics_by_name or None


class ControlRunFailureRecorded(RuntimeError):
    """A task raised after recording its own terminal failure."""


@asynccontextmanager
async def control_run_failure_guard(run_id: str, phase_detail: str) -> AsyncIterator[None]:
    """End the run failed, keeping the error, when a task outside the control wrapper raises."""
    try:
        yield
    except ControlRunFailureRecorded:
        raise
    except Exception as exc:
        failure = exc
        if isinstance(exc, ArqRetry):
            # Rerunning a half-done task is unsafe, and arq's last try would leave the run active.
            failure = RuntimeError(f"retry requested after the task's own retries: {exc!r}")
        await mark_control_run(
            run_id,
            status="failed",
            phase_detail=phase_detail,
            progress_message="failed",
            error=_control_failure_error(failure),
        )
        await _flush_terminal_status_events(run_id)
        if failure is exc:
            raise
        raise failure from exc


async def has_control_run_ended(run_id: str) -> bool:
    """Tell a job that waits on the run's other tasks that the run is already over."""
    ended = select(ImportRun.run_id).where(
        ImportRun.run_id == run_id,
        ImportRun.status.in_(sorted(_TERMINAL_STATUSES)),
    )
    # Read through the control writes' base-database path, which ensure_database(test_mode) does not move.
    return await _execute_control_run_update(ended) == 1


async def _flush_terminal_status_events(run_id: str) -> None:
    timeout = float(os.getenv("HLTHPRT_IMPORT_STATUS_EVENT_TERMINAL_FLUSH_SECONDS", "2.25"))
    if timeout <= 0:
        return
    await flush_terminal_status_event(run_id, timeout_seconds=timeout)


async def _mark_and_flush_terminal_control_run(
    run_id: str,
    **mark_by_name: Any,
) -> None:
    """Project one terminal state and flush its status event."""

    await mark_control_run(run_id, status="succeeded", **mark_by_name)
    await _flush_terminal_status_events(run_id)


async def _drain_committed_terminal_projection(awaitable: Any) -> None:
    """Finish post-commit projection even when the worker task is canceled."""

    projection_task = asyncio.create_task(awaitable)
    while True:
        try:
            await asyncio.shield(projection_task)
            break
        except asyncio.CancelledError:
            continue
    current_task = asyncio.current_task()
    while current_task is not None and current_task.cancelling():
        current_task.uncancel()


def _public_control_progress(progress_by_field: dict[str, Any]) -> dict[str, Any]:
    return {
        field_name: field_value
        for field_name, field_value in progress_by_field.items()
        if field_name != "worker_pod_uid"
    }


def _control_progress_by_field(
    run_id: str,
    *,
    status: str,
    progress_message: str,
    supplied_progress: dict[str, Any] | None,
    is_terminal: bool,
    attempt_id: str | None,
    attempt_started_at: str | None,
) -> dict[str, Any]:
    """Build the exact progress projection for one control transition."""

    if supplied_progress is not None:
        progress_by_field = dict(supplied_progress)
    elif status == "succeeded":
        progress_by_field = {
            "unit": "run",
            "total": 1,
            "done": 1,
            "pct": 100,
            "message": progress_message,
        }
    elif is_terminal:
        live_progress_by_field = read_live_progress(run_id) or {}
        if (
            attempt_id
            and attempt_started_at
            and not _is_progress_from_attempt(
                live_progress_by_field,
                attempt_id=attempt_id,
                attempt_started_at=attempt_started_at,
            )
        ):
            live_progress_by_field = {}
        progress_by_field = progress_payload_from_live(live_progress_by_field) or {
            "unit": "run",
            "total": 1,
            "done": 0,
            "pct": 0,
        }
        progress_by_field["message"] = progress_message
    else:
        progress_by_field = {
            "unit": "run",
            "total": 1,
            "done": 0,
            "pct": 0,
            "message": progress_message,
        }
    return _attach_attempt_ownership_fields(
        progress_by_field,
        attempt_id=attempt_id,
        attempt_started_at=attempt_started_at,
    )


@dataclass(frozen=True)
class _ControlTransitionTimes:
    now: dt.datetime
    committed_heartbeat: dt.datetime | None
    committed_finished: dt.datetime | None
    live_started_at: object
    live_finished_at: dt.datetime | None


def _control_transition_times(
    *,
    status: str,
    is_terminal: bool,
    attempt_started_at: str | None,
    preserve_finished_at: bool,
    database_state_committed: bool,
    database_heartbeat_at: object,
    database_finished_at: object,
) -> _ControlTransitionTimes:
    """Resolve database and live-event times for one control transition."""

    now = dt.datetime.now(dt.UTC).replace(tzinfo=None)
    if database_state_committed:
        if status != "succeeded":
            raise ValueError("only succeeded control state can already be committed")
        committed_heartbeat = _committed_control_timestamp(database_heartbeat_at)
        committed_finished = _committed_control_timestamp(database_finished_at)
    else:
        committed_heartbeat = None
        committed_finished = (
            _committed_control_timestamp(database_finished_at)
            if preserve_finished_at and database_finished_at is not None
            else None
        )
    return _ControlTransitionTimes(
        now,
        committed_heartbeat,
        committed_finished,
        (attempt_started_at or now) if status == "running" else None,
        committed_finished or (now if is_terminal and not preserve_finished_at else None),
    )


async def mark_control_run(
    run_id: str,
    *,
    status: str,
    phase_detail: str,
    progress_message: str,
    error: dict[str, Any] | None = None,
    metrics: dict[str, Any] | None = None,
    progress: dict[str, Any] | None = None,
    snapshot_id: str | None = None,
    preserve_finished_at: bool = False,
    attempt_id: str | None = None,
    attempt_started_at: str | None = None,
    database_state_committed: bool = False,
    database_heartbeat_at: object = None,
    database_finished_at: object = None,
    expected_state: tuple[str, str] | None = None,
    pricing_claim_task: dict[str, Any] | None = None,
    committed_context: dict[str, Any] | None = None,
):
    """Persist and publish one authoritative control-run lifecycle transition."""

    if not run_id:
        return _CONTROL_RUN_NOT_MARKED
    if committed_context is not None and (
        status != "succeeded"
        or database_state_committed
        or db._transaction_binding() is not None
        or preserve_finished_at
        and not committed_context.get("control_run_terminal_committed")
    ):
        raise ValueError("committed control context requires an owned terminal transition")
    attempt_id, attempt_started_at = _control_attempt_for_run(
        run_id,
        attempt_id=attempt_id,
        attempt_started_at=attempt_started_at,
    )
    progress_by_field = _control_progress_by_field(
        run_id,
        status=status,
        progress_message=progress_message,
        supplied_progress=progress,
        is_terminal=status in _TERMINAL_STATUSES,
        attempt_id=attempt_id,
        attempt_started_at=attempt_started_at,
    )
    transition_times = _control_transition_times(
        status=status,
        is_terminal=status in _TERMINAL_STATUSES,
        attempt_started_at=attempt_started_at,
        preserve_finished_at=preserve_finished_at,
        database_state_committed=database_state_committed,
        database_heartbeat_at=database_heartbeat_at,
        database_finished_at=(
            committed_context["_control_committed_finished_at"]
            if preserve_finished_at and committed_context is not None
            else database_finished_at
        ),
    )
    update_values_by_field: dict[str, Any] = {
        "status": status,
        "phase_detail": phase_detail,
        "heartbeat_at": transition_times.now,
        "progress": progress_by_field,
        "error": error,
    }
    if metrics is not None:
        from process.plan_pricing_control import preserve_delivery

        update_values_by_field["metrics"] = preserve_delivery(ImportRun, metrics)
    if snapshot_id:
        update_values_by_field["snapshot_id"] = snapshot_id
    if status == "running":
        update_values_by_field["started_at"] = func.coalesce(
            ImportRun.started_at,
            transition_times.now,
        )
        update_values_by_field["finished_at"] = None
    if status in _TERMINAL_STATUSES and not preserve_finished_at:
        update_values_by_field["finished_at"] = transition_times.now
    if not database_state_committed and (
        bool(status == "running" and attempt_id and attempt_started_at)
        or await _should_update_control_run_db(
            run_id=run_id,
            status=status,
            phase_detail=phase_detail,
            error=error,
            snapshot_id=snapshot_id,
        )
    ):
        stmt = _where_no_places_handoff(update(ImportRun).where(ImportRun.run_id == run_id))
        stmt = where_pricing_worker_can_write(stmt, ImportRun, status)
        if expected_state is not None:
            stmt = stmt.where(
                ImportRun.importer == expected_state[0],
                ImportRun.status == expected_state[1],
            )
        if status == "running":
            stmt = stmt.where(ImportRun.status.notin_(sorted(_TERMINAL_STATUSES | {"canceling"})))
            if pricing_claim_task is not None:
                stmt = stmt.where(ImportRun.importer == pricing_claim_task.get("importer"))
            if not (attempt_id and attempt_started_at):
                stmt = stmt.where(ImportRun.progress["attempt_started_at"].as_string().is_(None))
        elif status in _TERMINAL_STATUSES:
            stmt = stmt.where(
                or_(
                    ImportRun.status.notin_(sorted(_TERMINAL_STATUSES)),
                    ImportRun.status == status,
                )
            )
            if status in {"succeeded", "failed", "dead_letter"}:
                stmt = stmt.where(ImportRun.status != "canceling")
        else:
            # A later phase mark such as finalizing never reopens an ended run.
            stmt = stmt.where(ImportRun.status.notin_(sorted(_TERMINAL_STATUSES)))
        if status == "running" and attempt_id and attempt_started_at:
            stmt = _where_newer_control_attempt_claim(
                stmt,
                attempt_id=attempt_id,
                attempt_started_at=attempt_started_at,
            )
        elif status in _TERMINAL_STATUSES and attempt_id and attempt_started_at:
            stmt = _where_control_attempt(
                stmt,
                attempt_id=attempt_id,
                attempt_started_at=attempt_started_at,
            )
        affected_rows = await _execute_control_run_update(
            stmt.values(**update_values_by_field).returning(ImportRun.run_id),
            **(
                {"pricing_claim_task": pricing_claim_task}
                if pricing_claim_task is not None and pricing_claim_task.get("importer") == "plan-pricing-projection"
                else {"nucc_claim_run_id": run_id}
                if status == "running"
                and attempt_id
                and attempt_started_at
                and pricing_claim_task is not None
                and pricing_claim_task.get("importer") == "nucc"
                else {}
            ),
        )
        if (
            isinstance(affected_rows, dict)
            and pricing_claim_task is not None
            and pricing_claim_task.get("importer") == "nucc"
        ):
            return affected_rows
        if affected_rows != 1:
            return _CONTROL_RUN_NOT_MARKED
        if committed_context is not None:
            committed_context.update(
                control_run_terminal_committed=True,
                _control_committed_result={**(metrics or {}), "terminal_progress": progress_by_field},
                _control_committed_heartbeat_at=isoformat_utc(transition_times.now, timespec="microseconds"),
                _control_committed_finished_at=(
                    committed_context["_control_committed_finished_at"]
                    if preserve_finished_at
                    else isoformat_utc(transition_times.now, timespec="microseconds")
                ),
            )
    live_update_by_field = {
        **_public_control_progress(progress_by_field),
        "run_id": run_id,
        "status": status,
        "phase": progress_by_field.get("phase") or phase_detail,
        "message": progress_by_field.get("message") or progress_message,
        "started_at": (isoformat_utc(transition_times.live_started_at) if transition_times.live_started_at else None),
        "finished_at": (
            isoformat_utc(transition_times.live_finished_at) if transition_times.live_finished_at else None
        ),
        "snapshot_id": snapshot_id,
        "publish_event": False,
    }
    status_event_by_field = project_frozen_status_event(
        {
            "run_id": run_id,
            "status": status,
            "phase_detail": phase_detail,
            "progress": _public_control_progress(progress_by_field),
            "metrics": metrics or {},
            "error": error,
            "snapshot_id": snapshot_id,
            "heartbeat_at": isoformat_utc(transition_times.committed_heartbeat or transition_times.now),
            "started_at": (
                isoformat_utc(transition_times.live_started_at) if transition_times.live_started_at else None
            ),
            "finished_at": (
                isoformat_utc(transition_times.live_finished_at) if transition_times.live_finished_at else None
            ),
        }
    )
    public_progress_by_field = status_event_by_field.get("progress")
    if isinstance(public_progress_by_field, dict):
        live_update_by_field["message"] = public_progress_by_field.get("message") or live_update_by_field["message"]
    await asyncio.to_thread(
        write_live_progress,
        **live_update_by_field,
        status_event_payload=status_event_by_field,
    )
    return _CONTROL_RUN_MARKED


def _terminal_snapshot_id(metrics: object) -> str | None:
    """Return a bounded immutable snapshot identity from terminal metrics."""

    if not isinstance(metrics, dict):
        return None
    publication = metrics.get("npi_canonical_publication")
    if not isinstance(publication, dict):
        return None
    publication_ref = publication.get("publication_ref")
    if type(publication_ref) is not str or not publication_ref.startswith("nppub1_"):
        return None
    if len(publication_ref) != 50:
        return None
    return publication_ref


def _committed_control_timestamp(value: object) -> dt.datetime:
    """Parse one exact UTC timestamp read from an already-committed run."""

    if type(value) is not str:
        raise ValueError("committed control timestamp is invalid")
    try:
        parsed = dt.datetime.fromisoformat(value)
    except ValueError:
        raise ValueError("committed control timestamp is invalid") from None
    if parsed.tzinfo != dt.UTC or parsed.isoformat(timespec="microseconds") != value:
        raise ValueError("committed control timestamp is invalid")
    return parsed


def _control_attempt_for_run(
    run_id: str,
    *,
    attempt_id: str | None,
    attempt_started_at: str | None,
) -> tuple[str | None, str | None]:
    """Inherit wrapper ownership for progress emitted by its target."""

    if attempt_id or attempt_started_at:
        return attempt_id, attempt_started_at
    context = current_live_progress_context()
    if str(context.get("run_id") or "").strip() != run_id:
        return None, None
    context_attempt_id = str(context.get("attempt_id") or "").strip()
    context_started_at = str(context.get("attempt_started_at") or "").strip()
    if not context_attempt_id or not context_started_at:
        return None, None
    return context_attempt_id, context_started_at


async def _should_update_control_run_db(
    *,
    run_id: str,
    status: str,
    phase_detail: str,
    error: dict[str, Any] | None,
    snapshot_id: str | None,
) -> bool:
    if db._reader_binding() is not None:
        raise RuntimeError("control_run_bound_transaction_invalid")
    binding = db._transaction_binding()
    if binding is not None:
        _require_control_run_bound_transaction(binding, os.getenv("HLTHPRT_DB_DATABASE", "postgres"))
        return True
    status_key = str(status or "").strip().lower()
    if status_key != "running" or status_key in _TERMINAL_STATUSES or error or snapshot_id:
        return True
    throttle_seconds = _control_run_db_update_throttle_seconds()
    if throttle_seconds <= 0:
        return True
    slot_key = _control_run_db_update_slot_key(run_id=run_id, status=status_key, phase_detail=phase_detail)
    return await asyncio.to_thread(_claim_control_run_db_update_slot, slot_key, throttle_seconds)


def _control_run_db_update_throttle_seconds() -> float:
    raw = os.getenv("HLTHPRT_CONTROL_RUN_DB_UPDATE_THROTTLE_SECONDS", "30")
    try:
        return max(float(raw), 0.0)
    except TypeError, ValueError:
        return 30.0


def _control_run_db_update_slot_key(*, run_id: str, status: str, phase_detail: str) -> str:
    digest = hashlib.sha256(f"{run_id}\0{status}\0{phase_detail}".encode("utf-8")).hexdigest()[:24]
    return f"hp:control-run-db-update:{digest}"


def _is_db_update_slot_claimed(slot_key: str, throttle_seconds: float) -> bool:
    try:
        return bool(
            _control_run_db_throttle_client().set(slot_key, "1", nx=True, px=max(int(throttle_seconds * 1000), 1))
        )
    except Exception:
        return True


_claim_control_run_db_update_slot = _is_db_update_slot_claimed


@lru_cache(maxsize=1)
def _control_run_db_throttle_client() -> redis.Redis:
    settings = build_redis_settings()
    return redis.Redis(
        host=settings.host,
        port=settings.port,
        db=settings.database,
        password=settings.password,
        socket_connect_timeout=1.0,
        socket_timeout=1.0,
        retry=Retry(NoBackoff(), 0),
    )


def _is_progress_from_attempt(
    progress: dict[str, Any] | None,
    *,
    attempt_id: str,
    attempt_started_at: str,
) -> bool:
    """Accept live detail only when the caller already owns its identity."""

    if not isinstance(progress, dict):
        return False
    return (
        str(progress.get("attempt_id") or "") == attempt_id
        and str(progress.get("attempt_started_at") or "") == attempt_started_at
    )


def _require_control_run_bound_transaction(binding: Any, base_database: str) -> None:
    """Keep a progress update inside its caller's verified control transaction."""

    if db._reader_binding() is not None or db._transaction_binding() is not binding:
        raise RuntimeError("control_run_bound_transaction_invalid")
    session = binding.session
    if (
        session.in_transaction() is not True
        or session.in_nested_transaction() is not False
        or not base_database
        or db._session_database_name(session) != base_database
    ):
        raise RuntimeError("control_run_bound_transaction_invalid")


async def _is_protected_nucc_claim_parent(session) -> bool:
    """Route only from the fixed native relation; all other shapes refuse."""
    kind = await session.scalar(
        text(
            "SELECT c.relkind::text FROM pg_catalog.pg_class c "
            "JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace "
            "WHERE n.nspname='mrf' AND c.relname='nucc_taxonomy'"
        )
    )
    if kind not in (None, "r", "p"):
        raise RuntimeError("NUCC claim parent kind differs")
    return kind == "p"


async def _execute_nucc_claim_update(stmt, run_id) -> int | dict[str, Any]:
    """Commit the Source action/claim before the wrapper starts importer work."""
    async with db.transaction() as session:
        if await _is_protected_nucc_claim_parent(session):
            from process.nucc_protected_control import (
                _read_acknowledged_source_outcome,
                reconcile_source_publication,
            )
            from process.nucc_snapshot_partition import capture_nucc_parent

            receipt = await reconcile_source_publication(session, run_id)
            if receipt is None:
                from process.nucc_protected_source import reconcile_nucc_source_handoff

                if await reconcile_nucc_source_handoff(session, run_id) is not None:
                    return 0
            await capture_nucc_parent(session)
            if receipt is not None:
                run = await _read_acknowledged_source_outcome(session, run_id, receipt)
                for field in ("heartbeat_at", "finished_at"):
                    _committed_control_timestamp(isoformat_utc(run[field], timespec="microseconds"))
                return run
        return await _execute_control_run_update(stmt)


async def _execute_control_run_update(
    stmt: Any, *, pricing_claim_task=None, nucc_claim_run_id=None
) -> int | dict[str, Any]:
    if pricing_claim_task is not None:
        from process.plan_pricing_control_transaction import (
            pricing_worker_claim_transaction,
        )

        async with pricing_worker_claim_transaction(pricing_claim_task):
            return await _execute_control_run_update(stmt)
    if db._reader_binding() is not None:
        raise RuntimeError("control_run_bound_transaction_invalid")
    binding = db._transaction_binding()
    if binding is not None:
        base_database = os.getenv("HLTHPRT_DB_DATABASE", "postgres")
        _require_control_run_bound_transaction(binding, base_database)
        if nucc_claim_run_id is not None and await _is_protected_nucc_claim_parent(binding.session):
            raise RuntimeError("protected NUCC claim requires its own short transaction")
        update_result = await db.execute(stmt)
        _require_control_run_bound_transaction(binding, base_database)
        if update_result is None:
            return 0
        try:
            returned_rows = update_result.all()
        except Exception:
            return 0
        return len(returned_rows)
    previous_override = getattr(db, "_database_override", None)
    base_database = os.getenv("HLTHPRT_DB_DATABASE", "postgres")
    db._database_override = base_database
    try:
        await db.connect()
        if nucc_claim_run_id is not None:
            return await _execute_nucc_claim_update(stmt, nucc_claim_run_id)
        update_result = await db.execute(stmt)
        if update_result is None:
            return 0
        try:
            returned_rows = update_result.all()
        except Exception:
            return 0
        return len(returned_rows)
    finally:
        db._database_override = previous_override
        if previous_override != base_database:
            await db.connect()


def _isolated_control_job_context(ctx: dict[str, Any], run_id: str) -> dict[str, Any]:
    """Copy mutable run state so concurrent ARQ jobs cannot overwrite each other."""
    isolated_context_map = dict(ctx)
    isolated_context_map.pop("_nucc_database", None)
    shared_context_map = ctx.get("context")
    job_context_map = dict(shared_context_map) if isinstance(shared_context_map, dict) else {}
    for key in (
        "audit",
        "finished_at",
        "preserve_control_run_finished_at",
        "control_run_terminal_committed",
        "control_run_handoff_committed",
        "_control_committed_heartbeat_at",
        "_control_committed_finished_at",
        "_control_committed_result",
        "_control_attempt_id",
        "_control_attempt_started_at",
        "nucc_native_stage",
        "nucc_plain_stage",
        "nucc_source_stage_bound",
        "nucc_source_files",
        "nucc_native_predecessor",
        "nucc_native_commit_unknown",
        "source_profile_commit_unknown",
        "scoped_catalog_commit_unknown",
    ):
        job_context_map.pop(key, None)
    if "_ordinary_scratch_ledger" in job_context_map or job_context_map.get("_active_import_date"):
        from process import entity_address_scratch_cleanup as scratch_cleanup

        scratch_cleanup.isolate_controlled_job_context(
            job_context_map,
            run_id=run_id,
            import_date=str(isolated_context_map.get("import_date") or ""),
        )
    if run_id:
        isolated_context_map["control_run_id"] = run_id
        job_context_map["control_run_id"] = run_id
    else:
        isolated_context_map.pop("control_run_id", None)
        job_context_map.pop("control_run_id", None)
    isolated_context_map["context"] = job_context_map
    return isolated_context_map


def _control_failure_error(exc: Exception) -> dict[str, Any]:
    """Preserve stable retry semantics exposed by importer-specific errors."""

    error_by_field = {
        "code": str(getattr(exc, "control_error_code", "import_failed")),
        "message": str(exc).strip() or type(exc).__name__,
    }
    retryable = getattr(exc, "retryable", None)
    if isinstance(retryable, bool):
        error_by_field["retryable"] = retryable
    return error_by_field


async def _project_acknowledged_nucc_claim(run_by_field) -> dict[str, Any]:
    """Project the committed outcome without a claim, target, heartbeat or database write."""
    progress_by_field = run_by_field["progress"]
    await _drain_committed_terminal_projection(
        _mark_and_flush_terminal_control_run(
            run_by_field["run_id"],
            phase_detail=run_by_field["phase_detail"],
            progress_message=progress_by_field.get("message") or "succeeded",
            metrics=run_by_field["metrics"],
            progress=progress_by_field,
            attempt_id=progress_by_field["attempt_id"],
            attempt_started_at=progress_by_field["attempt_started_at"],
            snapshot_id=run_by_field["snapshot_id"],
            database_state_committed=True,
            database_heartbeat_at=isoformat_utc(run_by_field["heartbeat_at"], timespec="microseconds"),
            database_finished_at=isoformat_utc(run_by_field["finished_at"], timespec="microseconds"),
        )
    )
    return {"status": run_by_field["status"], "run_id": run_by_field["run_id"], "result": run_by_field["metrics"]}

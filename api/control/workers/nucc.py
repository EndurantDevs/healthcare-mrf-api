# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""NUCC control-plane worker action fencing, enqueue, cancellation, and deadlines."""

from __future__ import annotations

import time
from contextlib import asynccontextmanager
from contextvars import ContextVar
from typing import Any

from process.ptg_parts.ptg_source_attempt_guard import source_file_import_id_from_payload
from process.registry import WorkerSpec

_NUCC_ACTION_DEADLINE: ContextVar[float | None] = ContextVar("nucc_action_deadline", default=None)


def _workers_facade():
    import api.control_workers as facade

    return facade


def _imports_facade():
    import api.control_imports as facade

    return facade


async def _guarded_nucc_ensure(
    worker_payload: dict[str, Any],
    *,
    run_id: str,
    selected_specs: list[WorkerSpec],
    importer: str = "",
) -> dict[str, Any]:
    """Hold the authenticated action fence until the existing launcher settles."""
    workers = _workers_facade()
    from api.nucc_source_control import require_unpublished_source

    if (
        importer not in {"", "nucc"}
        or selected_specs != [workers._BY_IMPORTER_ROLE[("nucc", "start")]]
        or str(worker_payload.get("importer") or "") not in {"", "nucc"}
        or source_file_import_id_from_payload(worker_payload, required=False) is not None
    ):
        return workers._failed_worker_admission(worker_payload, "NUCC worker selector conflicts with importer")
    async with workers._nucc_action_transaction(run_id) as (current, receipt, protected):
        if current is None:
            launch_outcome = workers._failed_worker_admission(worker_payload, "control run was not found")
        elif (
            receipt is not None
            or current.get("status") not in {"queued", "starting", "running"}
            or any(
                (current.get("metrics") or {}).get(key) is not None
                for key in ("nucc_handoff", "nucc_native_publication")
            )
        ):
            launch_outcome = workers._failed_worker_admission(worker_payload, "NUCC control run is not launchable")
        else:
            if protected:
                require_unpublished_source(current)
            workers._bind_admitted_job(worker_payload, current)
            launch_task = workers.asyncio.create_task(workers.asyncio.to_thread(workers.ensure_worker, worker_payload))
            launch_outcome = await workers._await_worker_launch(launch_task)
    if receipt is not None:
        imports = _imports_facade()
        workers._publish_nucc_run(await imports.get_import_run(run_id))
    return launch_outcome


@asynccontextmanager
async def _legacy_nucc_action(run_id: str):
    """Keep the existing plain-storage row fence outside the protected Source protocol."""
    imports = _imports_facade()

    async with imports.db.transaction():
        current_entry = (
            await imports.db.execute(
                imports.select(imports.ImportRun.__table__).where(imports.ImportRun.run_id == run_id).with_for_update()
            )
        ).first()
        current = imports._raw_connection_run(current_entry) if current_entry is not None else None
        if current is not None and current.get("importer") != "nucc":
            raise RuntimeError("NUCC action run identity changed")
        yield current


@asynccontextmanager
async def _nucc_action_transaction(run_id: str):
    """Keep launch deadlines and all actions inside the same authenticated original Source transaction."""
    workers = _workers_facade()
    imports = _imports_facade()
    from api.nucc_source_control import source_action

    deadline_token = workers._NUCC_ACTION_DEADLINE.set(time.monotonic() + 45)
    try:
        async with workers.asyncio.timeout(60), source_action(run_id) as protected:
            if protected is None:
                async with workers._legacy_nucc_action(run_id) as current:
                    yield current, None, False
            else:
                current, receipt = protected
                binding = imports.db._transaction_binding()
                if binding is None:
                    raise RuntimeError("NUCC original Source transaction is unavailable")
                budget = await workers._nucc_action_budget(binding.session)
                current_deadline = workers._NUCC_ACTION_DEADLINE.get()
                budget_deadline = time.monotonic() + budget
                updated_deadline = (
                    budget_deadline if current_deadline is None else min(current_deadline, budget_deadline)
                )
                workers._NUCC_ACTION_DEADLINE.set(updated_deadline)
                yield current, receipt, True
    finally:
        workers._NUCC_ACTION_DEADLINE.reset(deadline_token)


def _publish_nucc_run(current: dict[str, Any] | None) -> dict[str, Any] | None:
    """Project only the durable outcome after its transaction has committed."""
    imports = _imports_facade()

    public = imports.normalize_run(current) if current is not None else None
    if public is not None:
        imports.enqueue_status_event(public)
        imports._write_run_live_progress(public, publish_event=False)
    return public


def _nucc_timeout_seconds(cap: float = 30.0) -> float:
    workers = _workers_facade()
    remaining = workers._nucc_remaining_seconds()
    return cap if remaining is None else min(cap, remaining)


async def _enqueue_nucc_run(
    run_values_by_field: dict[str, Any],
    enqueue_params: dict[str, Any],
) -> dict[str, Any] | None:
    """Keep the action fence until Redis settles and acknowledge the exact queued run."""
    workers = _workers_facade()
    imports = _imports_facade()

    run_id = run_values_by_field["run_id"]
    async with workers._nucc_action_transaction(run_id) as (current, receipt, protected):
        if current is None:
            raise RuntimeError("NUCC run disappeared before enqueue")
        if receipt is None and workers._nucc_run_is_unclaimed(current):
            if current.get("params") != run_values_by_field.get("params"):
                raise RuntimeError("NUCC enqueue parameters changed")
            task = workers.asyncio.create_task(
                workers.asyncio.wait_for(
                    imports._enqueue_selected_import(
                        {**current, "params": enqueue_params, "family": imports._importer_family("nucc")}
                    ),
                    timeout=_nucc_timeout_seconds(30.0),
                )
            )
            enqueue_outcome = await workers._await_worker_launch(task)
            acknowledged_by_field = {
                **run_values_by_field,
                **enqueue_outcome,
                "metrics": {**(current.get("metrics") or {}), **enqueue_outcome.get("metrics", {})},
            }
            await imports._write_enqueue_result(run_id, "nucc", acknowledged_by_field)
            if protected:
                from process.nucc_protected_control import _locked_source_run

                binding = imports.db._transaction_binding()
                if binding is None:
                    raise RuntimeError("NUCC original Source transaction is unavailable")
                current = await _locked_source_run(binding.session, run_id)
            else:
                current_entry = (
                    await imports.db.execute(
                        imports.select(imports.ImportRun.__table__).where(imports.ImportRun.run_id == run_id)
                    )
                ).first()
                current = imports._raw_connection_run(current_entry) if current_entry is not None else None
    return workers._publish_nucc_run(await imports.get_import_run(run_id))


def _is_nucc_run_unclaimed(current: dict[str, Any]) -> bool:
    progress = current.get("progress") or {}
    metrics = current.get("metrics") or {}
    return (
        current.get("status") == "queued"
        and current.get("phase_detail") == "created"
        and current.get("finished_at") is None
        and all(progress.get(key) is None for key in ("attempt_id", "attempt_started_at"))
        and all(metrics.get(key) is None for key in ("nucc_handoff", "nucc_native_publication"))
        and metrics.get("job_id") in {None, f"nucc_start_{current['run_id']}"}
    )


_nucc_run_is_unclaimed = _is_nucc_run_unclaimed


def _nucc_cancel_update_statement(run_id: str, current_by_field: dict[str, Any], canceled_at: Any):
    imports = _imports_facade()
    return (
        imports.update(imports.ImportRun)
        .where(
            imports.ImportRun.run_id == run_id,
            imports.ImportRun.node_id == current_by_field["node_id"],
            imports.ImportRun.engine == current_by_field["engine"],
            imports.ImportRun.importer == "nucc",
            imports.ImportRun.status == current_by_field["status"],
            imports.ImportRun.progress == imports.literal(current_by_field.get("progress") or {}, type_=imports.JSONB),
            imports.ImportRun.metrics == imports.literal(current_by_field.get("metrics") or {}, type_=imports.JSONB),
        )
        .values(status="canceling", phase_detail="cancel requested", heartbeat_at=canceled_at)
    )


async def _request_nucc_cancel(run_id: str) -> dict[str, Any] | None:
    """Fence exact cancellation before signaling; a publication handoff stays Publisher-owned."""
    workers = _workers_facade()
    imports = _imports_facade()
    from api.nucc_source_control import require_source_attempt

    async with workers._nucc_action_transaction(run_id) as (current_by_field, receipt, protected):
        if (
            current_by_field is not None
            and receipt is None
            and current_by_field.get("status") not in imports.TERMINAL_STATUSES
        ):
            handoff = (current_by_field.get("metrics") or {}).get("nucc_handoff")
            if protected:
                require_source_attempt(current_by_field)
                if handoff is not None and current_by_field["status"] not in {"finalizing", "canceling"}:
                    raise RuntimeError("NUCC Source handoff state differs")
            canceled_at = imports.utc_now()
            statement = _nucc_cancel_update_statement(run_id, current_by_field, canceled_at)
            if await imports.db.status(statement) != 1:
                raise RuntimeError("NUCC cancellation attempt changed")
            if protected and handoff is not None:
                current_by_field = {
                    **current_by_field,
                    "status": "canceling",
                    "phase_detail": "cancel requested",
                    "heartbeat_at": canceled_at,
                }
            else:
                metrics = current_by_field.get("metrics") or {}
                signal_task = workers.asyncio.create_task(
                    imports._cancel_signal_for_run(
                        current_by_field,
                        run_id=run_id,
                        is_pending_adapter=current_by_field["status"] == "queued"
                        and metrics.get("enqueue_adapter") == "pending",
                        is_queued_arq=imports._is_queued_arq_cancel(current_by_field, metrics),
                        nucc_redis_timeout=_nucc_timeout_seconds(30.0),
                    )
                )
                cancel_signal = await workers._await_worker_launch(signal_task)
                current_by_field = await imports._request_worker_cancel(
                    current_by_field, cancel_signal=cancel_signal, publish=False
                )
    return workers._publish_nucc_run(await imports.get_import_run(run_id))


def _nucc_worker_selection_failure(
    launch_request: dict[str, Any],
    selected_specs: list[WorkerSpec],
    importer: str,
    run_id: str,
) -> dict[str, Any] | None:
    workers = _workers_facade()
    selects_nucc = any("nucc" in spec.importers for spec in selected_specs)
    if (selects_nucc and importer not in {"", "nucc"}) or (importer == "nucc" and not selects_nucc):
        return workers._failed_worker_admission(launch_request, "NUCC worker selector conflicts with importer")
    if selects_nucc and not run_id:
        return workers._failed_worker_admission(launch_request, "NUCC worker launch requires run_id")
    return None


def _nucc_remaining_seconds() -> float | None:
    workers = _workers_facade()
    deadline = workers._NUCC_ACTION_DEADLINE.get()
    if deadline is None:
        return None
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise RuntimeError("NUCC worker action deadline expired")
    return remaining


def _nucc_subprocess_options() -> dict[str, float]:
    workers = _workers_facade()
    remaining = workers._nucc_remaining_seconds()
    return {} if remaining is None else {"timeout": remaining}


async def _nucc_action_budget(session: Any) -> float:
    from sqlalchemy import text

    workers = _workers_facade()
    limits = await session.scalar(
        text(
            "SELECT jsonb_build_object('idle_ms',EXTRACT(EPOCH FROM "
            "current_setting('idle_in_transaction_session_timeout')::interval)*1000,"
            "'transaction_remaining_ms',CASE WHEN COALESCE(current_setting('transaction_timeout',true),'0')::interval "
            "= interval '0' THEN NULL ELSE EXTRACT(EPOCH FROM "
            "COALESCE(current_setting('transaction_timeout',true),'0')::interval "
            "- (clock_timestamp()-transaction_timestamp()))*1000 END)"
        )
    )
    return workers._bounded_nucc_action_budget(limits)


def _bounded_nucc_action_budget(limits: Any) -> float:
    if not isinstance(limits, dict) or set(limits) != {"idle_ms", "transaction_remaining_ms"}:
        raise RuntimeError("NUCC transaction timeout limits are unavailable")
    budget = 45.0
    for key in ("idle_ms", "transaction_remaining_ms"):
        limit_ms = limits[key]
        if limit_ms is None and key == "transaction_remaining_ms":
            continue
        if isinstance(limit_ms, bool) or not isinstance(limit_ms, (int, float)):
            raise RuntimeError("NUCC transaction timeout limit is invalid")
        if key == "idle_ms" and limit_ms == 0:
            continue
        budget = min(budget, limit_ms / 1000 - 2)
    if budget <= 0:
        raise RuntimeError("NUCC transaction timeout margin is exhausted")
    return budget

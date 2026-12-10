# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Fence one release pricing run before stopping its dedicated worker."""

import asyncio

from sanic.exceptions import ServiceUnavailable
from sqlalchemy import cast, func, literal, select, text, update
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.exc import DBAPIError, SQLAlchemyError

from api.plan_pricing_projection_contract import FACTOR_CONTRACT
from api.plan_pricing_projection_factor_publisher import factor_operation_tag, factor_transaction_active
from api.plan_pricing_worker_policy import FACTOR_PURPOSE
from db.models import ImportRun, db
from process.control_cancel import _cancel_state_by_name
from process.plan_pricing_control import CANCEL_FIELD, PUBLISH_FIELD

_ACTIVE = ("queued", "starting", "running", "finalizing", "canceling")
_IMPORTER = "plan-pricing-projection"


def is_active_factor_run(run):
    """Recognize the admitted release worker that supports active cancellation."""
    params = run.get("params") or {}
    return (
        run.get("importer") == _IMPORTER
        and run.get("triggered_by") == "release"
        and isinstance(params, dict)
        and params.get("projection_contract") == FACTOR_CONTRACT
        and run.get("status") in _ACTIVE
    )


def has_factor_cancel_fence(run):
    """Check that the operator decision belongs to this exact execution."""
    return is_active_factor_run(run) and (run.get("metrics") or {}).get(CANCEL_FIELD) == run["run_id"]


def _metrics_with(fields):
    return func.coalesce(cast(ImportRun.metrics, JSONB), literal({}, type_=JSONB)).op("||")(cast(fields, JSONB))


async def _reserve(run_id):
    """Commit operator intent before touching Redis or Kubernetes."""
    async with db.transaction() as session:
        await session.execute(text("SET LOCAL lock_timeout='500ms'"))
        result = await session.execute(
            update(ImportRun)
            .where(
                ImportRun.run_id == run_id,
                ImportRun.importer == _IMPORTER,
                ImportRun.triggered_by == "release",
                ImportRun.params["projection_contract"].as_string() == FACTOR_CONTRACT,
                ImportRun.status.in_(_ACTIVE),
                ImportRun.metrics[PUBLISH_FIELD].as_string().is_(None),
                ImportRun.metrics[CANCEL_FIELD].as_string().is_distinct_from(run_id),
            )
            .values(
                status="canceling",
                phase_detail="cancel requested",
                metrics=_metrics_with({CANCEL_FIELD: run_id}),
                progress=func.coalesce(cast(ImportRun.progress, JSONB), literal({}, type_=JSONB)).op("||")(
                    literal({"phase": "cancel requested", "message": "cancel requested"}, type_=JSONB)
                ),
            )
            .returning(*ImportRun.__table__.c)
        )
        row = result.mappings().one_or_none()
        return dict(row) if row is not None else None


def _factor_worker_uid(job, name, spec, run_id, job_id):
    """Return only the UID of the exact admitted worker at this Kubernetes name."""
    try:
        meta = job["metadata"]
        annotations = meta["annotations"]
        annotations_by_name = {
            "healthporta.com/run-id": run_id,
            "healthporta.com/queue": spec.queue,
            "healthporta.com/worker-class": spec.worker_class,
            "healthporta.com/importers": _IMPORTER,
        }
        (container,) = job["spec"]["template"]["spec"]["containers"]
        target_job_ids = [
            entry.get("value") for entry in container["env"] if entry.get("name") == "HLTHPRT_WORKER_ONCE_TARGET_JOB_ID"
        ]
        if (
            meta["name"] != name
            or meta["labels"].get("healthporta.com/worker-purpose") != FACTOR_PURPOSE
            or not annotations_by_name.items() <= annotations.items()
            or target_job_ids != [job_id]
            or not meta.get("uid")
        ):
            return None
        return meta["uid"]
    except KeyError, TypeError, ValueError, AttributeError:
        return None


def _delete_exact_factor_job(run, job_id):
    from api import control_workers as workers

    spec = workers._BY_IMPORTER_ROLE[_IMPORTER, "start"]
    if workers._launcher_mode() != "kubernetes" or not workers._is_kubernetes_configured():
        raise ValueError("pricing worker launcher unavailable")
    name = workers._worker_job_name(spec, run)
    namespace = workers._kubernetes_namespace()
    try:
        job = workers._kubernetes_request("GET", f"/apis/batch/v1/namespaces/{namespace}/jobs/{name}")
        uid = _factor_worker_uid(job, name, spec, run["run_id"], job_id)
        if uid is None:
            return {"enabled": False, "identity_mismatch": True}
        if not workers._is_terminal_worker_job(job):
            workers._delete_kubernetes_job(namespace, name, uid=uid)
            return {"enabled": True, "deleted": 1}
    except workers._KubernetesApiError as exc:
        if exc.status == 409:
            return {"enabled": False, "identity_mismatch": True}
        if exc.status != 404:
            raise
    return {"enabled": True, "deleted": 0}


async def _signal(run):
    from api import control_imports as control

    _, _, queue, job_id = control._reconciliation_arq_identity(run)
    metrics = run.get("metrics") or {}
    if metrics.get("queue") != queue or metrics.get("job_id") != job_id:
        raise ValueError("pricing worker queue coordinates differ")
    flag, cleanup, stopped = await asyncio.gather(
        control._set_cancel_flag(run["run_id"]),
        control._remove_queued_job(run),
        asyncio.to_thread(_delete_exact_factor_job, run, job_id),
        return_exceptions=True,
    )
    return {
        "redis": isinstance(flag, dict) and flag.get("redis") is True,
        "arq_cleanup": cleanup if isinstance(cleanup, dict) else {"redis": False},
        "kubernetes": stopped if isinstance(stopped, dict) else {"enabled": False},
    }


def _merge_signal(previous, signal):
    cleanup = signal["arq_cleanup"]
    previous_cleanup = previous.get("arq_cleanup") or {}
    prior_confirmed = previous_cleanup.get("redis") and not any(
        previous_cleanup.get(field) for field in ("identity_mismatch", "identity_unavailable")
    )
    if (
        prior_confirmed
        and (not cleanup.get("redis") or cleanup.get("identity_unavailable"))
        and not cleanup.get("identity_mismatch")
    ):
        cleanup = previous_cleanup
    stopped = signal["kubernetes"]
    if not stopped.get("enabled") and not stopped.get("identity_mismatch"):
        stopped = previous.get("kubernetes") or stopped
    return {
        **signal,
        "redis": signal["redis"] or bool(previous.get("redis")),
        "arq_cleanup": cleanup,
        "kubernetes": stopped,
    }


async def _record_signal(run_id, signal):
    # Concurrent requests can complete different parts of the same cancellation.
    async with db.transaction() as session:
        await session.execute(text("SET LOCAL lock_timeout='500ms'"))
        predicate = (
            ImportRun.run_id == run_id,
            ImportRun.status == "canceling",
            ImportRun.metrics[CANCEL_FIELD].as_string() == run_id,
        )
        metrics = await session.scalar(select(ImportRun.metrics).where(*predicate).with_for_update())
        if metrics is None:
            return None
        merged = _merge_signal(metrics.get("cancel_signal") or {}, signal)
        await session.execute(
            update(ImportRun).where(*predicate).values(metrics=_metrics_with({"cancel_signal": merged}))
        )
        return merged


def _signal_confirmed(signal):
    queue = signal.get("arq_cleanup") or {}
    return bool(
        signal.get("redis")
        and queue.get("redis")
        and not queue.get("identity_mismatch")
        and not queue.get("identity_unavailable")
        and (signal.get("kubernetes") or {}).get("enabled")
    )


async def request_factor_cancel(current):
    """Persist the operator decision and signal its exact worker and queue entry."""
    from api import control_imports as control

    run_id = current["run_id"]
    factor_operation_tag(run_id)
    try:
        reserved = await _reserve(run_id)
    except DBAPIError as error:
        if getattr(error.orig, "sqlstate", None) != "55P03":
            raise
        raise ServiceUnavailable("Pricing worker transition in progress.", headers={"Retry-After": "1"}) from error
    if reserved is not None:
        current = control.normalize_run(reserved)
        control._write_run_live_progress(current, publish_event=False)
        control.enqueue_status_event(current)
    return await control.get_import_run(run_id)


async def finish_if_drained(run_by_field):
    """Confirm both execution paths have stopped before recording terminal cancellation."""
    from api import control_imports as control
    from api.control_workers import exact_worker_presence

    signal = run_by_field["metrics"].get("cancel_signal") or {}
    if not _signal_confirmed(signal):
        # A previous operator request may have stopped after recording its intent.
        # Re-observation completes only this already-requested cancellation.
        delivered = await _signal(run_by_field)
        try:
            signal = await _record_signal(run_by_field["run_id"], delivered)
        except DBAPIError as error:
            if getattr(error.orig, "sqlstate", None) != "55P03":
                raise
            return run_by_field
        if signal is None:
            return None
        run_by_field = {**run_by_field, "metrics": {**run_by_field["metrics"], "cancel_signal": signal}}
        if not _signal_confirmed(signal):
            return run_by_field
    try:
        presence = await asyncio.to_thread(exact_worker_presence, control._reconciliation_worker_payload(run_by_field))
        if not (presence.get("enabled") and presence.get("stopped")):
            return run_by_field
        async with db.transaction() as session:
            active = await factor_transaction_active(session, run_by_field["run_id"])
    except OSError, RuntimeError, ValueError, SQLAlchemyError:
        return run_by_field
    if active is not False:
        return run_by_field
    state = _cancel_state_by_name(
        canceled_before_start=False,
        has_terminalized_active_worker=True,
        current_progress=run_by_field.get("progress") or {},
    )
    return await control._persist_cancel_request(
        run_by_field["run_id"],
        current_run=run_by_field,
        requested_at=control.utc_now(),
        cancel_state_by_name=state,
        run_metrics_by_name=run_by_field["metrics"],
    )

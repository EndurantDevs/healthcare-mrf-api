# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Control-plane import cancellation, worker signaling, and ARQ job cleanup."""

from __future__ import annotations

import datetime as dt
import logging
import re
from typing import Any

from arq.jobs import deserialize_job as arq_deserialize_job
from redis.exceptions import WatchError
from sqlalchemy import select, update

from api import control_failed_worker_arq as failed_worker_arq
from process.control_cancel import (
    _cancel_attempt_pair,
    cancel_attempt_statement,
    has_terminalized_active_worker_cancel_signal,
    is_queued_code_sets_cancel,
    needs_active_worker_stop_proof,
)
from process.control_lifecycle import _SOURCE_PROFILE_IMPORTERS_BY_MODULE, _where_no_profile_handoff
from process.live_progress import enqueue_live_progress
from process.places_zcta_handoff import HANDOFF_FORMAT
from process.plan_pricing_control import preserve_delivery
from process.scoped_catalog_handoff import has_catalog_handoff

logger = logging.getLogger(__name__)


def _imports_facade():
    import api.control_imports as facade

    return facade


def _is_queued_arq_cancel(
    current_run: dict[str, Any],
    run_metrics_by_name: dict[str, Any],
) -> bool:
    """Preserve queued cancellation provenance across retries."""
    if run_metrics_by_name.get("enqueue_adapter") != "arq_single_job":
        return False
    if current_run.get("status") == "queued":
        return True
    prior_signal_by_name = run_metrics_by_name.get("cancel_signal")
    return (
        current_run.get("status") == "canceling"
        and isinstance(prior_signal_by_name, dict)
        and "cancel_flag" in prior_signal_by_name
    )


async def request_cancel(run_id: str) -> dict[str, Any] | None:
    """Mark an active run for cancellation and signal its worker."""
    imports = _imports_facade()
    import_run_model = imports.ImportRun
    if imports.is_protected_places_publication_enabled():
        importer = (
            await imports.db.execute(select(import_run_model.importer).where(import_run_model.run_id == run_id))
        ).scalar_one_or_none()
        if importer == "places-zcta":
            return await imports._request_protected_places_cancel(run_id)

    with failed_worker_arq.capture_durable_pod_uids() as observed_pod_uids_by_run:
        current = await imports.get_import_run(run_id)
    if not current:
        return None
    from api.plan_pricing_projection_cancel import is_active_factor_run, request_factor_cancel

    if is_active_factor_run(current):
        return await request_factor_cancel(current)
    if current.get("importer") == "nucc":
        return await imports._request_nucc_cancel(run_id)
    if (
        current.get("importer") == "places-zcta"
        and isinstance(current.get("metrics"), dict)
        and current["metrics"].get("places_handoff") is not None
    ):
        return await imports._request_protected_places_cancel(run_id)
    if has_catalog_handoff(current):
        return await imports.request_catalog_stop(run_id, current)
    if imports._has_source_profile_handoff(current):
        return await imports._request_source_profile_cancel(run_id)
    return await imports._request_worker_cancel(current, pod_uid=observed_pod_uids_by_run.get(run_id))


def _has_source_profile_handoff(run: dict[str, Any]) -> bool:
    """Only the six managed source producers own this handoff field."""
    return (
        run.get("importer") in _SOURCE_PROFILE_IMPORTERS_BY_MODULE.values()
        and isinstance(run.get("metrics"), dict)
        and run["metrics"].get("source_profile_handoff") is not None
    )


async def _request_source_profile_cancel(run_id: str) -> dict[str, Any] | None:
    """Fence Publisher-owned finalization without overwriting its durable handoff."""
    imports = _imports_facade()
    import_run_model = imports.ImportRun
    from process import source_profile_result_archive as archive

    async with imports.asyncio.timeout(8), imports.db.transaction() as session:
        control_run = await imports.db.first(
            select(import_run_model.__table__).where(import_run_model.run_id == run_id).with_for_update()
        )
        if control_run is None:
            return None
        current_by_field = dict(control_run._mapping)
        if current_by_field["status"] in imports.TERMINAL_STATUSES:
            return imports.normalize_run(current_by_field)
        if archive.is_native_published_attempt(current_by_field):
            await archive.require_native_maintenance(session, current_by_field)
            return imports.normalize_run(current_by_field)
        await _mark_source_profile_cancel(session, current_by_field)
    updated = await imports.get_import_run(run_id)
    if updated is not None:
        imports._write_run_live_progress(updated, publish_event=False)
        imports.enqueue_status_event(updated)
    return updated


async def _mark_source_profile_cancel(session: Any, current_by_field: dict[str, Any]) -> None:
    imports = _imports_facade()
    import_run_model = imports.ImportRun
    from process import source_profile_result_archive as archive

    handoff = archive.validate_native_handoff((current_by_field["metrics"] or {}).get("source_profile_handoff"))
    attempt_by_field = current_by_field["progress"] or {}
    if (
        current_by_field["status"] not in {"finalizing", "canceling"}
        or current_by_field["importer"] != handoff["importer_id"]
        or current_by_field["engine"] != "healthcare-mrf-api"
        or current_by_field["node_id"] != handoff["node_id"]
        or current_by_field["run_id"] != handoff["run_id"]
        or any(attempt_by_field.get(key) != handoff[key] for key in ("attempt_id", "attempt_started_at"))
    ):
        raise RuntimeError("source profile cancellation attempt changed")
    await imports.db.execute(
        update(import_run_model)
        .where(import_run_model.run_id == current_by_field["run_id"])
        .values(
            status="canceling",
            phase_detail="source profile publication cancellation requested",
            heartbeat_at=imports.utc_now(),
        )
    )


def _worker_cancel_state(
    worker_cancel_signal_map: dict[str, Any],
    current_progress: Any,
    *,
    is_pending_adapter: bool,
    is_queued_arq: bool,
) -> dict[str, Any]:
    imports = _imports_facade()
    canceled_before_start = is_pending_adapter or (
        is_queued_arq and imports._is_queued_arq_cancel_completed(worker_cancel_signal_map)
    )
    has_terminalized_active_worker = imports._has_terminalized_active_worker_cancel_signal(
        worker_cancel_signal_map
    ) and (not is_queued_arq or canceled_before_start)
    return imports._cancel_state_by_name(
        canceled_before_start=canceled_before_start,
        has_terminalized_active_worker=has_terminalized_active_worker,
        current_progress=current_progress,
    )


async def _request_worker_cancel(
    current: dict[str, Any],
    *,
    cancel_signal: dict[str, Any] | None = None,
    publish: bool = True,
    pod_uid: str | None = None,
) -> dict[str, Any] | None:
    """Apply the ordinary worker cancellation path to the selected run."""
    imports = _imports_facade()
    run_id = current["run_id"]
    if str(current.get("importer") or "") == "ptg":
        await imports.require_not_wave_owned_run(imports.db, run_id)
    if current.get("status") in imports.TERMINAL_STATUSES:
        return current
    run_metrics_by_name = dict(current["metrics"]) if isinstance(current.get("metrics"), dict) else {}
    current_progress = failed_worker_arq.progress_with_preserved_pod_uid(current.get("progress"), pod_uid)
    is_queued_code_sets = is_queued_code_sets_cancel(current)
    is_queued_arq = imports._is_queued_arq_cancel(current, run_metrics_by_name) or (
        is_queued_code_sets and run_metrics_by_name.get("enqueue_adapter") == "arq_single_job"
    )
    if (
        current.get("status") != "queued"
        and not is_queued_arq
        and not is_queued_code_sets
        and not imports._supports_active_cancel(str(current.get("importer") or ""))
    ):
        raise ValueError(f"importer does not support canceling active runs: {current.get('importer')}")
    now = imports.utc_now()
    persisted_run_by_name = current
    if is_queued_code_sets:
        if not await imports.is_queued_code_sets_cancel_reserved(imports.db, current, now):
            return await imports.get_import_run(run_id)
        persisted_run_by_name = {**current, "status": "canceling"}
    is_pending_adapter = (current.get("status") == "queued" or is_queued_code_sets) and (
        run_metrics_by_name.get("enqueue_adapter") == "pending"
    )
    worker_cancel_signal_map = (
        cancel_signal
        if cancel_signal is not None
        else await imports._cancel_signal_for_run(
            current, run_id=run_id, is_pending_adapter=is_pending_adapter, is_queued_arq=is_queued_arq
        )
    )
    run_metrics_by_name["cancel_signal"] = worker_cancel_signal_map
    cancel_state_by_name = _worker_cancel_state(
        worker_cancel_signal_map,
        current_progress,
        is_pending_adapter=is_pending_adapter,
        is_queued_arq=is_queued_arq,
    )
    return await imports._persist_cancel_request(
        run_id,
        current_run=persisted_run_by_name,
        requested_at=now,
        cancel_state_by_name=cancel_state_by_name,
        run_metrics_by_name=run_metrics_by_name,
        publish=publish,
    )


async def _request_protected_places_cancel(run_id: str) -> dict[str, Any] | None:
    """Fence the exact PLACES attempt in PostgreSQL before any worker signal."""
    imports = _imports_facade()
    async with imports.db.transaction():
        current = await imports._lock_places_cancel_run(run_id)
        if current is None:
            return None
        if current["status"] in imports.TERMINAL_STATUSES:
            return imports.normalize_run(current)
        attempt, handoff = imports._places_cancel_attempt(current)
        await imports._fence_places_cancel(current, attempt)
    if handoff is not None:
        updated = await imports.get_import_run(run_id)
        if updated is not None:
            imports._write_run_live_progress(updated, publish_event=False)
            imports.enqueue_status_event(updated)
        return updated
    signal, canceled_before_start, terminalized_worker = await imports._signal_places_cancel(current)
    await imports._record_places_cancel_signal(run_id, attempt, signal, canceled_before_start, terminalized_worker)
    updated = await imports.get_import_run(run_id)
    if updated is not None and updated["status"] in {"canceling", "canceled"}:
        imports._write_run_live_progress(updated, publish_event=False)
        imports.enqueue_status_event(updated)
    return updated


async def _lock_places_cancel_run(run_id: str) -> dict[str, Any] | None:
    """Read the native run while holding its transaction-owned row lock."""
    imports = _imports_facade()
    import_run_model = imports.ImportRun
    run_row = (
        await imports.db.execute(
            select(import_run_model.__table__).where(import_run_model.run_id == run_id).with_for_update()
        )
    ).first()
    return imports._raw_connection_run(run_row) if run_row is not None else None


def _places_cancel_attempt(current: dict[str, Any]) -> tuple[tuple[str, str] | None, Any]:
    """Require a complete attempt and matching handoff before cancellation."""
    imports = _imports_facade()
    run_id = current["run_id"]
    if current["importer"] != "places-zcta":
        raise RuntimeError("PLACES cancellation owner changed")
    if current["status"] not in imports.ACTIVE_STATUSES:
        raise RuntimeError("PLACES cancellation requires an active run")
    raw_progress = current.get("progress")
    progress = raw_progress if isinstance(raw_progress, dict) else {}
    raw_metrics = current.get("metrics")
    metrics = raw_metrics if isinstance(raw_metrics, dict) else {}
    attempt = _cancel_attempt_pair(progress)
    handoff = metrics.get("places_handoff")
    if current["status"] in {"running", "finalizing"} and attempt is None:
        raise RuntimeError("PLACES cancellation requires an exact active attempt")
    if attempt is None and (progress.get("attempt_id") is not None or progress.get("attempt_started_at") is not None):
        raise RuntimeError("PLACES cancellation has an incomplete attempt identity")
    if attempt is not None and re.fullmatch(re.escape(run_id) + r":[0-9a-f]{32}", attempt[0]) is None:
        raise RuntimeError("PLACES cancellation attempt identity is invalid")
    if handoff is not None and (
        not isinstance(handoff, dict)
        or current["status"] not in {"finalizing", "canceling"}
        or attempt is None
        or handoff.get("format") != HANDOFF_FORMAT
        or handoff.get("run_id") != run_id
        or (handoff.get("attempt_id"), handoff.get("attempt_started_at")) != attempt
    ):
        raise RuntimeError("PLACES cancellation handoff identity differs")
    if current["status"] == "finalizing" and handoff is None:
        raise RuntimeError("PLACES finalizing run has no protected handoff")
    return attempt, handoff


async def _fence_places_cancel(current: dict[str, Any], attempt: tuple[str, str] | None) -> None:
    """Persist cancellation on the exact locked attempt before worker signals."""
    imports = _imports_facade()
    import_run_model = imports.ImportRun
    raw_progress = current.get("progress")
    progress = raw_progress if isinstance(raw_progress, dict) else {}
    statement = (
        update(import_run_model)
        .where(import_run_model.run_id == current["run_id"], import_run_model.importer == "places-zcta")
        .where(import_run_model.status == current["status"])
        .values(
            status="canceling",
            phase_detail="cancel requested",
            heartbeat_at=imports.utc_now(),
            finished_at=None,
            progress=imports._cancel_progress_by_name(canceled_now=False, current_progress=progress),
        )
    )
    if attempt is not None:
        statement = statement.where(
            import_run_model.progress["attempt_id"].as_string() == attempt[0],
            import_run_model.progress["attempt_started_at"].as_string() == attempt[1],
        )
    elif current["status"] in {"queued", "starting", "canceling"}:
        statement = statement.where(
            import_run_model.progress["attempt_id"].as_string().is_(None),
            import_run_model.progress["attempt_started_at"].as_string().is_(None),
        )
    if await imports.db.status(statement) != 1:
        raise RuntimeError("PLACES cancellation attempt changed")


async def _signal_places_cancel(current: dict[str, Any]) -> tuple[dict[str, Any], bool, bool]:
    """Signal a durably fenced attempt and classify its worker outcome."""
    imports = _imports_facade()
    raw_metrics = current.get("metrics")
    metrics = raw_metrics if isinstance(raw_metrics, dict) else {}
    is_queued_arq = imports._is_queued_arq_cancel(current, metrics)
    is_pending_adapter = current["status"] == "queued" and metrics.get("enqueue_adapter") == "pending"
    signal = await imports._cancel_signal_for_run(
        current,
        run_id=current["run_id"],
        is_pending_adapter=is_pending_adapter,
        is_queued_arq=is_queued_arq,
    )
    canceled_before_start = is_pending_adapter or (is_queued_arq and imports._is_queued_arq_cancel_completed(signal))
    terminalized_worker = imports._has_terminalized_active_worker_cancel_signal(signal) and (
        not is_queued_arq or canceled_before_start
    )
    return signal, canceled_before_start, terminalized_worker


async def _record_places_cancel_signal(
    run_id: str,
    attempt: tuple[str, str] | None,
    signal: dict[str, Any],
    canceled_before_start: bool,
    terminalized_worker: bool,
) -> None:
    """Persist the signal only while the original attempt remains canceling."""
    imports = _imports_facade()
    import_run_model = imports.ImportRun
    async with imports.db.transaction():
        latest = await imports._lock_places_cancel_run(run_id)
        raw_latest_progress = latest.get("progress") if latest is not None else None
        latest_progress = raw_latest_progress if isinstance(raw_latest_progress, dict) else {}
        raw_latest_metrics = latest.get("metrics") if latest is not None else None
        latest_metrics = raw_latest_metrics if isinstance(raw_latest_metrics, dict) else {}
        if (
            latest is not None
            and latest["status"] == "canceling"
            and latest["importer"] == "places-zcta"
            and _cancel_attempt_pair(latest_progress) == attempt
            and latest_metrics.get("places_handoff") is None
        ):
            state = imports._cancel_state_by_name(
                canceled_before_start=canceled_before_start,
                has_terminalized_active_worker=terminalized_worker,
                current_progress=latest_progress,
            )
            signal_metrics_by_name = {**latest_metrics, "cancel_signal": signal}
            signal_at = imports.utc_now()
            if (
                await imports.db.status(
                    update(import_run_model)
                    .where(import_run_model.run_id == run_id, import_run_model.status == "canceling")
                    .values(
                        status=state["status"],
                        phase_detail=state["phase_detail"],
                        heartbeat_at=signal_at,
                        finished_at=signal_at if state["canceled_now"] else None,
                        progress=state["progress"],
                        metrics=signal_metrics_by_name,
                    )
                )
                != 1
            ):
                raise RuntimeError("PLACES cancellation changed after worker signal")


async def _persist_cancel_request(
    run_id: str,
    *,
    current_run: dict[str, Any],
    requested_at: dt.datetime,
    cancel_state_by_name: dict[str, Any],
    run_metrics_by_name: dict[str, Any],
    publish: bool = True,
) -> dict[str, Any] | None:
    """Persist cancellation state and publish its live control event."""
    imports = _imports_facade()
    import_run_model = imports.ImportRun
    cancel_progress_by_name = cancel_state_by_name["progress"]
    canceled_now = bool(cancel_state_by_name["canceled_now"])
    cancel_update = _where_no_profile_handoff(
        update(import_run_model)
        .where(import_run_model.run_id == run_id, import_run_model.status.not_in(imports.TERMINAL_STATUSES))
        .values(
            status=cancel_state_by_name["status"],
            phase_detail=cancel_state_by_name["phase_detail"],
            heartbeat_at=requested_at,
            finished_at=(requested_at if canceled_now else current_run.get("finished_at")),
            progress=cancel_progress_by_name,
            metrics=preserve_delivery(import_run_model, run_metrics_by_name),
        )
    )
    cancel_update = cancel_attempt_statement(cancel_update, current_run, cancel_progress_by_name)
    update_outcome = await imports.db.execute(cancel_update)
    updated = await imports.get_import_run(run_id)
    if getattr(update_outcome, "rowcount", 1) == 0:
        if updated is not None and updated["status"] not in imports.TERMINAL_STATUSES:
            if has_catalog_handoff(updated):
                return await imports.request_catalog_stop(run_id, updated)
            if imports._has_source_profile_handoff(updated):
                return await imports._request_source_profile_cancel(run_id)
        return updated
    if updated and publish:
        public_cancel_progress = failed_worker_arq.scrub_public_progress(cancel_progress_by_name)
        imports._write_run_live_progress({**updated, "progress": public_cancel_progress}, publish_event=False)
        imports.enqueue_status_event({**updated, "progress": public_cancel_progress, "metrics": run_metrics_by_name})
    return updated


async def _cancel_signal_for_run(
    current_run: dict[str, Any],
    *,
    run_id: str,
    is_pending_adapter: bool,
    is_queued_arq: bool,
    nucc_redis_timeout: float | None = None,
) -> dict[str, Any]:
    """Signal queued or active work through its configured control path."""
    imports = _imports_facade()
    if is_pending_adapter:
        return {"redis": False, "pending_adapter": True}
    async with imports.asyncio.timeout(nucc_redis_timeout):
        cancel_flag_by_name = await imports._set_cancel_flag(run_id)
        queued_signal_by_name = await imports._remove_queued_job(current_run)
    kubernetes_signal_by_name = await imports._delete_active_worker_jobs(current_run)
    if is_queued_arq:
        if queued_signal_by_name.get("payload_absent"):
            queued_signal_by_name["worker_stopped"] = await imports._is_canceled_worker_stopped(current_run)
        queued_signal_by_name["cancel_flag"] = cancel_flag_by_name
        queued_signal_by_name["kubernetes"] = kubernetes_signal_by_name
        return queued_signal_by_name
    if needs_active_worker_stop_proof(kubernetes_signal_by_name):
        kubernetes_signal_by_name = {
            **kubernetes_signal_by_name,
            "worker_stopped": await imports._is_canceled_worker_stopped(current_run),
        }
    return {
        **cancel_flag_by_name,
        "arq_cleanup": queued_signal_by_name,
        "kubernetes": kubernetes_signal_by_name,
    }


async def _is_canceled_worker_stopped(run: dict[str, Any]) -> bool:
    """Require fresh Job and Pod stop proof after asynchronous worker deletion."""
    imports = _imports_facade()
    try:
        worker_request = (
            imports._active_worker_cancel_payload(run)
            if run.get("importer") == "code-sets"
            else imports._reconciliation_worker_payload(run)
        )
        presence = await imports.asyncio.to_thread(imports.exact_worker_presence, worker_request)
    except Exception as exc:
        logger.debug("canceled worker presence lookup failed for %s: %s", run.get("run_id"), exc)
        return False
    return presence.get("enabled") is True and presence.get("stopped") is True


def _has_terminalized_active_worker_cancel_signal(cancel_signal: dict[str, Any]) -> bool:
    return has_terminalized_active_worker_cancel_signal(cancel_signal)


def _is_queued_arq_cancel_completed(cancel_signal: dict[str, Any]) -> bool:
    """Return whether queued work was removed or its launched worker was fenced."""
    imports = _imports_facade()
    if cancel_signal.get("identity_mismatch") or cancel_signal.get("identity_unavailable"):
        return False
    if cancel_signal.get("payload_absent"):
        cancel_flag = cancel_signal.get("cancel_flag")
        return (
            isinstance(cancel_flag, dict)
            and cancel_flag.get("redis") is True
            and cancel_signal.get("worker_stopped") is True
        )
    if cancel_signal.get("removed"):
        return True
    if imports._has_terminalized_active_worker_cancel_signal(cancel_signal):
        return True
    kubernetes = cancel_signal.get("kubernetes")
    if not isinstance(kubernetes, dict) or not kubernetes.get("enabled"):
        return False
    if kubernetes.get("error") or kubernetes.get("errors"):
        return False
    cancel_flag = cancel_signal.get("cancel_flag")
    if not isinstance(cancel_flag, dict) or not cancel_flag.get("redis"):
        return False
    worker_entries = kubernetes.get("items")
    return isinstance(worker_entries, list) and not worker_entries


def _write_run_live_progress(run: dict[str, Any], *, publish_event: bool) -> None:
    raw_progress = run.get("progress")
    progress = raw_progress if isinstance(raw_progress, dict) else {}
    live_fields = dict(progress)
    live_fields.update(
        run_id=run.get("run_id"),
        importer=run.get("importer"),
        status=run.get("status"),
        started_at=run.get("started_at"),
        finished_at=run.get("finished_at"),
        publish_event=publish_event,
    )
    live_fields.setdefault("phase", run.get("phase_detail"))
    live_fields.setdefault("message", run.get("phase_detail"))
    enqueue_live_progress(**live_fields)


async def _set_cancel_flag(run_id: str) -> dict[str, Any]:
    imports = _imports_facade()
    try:
        redis_pool = await imports.create_pool(
            imports.build_redis_settings(),
            job_serializer=imports.serialize_job,
            job_deserializer=imports.deserialize_job,
        )
        await redis_pool.set(f"cancel:{run_id}", "1", ex=imports.CANCEL_FLAG_TTL_SECONDS)
        return {"redis": True, "key": f"cancel:{run_id}", "ttl_seconds": imports.CANCEL_FLAG_TTL_SECONDS}
    except Exception as exc:
        return {"redis": False, "error": str(exc)}


async def _delete_active_worker_jobs(run: dict[str, Any]) -> dict[str, Any]:
    imports = _imports_facade()
    cancel_request = imports._active_worker_cancel_payload(run)
    try:
        from api.control_workers import delete_kubernetes_worker_jobs

        return await imports.asyncio.to_thread(delete_kubernetes_worker_jobs, cancel_request)
    except Exception as exc:
        return {"enabled": False, "deleted": 0, "error": str(exc)}


def _active_worker_cancel_payload(run: dict[str, Any]) -> dict[str, Any]:
    raw_params = run.get("params")
    params = raw_params if isinstance(raw_params, dict) else {}
    raw_metrics = run.get("metrics")
    metrics = raw_metrics if isinstance(raw_metrics, dict) else {}
    cancel_request = {
        "run_id": run.get("run_id"),
        "importer": run.get("importer"),
        "status": run.get("status"),
        "import_id": run.get("import_id") or params.get("import_id"),
        "queue": metrics.get("queue") or params.get("_expected_queue"),
        "worker_class": metrics.get("worker_class") or params.get("_expected_worker_class"),
        "resource_class": params.get("resource_class") or params.get("_resource_class"),
    }
    return {key: field_value for key, field_value in cancel_request.items() if field_value not in (None, "")}


def _supports_active_cancel(importer: str) -> bool:
    imports = _imports_facade()
    return importer in imports._CANCELABLE_IMPORTERS


def _arq_cleanup_identity(
    run: dict[str, Any],
) -> tuple[str, str, dict[str, Any], str, str]:
    """Resolve one run's adapter-bound queue and exact ARQ job ID."""
    imports = _imports_facade()
    run_id = str(run.get("run_id") or "").strip()
    importer = str(run.get("importer") or "").strip()
    adapter = imports._adapter_for_import_row(run)
    if not run_id or not importer or not adapter:
        raise ValueError("missing queue or job_id")
    queue = str(adapter["queue"])
    raw_metrics = run.get("metrics")
    metrics_by_name = raw_metrics if isinstance(raw_metrics, dict) else {}
    job_id = str(metrics_by_name.get("job_id") or "").strip()
    if not job_id and adapter.get("job_prefix"):
        job_id = imports._enqueue_job_options(adapter, {"run_id": run_id})["_job_id"]
    if not job_id:
        raise ValueError("missing exact ARQ job ID")
    return run_id, importer, adapter, queue, job_id


def _is_arq_job_owned_by_run(
    raw_job_bytes: Any,
    *,
    adapter: dict[str, Any],
    run_id: str,
    importer: str,
) -> bool:
    """Validate the stored ARQ function and immutable run ownership."""
    imports = _imports_facade()
    try:
        job_definition = arq_deserialize_job(
            raw_job_bytes,
            deserializer=imports.deserialize_job,
        )
        if not isinstance(job_definition.args, (list, tuple)) or len(job_definition.args) != 1:
            return False
        job_payload_by_name = job_definition.args[0]
        return (
            job_definition.function == adapter["function"]
            and job_definition.kwargs == {}
            and isinstance(job_payload_by_name, dict)
            and job_payload_by_name.get("run_id") == run_id
            and ("importer" not in job_payload_by_name or job_payload_by_name.get("importer") == importer)
        )
    except Exception as exc:
        logger.debug("ARQ job ownership deserialization failed for %s: %s", run_id, exc)
        return False


def _arq_cleanup_refusal(
    queue: str,
    job_id: str,
    code: str,
    reason: str,
) -> dict[str, Any]:
    return {
        "redis": True,
        "queue": queue,
        "job_id": job_id,
        "removed": False,
        code: True,
        "reason": reason,
    }


def _arq_cleanup_outcome(
    queue: str,
    job_id: str,
    transaction_outcomes: list[Any],
) -> dict[str, Any]:
    removed_count = int(transaction_outcomes[0] or 0)
    deleted_key_count = int(transaction_outcomes[1] or 0)
    return {
        "redis": True,
        "queue": queue,
        "job_id": job_id,
        "removed": removed_count > 0,
        "deleted_job_key": deleted_key_count > 0,
        "deleted_keys": deleted_key_count,
    }


async def _remove_queued_job(run: dict[str, Any]) -> dict[str, Any]:
    """Atomically remove exact ARQ state after validating run ownership."""
    imports = _imports_facade()
    try:
        run_id, importer, adapter, queue, job_id = imports._arq_cleanup_identity(run)
    except ValueError as exc:
        return {"redis": False, "removed": False, "identity_unavailable": True, "reason": str(exc)}
    job_key = f"arq:job:{job_id}"
    redis_pool: Any = None
    try:
        redis_pool = await imports.create_pool(
            imports.build_redis_settings(),
            job_serializer=imports.serialize_job,
            job_deserializer=imports.deserialize_job,
        )
        async with redis_pool.pipeline(transaction=True) as pipe:
            await pipe.watch(job_key)
            raw_job_bytes = await pipe.get(job_key)
            if raw_job_bytes is None:
                return await _reconcile_cancel_queue_residue(pipe, run, queue, job_id)
            if not imports._is_arq_job_owned_by_run(
                raw_job_bytes,
                adapter=adapter,
                run_id=run_id,
                importer=importer,
            ):
                return _arq_cleanup_refusal(
                    queue,
                    job_id,
                    "identity_mismatch",
                    "ARQ job payload does not match import run",
                )
            pipe.multi()
            pipe.zrem(queue, job_id)
            pipe.delete(job_key, f"arq:retry:{job_id}", f"arq:in-progress:{job_id}", f"arq:result:{job_id}")
            transaction_outcomes = await pipe.execute()
        return _arq_cleanup_outcome(queue, job_id, transaction_outcomes)
    except WatchError:
        return {
            "redis": False,
            "queue": queue,
            "job_id": job_id,
            "removed": False,
            "identity_unavailable": True,
            "reason": "ARQ job changed during cleanup",
        }
    except Exception as exc:
        return {
            "redis": False,
            "removed": False,
            "identity_unavailable": True,
            "error": str(exc),
            "queue": queue,
            "job_id": job_id,
        }
    finally:
        await failed_worker_arq.close_redis_pool(redis_pool)


async def _reconcile_cancel_queue_residue(
    pipe: Any,
    run: dict[str, Any],
    queue: str,
    job_id: str,
) -> dict[str, Any]:
    """Remove inert queue residue only when the durable run proves its identity."""
    imports = _imports_facade()
    raw_metrics = run.get("metrics")
    metrics = raw_metrics if isinstance(raw_metrics, dict) else {}
    refusal = _arq_cleanup_refusal(queue, job_id, "identity_unavailable", "ARQ job payload is unavailable")
    try:
        if run.get("importer") == "code-sets":
            if not await imports.has_committed_code_sets_cancel_reservation(
                imports.db, run, queue, job_id, imports._SINGLE_JOB_ADAPTERS["code-sets"]
            ):
                return refusal
        else:
            from api.plan_pricing_projection_cancel import has_factor_cancel_fence

            if not (imports._is_queued_arq_cancel(run, metrics) or has_factor_cancel_fence(run)):
                return refusal
            _run_id, _importer, expected_queue, expected_job_id = imports._reconciliation_arq_identity(run)
            persisted_queue = str(metrics.get("queue") or "").strip()
            if (queue, job_id) != (expected_queue, expected_job_id) or (persisted_queue and persisted_queue != queue):
                return refusal
        receipt = await imports._reconcile_terminal_queue_member(
            pipe, run, queue, job_id, imports._arq_evidence_keys(job_id)
        )
    except Exception as exc:
        logger.debug("cancel queue residue reconciliation failed for %s: %s", run.get("run_id"), exc)
        return {**refusal, "redis": False}
    return {
        "redis": True,
        "queue": queue,
        "job_id": job_id,
        "removed": receipt["removed"],
        "payload_absent": True,
    }

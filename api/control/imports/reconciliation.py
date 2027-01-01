# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Terminal worker failure sync, stale-worker proof, and queue residue reconciliation."""

from __future__ import annotations

import datetime as dt
from typing import Any

from redis.exceptions import WatchError
from sqlalchemy import select, update

from api import control_failed_worker_arq as failed_worker_arq
from api import provider_directory_cms_registry_stop as cms_registry_stop
from process.control_cancel import _cancel_attempt_pair
from process.control_lifecycle import _where_no_places_handoff
from process.import_status_events import isoformat_utc
from process.plan_pricing_control import preserve_delivery


def _imports_facade():
    import api.control_imports as facade

    return facade


async def _sync_terminal_worker_failure(run: dict[str, Any]) -> dict[str, Any]:
    """Persist a failed worker only while its observed run still owns the attempt."""
    imports = _imports_facade()
    if run.get("status") == "failed":
        await failed_worker_arq.recover_failed_worker_arq_state(
            run,
            now_utc=imports.utc_now(),
            is_cms_run=lambda candidate: cms_registry_stop.failure_attempt(candidate) is not None,
            fetch_worker_status=imports._active_worker_state,
            select_failed_entry=imports._failed_worker_state_item,
            cleanup_fn=imports._cleanup_failed_worker_arq_state,
        )
        return run
    if not failed_worker_arq.is_reconcilable_worker_run_status(run):
        return run
    try:
        cms_attempt = cms_registry_stop.failure_attempt(run)
    except ValueError, KeyError, TypeError:
        return run
    if _is_terminal_worker_failure_skipped(run):
        return run
    if str(run.get("importer") or "") == "ptg" and await imports.is_ptg_wave_owned_run(
        imports.db, str(run.get("run_id") or "")
    ):
        return run
    worker_status = await imports._active_worker_state(run)
    failed_entry = imports._failed_worker_state_item(worker_status)
    if failed_entry is None:
        return run
    if not await failed_worker_arq.is_failed_worker_attempt_owned(
        run,
        failed_item=failed_entry,
        deps=_failed_worker_arq_deps(),
    ):
        return run
    return await _persist_terminal_worker_failure(run, worker_status, failed_entry, cms_attempt)


def _is_terminal_worker_failure_skipped(run: dict[str, Any]) -> bool:
    return (
        run.get("importer") == "places-zcta"
        and run.get("status") == "finalizing"
        and isinstance(run.get("metrics"), dict)
        and run["metrics"].get("places_handoff") is not None
    )


async def _persist_terminal_worker_failure(
    run: dict[str, Any],
    worker_status: dict[str, Any],
    failed_item: dict[str, Any],
    cms_attempt: Any,
) -> dict[str, Any]:
    imports = _imports_facade()
    now = imports.utc_now()
    raw_progress = run.get("progress")
    preserved_pod_uid = (
        str(raw_progress.get("worker_pod_uid") or "").strip() if isinstance(raw_progress, dict) else ""
    ) or None
    progress_dict = _worker_failure_progress(cms_attempt, worker_pod_uid=preserved_pod_uid)
    metrics_map = {
        **dict(run.get("metrics") or {}),
        "terminal_worker_state": failed_worker_arq.scrub_public_worker_status(worker_status),
    }
    error_dict = _worker_job_failure_error(failed_item)
    updated = await imports.db.execute(
        _worker_failure_update_statement(run).values(
            status="failed",
            phase_detail="worker job failed",
            heartbeat_at=now,
            finished_at=now,
            progress=progress_dict,
            metrics=metrics_map,
            error=error_dict,
        )
    )
    if updated.rowcount != 1:
        latest = await imports._read_control_run(run["run_id"])
        failed_worker_arq.record_observed_run_pod_uid(run["run_id"], latest)
        return imports.normalize_run(latest) if latest is not None else failed_worker_arq.scrub_public_run(run)
    terminal_run_by_field = {
        **run,
        "status": "failed",
        "phase_detail": "worker job failed",
        "heartbeat_at": isoformat_utc(now),
        "finished_at": isoformat_utc(now),
        "progress": progress_dict,
        "metrics": metrics_map,
        "error": error_dict,
    }
    await imports._cleanup_failed_worker_arq_state(
        terminal_run_by_field,
        worker_status=worker_status,
        failed_item=failed_item,
        has_cms_attempt=cms_attempt is not None,
    )
    return failed_worker_arq.scrub_public_run(terminal_run_by_field)


def _failed_worker_arq_deps() -> failed_worker_arq.FailedWorkerArqDeps:
    imports = _imports_facade()
    return failed_worker_arq.FailedWorkerArqDeps(
        resolve_identity=imports._arq_cleanup_identity,
        resolve_canonical_identity=imports._reconciliation_arq_identity,
        is_job_owned=imports._is_arq_job_owned_by_run,
        resolve_worker_proof=lambda candidate, job_id, timeout_seconds: failed_worker_arq.resolve_failed_worker_proof(
            candidate, job_id, timeout_seconds, build_worker_request=imports._active_worker_cancel_payload
        ),
        create_pool_fn=imports.create_pool,
        build_redis_settings_fn=imports.build_redis_settings,
        job_serializer=imports.serialize_job,
        job_deserializer=imports.deserialize_job,
    )


async def _cleanup_failed_worker_arq_state(
    terminal_run: dict[str, Any],
    *,
    worker_status: dict[str, Any],
    failed_item: dict[str, Any],
    has_cms_attempt: bool,
    timeout_seconds: float | None = None,
) -> dict[str, Any]:
    """Remove stale ARQ keys for one durably failed worker run."""
    timeout_kwargs = {"timeout_seconds": timeout_seconds} if timeout_seconds is not None else {}
    return await failed_worker_arq.cleanup_failed_worker_arq_state(
        terminal_run,
        worker_status=worker_status,
        failed_item=failed_item,
        has_cms_attempt=has_cms_attempt,
        deps=_failed_worker_arq_deps(),
        **timeout_kwargs,
    )


_worker_failure_progress = failed_worker_arq.worker_failure_progress
_worker_job_failure_error = failed_worker_arq.worker_job_failure_error


def _worker_failure_update_statement(run: dict[str, Any]):
    """Fence a stale worker report from replacing newer attempt ownership."""
    imports = _imports_facade()
    import_run_model = imports.ImportRun
    statement = _where_no_places_handoff(
        update(import_run_model).where(
            import_run_model.run_id == run["run_id"],
            import_run_model.importer == run["importer"],
            import_run_model.status == run["status"],
        )
    )
    raw_progress = run.get("progress")
    progress_by_field = raw_progress if isinstance(raw_progress, dict) else {}
    for key in ("attempt_id", "attempt_started_at", "worker_pod_uid"):
        expected_attempt_value = progress_by_field.get(key)
        if expected_attempt_value is not None:
            statement = statement.where(import_run_model.progress[key].as_string() == str(expected_attempt_value))
        else:
            statement = statement.where(import_run_model.progress[key].as_string().is_(None))
    return statement


async def _active_worker_state(run: dict[str, Any], *, timeout_seconds: float | None = None) -> dict[str, Any]:
    imports = _imports_facade()
    cancel_request = imports._active_worker_cancel_payload(run)
    if not cancel_request:
        return {"status": "unsupported", "items": []}
    try:
        from api.control_workers import worker_state

        if timeout_seconds is not None:
            return await imports.asyncio.to_thread(worker_state, cancel_request, timeout_seconds=timeout_seconds)
        return await imports.asyncio.to_thread(worker_state, cancel_request)
    except Exception as exc:
        return {"status": "error", "items": [], "message": str(exc)}


def _failed_worker_state_item(worker_status: dict[str, Any]) -> dict[str, Any] | None:
    worker_entries = worker_status.get("items") if isinstance(worker_status, dict) else None
    if not isinstance(worker_entries, list):
        return None
    for entry in worker_entries:
        if isinstance(entry, dict) and entry.get("job_status") == "failed" and entry.get("terminal_failed") is True:
            return entry
    return None


def _required_reconciliation_timestamp(raw_timestamp: Any, field_name: str) -> dt.datetime:
    if type(raw_timestamp) is not str or not raw_timestamp or raw_timestamp != raw_timestamp.strip():
        raise ValueError(f"{field_name} must be a non-empty UTC timestamp")
    try:
        parsed = dt.datetime.fromisoformat(raw_timestamp.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError(f"{field_name} must be a valid UTC timestamp") from exc
    if parsed.tzinfo is None:
        raise ValueError(f"{field_name} must include a UTC offset")
    return parsed.astimezone(dt.UTC).replace(tzinfo=None)


def _validated_stale_worker_reconciliation(
    request_by_field: dict[str, Any],
) -> dict[str, Any]:
    imports = _imports_facade()
    if type(request_by_field) is not dict or set(request_by_field) != imports._STALE_WORKER_RECONCILIATION_FIELDS:
        raise ValueError(
            "request must contain exactly expected_importer, expected_status, "
            "expected_heartbeat_at, expected_attempt_id, and "
            "expected_attempt_started_at"
        )
    importer = request_by_field.get("expected_importer")
    if type(importer) is not str or importer not in imports.STALE_WORKER_RECONCILIATION_IMPORTERS:
        raise ValueError("expected_importer does not support worker reconciliation")
    if request_by_field.get("expected_status") != "running":
        raise ValueError("expected_status must be running")
    attempt_id = request_by_field.get("expected_attempt_id")
    attempt_started_at = request_by_field.get("expected_attempt_started_at")
    if type(attempt_id) is not str or not attempt_id or attempt_id != attempt_id.strip():
        raise ValueError("expected_attempt_id must be a non-empty string")
    _ = imports._required_reconciliation_timestamp(
        attempt_started_at,
        "expected_attempt_started_at",
    )
    return {
        **request_by_field,
        "expected_heartbeat": imports._required_reconciliation_timestamp(
            request_by_field.get("expected_heartbeat_at"),
            "expected_heartbeat_at",
        ),
    }


def _raw_connection_run(connection_row: Any) -> dict[str, Any]:
    mapping = getattr(connection_row, "_mapping", None)
    if mapping is not None:
        return dict(mapping)
    return dict(connection_row) if isinstance(connection_row, dict) else {}


async def _locked_reconciliation_run(
    connection: Any,
    run_id: str,
) -> dict[str, Any] | None:
    imports = _imports_facade()
    import_run_model = imports.ImportRun
    matched_rows = await connection.all(
        select(import_run_model.__table__).where(import_run_model.run_id == run_id).limit(1).with_for_update()
    )
    return imports._raw_connection_run(matched_rows[0]) if matched_rows else None


def _reconciliation_attempt(run: dict[str, Any]) -> tuple[str, str]:
    imports = _imports_facade()
    raw_progress = run.get("progress")
    progress = raw_progress if isinstance(raw_progress, dict) else {}
    attempt_pair = _cancel_attempt_pair(progress)
    if attempt_pair is None:
        raise imports.StaleWorkerReconciliationConflict("run does not have a complete worker attempt identity")
    return attempt_pair


def _is_same_lifecycle_lost_result(
    run: dict[str, Any],
    expected: dict[str, Any],
) -> bool:
    imports = _imports_facade()
    raw_error = run.get("error")
    error = raw_error if isinstance(raw_error, dict) else {}
    raw_progress = run.get("progress")
    progress = raw_progress if isinstance(raw_progress, dict) else {}
    try:
        observed_heartbeat = imports._required_reconciliation_timestamp(
            error.get("observed_heartbeat_at"),
            "observed_heartbeat_at",
        )
    except ValueError:
        return False
    return (
        run.get("status") == "failed"
        and error.get("code") == "worker_lifecycle_lost"
        and run.get("importer") == expected["expected_importer"]
        and observed_heartbeat == expected["expected_heartbeat"]
        and error.get("attempt_id") == expected["expected_attempt_id"]
        and error.get("attempt_started_at") == expected["expected_attempt_started_at"]
        and progress.get("attempt_id") == expected["expected_attempt_id"]
        and progress.get("attempt_started_at") == expected["expected_attempt_started_at"]
    )


def _stale_worker_receipt(
    run: dict[str, Any],
    *,
    reconciled: bool,
) -> dict[str, Any]:
    raw_progress = run.get("progress")
    progress = raw_progress if isinstance(raw_progress, dict) else {}
    raw_error = run.get("error")
    error = raw_error if isinstance(raw_error, dict) else {}
    return {
        "run_id": run.get("run_id"),
        "importer": run.get("importer"),
        "status": run.get("status"),
        "reconciled": reconciled,
        "error_code": error.get("code"),
        "attempt_id": progress.get("attempt_id"),
        "attempt_started_at": progress.get("attempt_started_at"),
    }


def _arq_evidence_keys(job_id: str) -> tuple[tuple[str, str], ...]:
    imports = _imports_facade()
    return tuple((field, prefix + job_id) for field, prefix in imports._ARQ_EVIDENCE_KEY_PREFIXES)


async def _arq_worker_presence(run: dict[str, Any]) -> dict[str, Any]:
    imports = _imports_facade()
    _run_id, _importer, queue, job_id = imports._reconciliation_arq_identity(run)
    return await imports._arq_job_presence(queue, job_id)


async def _arq_job_presence(queue: str, job_id: str) -> dict[str, Any]:
    """Read one exact queue/job identity without changing queued work."""
    imports = _imports_facade()
    arq_keys_by_field = imports._arq_evidence_keys(job_id)
    redis_pool = await imports.create_pool(
        imports.build_redis_settings(),
        job_serializer=imports.serialize_job,
        job_deserializer=imports.deserialize_job,
    )
    try:
        async with redis_pool.pipeline(transaction=True) as pipe:
            pipe.zscore(queue, job_id)
            for _field, key in arq_keys_by_field:
                pipe.exists(key)
            queue_score, *presence_flags = await pipe.execute()
    finally:
        await redis_pool.aclose(close_connection_pool=True)
    return {
        "queue_member": queue_score is not None,
        **{
            field: bool(is_present)
            for (field, _key), is_present in zip(
                arq_keys_by_field,
                presence_flags,
                strict=True,
            )
        },
    }


def _require_stale_worker_identity(
    run: dict[str, Any],
    expected: dict[str, Any],
    now: dt.datetime,
) -> tuple[str, str, dt.datetime]:
    imports = _imports_facade()
    conflict_cls = imports.StaleWorkerReconciliationConflict
    if run.get("importer") != expected["expected_importer"]:
        raise conflict_cls("importer changed during reconciliation")
    if run.get("status") != expected["expected_status"]:
        raise conflict_cls("run status changed during reconciliation")
    attempt_id, attempt_started_at = _reconciliation_attempt(run)
    if attempt_id != expected["expected_attempt_id"] or attempt_started_at != expected["expected_attempt_started_at"]:
        raise conflict_cls("worker attempt changed during reconciliation")
    heartbeat_at = run.get("heartbeat_at")
    if not isinstance(heartbeat_at, dt.datetime):
        raise conflict_cls("run heartbeat is unavailable")
    if heartbeat_at.tzinfo is not None:
        heartbeat_at = heartbeat_at.astimezone(dt.UTC).replace(tzinfo=None)
    if heartbeat_at != expected["expected_heartbeat"]:
        raise conflict_cls("run heartbeat changed during reconciliation")
    if now - heartbeat_at < dt.timedelta(seconds=imports.STALE_WORKER_RECONCILIATION_MIN_AGE_SECONDS):
        raise conflict_cls("run heartbeat is not stale")
    return attempt_id, attempt_started_at, heartbeat_at


def _require_absent_worker_state(
    kubernetes_by_field: dict[str, Any],
    arq_by_field: dict[str, Any],
) -> None:
    imports = _imports_facade()
    if kubernetes_by_field.get("enabled") is not True:
        raise imports.StaleWorkerReconciliationUnavailable("Kubernetes worker lookup is unavailable")
    if int(kubernetes_by_field.get("job_count") or 0) or int(kubernetes_by_field.get("pod_count") or 0):
        raise imports.StaleWorkerReconciliationConflict("Kubernetes worker evidence is still present")
    if any(arq_by_field.get(key) for key in ("queue_member", "job", "retry", "in_progress", "result")):
        raise imports.StaleWorkerReconciliationConflict("ARQ worker evidence is still present")


def _reconciliation_worker_payload(run: dict[str, Any]) -> dict[str, Any]:
    imports = _imports_facade()
    run_id, importer, queue, _job_id = imports._reconciliation_arq_identity(run)
    raw_metrics = run.get("metrics")
    metrics = raw_metrics if isinstance(raw_metrics, dict) else {}
    persisted_queue = str(metrics.get("queue") or "").strip()
    if persisted_queue and persisted_queue != queue:
        raise imports.StaleWorkerReconciliationConflict("persisted worker queue conflicts with importer adapter")
    worker_request = {
        "run_id": run_id,
        "importer": importer,
        "queue": queue,
        "worker_class": str(metrics.get("worker_class") or "").strip(),
    }
    return {key: field_value for key, field_value in worker_request.items() if field_value}


def _reconciliation_arq_identity(
    run: dict[str, Any],
) -> tuple[str, str, str, str]:
    imports = _imports_facade()
    conflict_cls = imports.StaleWorkerReconciliationConflict
    run_id = str(run.get("run_id") or "").strip()
    importer = str(run.get("importer") or "").strip()
    raw_metrics = run.get("metrics")
    metrics_by_name = raw_metrics if isinstance(raw_metrics, dict) else {}
    if importer == "ptg":
        queue = str(metrics_by_name.get("queue") or "").strip()
        resource_class = str(metrics_by_name.get("resource_class") or "").strip()
        expected_queue = imports._PTG_CONTROL_QUEUE_BY_RESOURCE_CLASS.get(resource_class)
        if not queue or expected_queue != queue:
            raise conflict_cls("persisted PTG queue conflicts with resource class")
        adapter_by_name: dict[str, Any] | None = {**imports._SINGLE_JOB_ADAPTERS["ptg"], "queue": queue}
    else:
        adapter_by_name = imports._adapter_for_import_row(run)
    if not run_id or not importer or adapter_by_name is None:
        raise conflict_cls("exact ARQ identity is unavailable")
    queue = str(adapter_by_name["queue"])
    canonical_job_id = imports._enqueue_job_options(adapter_by_name, {"run_id": run_id}).get("_job_id")
    if not canonical_job_id:
        raise conflict_cls("exact ARQ job ID is unavailable")
    persisted_job_id = str(metrics_by_name.get("job_id") or "").strip()
    if (importer == "ptg" and not persisted_job_id) or (persisted_job_id and persisted_job_id != canonical_job_id):
        raise conflict_cls("persisted ARQ job ID conflicts with importer adapter")
    return run_id, importer, queue, canonical_job_id


async def _verified_absent_worker(
    run_by_field: dict[str, Any],
    expected_by_field: dict[str, Any],
    now: dt.datetime,
) -> tuple[str, str, dt.datetime]:
    imports = _imports_facade()
    attempt_id, attempt_started_at, heartbeat_at = imports._require_stale_worker_identity(
        run_by_field,
        expected_by_field,
        now,
    )
    worker_payload_by_field = imports._reconciliation_worker_payload(run_by_field)
    try:
        kubernetes_by_field = await imports.asyncio.to_thread(
            imports.exact_worker_presence,
            worker_payload_by_field,
        )
        arq_by_field = await imports._arq_worker_presence(run_by_field)
    except ValueError as exc:
        raise imports.StaleWorkerReconciliationConflict(str(exc)) from exc
    except Exception as exc:
        raise imports.StaleWorkerReconciliationUnavailable("worker absence proof is unavailable") from exc
    _require_absent_worker_state(kubernetes_by_field, arq_by_field)
    return attempt_id, attempt_started_at, heartbeat_at


def _stale_worker_terminal_values(
    run_by_field: dict[str, Any],
    expected_by_field: dict[str, Any],
    *,
    attempt_id: str,
    attempt_started_at: str,
) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
    absence_by_field = {
        "kubernetes_job_count": 0,
        "kubernetes_pod_count": 0,
        "arq_queue_member": False,
        "arq_job": False,
        "arq_retry": False,
        "arq_in_progress": False,
        "arq_result": False,
    }
    progress_by_field = {
        "unit": "run",
        "total": 1,
        "done": 1,
        "pct": 100,
        "message": "worker lifecycle lost",
        "attempt_id": attempt_id,
        "attempt_started_at": attempt_started_at,
    }
    error_by_field = {
        "code": "worker_lifecycle_lost",
        "message": "Worker lifecycle state disappeared before terminal status",
        "retryable": False,
        "observed_heartbeat_at": expected_by_field["expected_heartbeat"]
        .replace(tzinfo=dt.UTC)
        .isoformat(timespec="microseconds"),
        "attempt_id": attempt_id,
        "attempt_started_at": attempt_started_at,
        "absence": absence_by_field,
    }
    metrics_by_name = {
        **dict(run_by_field.get("metrics") or {}),
        "terminal_worker_reconciliation": absence_by_field,
    }
    return progress_by_field, error_by_field, metrics_by_name


async def _persist_stale_worker_failure(
    connection: Any,
    run_by_field: dict[str, Any],
    expected_by_field: dict[str, Any],
    *,
    now: dt.datetime,
    attempt_id: str,
    attempt_started_at: str,
    heartbeat_at: dt.datetime,
) -> dict[str, Any]:
    imports = _imports_facade()
    import_run_model = imports.ImportRun
    progress_by_field, error_by_field, metrics_by_name = _stale_worker_terminal_values(
        run_by_field,
        expected_by_field,
        attempt_id=attempt_id,
        attempt_started_at=attempt_started_at,
    )
    update_count = await connection.status(
        update(import_run_model)
        .where(
            import_run_model.run_id == run_by_field["run_id"],
            import_run_model.status == "running",
            import_run_model.heartbeat_at == heartbeat_at,
            import_run_model.progress["attempt_id"].as_string() == attempt_id,
            import_run_model.progress["attempt_started_at"].as_string() == attempt_started_at,
        )
        .values(
            status="failed",
            phase_detail="worker lifecycle lost",
            heartbeat_at=now,
            finished_at=now,
            progress=progress_by_field,
            metrics=preserve_delivery(import_run_model, metrics_by_name),
            error=error_by_field,
        )
    )
    if update_count != 1:
        raise imports.StaleWorkerReconciliationConflict("run changed during reconciliation")
    return {
        **run_by_field,
        "status": "failed",
        "phase_detail": "worker lifecycle lost",
        "heartbeat_at": now,
        "finished_at": now,
        "progress": progress_by_field,
        "metrics": metrics_by_name,
        "error": error_by_field,
    }


async def reconcile_stale_worker_failure(
    run_id: str,
    request_by_field: dict[str, Any],
) -> dict[str, Any] | None:
    """Fail one exact stale run only after worker and queue absence proof."""
    imports = _imports_facade()
    normalized_run_id = str(run_id or "").strip()
    if not normalized_run_id:
        raise ValueError("run_id is required")
    expected_by_field = _validated_stale_worker_reconciliation(request_by_field)
    now = imports.utc_now()
    async with imports.db.acquire() as connection:
        await imports.acquire_control_run_worker_action_lock(connection, normalized_run_id)
        run_by_field = await _locked_reconciliation_run(
            connection,
            normalized_run_id,
        )
        if run_by_field is None:
            return None
        if _is_same_lifecycle_lost_result(run_by_field, expected_by_field):
            return _stale_worker_receipt(run_by_field, reconciled=False)
        attempt_id, attempt_started_at, heartbeat_at = await imports._verified_absent_worker(
            run_by_field,
            expected_by_field,
            now,
        )
        updated_run_by_field = await _persist_stale_worker_failure(
            connection,
            run_by_field,
            expected_by_field,
            now=now,
            attempt_id=attempt_id,
            attempt_started_at=attempt_started_at,
            heartbeat_at=heartbeat_at,
        )

    public_run_by_field = imports.normalize_run(updated_run_by_field)
    try:
        imports._write_run_live_progress(public_run_by_field, publish_event=False)
        imports.enqueue_status_event(public_run_by_field)
    except Exception:
        imports.logger.warning(
            "stale worker reconciliation event projection failed for %s",
            normalized_run_id,
            exc_info=True,
        )
    return _stale_worker_receipt(public_run_by_field, reconciled=True)


def _validated_terminal_queue_residue_request(
    request_by_field: dict[str, Any],
) -> dict[str, str]:
    imports = _imports_facade()
    if type(request_by_field) is not dict or set(request_by_field) != imports._TERMINAL_QUEUE_RESIDUE_FIELDS:
        raise ValueError("request must contain exactly expected_importer and expected_status")
    if any(
        type(request_by_field.get(name)) is not str
        or not request_by_field[name]
        or request_by_field[name] != request_by_field[name].strip()
        for name in imports._TERMINAL_QUEUE_RESIDUE_FIELDS
    ):
        raise ValueError("expected_importer and expected_status must be non-empty strings")
    return request_by_field


def _terminal_queue_residue_identity(
    run: dict[str, Any],
    expected: dict[str, str],
) -> tuple[str, str, str, str]:
    imports = _imports_facade()
    conflict_cls = imports.StaleWorkerReconciliationConflict
    if run.get("importer") != expected["expected_importer"]:
        raise conflict_cls("importer changed during queue residue reconciliation")
    if run.get("status") != expected["expected_status"]:
        raise conflict_cls("run status changed during queue residue reconciliation")
    if run.get("status") not in imports.TERMINAL_STATUSES:
        raise conflict_cls("run is not terminal")
    if cms_registry_stop.is_request(expected):
        try:
            cms_registry_stop.terminal_proof(run, expected)
        except (ValueError, KeyError, TypeError) as error:
            raise conflict_cls("CMS original terminal owner is unavailable or changed") from error
    elif run.get("importer") not in imports.TERMINAL_QUEUE_RESIDUE_IMPORTERS:
        raise conflict_cls("importer does not support deterministic queue residue reconciliation")
    run_id, importer, queue, job_id = imports._reconciliation_arq_identity(run)
    raw_metrics = run.get("metrics")
    metrics = raw_metrics if isinstance(raw_metrics, dict) else {}
    if cms_registry_stop.is_request(expected) and (
        metrics.get("queue") != queue
        or metrics.get("job_id") != job_id
        or metrics.get("function") != imports._SINGLE_JOB_ADAPTERS[cms_registry_stop.IMPORTER]["function"]
    ):
        raise conflict_cls("CMS persisted worker identity is incomplete or changed")
    persisted_queue = str(metrics.get("queue") or "").strip()
    if persisted_queue and persisted_queue != queue:
        raise conflict_cls("persisted worker queue conflicts with importer adapter")
    return run_id, importer, queue, job_id


def _terminal_queue_residue_receipt(
    run: dict[str, Any],
    *,
    queue: str,
    job_id: str,
    evidence_by_field: dict[str, bool],
    was_removed: bool,
) -> dict[str, Any]:
    has_residue = evidence_by_field["queue_member"]
    return {
        "run_id": run["run_id"],
        "importer": run["importer"],
        "status": run["status"],
        "queue": queue,
        "job_id": job_id,
        "residue_found": has_residue,
        "removed": was_removed,
        "already_absent": not has_residue,
        "evidence": evidence_by_field,
    }


async def _reconcile_terminal_queue_member(
    pipe: Any,
    run: dict[str, Any],
    queue: str,
    job_id: str,
    arq_keys_by_field: tuple[tuple[str, str], ...],
) -> dict[str, Any]:
    imports = _imports_facade()
    arq_keys = tuple(key for _field, key in arq_keys_by_field)
    await pipe.watch(queue, *arq_keys)
    has_queue_member = await pipe.zscore(queue, job_id) is not None
    arq_key_presence_flags = [bool(await pipe.exists(key)) for key in arq_keys]
    evidence_by_field = {
        "queue_member": has_queue_member,
        **{
            field: is_present
            for (field, _key), is_present in zip(
                arq_keys_by_field,
                arq_key_presence_flags,
                strict=True,
            )
        },
    }
    has_executable_arq_state = any(evidence_by_field[field] for field in ("job", "retry", "in_progress"))
    if has_executable_arq_state or (has_queue_member and evidence_by_field["result"]):
        raise imports.StaleWorkerReconciliationConflict(
            "ARQ job state is present; refusing queue residue reconciliation"
        )
    # A worker that selected the member before this ZREM cannot invoke the
    # importer without the job payload. It may record a terminal failure result;
    # with no queue/job/retry/in-progress state, that is safe absent evidence.
    pipe.multi()
    if not has_queue_member:
        pipe.ping()
        await pipe.execute()
        return _terminal_queue_residue_receipt(
            run,
            queue=queue,
            job_id=job_id,
            evidence_by_field=evidence_by_field,
            was_removed=False,
        )
    pipe.zrem(queue, job_id)
    transaction_outcomes = await pipe.execute()
    if transaction_outcomes != [1]:
        raise imports.StaleWorkerReconciliationConflict("exact queue residue was not removed")
    return _terminal_queue_residue_receipt(
        run,
        queue=queue,
        job_id=job_id,
        evidence_by_field=evidence_by_field,
        was_removed=True,
    )


async def _reconcile_terminal_queue_member_from_pool(
    redis_pool: Any,
    run: dict[str, Any],
    queue: str,
    job_id: str,
    arq_keys_by_field: tuple[tuple[str, str], ...],
) -> dict[str, Any]:
    imports = _imports_facade()
    async with redis_pool.pipeline(transaction=True) as pipe:
        return await imports._reconcile_terminal_queue_member(
            pipe,
            run,
            queue,
            job_id,
            arq_keys_by_field,
        )


async def _remove_terminal_queue_residue(
    run: dict[str, Any],
    expected: dict[str, str],
) -> dict[str, Any]:
    imports = _imports_facade()
    _run_id, _importer, queue, job_id = _terminal_queue_residue_identity(run, expected)
    arq_keys_by_field = imports._arq_evidence_keys(job_id)
    redis_settings = imports.build_redis_settings()
    redis_pool = None
    reconciliation_task = None
    try:
        async with imports.asyncio.timeout(redis_settings.conn_timeout):
            redis_pool = await imports.create_pool(
                redis_settings,
                job_serializer=imports.serialize_job,
                job_deserializer=imports.deserialize_job,
            )
            reconciliation_task = imports.asyncio.create_task(
                _reconcile_terminal_queue_member_from_pool(
                    redis_pool,
                    run,
                    queue,
                    job_id,
                    arq_keys_by_field,
                )
            )
            reconciliation_task.add_done_callback(lambda task: None if task.cancelled() else task.exception())
            return await imports.asyncio.shield(reconciliation_task)
    except WatchError as exc:
        raise imports.StaleWorkerReconciliationConflict("ARQ state changed during reconciliation") from exc
    except imports.StaleWorkerReconciliationConflict:
        raise
    except Exception as exc:
        raise imports.StaleWorkerReconciliationUnavailable("queue residue proof is unavailable") from exc
    finally:
        if reconciliation_task is not None and not reconciliation_task.done():
            reconciliation_task.cancel()
        if redis_pool is not None:
            try:
                async with imports.asyncio.timeout(redis_settings.conn_timeout):
                    await redis_pool.aclose(close_connection_pool=True)
            except Exception:
                imports.logger.warning("terminal queue residue Redis close failed", exc_info=True)


async def reconcile_terminal_queue_residue(
    run_id: str,
    request_by_field: dict[str, Any],
) -> dict[str, Any] | None:
    """Remove one exact terminal run's orphaned ARQ queue member."""
    imports = _imports_facade()
    normalized_run_id = str(run_id or "").strip()
    if not normalized_run_id:
        raise ValueError("run_id is required")
    is_cms_request = cms_registry_stop.is_request(request_by_field)
    expected_by_field = (
        cms_registry_stop.validated_request(request_by_field, normalized_run_id)
        if is_cms_request
        else _validated_terminal_queue_residue_request(request_by_field)
    )
    async with imports.db.acquire() as connection:
        await imports.acquire_control_run_worker_action_lock(connection, normalized_run_id)
        run_by_field = await _locked_reconciliation_run(connection, normalized_run_id)
        if run_by_field is None:
            return None
        cms_proof = worker_presence = None
        if is_cms_request:
            _terminal_queue_residue_identity(run_by_field, expected_by_field)
            cms_proof = cms_registry_stop.terminal_proof(run_by_field, expected_by_field)
            try:
                worker_presence = cms_registry_stop.require_worker_presence(
                    await imports.asyncio.to_thread(
                        imports.exact_worker_presence,
                        imports._reconciliation_worker_payload(run_by_field),
                    )
                )
            except Exception as error:
                raise imports.StaleWorkerReconciliationUnavailable(
                    "CMS exact worker stop proof is unavailable"
                ) from error
            if worker_presence["stopped"] is not True:
                raise imports.StaleWorkerReconciliationConflict("CMS worker has not stopped")
        receipt = await imports._remove_terminal_queue_residue(
            run_by_field,
            expected_by_field,
        )
        return {**receipt, **cms_proof, "worker_presence": worker_presence} if cms_proof is not None else receipt

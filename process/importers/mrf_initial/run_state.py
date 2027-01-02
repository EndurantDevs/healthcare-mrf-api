# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Redis run-state accounting, work registration, and recovery for MRF imports."""

from __future__ import annotations

import datetime
import hashlib
from typing import Any

from process.control_lifecycle import mark_control_run
from process.importers.mrf_initial.compat import initial_logger, initial_override
from process.importers.mrf_initial.constants import (
    DEFAULT_MRF_RECOVERY_BATCH_SIZE,
    DEFAULT_MRF_RECOVERY_MAX_ATTEMPTS,
    DEFAULT_MRF_RUN_STATE_TTL_SECONDS,
    MRF_FINISH_QUEUE_NAME,
    MRF_QUEUE_NAME,
    MRF_RECOVERABLE_FUNCTIONS,
    MRF_RUN_STATE_NAMES,
    _safe_int,
)
from process.serialization import deserialize_job, serialize_job


def _mrf_url_job_id(kind: str, scope: str, url: str) -> str:
    digest = hashlib.sha256(f"{kind}\0{scope}\0{url}".encode()).hexdigest()[:32]
    return f"mrf:{kind}:{scope}:{digest}"


async def _mark_mrf_provider_file_progress(
    ctx: dict[str, Any],
    *,
    url: str | None,
    processed_providers: int,
) -> None:
    run_id = str(ctx.get("context", {}).get("control_run_id") or "").strip()
    if not run_id:
        return
    message = f"processed provider file with {processed_providers:,} provider record(s)"
    mark_run_fn = initial_override("mark_control_run", mark_control_run)
    await mark_run_fn(
        run_id,
        status="running",
        phase_detail="mrf provider jobs running",
        progress_message=message,
        metrics={
            "last_provider_url": url,
            "last_provider_records": processed_providers,
        },
        progress={
            "unit": "provider_files",
            "total": 1,
            "done": 0,
            "pct": 0,
            "message": message,
            "phase": "mrf provider jobs running",
        },
    )


def _mrf_run_state_ttl_seconds() -> int:
    return initial_override("DEFAULT_MRF_RUN_STATE_TTL_SECONDS", DEFAULT_MRF_RUN_STATE_TTL_SECONDS)


def _mrf_run_state_id(ctx: dict[str, Any]) -> str:
    context = ctx.get("context", {})
    return str(context.get("control_run_id") or context.get("import_date") or "").strip()


def _mrf_state_key(run_id: str, name: str) -> str:
    return f"mrf:run:{run_id}:{name}"


def _decode_redis_text(value: Any) -> str:
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    return str(value)


def _is_mrf_finalize_job_id(job_id: str, run_scope: str) -> bool:
    base = f"shutdown_mrf_{run_scope}"
    return job_id == base or job_id.startswith(f"{base}_wait_") or job_id.startswith(f"{base}_lock_wait_")


async def _cleanup_mrf_finalize_jobs(redis: Any, run_scope: str) -> int:
    """Remove obsolete MRF finish jobs for one run after finalization."""
    if not redis or not run_scope:
        return 0
    finish_queue = initial_override("MRF_FINISH_QUEUE_NAME", MRF_FINISH_QUEUE_NAME)
    base_job_id = f"shutdown_mrf_{run_scope}"
    job_ids = {base_job_id}
    try:
        queued_job_ids = await redis.zrange(finish_queue, 0, -1)
    except Exception:  # pragma: no cover - cleanup must not fail publish
        initial_logger().debug("Unable to inspect MRF finish queue for cleanup", exc_info=True)
        queued_job_ids = []
    for raw_job_id in queued_job_ids or []:
        job_id = _decode_redis_text(raw_job_id)
        if _is_mrf_finalize_job_id(job_id, run_scope):
            job_ids.add(job_id)

    removed = 0
    for job_id in sorted(job_ids):
        try:
            removed += int(await redis.zrem(finish_queue, job_id) or 0)
            await redis.delete(
                f"arq:job:{job_id}",
                f"arq:result:{job_id}",
                f"arq:retry:{job_id}",
            )
        except Exception:  # pragma: no cover - best-effort cleanup only
            initial_logger().debug("Unable to clean obsolete MRF finalize job %s", job_id, exc_info=True)
    return removed


def _mrf_job_scope(ctx: dict[str, Any]) -> str:
    return _mrf_run_state_id(ctx) or datetime.datetime.now(datetime.UTC).strftime("%Y%m%d%H%M%S")


def _mrf_task_work_id(ctx: dict[str, Any], task: dict[str, Any], kind: str) -> str:
    work_id = str(task.get("work_id") or "").strip()
    if work_id:
        return work_id
    return _mrf_url_job_id(kind, _mrf_job_scope(ctx), str(task.get("url") or task.get("input_url") or kind))


async def _init_mrf_run_state(redis: Any, run_id: str) -> None:
    if not redis or not run_id:
        return
    total_key = _mrf_state_key(run_id, "total_work")
    await redis.delete(*(_mrf_state_key(run_id, name) for name in MRF_RUN_STATE_NAMES))
    await redis.set(total_key, "0")
    await redis.expire(total_key, _mrf_run_state_ttl_seconds())


async def _increment_mrf_total_work(redis: Any, run_id: str, delta: int) -> None:
    if not redis or not run_id or delta <= 0:
        return
    total_key = _mrf_state_key(run_id, "total_work")
    await redis.incrby(total_key, int(delta))
    await redis.expire(total_key, _mrf_run_state_ttl_seconds())


async def _has_registered_mrf_work(
    redis: Any,
    run_id: str,
    work_id: str,
    *,
    function_name: str | None = None,
    task: dict[str, Any] | None = None,
) -> bool:
    if not redis or not run_id or not work_id:
        return False
    if function_name and task is not None:
        pending_key = _mrf_state_key(run_id, "pending_work")
        serialize_fn = initial_override("serialize_job", serialize_job)
        work_payload = serialize_fn({"function": function_name, "task": task})
        await redis.hsetnx(pending_key, work_id, work_payload)
        await redis.expire(pending_key, _mrf_run_state_ttl_seconds())
    expected_key = _mrf_state_key(run_id, "expected_work")
    added = await redis.sadd(expected_key, work_id)
    await redis.expire(expected_key, _mrf_run_state_ttl_seconds())
    if added:
        await _increment_mrf_total_work(redis, run_id, 1)
    return bool(added)


async def _mark_mrf_work_done(ctx: dict[str, Any], work_id: str) -> None:
    redis = ctx.get("redis")
    run_id = _mrf_run_state_id(ctx)
    if not redis or not run_id or not work_id:
        return
    done_key = _mrf_state_key(run_id, "done_work")
    await redis.sadd(done_key, work_id)
    await redis.expire(done_key, _mrf_run_state_ttl_seconds())
    await redis.hdel(_mrf_state_key(run_id, "pending_work"), work_id)


async def _get_mrf_run_progress(redis: Any, run_id: str) -> tuple[int, int]:
    if not redis or not run_id:
        return (0, 0)
    total_key = _mrf_state_key(run_id, "total_work")
    done_key = _mrf_state_key(run_id, "done_work")
    total_work = _safe_int(await redis.get(total_key), 0)
    done_work = _safe_int(await redis.scard(done_key), 0)
    return total_work, done_work


async def _is_mrf_arq_job_active(redis: Any, work_id: str) -> bool:
    if await redis.exists(f"arq:job:{work_id}", f"arq:in-progress:{work_id}"):
        return True
    queue_name = initial_override("MRF_QUEUE_NAME", MRF_QUEUE_NAME)
    return await redis.zscore(queue_name, work_id) is not None


async def _recover_one_missing_work(
    redis: Any,
    work_id: str,
    pending_key: str,
    attempts_key: str,
    recovery_by_state: dict[str, Any],
) -> None:
    raw_payload = await redis.hget(pending_key, work_id)
    if not raw_payload:
        recovery_by_state["unrecoverable"].append(work_id)
        return
    if await _is_mrf_arq_job_active(redis, work_id):
        recovery_by_state["active"] += 1
        return
    attempts = _safe_int(await redis.hget(attempts_key, work_id), 0)
    if attempts >= initial_override("DEFAULT_MRF_RECOVERY_MAX_ATTEMPTS", DEFAULT_MRF_RECOVERY_MAX_ATTEMPTS):
        recovery_by_state["exhausted"].append(work_id)
        return
    deserialize_fn = initial_override("deserialize_job", deserialize_job)
    try:
        work_payload = deserialize_fn(raw_payload)
    except Exception:  # pragma: no cover - corrupt Redis payload
        recovery_by_state["unrecoverable"].append(work_id)
        return
    function_name = str(work_payload.get("function") or "") if isinstance(work_payload, dict) else ""
    task = work_payload.get("task") if isinstance(work_payload, dict) else None
    if function_name not in MRF_RECOVERABLE_FUNCTIONS or not isinstance(task, dict):
        recovery_by_state["unrecoverable"].append(work_id)
        return

    queue_name = initial_override("MRF_QUEUE_NAME", MRF_QUEUE_NAME)
    await redis.delete(f"arq:result:{work_id}", f"arq:retry:{work_id}")
    job = await redis.enqueue_job(function_name, task, _queue_name=queue_name, _job_id=work_id)
    if job is None:
        recovery_by_state["active"] += 1
        return
    await redis.hincrby(attempts_key, work_id, 1)
    await redis.expire(attempts_key, _mrf_run_state_ttl_seconds())
    recovery_by_state["recovered"] += 1


async def _recover_missing_mrf_work(redis: Any, run_id: str) -> dict[str, Any]:
    expected_key = _mrf_state_key(run_id, "expected_work")
    done_key = _mrf_state_key(run_id, "done_work")
    pending_key = _mrf_state_key(run_id, "pending_work")
    attempts_key = _mrf_state_key(run_id, "recovery_attempts")
    raw_missing = await redis.sdiff(expected_key, done_key)
    missing_ids = sorted(_decode_redis_text(raw_work_id) for raw_work_id in raw_missing)
    batch_size = initial_override("DEFAULT_MRF_RECOVERY_BATCH_SIZE", DEFAULT_MRF_RECOVERY_BATCH_SIZE)
    recovery_by_state: dict[str, Any] = {
        "missing": len(missing_ids),
        "recovered": 0,
        "active": 0,
        "unrecoverable": [],
        "exhausted": [],
    }
    for work_id in missing_ids[:batch_size]:
        await _recover_one_missing_work(redis, work_id, pending_key, attempts_key, recovery_by_state)
    return recovery_by_state


async def _purge_stale_mrf_run(redis: Any, run_id: str) -> None:
    """Drop a superseded run's recovery state and queued jobs so nothing can requeue its work."""
    await redis.delete(*(_mrf_state_key(run_id, name) for name in MRF_RUN_STATE_NAMES))
    queues = (
        initial_override("MRF_QUEUE_NAME", MRF_QUEUE_NAME),
        initial_override("MRF_FINISH_QUEUE_NAME", MRF_FINISH_QUEUE_NAME),
    )
    for queue_name in queues:
        queued_job_ids = [_decode_redis_text(raw_job_id) for raw_job_id in await redis.zrange(queue_name, 0, -1)]
        stale_job_ids = [
            job_id for job_id in queued_job_ids if f":{run_id}:" in job_id or _is_mrf_finalize_job_id(job_id, run_id)
        ]
        if stale_job_ids:
            await redis.zrem(queue_name, *stale_job_ids)
            await redis.delete(*(f"arq:job:{job_id}" for job_id in stale_job_ids))


async def _purge_other_mrf_runs(redis: Any, run_id: str) -> None:
    """Drop queued parser work of every other run; a job a dead worker still locks never reaches the guard."""
    queue_name = initial_override("MRF_QUEUE_NAME", MRF_QUEUE_NAME)
    queued_job_ids = [_decode_redis_text(raw_job_id) for raw_job_id in await redis.zrange(queue_name, 0, -1)]
    other_run_ids = {
        job_id.split(":")[2]
        for job_id in queued_job_ids
        if job_id.startswith("mrf:") and job_id.count(":") >= 3 and job_id.split(":")[2] != run_id
    }
    purge_stale_fn = initial_override("_purge_stale_mrf_run", _purge_stale_mrf_run)
    for other_run_id in sorted(other_run_ids):
        await purge_stale_fn(redis, other_run_id)
    if other_run_ids:
        initial_logger().warning("Dropped queued work of %s other MRF run(s) before run %s", len(other_run_ids), run_id)


async def _has_claimed_mrf_finalize_lock(redis: Any, run_id: str) -> bool:
    lock_key = _mrf_state_key(run_id, "finalize_lock")
    lock_set = await redis.set(lock_key, "1", ex=_mrf_run_state_ttl_seconds(), nx=True)
    return bool(lock_set)

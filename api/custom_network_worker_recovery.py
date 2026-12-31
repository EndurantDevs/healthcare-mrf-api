# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Best-effort burst-worker recovery when a polled custom-network job stays queued."""

from __future__ import annotations

import asyncio
import datetime as dt
import logging
import time
from collections.abc import Callable, Mapping, Sequence
from typing import Any

logger = logging.getLogger(__name__)

QUEUED_ENSURE_MIN_AGE_SECONDS = 5.0
QUEUED_ENSURE_COOLDOWN_SECONDS = 5.0
_CUSTOM_WORKER_ENSURE_PAYLOAD: dict[str, str] = {
    "importer": "custom-network-csv",
    "queue": "arq:CustomNetworkCSV",
}
_ensure_cooldown_state: dict[str, float] = {"last_monotonic": 0.0}


def is_stale_queued_import_job(job_meta: Mapping[str, Any], *, now_utc: dt.datetime) -> bool:
    """Return True when a queued job is old enough to have raced with burst worker teardown."""
    if str(job_meta.get("status") or "") != "queued":
        return False
    raw_ts = job_meta.get("updated_at") or job_meta.get("created_at")
    if not isinstance(raw_ts, dt.datetime):
        return False
    ts_utc = raw_ts.replace(tzinfo=dt.UTC) if raw_ts.tzinfo is None else raw_ts.astimezone(dt.UTC)
    return (now_utc - ts_utc).total_seconds() >= QUEUED_ENSURE_MIN_AGE_SECONDS


async def maybe_ensure_worker_for_queued_jobs(
    job_metas: Sequence[Mapping[str, Any]],
    ensure_worker_fn: Callable[[dict[str, Any]], Any],
) -> None:
    """Trigger a throttled best-effort worker ensure when any polled job has waited in queued."""
    now_utc = dt.datetime.now(dt.UTC)
    if not any(is_stale_queued_import_job(meta, now_utc=now_utc) for meta in job_metas):
        return
    now_mono = time.monotonic()
    last_mono = _ensure_cooldown_state["last_monotonic"]
    if last_mono > 0.0 and (now_mono - last_mono) < QUEUED_ENSURE_COOLDOWN_SECONDS:
        return
    _ensure_cooldown_state["last_monotonic"] = now_mono
    try:
        await asyncio.to_thread(ensure_worker_fn, dict(_CUSTOM_WORKER_ENSURE_PAYLOAD))
    except Exception as exc:
        logger.warning("Best-effort ensure_worker retry for queued custom network job failed: %s", exc)

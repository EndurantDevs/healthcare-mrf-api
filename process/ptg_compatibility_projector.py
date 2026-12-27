"""Independent bounded projection of non-gating PTG compatibility state."""

from __future__ import annotations

import asyncio
import logging

from process.ptg_parts.ptg2_legacy_global_projection_queue import (
    drain_legacy_global_projection_queue,
)
from process.ptg_parts.ptg2_plan_catalog_outbox import (
    drain_immutable_plan_catalog_outbox,
)

logger = logging.getLogger(__name__)
PTG_COMPATIBILITY_PROJECTOR_INTERVAL_SECONDS = 2.0
PTG_COMPATIBILITY_PROJECTOR_MAX_INTERVAL_SECONDS = 60.0


def _claimed_count(drain_result: object) -> int:
    claimed = getattr(drain_result, "claimed", 0)
    return claimed if isinstance(claimed, int) else 0


async def run_ptg_compatibility_projector(
    *,
    interval_seconds: float | None = None,
    max_interval_seconds: float | None = None,
) -> None:
    """Drain migration-owned compatibility queues without wave authority."""

    base_interval = max(
        float(PTG_COMPATIBILITY_PROJECTOR_INTERVAL_SECONDS if interval_seconds is None else interval_seconds),
        0.25,
    )
    max_interval = max(
        float(
            PTG_COMPATIBILITY_PROJECTOR_MAX_INTERVAL_SECONDS if max_interval_seconds is None else max_interval_seconds
        ),
        base_interval,
    )
    max_requests = 8
    idle_delay = base_interval
    while True:
        outbox_claimed = 0
        projection_claimed = 0
        try:
            outbox_claimed = _claimed_count(await drain_immutable_plan_catalog_outbox(max_requests=max_requests))
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("PTG plan catalog compatibility drain deferred")
        try:
            projection_claimed = _claimed_count(await drain_legacy_global_projection_queue(max_requests=max_requests))
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("PTG legacy global pointer projection deferred")
        if outbox_claimed > 0 or projection_claimed > 0:
            idle_delay = base_interval
            has_full_batch = outbox_claimed >= max_requests or projection_claimed >= max_requests
            await asyncio.sleep(0 if has_full_batch else base_interval)
            continue
        await asyncio.sleep(idle_delay)
        idle_delay = min(idle_delay * 2, max_interval)


__all__ = ["run_ptg_compatibility_projector"]

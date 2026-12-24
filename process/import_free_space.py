# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Stop a guarded import before it fills the disk the database writes to."""

from __future__ import annotations

import asyncio
import logging
import os
import shutil
from collections.abc import Awaitable, Callable
from typing import Any

FREE_SPACE_PATH_SETTING = "HLTHPRT_IMPORT_FREE_SPACE_PATH"
MIN_FREE_BYTES_SETTING = "HLTHPRT_IMPORT_MIN_FREE_BYTES"
# The unified address rebuild needs several hundred gigabytes of stage tables and sort files;
# the search projection built after each publication needs a table of tens of gigabytes.
GUARDED_IMPORTERS = frozenset({"entity-address-unified", "provider-geo-search"})
POLL_SECONDS = 5.0

logger = logging.getLogger(__name__)


class LowFreeSpaceError(RuntimeError):
    """Report an import stopped because free space fell below its floor."""

    control_error_code = "low_free_space"


def free_space_floor(importer: str) -> tuple[str, int] | None:
    """Return the measured path and minimum free bytes for an importer, or None when unguarded."""
    path = os.getenv(FREE_SPACE_PATH_SETTING, "").strip()
    try:
        min_free_bytes = int(os.getenv(MIN_FREE_BYTES_SETTING, "").strip() or 0)
    except ValueError:
        min_free_bytes = 0
    if importer not in GUARDED_IMPORTERS or not path or min_free_bytes <= 0:
        return None
    return path, min_free_bytes


async def _require_free_space(path: str, min_free_bytes: int) -> None:
    try:
        free_bytes = (await asyncio.to_thread(shutil.disk_usage, path)).free
    except OSError as error:
        # An unreadable network mount must not stop an import that may be hours in.
        logger.warning("Import free-space guard could not read %s: %s", path, error)
        return
    if free_bytes < min_free_bytes:
        raise LowFreeSpaceError(f"free space on {path} is {free_bytes} bytes, below the {min_free_bytes}-byte floor")


async def run_above_free_space_floor(importer: str, start: Callable[[], Awaitable[Any]]) -> Any:
    """Run one import step and cancel it as soon as free space falls below the configured floor."""
    floor = free_space_floor(importer)
    if floor is None:
        return await start()
    await _require_free_space(*floor)
    step = asyncio.ensure_future(start())
    try:
        while not (await asyncio.wait({step}, timeout=POLL_SECONDS))[0]:
            await _require_free_space(*floor)
    finally:
        if not step.done():
            step.cancel()
            await asyncio.gather(step, return_exceptions=True)
    return step.result()

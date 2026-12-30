# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Shared async resource teardown helpers for operator scripts and workers."""

from __future__ import annotations

import asyncio
from typing import Any


async def drain_database_disconnect(
    database: Any,
    *,
    preserve_cancellation: bool,
) -> None:
    """Finish database disposal despite repeated outer cancellation."""

    disconnect_task = asyncio.create_task(database.disconnect())
    cancellation_error: asyncio.CancelledError | None = None
    while not disconnect_task.done():
        try:
            await asyncio.shield(disconnect_task)
        except asyncio.CancelledError as error:
            if cancellation_error is None:
                cancellation_error = error
        except BaseException:
            break
    try:
        disconnect_task.result()
    except BaseException:
        if preserve_cancellation:
            return
        if cancellation_error is not None:
            raise cancellation_error
        raise
    if cancellation_error is not None and not preserve_cancellation:
        raise cancellation_error

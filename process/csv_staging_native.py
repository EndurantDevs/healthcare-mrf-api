# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Cancellation-safe asyncio wrapper for native CSV NPI partitioning."""

from __future__ import annotations

import asyncio
import contextlib
from pathlib import Path
from typing import Any


async def run_native_csv_partition(
    native_module: Any,
    native_partition: Any,
    source_path: str | Path,
    chunks_dir: Path,
    bucket_count: int,
    npi_columns: list[str],
    row_limit: int | None,
) -> tuple[list[tuple[int, int]], int, int]:
    """Run native CSV partitioning off the event loop and stop cleanly on cancellation."""

    cancel_flag_cls: Any = getattr(native_module, "CsvCancelFlag", None)
    cancel_flag = cancel_flag_cls() if callable(cancel_flag_cls) else None
    call_args: tuple[Any, ...] = (
        Path(source_path),
        chunks_dir,
        bucket_count,
        npi_columns,
        row_limit,
    )
    if cancel_flag is not None:
        call_args = (*call_args, cancel_flag)
    worker = asyncio.create_task(asyncio.to_thread(native_partition, *call_args))
    try:
        return await asyncio.shield(worker)
    except asyncio.CancelledError:
        if cancel_flag is not None:
            cancel_flag.cancel()
        with contextlib.suppress(BaseException):
            await worker
        raise

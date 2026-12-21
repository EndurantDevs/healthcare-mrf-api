# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Spawn-isolated multiprocessing helpers for fast multi-edition profile rebuilds."""

from __future__ import annotations

import asyncio
import multiprocessing
import time
from collections.abc import Awaitable, Callable
from concurrent.futures import ProcessPoolExecutor
from contextlib import suppress
from typing import Any

import asyncpg


async def _run_edition_async(
    pool_kwargs: dict[str, Any],
    edition: Any,
    profile_as_of: str,
    db_schema: str,
    bucket_names: list[str],
) -> dict[str, int]:
    from process.provider_directory_profile_fast_builder import _process_one_edition_on_conn

    conn = await asyncpg.connect(**pool_kwargs)
    try:
        return await _process_one_edition_on_conn(conn, edition, profile_as_of, db_schema, bucket_names)
    finally:
        await conn.close()


def _edition_worker_entry(
    pool_kwargs: dict[str, Any],
    edition: Any,
    profile_as_of: str,
    db_schema: str,
    bucket_names: list[str],
) -> dict[str, int]:
    return asyncio.run(_run_edition_async(pool_kwargs, edition, profile_as_of, db_schema, bucket_names))


async def _run_bucket_async(
    pool_kwargs: dict[str, Any],
    bucket_table: str,
    reduce_spec: Any,
) -> int:
    from process.provider_directory_profile_fast_builder import _reduce_one_bucket_on_conns

    read_conn = await asyncpg.connect(**pool_kwargs)
    write_conn = await asyncpg.connect(**pool_kwargs)
    try:
        return await _reduce_one_bucket_on_conns(read_conn, write_conn, bucket_table, reduce_spec)
    finally:
        await read_conn.close()
        await write_conn.close()


def _bucket_worker_entry(
    pool_kwargs: dict[str, Any],
    bucket_table: str,
    reduce_spec: Any,
) -> int:
    return asyncio.run(_run_bucket_async(pool_kwargs, bucket_table, reduce_spec))


def _terminate_and_join_workers(executor: ProcessPoolExecutor, *, join_timeout_s: float = 5.0) -> None:
    processes_by_pid = getattr(executor, "_processes", None)
    live_children = list(processes_by_pid.values()) if isinstance(processes_by_pid, dict) else []
    executor.terminate_workers()
    deadline = time.monotonic() + join_timeout_s
    for child in live_children:
        remaining = max(0.0, deadline - time.monotonic())
        with suppress(Exception):
            child.join(timeout=remaining)
    if any(_is_child_alive(child) for child in live_children):
        executor.kill_workers()
        for child in live_children:
            with suppress(Exception):
                child.join(timeout=1.0)


def _is_child_alive(child: Any) -> bool:
    with suppress(Exception):
        return bool(child.is_alive())
    return False


async def run_tasks_in_process_pool(
    worker_count: int,
    worker_fn: Callable[..., Any],
    work_items: list[tuple[Any, ...]],
    *,
    cancel_check: Callable[[], Awaitable[None]] | None,
    on_item_complete: Callable[[int, Any], Awaitable[None]] | None = None,
) -> list[Any]:
    """Run CPU- and JSON-heavy DB tasks across spawn worker processes with cancel safety."""
    loop = asyncio.get_running_loop()
    executor = ProcessPoolExecutor(max_workers=max(1, worker_count), mp_context=multiprocessing.get_context("spawn"))
    pending_tasks: set[asyncio.Task[tuple[int, Any]]] = set()
    results_by_index: dict[int, Any] = {}
    next_item_idx = 0
    try:
        while next_item_idx < len(work_items) or pending_tasks:
            while next_item_idx < len(work_items) and len(pending_tasks) < worker_count:
                if cancel_check is not None:
                    await cancel_check()
                item_idx = next_item_idx
                args_tuple = work_items[item_idx]
                next_item_idx += 1

                async def _dispatch(idx: int = item_idx, args: tuple[Any, ...] = args_tuple) -> tuple[int, Any]:
                    output = await loop.run_in_executor(executor, worker_fn, *args)
                    return idx, output

                pending_tasks.add(asyncio.create_task(_dispatch()))
            done_tasks, pending_tasks = await asyncio.wait(pending_tasks, return_when=asyncio.FIRST_COMPLETED)
            for finished_task in done_tasks:
                idx, output = finished_task.result()
                results_by_index[idx] = output
                if on_item_complete is not None:
                    await on_item_complete(idx, output)
            if cancel_check is not None:
                await cancel_check()
    except BaseException:
        for active_task in pending_tasks:
            active_task.cancel()
        _terminate_and_join_workers(executor)
        raise
    else:
        executor.shutdown(wait=True)
    return [results_by_index[idx] for idx in range(len(work_items))]

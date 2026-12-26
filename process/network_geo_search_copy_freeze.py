# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Dual-worker snapshot-pinned binary COPY FREEZE streamer for network_geo_search."""

from __future__ import annotations

import asyncio
import re
import time
from collections.abc import AsyncIterator, Sequence
from contextlib import suppress
from dataclasses import dataclass
from typing import Any

import asyncpg

from process.network_compact_layout import compact_identifier
from process.network_ctid_waves import clamped_pool_workers, is_transaction_read_only
from process.network_phase_transactions import (
    build_settings_scope,
    can_commit_phase,
    commit_phase,
    commit_phase_delta,
    current_worker_pool_factory,
    disable_coordinator_timeouts,
    optional_build_settings_scope,
)
from process.registry_network_import_progress import log_substep_elapsed
from process.uhc_flex_practitioner_async_safety import drain_operation

_SNAPSHOT_ID_RE = re.compile(r"^[0-9A-Fa-f-]+$")
_ONLY_PREFIX_RE = re.compile(r"^\s*ONLY\s+", re.IGNORECASE)
_QUEUE_MAX_CHUNKS = 8
_COALESCE_CHUNK_BYTES = 4 * 1024 * 1024
_STREAM_DONE = object()
_STREAM_ABORT = object()


class _PeerStreamAbortedError(RuntimeError):
    """Internal signal causing COPY IN/OUT peer teardown via CopyFail rather than truncated CopyDone."""


@dataclass(frozen=True, slots=True)
class GeoCopyStreamSpec:
    """One SQL SELECT stream and its transaction-local reader GUC overrides."""

    select_sql: str
    extra_settings: tuple[tuple[str, str], ...] = ()


def _strip_only_prefix(relation_name: str) -> str:
    return _ONLY_PREFIX_RE.sub("", relation_name).strip()


async def _has_temp_relation(connection: Any, table_names: Sequence[str]) -> bool:
    cleaned_names = [_strip_only_prefix(name) for name in table_names if name]
    if not cleaned_names:
        return False
    if any("pg_temp" in name.lower() for name in cleaned_names):
        return True
    if not hasattr(connection, "fetchval"):
        return False
    return bool(
        await connection.fetchval(
            "SELECT EXISTS ("
            "SELECT 1 FROM pg_catalog.pg_class "
            "WHERE oid = ANY(ARRAY(SELECT to_regclass(name) FROM unnest($1::text[]) AS names(name))) "
            "AND relpersistence = 't'"
            ")",
            cleaned_names,
        )
    )


async def _can_use_copy_freeze_stream(connection: Any, input_lock_tables: Sequence[str]) -> bool:
    if (
        not isinstance(connection, asyncpg.Connection)
        or current_worker_pool_factory() is None
        or not can_commit_phase(connection)
        or await is_transaction_read_only(connection)
    ):
        return False
    return not await _has_temp_relation(connection, input_lock_tables)


def _drain_and_abort_queues(queues: Sequence[asyncio.Queue[bytes | object]]) -> None:
    for queue in queues:
        while not queue.empty():
            with suppress(asyncio.QueueEmpty):
                queue.get_nowait()
        with suppress(asyncio.QueueFull):
            queue.put_nowait(_STREAM_ABORT)


async def _enqueue_coalesced_stream(
    reader_conn: Any,
    spec: GeoCopyStreamSpec,
    queue: asyncio.Queue[bytes | object],
    stop_event: asyncio.Event,
) -> None:
    buffer = bytearray()

    async def _on_chunk(chunk: bytes) -> None:
        if stop_event.is_set():
            raise _PeerStreamAbortedError("COPY FREEZE writer aborted")
        buffer.extend(chunk)
        if len(buffer) >= _COALESCE_CHUNK_BYTES:
            await queue.put(bytes(buffer))
            buffer.clear()

    async with build_settings_scope(reader_conn, extra_settings=spec.extra_settings):
        await reader_conn.copy_from_query(spec.select_sql, output=_on_chunk, format="binary")
    if stop_event.is_set():
        raise _PeerStreamAbortedError("COPY FREEZE writer aborted")
    if buffer:
        await queue.put(bytes(buffer))
        buffer.clear()


async def _queue_byte_iterator(queue: asyncio.Queue[bytes | object]) -> AsyncIterator[bytes]:
    while True:
        item = await queue.get()
        if item is _STREAM_DONE:
            return
        if item is _STREAM_ABORT:
            raise _PeerStreamAbortedError("COPY FREEZE reader aborted")
        assert isinstance(item, bytes)
        yield item


async def _run_reader_streams(
    reader_conn: Any,
    snapshot_id: str,
    stream_specs: Sequence[GeoCopyStreamSpec],
    queues: Sequence[asyncio.Queue[bytes | object]],
    stop_event: asyncio.Event,
) -> None:
    has_completed_all = False
    try:
        async with reader_conn.transaction(isolation="repeatable_read", readonly=True):
            await reader_conn.execute(f"SET TRANSACTION SNAPSHOT '{snapshot_id}'")
            await disable_coordinator_timeouts(reader_conn)
            await reader_conn.execute("SET LOCAL client_connection_check_interval = '1s'")
            for spec, queue in zip(stream_specs, queues, strict=True):
                if stop_event.is_set():
                    raise _PeerStreamAbortedError("COPY FREEZE writer aborted")
                await _enqueue_coalesced_stream(reader_conn, spec, queue, stop_event)
                await queue.put(_STREAM_DONE)
            has_completed_all = True
    finally:
        stop_event.set()
        if not has_completed_all:
            _drain_and_abort_queues(queues)


async def _run_writer_streams(
    writer_conn: Any,
    target_schema: str,
    target_table: str,
    public_columns: Sequence[str],
    queues: Sequence[asyncio.Queue[bytes | object]],
    stop_event: asyncio.Event,
) -> int:
    qualified_target = f"{compact_identifier(target_schema)}.{compact_identifier(target_table)}"
    total_rows = 0
    try:
        async with writer_conn.transaction(isolation="repeatable_read"):
            await disable_coordinator_timeouts(writer_conn)
            await writer_conn.execute("SET LOCAL client_connection_check_interval = '1s'")
            await writer_conn.execute(f"LOCK TABLE ONLY {qualified_target} IN ACCESS EXCLUSIVE MODE NOWAIT")
            await writer_conn.execute(f"TRUNCATE ONLY {qualified_target}")
            for queue in queues:
                status = await writer_conn.copy_to_table(
                    target_table,
                    schema_name=target_schema,
                    columns=public_columns,
                    source=_queue_byte_iterator(queue),
                    format="binary",
                    freeze=True,
                )
                total_rows += int(status.removeprefix("COPY "))
    finally:
        stop_event.set()
        for queue in queues:
            while not queue.empty():
                with suppress(asyncio.QueueEmpty):
                    queue.get_nowait()
    return total_rows


async def _abort_stream_tasks(tasks_and_conns: Sequence[tuple[asyncio.Task[Any], Any]]) -> None:
    for task, worker_conn in tasks_and_conns:
        if not task.done():
            task.cancel()
            if callable(getattr(worker_conn, "terminate", None)):
                with suppress(BaseException):
                    worker_conn.terminate()
    for task, _worker_conn in tasks_and_conns:
        with suppress(BaseException):
            await task


def _task_failure(task: asyncio.Task[Any], label: str) -> BaseException | None:
    if not task.done():
        return None
    if task.cancelled():
        return RuntimeError(f"COPY FREEZE {label} task was cancelled unexpectedly")
    return task.exception()


def _select_root_stream_error(reader_task: asyncio.Task[Any], writer_task: asyncio.Task[Any]) -> BaseException | None:
    reader_err = _task_failure(reader_task, "reader")
    writer_err = _task_failure(writer_task, "writer")
    if reader_err is not None and not isinstance(reader_err, _PeerStreamAbortedError):
        return reader_err
    if writer_err is not None and not isinstance(writer_err, _PeerStreamAbortedError):
        return writer_err
    return reader_err or writer_err


async def _run_dual_worker_copy_freeze(
    pool: Any,
    snapshot_id: str,
    target_schema: str,
    target_table: str,
    public_columns: Sequence[str],
    stream_specs: Sequence[GeoCopyStreamSpec],
) -> int:
    queues = [asyncio.Queue(_QUEUE_MAX_CHUNKS) for _ in stream_specs]
    stop_event = asyncio.Event()
    async with pool.acquire() as reader_conn, pool.acquire() as writer_conn:
        reader_task = asyncio.create_task(
            _run_reader_streams(reader_conn, snapshot_id, stream_specs, queues, stop_event)
        )
        writer_task = asyncio.create_task(
            _run_writer_streams(writer_conn, target_schema, target_table, public_columns, queues, stop_event)
        )
        try:
            while not (reader_task.done() and writer_task.done()):
                pending_set = {task for task in (reader_task, writer_task) if not task.done()}
                await asyncio.wait(pending_set, return_when=asyncio.FIRST_COMPLETED)
                root_error = _select_root_stream_error(reader_task, writer_task)
                if root_error is not None:
                    raise root_error
            root_error = _select_root_stream_error(reader_task, writer_task)
            if root_error is not None:
                raise root_error
            return writer_task.result()
        except BaseException:
            await drain_operation(
                _abort_stream_tasks(((reader_task, reader_conn), (writer_task, writer_conn))),
                preserve_cancellation=True,
            )
            raise


async def resolve_qualified_target_name(connection: Any, qualified_table: str) -> tuple[str, str]:
    """Resolve (schema_name, table_name) from a qualified SQL table identifier via pg_catalog."""
    row = await connection.fetchrow(
        "SELECT n.nspname AS schema_name, c.relname AS table_name "
        "FROM pg_catalog.pg_class c "
        "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
        "WHERE c.oid = to_regclass($1::text)",
        _strip_only_prefix(qualified_table),
    )
    if row is None:
        raise RuntimeError(f"Target relation not found for COPY FREEZE: {qualified_table}")
    return str(row["schema_name"]), str(row["table_name"])


async def _try_dual_worker_copy_freeze(
    connection: Any,
    target_schema: str,
    target_table: str,
    public_columns: Sequence[str],
    stream_specs: Sequence[GeoCopyStreamSpec],
    *,
    input_lock_tables: Sequence[str],
) -> int | None:
    if not await _can_use_copy_freeze_stream(connection, input_lock_tables):
        return None
    pool_factory = current_worker_pool_factory()
    assert pool_factory is not None
    # Only commit if the current phase assigned an XID (e.g., pending DDL); otherwise preserve already-locked snapshots.
    if await connection.fetchval("SELECT pg_catalog.pg_current_xact_id_if_assigned() IS NOT NULL"):
        if not await commit_phase_delta(connection):
            return None
    await disable_coordinator_timeouts(connection)
    lock_list = [_strip_only_prefix(name) for name in dict.fromkeys(input_lock_tables) if name]
    if lock_list:
        await connection.execute(f"LOCK TABLE {', '.join(lock_list)} IN ACCESS SHARE MODE")
    if await connection.fetchval("SELECT pg_catalog.pg_current_xact_id_if_assigned() IS NULL") is not True:
        return None
    snapshot_id = str(await connection.fetchval("SELECT pg_catalog.pg_export_snapshot()") or "")
    if not _SNAPSHOT_ID_RE.fullmatch(snapshot_id):
        raise RuntimeError(f"Invalid PostgreSQL exported snapshot identifier: {snapshot_id!r}")
    async with pool_factory(max_workers=2) as pool:
        if clamped_pool_workers(2, pool) < 2:
            return None
        copied_rows = await _run_dual_worker_copy_freeze(
            pool, snapshot_id, target_schema, target_table, public_columns, stream_specs
        )
    from process.network_geo_search_parallel import record_snapshot_ref_generations

    await record_snapshot_ref_generations(connection)
    await commit_phase(connection)
    return copied_rows


async def _populate_target_insert_fallback(
    connection: Any,
    target_schema: str,
    target_table: str,
    public_columns: Sequence[str],
    stream_specs: Sequence[GeoCopyStreamSpec],
) -> int:
    qualified_target = f"{compact_identifier(target_schema)}.{compact_identifier(target_table)}"
    cols_sql = ", ".join(compact_identifier(col) for col in public_columns)
    await connection.execute(f"TRUNCATE ONLY {qualified_target}")
    total_rows = 0
    for spec in stream_specs:
        async with optional_build_settings_scope(connection, extra_settings=spec.extra_settings):
            status = await connection.execute(f"INSERT INTO {qualified_target} ({cols_sql})\n{spec.select_sql}")
        total_rows += int(status.removeprefix("INSERT 0 "))
    from process.network_geo_search_parallel import record_snapshot_ref_generations

    await record_snapshot_ref_generations(connection)
    return total_rows


async def populate_geo_target_copy_freeze(
    connection: Any,
    target_schema: str,
    target_table: str,
    public_columns: Sequence[str],
    stream_specs: Sequence[GeoCopyStreamSpec],
    *,
    input_lock_tables: Sequence[str],
    log_label: str,
) -> int:
    """Populate pre-constrained network_geo_search via dual-worker COPY FREEZE or ordered INSERT fallback."""
    started = time.monotonic()
    copied_rows = await _try_dual_worker_copy_freeze(
        connection,
        target_schema,
        target_table,
        public_columns,
        stream_specs,
        input_lock_tables=input_lock_tables,
    )
    is_copy_freeze = copied_rows is not None
    if copied_rows is None:
        copied_rows = await _populate_target_insert_fallback(
            connection, target_schema, target_table, public_columns, stream_specs
        )
    log_substep_elapsed(
        log_label,
        time.monotonic() - started,
        metrics={"copy_freeze": int(is_copy_freeze), "streams": len(stream_specs), "rows": copied_rows},
    )
    return copied_rows

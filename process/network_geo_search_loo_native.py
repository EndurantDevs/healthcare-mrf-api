# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Native Rust streaming binary-COPY LOO shard scorer for parallel geo-search builds."""

from __future__ import annotations

import asyncio
import contextlib
import importlib
from collections.abc import AsyncIterator, Sequence
from dataclasses import dataclass, field
from typing import Any

import asyncpg

from process.network_phase_transactions import disable_coordinator_timeouts
from process.uhc_flex_practitioner_async_safety import drain_operation

_NATIVE_LOO_CONTRACT_VERSION = 2
_PGCOPY_HEADER = b"PGCOPY\n\xff\r\n\x00\x00\x00\x00\x00\x00\x00\x00\x00"
_PGCOPY_TRAILER = b"\xff\xff"
_COPY_BATCH_BYTES = 512 * 1024
_COPY_CANCEL_GRACE_SECONDS = 1.0
_ROLLBACK_GRACE_SECONDS = 1.0
_OUTPUT_CHUNK_BYTES = 4 * 1024 * 1024
_MAX_SHARD_OUTPUT_BYTES = 64 * 1024 * 1024
_LOO_OUTPUT_COLUMNS: tuple[str, ...] = ("location_key", "network_scores", "max_network_score")


@dataclass(frozen=True, slots=True)
class NativeLooShardContext:
    """Shared context for running native LOO scoring shards across workers."""

    lookup: Any
    schema_name: str
    loo_table_name: str
    loo_table: str
    staged_table: str
    setup_sql: str
    query_params: tuple[Any, ...]
    forbid_legacy_null_logits: bool
    fallback_counts: list[int] = field(default_factory=lambda: [0])


def _native_loo_lookup_cls():
    """Return the native LooScoreLookup class when the wheel matches the current contract version."""
    try:
        native_module = importlib.import_module("ptg2_address_canon")
    except ImportError:
        return None
    lookup_cls = getattr(native_module, "LooScoreLookup", None)
    if lookup_cls is None:
        return None
    version_fn = getattr(lookup_cls, "contract_version", None)
    if not callable(version_fn):
        return None
    try:
        if int(version_fn()) != _NATIVE_LOO_CONTRACT_VERSION:
            return None
    except TypeError, ValueError:
        return None
    return lookup_cls


def _has_reserved_parent_key(mapping) -> bool:
    return any(isinstance(key, str) and key.startswith("_") for key in mapping)


def build_native_loo_lookup(loo_plan):
    """Build an immutable native LooScoreLookup from a resolved _LooScorePlan, or None if unavailable."""
    lookup_cls = _native_loo_lookup_cls()
    if lookup_cls is None:
        return None
    direct_map = loo_plan.direct_networks_by_parent or {}
    fallback_map = loo_plan.fallback_networks_by_parent or {}
    if _has_reserved_parent_key(direct_map) or _has_reserved_parent_key(fallback_map):
        return None
    try:
        direct_entries = [
            (parent_key, sorted({int(nid) for nid in ids})) for parent_key, ids in sorted(direct_map.items()) if ids
        ]
        fallback_entries = [
            (parent_key, sorted({int(nid) for nid in ids})) for parent_key, ids in sorted(fallback_map.items()) if ids
        ]
        if not direct_entries and not fallback_entries and not getattr(loo_plan, "has_inline_logits", False):
            return None
        return lookup_cls(direct_entries, fallback_entries)
    except TypeError, ValueError, OverflowError:
        return None


def staged_loo_copy_query_sql(staged_table: str, ctid_clause: str) -> str:
    """Render the unfiltered 9-column binary COPY query for one ctid shard of staged."""
    where_clause = f" WHERE {ctid_clause}" if ctid_clause else ""
    return (
        "SELECT "
        "g.location_key::text, "
        "g.canonical_network_ids::integer[], "
        "g.confidence_score::integer, "
        "(CASE LOWER(COALESCE(g.address_precision, '')) "
        "WHEN 'unknown' THEN 0 WHEN 'city_zip' THEN 1 ELSE 2 END)::smallint, "
        "((COALESCE(g._loo_address_source_mask, 0) & 20) <> 0 "
        "OR (LOWER(COALESCE(g._loo_type, '')) = 'primary' "
        "AND (COALESCE(g._loo_address_source_mask, 0) & 1) <> 0))::boolean, "
        "(COALESCE(g._loo_distinct_payer_count, 0) <= 1)::boolean, "
        "g._loo_global_logit::real, "
        "(g._loo_building_key IS NOT NULL)::boolean, "
        "g._loo_payer_positive_logits::jsonb "
        f"FROM ONLY {staged_table} AS g{where_clause}"
    )


def _parse_copy_row_count(status: object) -> int:
    if not isinstance(status, str) or not status.startswith("COPY "):
        raise RuntimeError(f"Unexpected PostgreSQL COPY status tag: {status!r}")
    tail = status.removeprefix("COPY ").strip()
    if not tail.isdigit():
        raise RuntimeError(f"Unexpected PostgreSQL COPY status tag: {status!r}")
    return int(tail)


def _terminate_worker_conn(worker_conn) -> None:
    """Terminate a worker connection without raising InterfaceError on an already-detached proxy."""
    with contextlib.suppress(asyncpg.InterfaceError, asyncpg.PostgresError, OSError):
        worker_conn.terminate()


def _should_rollback_worker(worker_conn) -> bool:
    """Return True when worker_conn is still attached, open, and inside a transaction."""
    try:
        if hasattr(worker_conn, "is_closed") and worker_conn.is_closed():
            return False
        if hasattr(worker_conn, "is_in_transaction"):
            return bool(worker_conn.is_in_transaction())
        return True
    except asyncpg.InterfaceError, asyncpg.PostgresError, OSError:
        return False


async def _await_task_suppressed(task: asyncio.Task[Any]) -> None:
    with contextlib.suppress(BaseException):
        await task


async def _rollback_or_terminate_worker(worker_conn, tx, *, interrupted_copy: bool) -> None:
    """Terminate on interrupted COPY or run a bounded rollback with terminate fallback."""
    if interrupted_copy:
        _terminate_worker_conn(worker_conn)
        return
    if not _should_rollback_worker(worker_conn):
        return
    rollback_task = asyncio.create_task(tx.rollback())
    try:
        await asyncio.wait_for(asyncio.shield(rollback_task), timeout=_ROLLBACK_GRACE_SECONDS)
    except TimeoutError:
        _terminate_worker_conn(worker_conn)
        rollback_task.cancel()
        with contextlib.suppress(BaseException):
            await rollback_task
    except asyncpg.InterfaceError, asyncpg.PostgresError, OSError:
        _terminate_worker_conn(worker_conn)


class _LooShardCopyConsumer:
    """Batch binary COPY chunks off the event loop into a per-shard Rust LooShardScorer."""

    def __init__(self, scorer, error_event: asyncio.Event) -> None:
        self._scorer = scorer
        self._error_event = error_event
        self._buffer = bytearray()
        self._in_flight: asyncio.Task[bool] | None = None
        self._error: BaseException | None = None

    def _on_task_done(self, task: asyncio.Task[bool]) -> None:
        if task.cancelled():
            return
        exc = task.exception()
        if exc is not None and self._error is None:
            self._error = exc
            self._error_event.set()

    def _raise_if_failed(self) -> None:
        if self._error is not None:
            raise self._error

    async def _await_in_flight(self) -> None:
        if self._in_flight is None:
            return
        task = self._in_flight
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            raise
        except BaseException as exc:
            if self._error is None:
                self._error = exc
                self._error_event.set()
            raise
        finally:
            if task.done():
                self._in_flight = None

    async def _flush_buffer(self) -> None:
        await self._await_in_flight()
        self._raise_if_failed()
        if not self._buffer:
            return
        payload = bytes(self._buffer)
        self._buffer.clear()
        task = asyncio.create_task(asyncio.to_thread(self._scorer.feed_staged_copy_bytes, payload))
        task.add_done_callback(self._on_task_done)
        self._in_flight = task

    async def write(self, chunk: bytes) -> None:
        """Buffer incoming COPY bytes and dispatch off-loop scoring once the batch threshold is met."""
        if self._error is not None:
            return
        self._buffer.extend(chunk)
        if len(self._buffer) >= _COPY_BATCH_BYTES:
            await self._flush_buffer()

    async def finish(self) -> None:
        """Flush any buffered tail bytes and await the final off-loop scoring batch."""
        await self._flush_buffer()
        await self._await_in_flight()
        self._raise_if_failed()

    async def close(self) -> None:
        """Drain any active off-loop scoring thread so native memory is never touched after unwind."""
        self._buffer.clear()
        task = self._in_flight
        if task is not None:
            await drain_operation(_await_task_suppressed(task), preserve_cancellation=True)
            if task.done():
                self._in_flight = None


async def _abort_copy_task(worker_conn, copy_task: asyncio.Task[str]) -> None:
    """Cancel an in-flight copy_from_query with bounded grace and terminate fallback."""
    if copy_task.done():
        with contextlib.suppress(BaseException):
            copy_task.result()
        return
    copy_task.cancel()
    try:
        await asyncio.wait_for(asyncio.shield(copy_task), timeout=_COPY_CANCEL_GRACE_SECONDS)
    except TimeoutError:
        _terminate_worker_conn(worker_conn)
        with contextlib.suppress(BaseException):
            await copy_task
    except asyncio.CancelledError:
        current = asyncio.current_task()
        if current is not None and current.cancelling() > 0:
            raise
        with contextlib.suppress(BaseException):
            await copy_task
    except Exception:
        with contextlib.suppress(BaseException):
            await copy_task


async def _stream_staged_shard_to_scorer(worker_conn, query: str, scorer) -> int:
    """Stream one ctid shard via binary COPY into scorer, returning PostgreSQL's COPY OUT row count."""
    error_event = asyncio.Event()
    consumer = _LooShardCopyConsumer(scorer, error_event)
    copy_task = asyncio.create_task(worker_conn.copy_from_query(query, output=consumer.write, format="binary"))
    error_waiter = asyncio.create_task(error_event.wait())
    try:
        done, _pending = await asyncio.wait((copy_task, error_waiter), return_when=asyncio.FIRST_COMPLETED)
        if error_waiter in done and not copy_task.done():
            await drain_operation(_abort_copy_task(worker_conn, copy_task), preserve_cancellation=True)
            await drain_operation(consumer.close(), preserve_cancellation=True)
            consumer._raise_if_failed()
        status = await copy_task
        await consumer.finish()
        return _parse_copy_row_count(status)
    except BaseException:
        try:
            await drain_operation(_abort_copy_task(worker_conn, copy_task), preserve_cancellation=True)
        finally:
            await drain_operation(consumer.close(), preserve_cancellation=True)
        raise
    finally:
        if not error_waiter.done():
            error_waiter.cancel()
        await asyncio.gather(error_waiter, return_exceptions=True)


async def _iter_binary_copy_stream(tuple_chunks: Sequence[bytes]) -> AsyncIterator[bytes]:
    yield _PGCOPY_HEADER
    for chunk in tuple_chunks:
        if chunk:
            yield chunk
    yield _PGCOPY_TRAILER


async def _prepare_native_shard_session(worker_conn, snapshot_id: str | None, context: NativeLooShardContext) -> None:
    if snapshot_id is not None:
        await worker_conn.execute(f"SET TRANSACTION SNAPSHOT '{snapshot_id}'")
    await disable_coordinator_timeouts(worker_conn)
    await worker_conn.execute(f"LOCK TABLE ONLY {context.staged_table} IN ACCESS SHARE MODE NOWAIT")
    await worker_conn.execute(f"LOCK TABLE ONLY {context.loo_table} IN ROW EXCLUSIVE MODE NOWAIT")
    await worker_conn.execute("SET LOCAL work_mem = '256MB'")
    await worker_conn.execute("SET LOCAL jit = off")
    await worker_conn.execute("SET LOCAL max_parallel_workers_per_gather = 0")
    await worker_conn.execute("SET LOCAL client_connection_check_interval = '1s'")


async def _execute_sql_fallback_in_tx(worker_conn, fallback_sql: str, context: NativeLooShardContext) -> int:
    await worker_conn.execute("SET LOCAL work_mem = '512MB'")
    if context.setup_sql:
        await worker_conn.execute("SET LOCAL random_page_cost = 1.1")
        await worker_conn.execute(context.setup_sql)
    status = (
        await worker_conn.execute(fallback_sql, *context.query_params)
        if context.query_params
        else await worker_conn.execute(fallback_sql)
    )
    tail = status.rsplit(" ", 1)[-1] if isinstance(status, str) else ""
    return int(tail) if tail.isdigit() else 0


async def _copy_native_loo_chunks(
    worker_conn, chunks: Sequence[bytes], emitted_rows: int, context: NativeLooShardContext
) -> None:
    if emitted_rows <= 0:
        return
    copy_in_status = await worker_conn.copy_to_table(
        context.loo_table_name,
        schema_name=context.schema_name,
        columns=_LOO_OUTPUT_COLUMNS,
        source=_iter_binary_copy_stream(chunks),
        format="binary",
    )
    copied_rows = _parse_copy_row_count(copy_in_status)
    if copied_rows != emitted_rows:
        raise RuntimeError(f"Native LOO COPY IN accounting mismatch: PG={copied_rows}, native={emitted_rows}")


async def execute_native_loo_shard_tx(
    worker_conn,
    ctid_clause: str,
    fallback_sql: str,
    *,
    snapshot_id: str | None,
    context: NativeLooShardContext,
) -> tuple[int, int, bool]:
    """Score one disjoint ctid shard in Rust via binary COPY, falling back cleanly to SQL if needed."""
    scorer = context.lookup.new_shard_scorer(
        forbid_legacy_null_logits=context.forbid_legacy_null_logits,
        max_chunk_bytes=_OUTPUT_CHUNK_BYTES,
        max_total_output_bytes=_MAX_SHARD_OUTPUT_BYTES,
    )
    tx = worker_conn.transaction(isolation="repeatable_read")
    await tx.start()
    is_in_copy = False
    try:
        await _prepare_native_shard_session(worker_conn, snapshot_id, context)
        query = staged_loo_copy_query_sql(context.staged_table, ctid_clause)
        is_in_copy = True
        copy_out_rows = await _stream_staged_shard_to_scorer(worker_conn, query, scorer)
        is_in_copy = False
        chunks, scanned_rows, emitted_rows, fallback_to_sql = await drain_operation(
            asyncio.to_thread(scorer.finish_shard), preserve_cancellation=True
        )
        if copy_out_rows != int(scanned_rows):
            raise RuntimeError(f"Native LOO COPY OUT accounting mismatch: PG={copy_out_rows}, native={scanned_rows}")
        if fallback_to_sql:
            inserted = await _execute_sql_fallback_in_tx(worker_conn, fallback_sql, context)
            await tx.commit()
            return int(scanned_rows), inserted, True
        is_in_copy = True
        await _copy_native_loo_chunks(worker_conn, chunks, int(emitted_rows), context)
        is_in_copy = False
        await tx.commit()
        return int(scanned_rows), int(emitted_rows), False
    except BaseException:
        await drain_operation(
            _rollback_or_terminate_worker(worker_conn, tx, interrupted_copy=is_in_copy),
            preserve_cancellation=True,
        )
        raise

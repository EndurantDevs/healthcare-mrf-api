# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Parallel Stage 7A v2 bucket compilation and concurrent binary COPY for factored candidates."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from collections.abc import AsyncIterable, Sequence
from dataclasses import dataclass
from uuid import UUID

import asyncpg

from process.network_address_projection import _identifier
from process.network_compact_layout import is_independent_network_candidate
from process.network_ctid_waves import is_transaction_read_only
from process.network_phase_transactions import (
    can_commit_phase,
    commit_phase_delta,
    current_worker_pool_factory,
    disable_coordinator_timeouts,
    is_live_asyncpg_connection,
    register_phase_rollback_cleanup,
)
from process.network_worker_resources import scaled_worker_count
from process.registry_network_import_progress import log_substep_elapsed
from process.registry_typed_membership_parity import is_typed_candidate
from process.uhc_flex_practitioner_async_safety import drain_operation

_LOGGER = logging.getLogger(__name__)
_V2_BUCKET_COUNT = 64
_V2_COPY_WORKERS = scaled_worker_count(2, cpu_divisor=3, minimum=2, maximum=4)
_V2_COMPILE_CONCURRENCY = scaled_worker_count(4, cpu_divisor=1.5, minimum=4, maximum=8)
_MIN_PARALLEL_BUCKETS = 2
_V2_COPY_CHUNK_BYTES = 16 * 1024 * 1024
_DOMAIN = b"network-office-slice-v1\0"
_PGCOPY_HEADER = b"PGCOPY\n\xff\r\n\x00\x00\x00\x00\x00\x00\x00\x00\x00"
_PGCOPY_TRAILER = b"\xff\xff"
_COPY_CANCEL_GRACE_SECONDS = 1.0
_WORKER_ROLLBACK_TIMEOUT_SECONDS = 1.0
_CLEANUP_DROP_TIMEOUT_SECONDS = 5.0
_DICT_COLUMNS = ("office_id", "location_key", "network_ids")
_REF_COLUMNS = (
    "network_id",
    "office_bucket",
    "artifact_candidate_id",
    "slice_id",
    "row_count",
    "content_sha256",
    "office_ids",
)


class SliceTableRollbackGuard:
    """Disarmable post-rollback cleanup dropping pre-committed parallel v2 slice tables."""

    def __init__(self, connection, schema_name: str) -> None:
        self._connection = connection
        self._schema_name = schema_name
        self._is_armed = True

    def disarm(self) -> None:
        """Disable rollback cleanup once preparation hands off completed outputs before unlock."""
        self._is_armed = False

    async def cleanup(self) -> None:
        """Drop pre-committed v2 slice tables on the idle locked coordinator after rollback."""
        if not self._is_armed:
            return
        self._is_armed = False
        if not _is_idle_open_connection(self._connection):
            _LOGGER.warning(
                "Skipping pre-committed v2 slice table cleanup for schema %s: coordinator connection unavailable",
                self._schema_name,
            )
            return
        schema = _identifier(self._schema_name)
        try:
            await asyncio.wait_for(
                self._connection.execute(
                    f"DROP TABLE IF EXISTS {schema}.network_slice_ref, {schema}.network_office_dict"
                ),
                timeout=_CLEANUP_DROP_TIMEOUT_SECONDS,
            )
        except Exception:
            _LOGGER.warning(
                "Pre-committed v2 slice table rollback cleanup failed for schema %s; next attempt will drop them",
                self._schema_name,
                exc_info=True,
            )


@dataclass(slots=True)
class _ParallelV2WorkerState:
    """Shared coordination state for parallel Stage 7A bucket compile and COPY workers."""

    schema_name: str
    quoted_schema: str
    candidate_bytes: bytes
    hasher: object
    compile_semaphore: asyncio.Semaphore
    queue: asyncio.Queue[int]
    completed_flags: list[bool]
    bucket_totals: list[tuple[int, int, int] | None]


@dataclass(frozen=True, slots=True)
class _PersistentTableWorkerSpec:
    """Target table, COPY columns, chunk queue, and count slot for one persistent COPY worker."""

    table_name: str
    columns: tuple[str, ...]
    chunk_queue: asyncio.Queue[Sequence[bytes] | None]
    copied_counts: list[int]
    worker_idx: int
    is_sole_writer: bool = False


def can_compile_v2_slices_parallel(hasher) -> bool:
    """Return True when the native NetworkSliceRefHasher exposes concurrent raw bucket compilation."""
    return (
        hasher is not None
        and hasattr(hasher, "compile_v2_bucket_raw")
        and hasattr(hasher, "v2_bucket_edge_counts")
        and hasattr(hasher, "release_v2_factored")
    )


def _is_idle_open_connection(connection) -> bool:
    try:
        return not connection.is_closed() and not connection.is_in_transaction()
    except asyncpg.InterfaceError, AttributeError:
        return False


def _should_rollback_worker(worker_conn) -> bool:
    try:
        return not worker_conn.is_closed() and worker_conn.is_in_transaction()
    except asyncpg.InterfaceError, AttributeError:
        return False


def _terminate_worker_conn(worker_conn) -> None:
    with contextlib.suppress(asyncpg.InterfaceError, AttributeError):
        worker_conn.terminate()


def _clamped_pool_workers(requested_workers: int, pool) -> int:
    workers = max(1, int(requested_workers))
    getter = getattr(pool, "get_max_size", None)
    if callable(getter):
        pool_max = getter()
        if type(pool_max) is int and pool_max > 0:
            workers = min(workers, pool_max)
    return workers


def _parse_copy_row_count(status: object) -> int:
    if not isinstance(status, str) or not status.startswith("COPY "):
        raise RuntimeError(f"Unexpected PostgreSQL COPY status tag: {status!r}")
    tail = status.removeprefix("COPY ")
    if not tail.isdigit():
        raise RuntimeError(f"Unexpected PostgreSQL COPY status tag: {status!r}")
    return int(tail)


async def _wrap_raw_copy_chunks(chunks: Sequence[bytes] | AsyncIterable[bytes]):
    yield _PGCOPY_HEADER
    if isinstance(chunks, AsyncIterable):
        async for chunk in chunks:
            if chunk:
                yield chunk
    else:
        for chunk in chunks:
            if chunk:
                yield chunk
    yield _PGCOPY_TRAILER


async def _iter_queued_chunks(
    initial_batches: list[Sequence[bytes]], chunk_queue: asyncio.Queue[Sequence[bytes] | None]
) -> AsyncIterable[bytes]:
    pending_chunks: Sequence[bytes] = initial_batches.pop()
    while True:
        for chunk in pending_chunks:
            if chunk:
                yield chunk
        chunk = b""
        pending_chunks = ()
        next_chunks = await chunk_queue.get()
        if next_chunks is None:
            return
        pending_chunks = next_chunks
        next_chunks = None


async def _rollback_or_terminate_worker(worker_conn) -> None:
    """Run a bounded rollback on an open worker transaction, falling back to termination."""
    if not _should_rollback_worker(worker_conn):
        return

    async def _finish() -> None:
        try:
            await asyncio.wait_for(worker_conn.execute("ROLLBACK"), timeout=_WORKER_ROLLBACK_TIMEOUT_SECONDS)
        except Exception:
            _terminate_worker_conn(worker_conn)

    await drain_operation(_finish(), preserve_cancellation=True)


async def _cancel_and_drain_tasks(tasks: Sequence[asyncio.Task[object]]) -> None:
    async def _finish() -> None:
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    await drain_operation(_finish(), preserve_cancellation=True)


async def _await_task_suppressed(task: asyncio.Task[object]) -> None:
    with contextlib.suppress(BaseException):
        await task


async def _drain_compile_task(compile_task: asyncio.Task[object] | None) -> None:
    if compile_task is None:
        return
    await drain_operation(_await_task_suppressed(compile_task), preserve_cancellation=True)


async def precreate_parallel_v2_slice_tables(
    connection, copy_target, candidate, prepared_work
) -> SliceTableRollbackGuard | None:
    """Pre-create and commit empty v2 slice tables before _prepare_slices locks inputs, or return None."""
    from process.network_factored_membership import PreparedFactoredSlices, is_factored_membership_candidate
    from process.network_membership_slices import _create_slice_relations

    if (
        connection is None
        or copy_target is None
        or not isinstance(prepared_work, tuple)
        or len(prepared_work) != 2
        or not isinstance(prepared_work[0], PreparedFactoredSlices)
    ):
        return None
    hasher = prepared_work[0].accumulator
    if (
        not can_compile_v2_slices_parallel(hasher)
        or not is_independent_network_candidate(candidate)
        or not is_factored_membership_candidate(candidate)
        or current_worker_pool_factory() is None
        or not can_commit_phase(connection)
        or copy_target.schema_name.startswith("pg_temp")
        or await is_transaction_read_only(connection)
    ):
        return None
    try:
        edge_counts = hasher.v2_bucket_edge_counts()
    except ValueError:
        return None
    if len(edge_counts) != _V2_BUCKET_COUNT or sum(1 for count in edge_counts if count > 0) < _MIN_PARALLEL_BUCKETS:
        return None
    schema = _identifier(copy_target.schema_name)
    guard = SliceTableRollbackGuard(connection, copy_target.schema_name)
    register_phase_rollback_cleanup(connection, guard.cleanup)
    await _create_slice_relations(connection, schema, typed=is_typed_candidate(candidate), independent=True)
    if not await commit_phase_delta(connection):
        guard.disarm()
        await connection.execute(f"DROP TABLE IF EXISTS {schema}.network_slice_ref, {schema}.network_office_dict")
        return None
    prepared_work[0].is_precreated_parallel_v2 = True
    return guard


async def _abort_copy_task(worker_conn, copy_task: asyncio.Task[object]) -> None:
    """Cancel an in-flight copy_to_table with bounded grace and always terminate the interrupted connection."""
    if not copy_task.done():
        copy_task.cancel()
        try:
            await asyncio.wait_for(asyncio.shield(copy_task), timeout=_COPY_CANCEL_GRACE_SECONDS)
        except TimeoutError:
            _terminate_worker_conn(worker_conn)
            with contextlib.suppress(BaseException):
                await asyncio.wait_for(asyncio.shield(copy_task), timeout=_COPY_CANCEL_GRACE_SECONDS)
            return
        except BaseException:
            with contextlib.suppress(BaseException):
                await copy_task
    else:
        with contextlib.suppress(BaseException):
            copy_task.result()
    # Never return an interrupted or errored binary COPY connection to the pool.
    _terminate_worker_conn(worker_conn)


async def _copy_one_raw_table(
    worker_conn,
    schema_name: str,
    table_name: str,
    columns: tuple[str, ...],
    chunks: Sequence[bytes] | AsyncIterable[bytes],
    *,
    should_freeze: bool = False,
) -> int:
    """Stream raw binary COPY chunks while racing against connection termination under backpressure."""
    terminated_event = asyncio.Event()
    has_listener = hasattr(worker_conn, "add_termination_listener") and hasattr(
        worker_conn, "remove_termination_listener"
    )

    def _on_terminated(_conn) -> None:
        terminated_event.set()

    if has_listener:
        worker_conn.add_termination_listener(_on_terminated)
    copy_kwargs = {"freeze": True} if should_freeze and is_live_asyncpg_connection(worker_conn) else {}
    copy_task: asyncio.Task[object] = asyncio.create_task(
        worker_conn.copy_to_table(
            table_name,
            schema_name=schema_name,
            columns=columns,
            source=_wrap_raw_copy_chunks(chunks),
            format="binary",
            **copy_kwargs,
        )
    )
    term_waiter: asyncio.Task[bool] = asyncio.create_task(terminated_event.wait())
    try:
        done_tasks, _pending = await asyncio.wait((copy_task, term_waiter), return_when=asyncio.FIRST_COMPLETED)
        if term_waiter in done_tasks and not copy_task.done():
            raise asyncpg.ConnectionDoesNotExistError("Worker connection terminated during binary COPY")
        status = copy_task.result()
    except BaseException:
        await drain_operation(_abort_copy_task(worker_conn, copy_task), preserve_cancellation=True)
        raise
    finally:
        if not term_waiter.done():
            term_waiter.cancel()
        await asyncio.gather(term_waiter, return_exceptions=True)
        if has_listener:
            with contextlib.suppress(asyncpg.InterfaceError, AttributeError):
                worker_conn.remove_termination_listener(_on_terminated)
    return _parse_copy_row_count(status)


async def _compile_bucket_off_loop(state: _ParallelV2WorkerState, bucket_idx: int):
    """Compile one bucket off the event loop under the concurrency cap, always draining on cancel."""
    async with state.compile_semaphore:
        compile_task: asyncio.Task[object] = asyncio.create_task(
            asyncio.to_thread(
                state.hasher.compile_v2_bucket_raw,
                bucket_idx,
                _DOMAIN,
                state.candidate_bytes,
                _V2_COPY_CHUNK_BYTES,
            )
        )
        try:
            return await asyncio.shield(compile_task)
        except BaseException:
            await _drain_compile_task(compile_task)
            raise


async def _run_single_slice_worker(pool, state: _ParallelV2WorkerState, copied_totals: list[int]) -> None:
    """Fallback single-worker path locking both output tables and copying buckets sequentially."""
    from process.network_membership_slices import NetworkMembershipSliceError

    async with pool.acquire() as worker_conn:
        try:
            await worker_conn.execute("BEGIN ISOLATION LEVEL READ COMMITTED")
            await disable_coordinator_timeouts(worker_conn)
            await worker_conn.execute("SET LOCAL client_connection_check_interval = '1s'")
            await worker_conn.execute(
                f"LOCK TABLE ONLY {state.quoted_schema}.network_office_dict, "
                f"ONLY {state.quoted_schema}.network_slice_ref IN ACCESS EXCLUSIVE MODE NOWAIT"
            )
            await worker_conn.execute(
                f"TRUNCATE ONLY {state.quoted_schema}.network_office_dict, ONLY {state.quoted_schema}.network_slice_ref"
            )
            while True:
                try:
                    bucket_idx = state.queue.get_nowait()
                except asyncio.QueueEmpty:
                    break
                dict_chunks, ref_chunks, dict_rows, bucket_slices, bucket_edges = await _compile_bucket_off_loop(
                    state, bucket_idx
                )
                copied_dict = (
                    await _copy_one_raw_table(
                        worker_conn,
                        state.schema_name,
                        "network_office_dict",
                        _DICT_COLUMNS,
                        dict_chunks,
                        should_freeze=True,
                    )
                    if dict_chunks
                    else 0
                )
                dict_chunks = ()
                copied_refs = (
                    await _copy_one_raw_table(
                        worker_conn,
                        state.schema_name,
                        "network_slice_ref",
                        _REF_COLUMNS,
                        ref_chunks,
                        should_freeze=True,
                    )
                    if ref_chunks
                    else 0
                )
                ref_chunks = ()
                if copied_dict != int(dict_rows) or copied_refs != int(bucket_slices):
                    raise NetworkMembershipSliceError("Slice v2 parallel COPY row count differs")
                copied_totals[0] += copied_dict
                copied_totals[1] += copied_refs
                state.bucket_totals[bucket_idx] = (int(dict_rows), int(bucket_slices), int(bucket_edges))
                state.completed_flags[bucket_idx] = True
            await worker_conn.execute("COMMIT")
        except BaseException:
            await _rollback_or_terminate_worker(worker_conn)
            raise


async def _compile_and_enqueue_buckets(
    state: _ParallelV2WorkerState,
    dict_queue: asyncio.Queue[Sequence[bytes] | None],
    ref_queue: asyncio.Queue[Sequence[bytes] | None],
) -> None:
    """Compile LPT buckets off-loop and dispatch dict/ref chunks concurrently to persistent COPY queues."""
    while True:
        try:
            bucket_idx = state.queue.get_nowait()
        except asyncio.QueueEmpty:
            return
        dict_chunks, ref_chunks, dict_rows, bucket_slices, bucket_edges = await _compile_bucket_off_loop(
            state, bucket_idx
        )
        state.bucket_totals[bucket_idx] = (int(dict_rows), int(bucket_slices), int(bucket_edges))
        state.completed_flags[bucket_idx] = True
        enqueue_coros = []
        if dict_chunks:
            enqueue_coros.append(dict_queue.put(dict_chunks))
            dict_chunks = ()
        if ref_chunks:
            enqueue_coros.append(ref_queue.put(ref_chunks))
            ref_chunks = ()
        if enqueue_coros:
            await asyncio.gather(*enqueue_coros)


async def _produce_compiled_buckets(
    state: _ParallelV2WorkerState,
    dict_queue: asyncio.Queue[Sequence[bytes] | None],
    ref_queue: asyncio.Queue[Sequence[bytes] | None],
    *,
    compiler_count: int,
    dict_workers: int,
    ref_workers: int,
) -> None:
    """Run bounded bucket compiler coroutines and emit EOF sentinels once all buckets are compiled."""
    compilers = [
        asyncio.create_task(_compile_and_enqueue_buckets(state, dict_queue, ref_queue)) for _ in range(compiler_count)
    ]
    await _await_pipeline_tasks(compilers)
    for _ in range(dict_workers):
        await dict_queue.put(None)
    for _ in range(ref_workers):
        await ref_queue.put(None)


async def _run_persistent_table_worker(pool, state: _ParallelV2WorkerState, spec: _PersistentTableWorkerSpec) -> None:
    """Stream all assigned buckets for one table through a single persistent binary COPY transaction."""
    async with pool.acquire() as worker_conn:
        try:
            await worker_conn.execute("BEGIN ISOLATION LEVEL READ COMMITTED")
            await disable_coordinator_timeouts(worker_conn)
            await worker_conn.execute("SET LOCAL client_connection_check_interval = '1s'")
            if spec.is_sole_writer:
                await worker_conn.execute(
                    f"LOCK TABLE ONLY {state.quoted_schema}.{spec.table_name} IN ACCESS EXCLUSIVE MODE NOWAIT"
                )
                await worker_conn.execute(f"TRUNCATE ONLY {state.quoted_schema}.{spec.table_name}")
            else:
                await worker_conn.execute(
                    f"LOCK TABLE ONLY {state.quoted_schema}.{spec.table_name} IN ROW EXCLUSIVE MODE NOWAIT"
                )
            first_chunks = await spec.chunk_queue.get()
            if first_chunks is not None:
                initial_batches = [first_chunks]
                first_chunks = None
                freeze_kwargs = {"should_freeze": True} if spec.is_sole_writer else {}
                spec.copied_counts[spec.worker_idx] = await _copy_one_raw_table(
                    worker_conn,
                    state.schema_name,
                    spec.table_name,
                    spec.columns,
                    _iter_queued_chunks(initial_batches, spec.chunk_queue),
                    **freeze_kwargs,
                )
            await worker_conn.execute("COMMIT")
        except BaseException:
            await _rollback_or_terminate_worker(worker_conn)
            raise


async def _verify_committed_parallel_v2_outputs(
    pool,
    quoted_schema: str,
    candidate_id: str,
    *,
    expected_offices: int,
    expected_slices: int,
    expected_edges: int,
) -> int:
    """Verify committed dict and ref tables on a fresh REPEATABLE READ snapshot under coordinator locks."""
    from process.network_membership_slices import NetworkMembershipSliceError

    async with pool.acquire() as verify_conn:
        try:
            await verify_conn.execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
            await verify_conn.execute(
                f"LOCK TABLE ONLY {quoted_schema}.network_office_dict, "
                f"ONLY {quoted_schema}.network_slice_ref IN ACCESS SHARE MODE NOWAIT"
            )
            await disable_coordinator_timeouts(verify_conn)
            dict_count = int(
                await verify_conn.fetchval(f"SELECT count(*)::bigint FROM ONLY {quoted_schema}.network_office_dict")
                or 0
            )
            ref_counts = await verify_conn.fetchrow(
                "SELECT count(*)::bigint AS ref_rows, "
                "COALESCE(sum(row_count) FILTER (WHERE artifact_candidate_id=$1),0)::bigint AS changed_rows, "
                f"COALESCE(sum(row_count),0)::bigint AS distinct_memberships "
                f"FROM ONLY {quoted_schema}.network_slice_ref",
                UUID(candidate_id),
            )
            await verify_conn.execute("COMMIT")
        except BaseException:
            await _rollback_or_terminate_worker(verify_conn)
            raise
    if (
        dict_count != expected_offices
        or int(ref_counts["ref_rows"]) != expected_slices
        or int(ref_counts["changed_rows"]) != expected_edges
        or int(ref_counts["distinct_memberships"]) != expected_edges
    ):
        raise NetworkMembershipSliceError("Slice v2 parallel committed verification mismatch")
    return int(ref_counts["distinct_memberships"])


def _sum_compiled_bucket_totals(state: _ParallelV2WorkerState) -> tuple[int, int, int]:
    from process.network_membership_slices import NetworkMembershipSliceError

    if not all(state.completed_flags) or any(item is None for item in state.bucket_totals):
        raise NetworkMembershipSliceError("Slice v2 parallel compilation ended with incomplete buckets")
    compiled_dict = 0
    compiled_slices = 0
    compiled_edges = 0
    for item in state.bucket_totals:
        assert item is not None
        compiled_dict += item[0]
        compiled_slices += item[1]
        compiled_edges += item[2]
    return compiled_dict, compiled_slices, compiled_edges


async def _await_pipeline_tasks(tasks: Sequence[asyncio.Task[None]]) -> None:
    try:
        pending_tasks: set[asyncio.Task[None]] = set(tasks)
        while pending_tasks:
            done_tasks, pending_tasks = await asyncio.wait(pending_tasks, return_when=asyncio.FIRST_COMPLETED)
            for finished in done_tasks:
                finished.result()
    except BaseException:
        await _cancel_and_drain_tasks(tasks)
        raise


async def _run_split_persistent_workers(
    pool, state: _ParallelV2WorkerState, *, worker_count: int, compile_slots: int
) -> tuple[int, int]:
    """Run decoupled bucket compilers feeding sole-writer COPY FREEZE dict and ref workers."""
    del worker_count
    dict_workers = 1
    ref_workers = 1
    queue_depth = max(2, compile_slots)
    dict_queue: asyncio.Queue[Sequence[bytes] | None] = asyncio.Queue(maxsize=queue_depth)
    ref_queue: asyncio.Queue[Sequence[bytes] | None] = asyncio.Queue(maxsize=queue_depth)
    dict_counts = [0]
    ref_counts = [0]
    all_tasks = [
        asyncio.create_task(
            _produce_compiled_buckets(
                state,
                dict_queue,
                ref_queue,
                compiler_count=compile_slots,
                dict_workers=dict_workers,
                ref_workers=ref_workers,
            )
        ),
        asyncio.create_task(
            _run_persistent_table_worker(
                pool,
                state,
                _PersistentTableWorkerSpec(
                    "network_office_dict",
                    _DICT_COLUMNS,
                    dict_queue,
                    dict_counts,
                    0,
                    is_sole_writer=True,
                ),
            )
        ),
        asyncio.create_task(
            _run_persistent_table_worker(
                pool,
                state,
                _PersistentTableWorkerSpec(
                    "network_slice_ref",
                    _REF_COLUMNS,
                    ref_queue,
                    ref_counts,
                    0,
                    is_sole_writer=True,
                ),
            )
        ),
    ]
    await _await_pipeline_tasks(all_tasks)
    return dict_counts[0], ref_counts[0]


async def _run_parallel_v2_worker_pool(
    pool,
    copy_target,
    hasher,
    ordered_buckets: Sequence[int],
    *,
    worker_count: int,
    compile_slots: int,
) -> tuple[int, int, int, int, int]:
    """Dispatch LPT v2 buckets across persistent split workers (or single-worker fallback) and sum totals."""
    queue: asyncio.Queue[int] = asyncio.Queue()
    for bucket_idx in ordered_buckets:
        queue.put_nowait(bucket_idx)
    state = _ParallelV2WorkerState(
        schema_name=copy_target.schema_name,
        quoted_schema=_identifier(copy_target.schema_name),
        candidate_bytes=UUID(copy_target.candidate_id).bytes,
        hasher=hasher,
        compile_semaphore=asyncio.Semaphore(compile_slots),
        queue=queue,
        completed_flags=[False] * _V2_BUCKET_COUNT,
        bucket_totals=[None] * _V2_BUCKET_COUNT,
    )
    if worker_count < 2:
        copied_totals = [0, 0]
        await _await_pipeline_tasks([asyncio.create_task(_run_single_slice_worker(pool, state, copied_totals))])
        copied_dict, copied_refs = copied_totals[0], copied_totals[1]
    else:
        copied_dict, copied_refs = await _run_split_persistent_workers(
            pool, state, worker_count=worker_count, compile_slots=compile_slots
        )
    compiled_dict, compiled_slices, compiled_edges = _sum_compiled_bucket_totals(state)
    return copied_dict, compiled_dict, copied_refs, compiled_slices, compiled_edges


def _plan_parallel_v2_buckets(hasher, expected_edges: int) -> tuple[list[int], int]:
    from process.network_membership_slices import NetworkMembershipSliceError

    edge_counts = hasher.v2_bucket_edge_counts()
    if len(edge_counts) != _V2_BUCKET_COUNT or sum(int(count) for count in edge_counts) != expected_edges:
        raise NetworkMembershipSliceError("Prepared v2 bucket edge counts do not match accounting")
    ordered_buckets = sorted(range(_V2_BUCKET_COUNT), key=lambda idx: (-int(edge_counts[idx]), idx))
    nonempty_buckets = max(1, sum(1 for count in edge_counts if count > 0))
    return ordered_buckets, nonempty_buckets


async def _finalize_parallel_v2_outputs(
    pool,
    copy_target,
    prepared_slices,
    totals: tuple[int, int, int, int, int],
    expected_counts: tuple[int, int],
) -> tuple[int, int, int]:
    from process.network_factored_membership import native_slice_ref_digest
    from process.network_membership_slices import NetworkMembershipSliceError

    expected_offices, expected_edges = expected_counts
    copied_dict, compiled_dict, copied_refs, compiled_slices, compiled_edges = totals
    if (copied_dict, compiled_dict, copied_refs, compiled_edges) != (
        expected_offices,
        expected_offices,
        compiled_slices,
        expected_edges,
    ):
        raise NetworkMembershipSliceError("Slice v2 parallel COPY accounting differs")
    distinct_memberships = await _verify_committed_parallel_v2_outputs(
        pool,
        _identifier(copy_target.schema_name),
        copy_target.candidate_id,
        expected_offices=expected_offices,
        expected_slices=compiled_slices,
        expected_edges=compiled_edges,
    )
    prepared_slices.slice_ref_sha256 = await native_slice_ref_digest(
        prepared_slices.accumulator, UUID(copy_target.candidate_id).bytes
    )
    return compiled_slices, compiled_edges, distinct_memberships


async def prepare_v2_slices_factored_parallel(
    connection,
    copy_target,
    prepared_slices,
    *,
    expected_offices: int,
    expected_edges: int,
) -> tuple[int, int, int]:
    """Compile and COPY all 64 factored v2 buckets across parallel workers while coordinator holds locks."""
    from process.network_membership_slices import NetworkMembershipSliceError

    pool_factory = current_worker_pool_factory()
    hasher = prepared_slices.accumulator if prepared_slices is not None else None
    if pool_factory is None or not can_compile_v2_slices_parallel(hasher):
        raise NetworkMembershipSliceError("Parallel v2 slice execution prerequisites are unavailable")
    started_at = time.monotonic()
    try:
        ordered_buckets, nonempty_buckets = _plan_parallel_v2_buckets(hasher, expected_edges)
        requested_workers = min(_V2_COPY_WORKERS, nonempty_buckets)
        await disable_coordinator_timeouts(connection)
        async with pool_factory(max_workers=requested_workers) as pool:
            worker_count = min(_clamped_pool_workers(requested_workers, pool), nonempty_buckets)
            compile_slots = max(1, min(_V2_COMPILE_CONCURRENCY, nonempty_buckets)) if worker_count >= 2 else 1
            totals = await _run_parallel_v2_worker_pool(
                pool, copy_target, hasher, ordered_buckets, worker_count=worker_count, compile_slots=compile_slots
            )
            compiled_slices, compiled_edges, distinct_memberships = await _finalize_parallel_v2_outputs(
                pool, copy_target, prepared_slices, totals, (expected_offices, expected_edges)
            )
    finally:
        if hasher is not None:
            await drain_operation(asyncio.to_thread(hasher.release_v2_factored), preserve_cancellation=True)
    log_substep_elapsed(
        "slice_v2_parallel_copy",
        time.monotonic() - started_at,
        metrics={
            "workers": worker_count,
            "compile_slots": compile_slots,
            "buckets": _V2_BUCKET_COUNT,
            "offices": expected_offices,
            "slices": compiled_slices,
            "edges": compiled_edges,
        },
    )
    return compiled_slices, compiled_edges, distinct_memberships

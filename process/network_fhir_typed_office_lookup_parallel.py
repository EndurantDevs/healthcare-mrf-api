# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Cutover-safe parallel Tid-Range scan and parallel paged B-tree address lookup waves."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Callable
from dataclasses import dataclass

import asyncpg

from process.network_ctid_waves import (
    clamped_pool_workers,
    ctid_page_ranges,
    export_repeatable_snapshot,
)
from process.network_phase_transactions import (
    PAGE_COMMIT_SECONDS,
    can_commit_phase,
    commit_phase_delta,
    current_phase_age_seconds,
    disable_coordinator_timeouts,
    phase_address_descriptor,
    phase_source_sql,
)
from process.network_worker_resources import scaled_worker_count
from process.registry_network_import_progress import log_substep_elapsed
from process.uhc_flex_practitioner_async_safety import drain_operation

_MAX_SCAN_WORKERS = scaled_worker_count(4, cpu_divisor=1.5, minimum=4, maximum=8)
_LARGE_SCAN_WORKERS = scaled_worker_count(2, cpu_divisor=2, minimum=2, maximum=6)
_LARGE_PARTITION_ROW_LIMIT = 20_000_000
_PARALLEL_PAGED_WORKERS = scaled_worker_count(6, cpu_divisor=1.5, minimum=6, maximum=8)
_PARALLEL_PAGED_CHUNK_ROWS = 50_000

_WORKER_CANCEL_ERRORS = (
    asyncpg.QueryCanceledError,
    asyncpg.AdminShutdownError,
    asyncpg.ConnectionDoesNotExistError,
    asyncpg.InterfaceError,
    OSError,
    TimeoutError,
)


@dataclass
class _LookupWavePin:
    """Reusable coordinator ACCESS SHARE pin and exported snapshot across lookup waves."""

    address_sql: str | None = None
    snapshot_id: str | None = None

    def clear(self) -> None:
        """Release cached pin coordinates after a coordinator phase commit."""
        self.address_sql = None
        self.snapshot_id = None


@dataclass(frozen=True)
class ParallelAddressScanRequest:
    """Immutable inputs and callbacks for one parallel Tid-Range address scan partition."""

    address_source: object
    scan_requested: str
    address_cols: str
    partition_count: int
    partition_index: int
    base_chunk_blocks: int
    block_count_fn: Callable
    chunk_clause_fn: Callable
    copy_fn: Callable


@dataclass(frozen=True)
class ParallelPagedLookupRequest:
    """Immutable inputs and callbacks for one parallel seq-indexed B-tree address lookup."""

    address_source: object
    paged_requested: str
    verified_name: str
    address_cols: str
    address_fields: tuple
    verifier_cls: object
    requested_count: int
    copy_from_fn: Callable
    copy_verified_fn: Callable


def can_use_parallel_address_lookup(connection, address_source, parallel_schema: str | None, pool_factory) -> bool:
    """Return True only when phased commits, a pinned address source, an UNLOGGED schema, and a pool are active."""
    return (
        parallel_schema is not None
        and pool_factory is not None
        and isinstance(connection, asyncpg.Connection)
        and can_commit_phase(connection)
        and phase_address_descriptor(connection, address_source) is not None
    )


def _parallel_scan_worker_limit(partition_count: int, pool) -> int:
    requested = _LARGE_SCAN_WORKERS if partition_count > _LARGE_PARTITION_ROW_LIMIT else _MAX_SCAN_WORKERS
    return clamped_pool_workers(requested, pool)


def _parallel_scan_block_ranges(
    total_blocks: int, worker_count: int, *, base_chunk_blocks: int
) -> list[tuple[int | None, int | None]]:
    """Slice heaps larger than one base chunk into wave-aligned equal ctid shards."""
    chunk_blocks = max(1, int(base_chunk_blocks))
    if total_blocks <= chunk_blocks or worker_count < 2:
        return [(None, None)]
    waves = max(1, (total_blocks + worker_count * chunk_blocks - 1) // (worker_count * chunk_blocks))
    shard_count = min(total_blocks, waves * worker_count)
    if shard_count <= 1:
        return [(None, None)]
    return ctid_page_ranges(total_blocks, shard_count)


def _select_group_exception(exc_group: BaseExceptionGroup) -> BaseException:
    """Prefer fatal BaseExceptions, then deterministic root errors, over worker cancellation noise."""
    leaves: list[BaseException] = []
    pending_errors: list[BaseException] = [exc_group]
    while pending_errors:
        current = pending_errors.pop()
        if isinstance(current, BaseExceptionGroup):
            pending_errors.extend(reversed(current.exceptions))
        else:
            leaves.append(current)
    for leaf in leaves:
        if not isinstance(leaf, Exception):
            return leaf
    for leaf in leaves:
        if not isinstance(leaf, _WORKER_CANCEL_ERRORS):
            return leaf
    return leaves[0] if leaves else exc_group


async def _ensure_wave_pin(connection, address_source, pin: _LookupWavePin) -> tuple[str, str]:
    """Acquire coordinator ACCESS SHARE on address_source and export a repeatable-read snapshot."""
    if pin.address_sql is not None and pin.snapshot_id is not None:
        return pin.address_sql, pin.snapshot_id
    await disable_coordinator_timeouts(connection)
    address_sql = await phase_source_sql(connection, address_source)
    snapshot_id = await export_repeatable_snapshot(connection, address_sql)
    pin.address_sql = address_sql
    pin.snapshot_id = snapshot_id
    return address_sql, snapshot_id


async def _apply_worker_session_settings(worker_conn, snapshot_id: str, settings: tuple[tuple[str, str], ...]) -> None:
    await worker_conn.execute(f"SET TRANSACTION SNAPSHOT '{snapshot_id}'")
    await disable_coordinator_timeouts(worker_conn)
    await worker_conn.execute("SET LOCAL client_connection_check_interval = '1s'")
    names = [name for name, _val in settings]
    values = [val for _name, val in settings]
    await worker_conn.execute(
        "SELECT pg_catalog.set_config(n, v, true) FROM unnest($1::text[], $2::text[]) AS g(n, v)",
        names,
        values,
    )


async def _run_wave_tasks(worker_coros) -> list:
    """Run one wave of worker coroutines concurrently, preserving parent cancellation and root errors."""
    wave_outputs: list = [None] * len(worker_coros)
    parent_task = asyncio.current_task()

    async def _guarded(slot: int, coro_fn) -> None:
        try:
            wave_outputs[slot] = await coro_fn()
        except _WORKER_CANCEL_ERRORS:
            current_task = asyncio.current_task()
            if current_task is not None and current_task.cancelling() > 0:
                raise asyncio.CancelledError from None
            raise

    try:
        async with asyncio.TaskGroup() as group:
            for slot, coro_fn in enumerate(worker_coros):
                group.create_task(_guarded(slot, coro_fn))
    except BaseExceptionGroup as exc_group:
        selected = _select_group_exception(exc_group)
        if parent_task is not None and parent_task.cancelling() > 0 and isinstance(selected, _WORKER_CANCEL_ERRORS):
            raise asyncio.CancelledError from None
        raise selected from exc_group
    return wave_outputs


async def _run_scan_shard_worker(
    pool,
    snapshot_id: str,
    scan_query: str,
    shard,
    worker_settings: tuple[tuple[str, str], ...],
    copy_fn,
):
    shard.reset_scan_chunk()
    async with pool.acquire() as worker_conn, worker_conn.transaction(isolation="repeatable_read", readonly=True):
        await _apply_worker_session_settings(worker_conn, snapshot_id, worker_settings)
        await copy_fn(worker_conn, scan_query, consume=shard.feed_address_scan_copy_bytes)
    await drain_operation(asyncio.to_thread(shard.finish_scan_chunk), preserve_cancellation=True)
    return shard


def _build_scan_shard_query(address_sql: str, scan_requested: str, address_cols: str, tid_clause: str) -> str:
    return (
        f"SELECT a.entity_id::text,a.npi::bigint,a.address_key::uuid,a.location_key::text,{address_cols} "
        f"FROM {address_sql} a JOIN {scan_requested} req "
        "ON a.address_key=req.address_key AND a.npi=req.npi AND a.entity_id=req.provider_id "
        f"WHERE {tid_clause}"
        "a.entity_type='npi' AND a.type='practice' AND a.address_precision='street' "
        "AND a.inferred_npi IS NULL AND a.address_key IS NOT NULL AND a.npi IS NOT NULL"
    )


def _scan_worker_settings(partition_count: int) -> tuple[tuple[str, str], ...]:
    hash_mult = "4.0" if partition_count > _LARGE_PARTITION_ROW_LIMIT else "2.0"
    return (
        ("work_mem", "1GB"),
        ("hash_mem_multiplier", hash_mult),
        ("enable_nestloop", "off"),
        ("jit", "off"),
        ("max_parallel_workers_per_gather", "0"),
    )


async def _run_single_scan_wave(
    connection,
    pool,
    request: ParallelAddressScanRequest,
    verifier,
    pin: _LookupWavePin,
    wave_ranges: list[tuple[int | None, int | None]],
    *,
    is_last_wave: bool,
) -> tuple[int, int]:
    """Execute one concurrent Tid-Range wave, merge its shards, and rotate phase commits."""
    address_sql, snapshot_id = await _ensure_wave_pin(connection, request.address_source, pin)
    worker_settings = _scan_worker_settings(request.partition_count)
    worker_coros = []
    for range_pair in wave_ranges:
        tid_clause, _blocks = request.chunk_clause_fn(*range_pair)
        scan_query = _build_scan_shard_query(address_sql, request.scan_requested, request.address_cols, tid_clause)
        shard = verifier.new_scan_shard()
        worker_coros.append(
            lambda q=scan_query, s=shard, sid=snapshot_id: _run_scan_shard_worker(
                pool, sid, q, s, worker_settings, request.copy_fn
            )
        )
    finished_shards = await _run_wave_tasks(worker_coros)
    for shard in finished_shards:
        await drain_operation(asyncio.to_thread(verifier.merge_scan_shard, shard), preserve_cancellation=True)
    tx_age = int(current_phase_age_seconds(connection))
    committed = (
        await commit_phase_delta(connection)
        if is_last_wave
        else await commit_phase_delta(connection, after_seconds=PAGE_COMMIT_SECONDS)
    )
    if committed:
        pin.clear()
    return committed, tx_age


async def has_run_parallel_address_scan_waves(
    connection, request: ParallelAddressScanRequest, *, verifier, pool_factory
) -> bool:
    """Scan a pinned address heap in concurrent Tid-Range waves and merge worker shards into verifier."""
    if not await commit_phase_delta(connection):
        return False
    pin = _LookupWavePin()
    address_sql, _snapshot_id = await _ensure_wave_pin(connection, request.address_source, pin)
    total_blocks = await request.block_count_fn(connection, address_sql)
    if total_blocks <= max(1, int(request.base_chunk_blocks)):
        return False
    async with pool_factory(max_workers=_MAX_SCAN_WORKERS) as pool:
        worker_count = _parallel_scan_worker_limit(request.partition_count, pool)
        ranges = _parallel_scan_block_ranges(total_blocks, worker_count, base_chunk_blocks=request.base_chunk_blocks)
        if worker_count < 2 or len(ranges) <= 1:
            return False
        for wave_index, wave_start in enumerate(range(0, len(ranges), worker_count), 1):
            wave_started = time.monotonic()
            wave_ranges = ranges[wave_start : wave_start + worker_count]
            committed, tx_age = await _run_single_scan_wave(
                connection,
                pool,
                request,
                verifier,
                pin,
                wave_ranges,
                is_last_wave=wave_start + worker_count >= len(ranges),
            )
            log_substep_elapsed(
                "address_scan_wave",
                time.monotonic() - wave_started,
                metrics={
                    "partition": request.partition_index,
                    "wave": wave_index,
                    "shards": len(wave_ranges),
                    "total_shards": len(ranges),
                    "workers": worker_count,
                    "committed": committed,
                    "tx_age_s": tx_age,
                },
            )
    return True


async def _run_paged_probe_worker(
    pool,
    snapshot_id: str,
    page_query: str,
    seq_bounds: tuple[int, int],
    request: ParallelPagedLookupRequest,
    worker_settings: tuple[tuple[str, str], ...],
) -> tuple[bytes, int]:
    start_seq, end_seq = seq_bounds
    verifier = request.verifier_cls()
    verifier.reset_page()
    async with pool.acquire() as worker_conn, worker_conn.transaction(isolation="repeatable_read", readonly=True):
        await _apply_worker_session_settings(worker_conn, snapshot_id, worker_settings)
        await request.copy_from_fn(worker_conn, page_query, start_seq, end_seq, consume=verifier.feed_page_copy_bytes)
    copy_bytes, accepted_count, _raw_count = await drain_operation(
        asyncio.to_thread(verifier.finish_page_copy_bytes), preserve_cancellation=True
    )
    return copy_bytes, accepted_count


def _build_paged_probe_query(address_sql: str, paged_requested: str, address_cols: str, address_fields: tuple) -> str:
    field_list = ",".join(address_fields)
    return (
        f"SELECT page.provider_id::text,page.address_key::uuid,a.location_key::text,{address_cols} "
        f"FROM (SELECT provider_id,npi,address_key FROM {paged_requested} WHERE seq > $1::bigint AND seq <= $2::bigint) page "
        f"JOIN LATERAL (SELECT location_key,{field_list} FROM {address_sql} a "
        "WHERE a.address_key=page.address_key AND a.npi=page.npi "
        "AND a.entity_type='npi' AND a.entity_id=page.provider_id "
        "AND a.type='practice' AND a.address_precision='street' AND a.inferred_npi IS NULL "
        "LIMIT 2) a ON true"
    )


async def _run_single_paged_wave(
    connection,
    pool,
    request: ParallelPagedLookupRequest,
    pin: _LookupWavePin,
    wave_ranges: list[tuple[int, int]],
    *,
    is_last_wave: bool,
) -> int:
    """Execute one concurrent wave of seq-indexed B-tree probes and COPY verified rows on the coordinator."""
    worker_settings = (
        ("work_mem", "128MB"),
        ("enable_memoize", "off"),
        ("jit", "off"),
        ("max_parallel_workers_per_gather", "0"),
    )
    address_sql, snapshot_id = await _ensure_wave_pin(connection, request.address_source, pin)
    page_query = _build_paged_probe_query(
        address_sql, request.paged_requested, request.address_cols, request.address_fields
    )
    worker_coros = [
        (
            lambda bounds=seq_bounds, q=page_query, sid=snapshot_id: _run_paged_probe_worker(
                pool, sid, q, bounds, request, worker_settings
            )
        )
        for seq_bounds in wave_ranges
    ]
    wave_outputs = await _run_wave_tasks(worker_coros)
    wave_accepted = 0
    for copy_bytes, accepted_count in wave_outputs:
        if accepted_count:
            await request.copy_verified_fn(connection, request.verified_name, copy_bytes, accepted_count)
            wave_accepted += accepted_count
    committed = (
        await commit_phase_delta(connection)
        if is_last_wave
        else await commit_phase_delta(connection, after_seconds=PAGE_COMMIT_SECONDS)
    )
    if committed:
        pin.clear()
    return wave_accepted


async def has_run_parallel_paged_address_lookup(
    connection, request: ParallelPagedLookupRequest, *, pool_factory
) -> bool:
    """Probe an indexed UNLOGGED requested table against entity_address_unified across parallel worker waves."""
    if not await commit_phase_delta(connection):
        return False
    pin = _LookupWavePin()
    started = time.monotonic()
    async with pool_factory(max_workers=_PARALLEL_PAGED_WORKERS) as pool:
        worker_count = clamped_pool_workers(_PARALLEL_PAGED_WORKERS, pool)
        if worker_count < 2:
            return False
        chunk_rows = max(
            1, min(_PARALLEL_PAGED_CHUNK_ROWS, (request.requested_count + worker_count - 1) // worker_count)
        )
        seq_ranges = [
            (start, min(start + chunk_rows, request.requested_count))
            for start in range(0, request.requested_count, chunk_rows)
        ]
        total_accepted = 0
        for wave_start in range(0, len(seq_ranges), worker_count):
            wave_ranges = seq_ranges[wave_start : wave_start + worker_count]
            total_accepted += await _run_single_paged_wave(
                connection,
                pool,
                request,
                pin,
                wave_ranges,
                is_last_wave=wave_start + worker_count >= len(seq_ranges),
            )
    log_substep_elapsed(
        "address_paged_parallel",
        time.monotonic() - started,
        metrics={
            "rows": request.requested_count,
            "accepted": total_accepted,
            "workers": worker_count,
            "chunks": len(seq_ranges),
        },
    )
    return True

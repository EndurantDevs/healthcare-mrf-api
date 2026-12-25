# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Synchronized cutover-safe ctid-wave execution over pinned immutable address heaps."""

from __future__ import annotations

import asyncio
import math
import re
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Any

from process.network_compact_layout import CompactAddressRelation, compact_identifier
from process.network_phase_transactions import (
    can_commit_phase,
    commit_phase,
    disable_coordinator_timeouts,
    phase_address_heap,
)
from process.uhc_flex_practitioner_async_safety import drain_operation

_SNAPSHOT_ID_RE = re.compile(r"^[0-9A-Fa-f-]+$")
_monotonic = time.monotonic
_DEFAULT_WAVE_WORKERS = 4
_DEFAULT_WAVE_SHARDS = 16
_DEFAULT_MIN_WAVE_PAGES = 64


@dataclass(frozen=True, slots=True)
class CtidWaveConfig:
    """Bounded worker, wave, and session-setting configuration for synchronized ctid waves."""

    worker_count: int = _DEFAULT_WAVE_WORKERS
    wave_shards: int = _DEFAULT_WAVE_SHARDS
    min_pages: int = _DEFAULT_MIN_WAVE_PAGES
    work_mem: str = "256MB"
    extra_worker_settings: tuple[tuple[str, str], ...] = ()
    target_blocks_per_shard: int = 16_384
    commit_interval_seconds: float = 0.0


@dataclass(frozen=True, slots=True)
class CtidWaveOutcome:
    """Summary of one synchronized ctid-wave execution over a pinned address heap."""

    used_parallel: bool
    final_base: CompactAddressRelation
    shard_counts: tuple[int, ...] = ()
    wave_durations_s: tuple[float, ...] = ()
    total_gap_s: float = 0.0

    @property
    def total_rows(self) -> int:
        """Return total rows reported across every completed wave shard."""
        return sum(self.shard_counts)


def wave_timing_metrics(outcome: CtidWaveOutcome) -> dict[str, int]:
    """Return scalar millisecond metrics describing wave execution and cutover-gap overhead."""
    durations = sorted(outcome.wave_durations_s)
    wave_count = len(durations)
    max_wave_ms = int(round(durations[-1] * 1000)) if durations else 0
    p95_index = max(0, math.ceil(0.95 * wave_count) - 1) if durations else 0
    p95_wave_ms = int(round(durations[p95_index] * 1000)) if durations else 0
    return {
        "gap_ms": int(round(outcome.total_gap_s * 1000)),
        "max_wave_ms": max_wave_ms,
        "p95_wave_ms": p95_wave_ms,
        "shards": len(outcome.shard_counts),
        "waves": wave_count,
    }


def qualified_relation(relation: CompactAddressRelation) -> str:
    """Return the double-quoted schema.table identifier for a CompactAddressRelation."""
    return compact_identifier(relation.schema_name) + "." + compact_identifier(relation.table_name)


def ctid_page_ranges(total_pages: int, shard_count: int) -> list[tuple[int | None, int | None]]:
    """Split [0, total_pages) into disjoint contiguous ctid page ranges; final end is unbounded."""
    if total_pages <= 0 or shard_count <= 1:
        return [(None, None)]
    clamped = min(shard_count, total_pages)
    ranges: list[tuple[int | None, int | None]] = []
    for idx in range(clamped):
        start = (idx * total_pages) // clamped
        end = None if idx + 1 == clamped else ((idx + 1) * total_pages) // clamped
        ranges.append((start, end))
    return ranges


def ctid_predicate(alias: str, start_page: int | None, end_page: int | None) -> str:
    """Render a PostgreSQL Tid Range Scan predicate for one half-open page range."""
    clauses: list[str] = []
    if start_page is not None:
        clauses.append(f"{alias}.ctid >= '({int(start_page)},0)'::tid")
    if end_page is not None:
        clauses.append(f"{alias}.ctid < '({int(end_page)},0)'::tid")
    return " AND ".join(clauses) or "TRUE"


async def heap_page_count(connection, qualified_table: str) -> int:
    """Return the main-fork heap page count of qualified_table."""
    stats = await connection.fetchrow(
        "SELECT pg_relation_size(to_regclass($1::text))::bigint AS rel_bytes, "
        "current_setting('block_size')::bigint AS block_size",
        qualified_table,
    )
    if not stats or not stats["rel_bytes"]:
        return 0
    block_size = int(stats["block_size"])
    return (int(stats["rel_bytes"]) + block_size - 1) // block_size


async def is_transaction_read_only(connection) -> bool:
    """Return True when the current transaction is read-only."""
    return await connection.fetchval("SHOW transaction_read_only") == "on"


async def has_unique_location_key_index(connection, qualified_table: str) -> bool:
    """Check for a ready, valid, live, unique 1-column default-collation btree on location_key."""
    return (
        await connection.fetchval(
            """SELECT EXISTS(
                SELECT 1
                FROM pg_index i
                JOIN pg_class c ON c.oid = i.indexrelid
                JOIN pg_am am ON am.oid = c.relam
                JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = i.indkey[0]
                WHERE i.indrelid = to_regclass($1::text)
                  AND i.indisunique AND i.indimmediate AND i.indisvalid AND i.indisready AND i.indislive
                  AND i.indnkeyatts = 1 AND i.indpred IS NULL AND i.indexprs IS NULL
                  AND am.amname = 'btree'
                  AND a.attname = 'location_key'
                  AND i.indcollation[0] = a.attcollation
                  AND i.indoption[0] = 0
            )""",
            qualified_table,
        )
        is True
    )


async def has_matching_location_key_btree(connection, base_table: str, target_table: str) -> bool:
    """Check that target_table has a ready btree on location_key matching base_table's collation."""
    return (
        await connection.fetchval(
            """SELECT EXISTS(
                SELECT 1
                FROM pg_index i
                JOIN pg_class c ON c.oid = i.indexrelid
                JOIN pg_am am ON am.oid = c.relam
                JOIN pg_attribute ta ON ta.attrelid = i.indrelid AND ta.attnum = i.indkey[0]
                JOIN pg_attribute ba ON ba.attrelid = to_regclass($1::text)
                  AND ba.attname = 'location_key' AND ba.attnum > 0 AND NOT ba.attisdropped
                WHERE i.indrelid = to_regclass($2::text)
                  AND i.indisvalid AND i.indisready AND i.indislive
                  AND i.indpred IS NULL AND i.indexprs IS NULL
                  AND am.amname = 'btree'
                  AND ta.attname = 'location_key'
                  AND i.indcollation[0] = ta.attcollation
                  AND ta.attcollation = ba.attcollation
                  AND i.indoption[0] = 0
            )""",
            base_table,
            target_table,
        )
        is True
    )


async def export_repeatable_snapshot(connection, lock_relation_sql: str) -> str:
    """Lock lock_relation_sql in ACCESS SHARE mode and export the coordinator's snapshot ID."""
    await connection.execute(f"LOCK TABLE ONLY {lock_relation_sql} IN ACCESS SHARE MODE")
    snapshot_id = str(await connection.fetchval("SELECT pg_export_snapshot()") or "")
    if not _SNAPSHOT_ID_RE.fullmatch(snapshot_id):
        raise RuntimeError(f"Invalid PostgreSQL exported snapshot identifier: {snapshot_id!r}")
    return snapshot_id


async def has_dropped_tables_via_pool(pool_factory, qualified_tables: Sequence[str]) -> bool:
    """Best-effort autocommit drop of committed scratch tables via a short-lived worker connection."""
    if not qualified_tables or pool_factory is None:
        return False
    table_list_sql = ", ".join(qualified_tables)
    try:

        async def _drop() -> None:
            async with pool_factory(max_workers=1) as pool, pool.acquire() as cleanup_conn:
                async with cleanup_conn.transaction():
                    await cleanup_conn.execute("SET LOCAL lock_timeout = '5s'")
                    await cleanup_conn.execute(f"DROP TABLE IF EXISTS {table_list_sql}")

        await drain_operation(_drop(), preserve_cancellation=True)
        return True
    except Exception:
        return False


async def drop_tables_via_pool(pool_factory, qualified_tables: Sequence[str]) -> None:
    """Best-effort autocommit drop of committed scratch tables via a short-lived worker connection."""
    await has_dropped_tables_via_pool(pool_factory, qualified_tables)


def clamped_pool_workers(requested_workers: int, pool) -> int:
    """Bound worker task count to a live pool's actual max_size so checkouts never starve."""
    workers = max(1, int(requested_workers))
    getter = getattr(pool, "get_max_size", None)
    if callable(getter):
        pool_max = getter()
        if type(pool_max) is int and pool_max > 0:
            workers = min(workers, pool_max)
    return workers


def _wave_worker_setting_vectors(config: CtidWaveConfig) -> tuple[list[str], list[str]]:
    """Build aligned setting name/value lists for one batched set_config round-trip per shard."""
    setting_names = [
        "work_mem",
        "jit",
        "max_parallel_workers_per_gather",
        "enable_memoize",
        *(setting_name for setting_name, _setting_value in config.extra_worker_settings),
    ]
    setting_values = [
        config.work_mem,
        "off",
        "0",
        "off",
        *(setting_value for _setting_name, setting_value in config.extra_worker_settings),
    ]
    return setting_names, setting_values


async def execute_wave_workers(
    pool,
    statements: Sequence[str],
    *,
    worker_count: int,
    snapshot_id: str,
    config: CtidWaveConfig,
    should_fetch_row: bool = False,
) -> tuple[list[int], list[Any]]:
    """Run one synchronized wave of statements under a shared exported snapshot."""
    if not statements:
        return [], []
    if not _SNAPSHOT_ID_RE.fullmatch(snapshot_id):
        raise RuntimeError(f"Invalid PostgreSQL exported snapshot identifier: {snapshot_id!r}")
    effective_workers = min(clamped_pool_workers(worker_count, pool), len(statements))
    queue: asyncio.Queue[tuple[int, str]] = asyncio.Queue()
    for idx, statement in enumerate(statements):
        queue.put_nowait((idx, statement))
    counts: list[int | None] = [None] * len(statements)
    fetched_rows: list[Any] = [None] * len(statements)
    setting_names, setting_values = _wave_worker_setting_vectors(config)

    async def _worker() -> None:
        async with pool.acquire() as worker_conn:
            while True:
                try:
                    shard_idx, statement = queue.get_nowait()
                except asyncio.QueueEmpty:
                    return
                async with worker_conn.transaction(isolation="repeatable_read"):
                    # PostgreSQL requires SET TRANSACTION SNAPSHOT before any query on the transaction.
                    await worker_conn.execute(f"SET TRANSACTION SNAPSHOT '{snapshot_id}'")
                    await disable_coordinator_timeouts(worker_conn)
                    await worker_conn.execute(
                        "SELECT pg_catalog.set_config(setting_name, setting_value, true) "
                        "FROM unnest($1::text[], $2::text[]) AS t(setting_name, setting_value)",
                        setting_names,
                        setting_values,
                    )
                    if should_fetch_row:
                        record = await worker_conn.fetchrow(statement)
                        fetched_rows[shard_idx] = dict(record) if record is not None else None
                        counts[shard_idx] = 1 if record is not None else 0
                    else:
                        status = await worker_conn.execute(statement)
                        counts[shard_idx] = int(status.rsplit(" ", 1)[-1])

    tasks: list[asyncio.Task[None]] = []
    try:
        async with asyncio.TaskGroup() as group:
            tasks = [group.create_task(_worker()) for _ in range(effective_workers)]
    except* Exception as exc_group:
        raise exc_group.exceptions[0] from None
    for task in tasks:
        task.result()
    if any(count is None for count in counts):
        raise RuntimeError("Synchronized ctid wave ended with incomplete shard accounting")
    return [int(count) for count in counts if count is not None], fetched_rows


_execute_wave_workers = execute_wave_workers


def _plan_wave_batches(
    total_pages: int, config: CtidWaveConfig
) -> tuple[int, list[list[tuple[int | None, int | None]]]]:
    """Compute effective worker count and wave-grouped disjoint ctid ranges."""
    effective_workers = max(1, min(int(config.worker_count), total_pages // 16))
    min_shards = effective_workers * 4
    total_shards = max(min_shards, (total_pages + config.target_blocks_per_shard - 1) // config.target_blocks_per_shard)
    all_ranges = ctid_page_ranges(total_pages, total_shards)
    per_wave = max(effective_workers, int(config.wave_shards))
    batches = [all_ranges[offset : offset + per_wave] for offset in range(0, len(all_ranges), per_wave)]
    return effective_workers, batches


@dataclass
class _WaveBatchState:
    """Mutable coordinator snapshot state carried across waves within one commit interval."""

    current_base: CompactAddressRelation
    initial_pinned_at: float
    shard_sql_builder: Callable[[str, str], str]
    effective_workers: int
    wave_config: CtidWaveConfig
    should_fetch_row: bool
    active_base_sql: str | None = None
    active_snapshot_id: str | None = None
    snapshot_pinned_at: float = 0.0
    total_gap_s: float = 0.0


async def _pin_wave_snapshot(
    connection,
    current_base: CompactAddressRelation,
) -> tuple[CompactAddressRelation, str, str, float, float]:
    await disable_coordinator_timeouts(connection)
    gap_started = _monotonic()
    resolved_base = await phase_address_heap(connection, current_base)
    pinned_at = _monotonic()
    gap_s = pinned_at - gap_started
    resolved_base_sql = qualified_relation(resolved_base)
    snapshot_id = await export_repeatable_snapshot(connection, resolved_base_sql)
    return resolved_base, resolved_base_sql, snapshot_id, gap_s, pinned_at


async def _execute_wave_batch(
    connection,
    pool,
    state: _WaveBatchState,
    wave_ranges: list[tuple[int | None, int | None]],
    *,
    wave_idx: int,
    is_last_wave: bool,
) -> tuple[float, list[int], list[Any]]:
    if state.active_snapshot_id is None:
        (
            state.current_base,
            state.active_base_sql,
            state.active_snapshot_id,
            gap_s,
            pinned_at,
        ) = await _pin_wave_snapshot(connection, state.current_base)
        state.total_gap_s += gap_s
        state.snapshot_pinned_at = state.initial_pinned_at if wave_idx == 0 else pinned_at
    wave_started = _monotonic()
    statements = [
        state.shard_sql_builder(state.active_base_sql, ctid_predicate("a", start_page, end_page))
        for start_page, end_page in wave_ranges
    ]
    wave_counts, wave_rows = await execute_wave_workers(
        pool,
        statements,
        worker_count=min(state.effective_workers, len(statements)),
        snapshot_id=state.active_snapshot_id,
        config=state.wave_config,
        should_fetch_row=state.should_fetch_row,
    )
    wave_elapsed = _monotonic() - wave_started
    should_commit = (
        is_last_wave
        or state.wave_config.commit_interval_seconds <= 0.0
        or (_monotonic() - state.snapshot_pinned_at) >= state.wave_config.commit_interval_seconds
    )
    if should_commit:
        # Release coordinator ACCESS SHARE once the interval elapses or the final wave completes.
        await commit_phase(connection)
        state.active_snapshot_id = None
        state.active_base_sql = None
    return wave_elapsed, wave_counts, wave_rows


async def _run_wave_batches(
    connection,
    base_relation: CompactAddressRelation,
    *,
    shard_sql_builder: Callable[[str, str], str],
    pool_factory,
    config: CtidWaveConfig | None,
    should_fetch_row: bool,
) -> tuple[CtidWaveOutcome, list[Any]]:
    """Execute planned ctid wave batches under bounded coordinator snapshot intervals."""
    wave_config = config or CtidWaveConfig()
    if pool_factory is None or not can_commit_phase(connection) or await is_transaction_read_only(connection):
        return CtidWaveOutcome(used_parallel=False, final_base=base_relation), []
    await disable_coordinator_timeouts(connection)
    initial_gap_started = _monotonic()
    current_base = await phase_address_heap(connection, base_relation)
    initial_pinned_at = _monotonic()
    total_pages = await heap_page_count(connection, qualified_relation(current_base))
    if total_pages < wave_config.min_pages:
        return CtidWaveOutcome(used_parallel=False, final_base=current_base), []

    effective_workers, wave_batches = _plan_wave_batches(total_pages, wave_config)
    state = _WaveBatchState(
        current_base=current_base,
        initial_pinned_at=initial_pinned_at,
        shard_sql_builder=shard_sql_builder,
        effective_workers=effective_workers,
        wave_config=wave_config,
        should_fetch_row=should_fetch_row,
        total_gap_s=initial_pinned_at - initial_gap_started,
    )
    shard_counts: list[int] = []
    shard_rows: list[Any] = []
    wave_durations: list[float] = []
    last_wave_idx = len(wave_batches) - 1
    async with pool_factory(max_workers=effective_workers) as pool:
        for wave_idx, wave_ranges in enumerate(wave_batches):
            wave_s, wave_counts, wave_rows = await _execute_wave_batch(
                connection,
                pool,
                state,
                wave_ranges,
                wave_idx=wave_idx,
                is_last_wave=wave_idx == last_wave_idx,
            )
            wave_durations.append(wave_s)
            shard_counts.extend(wave_counts)
            if should_fetch_row:
                shard_rows.extend(wave_rows)
    outcome = CtidWaveOutcome(
        used_parallel=True,
        final_base=state.current_base,
        shard_counts=tuple(shard_counts),
        wave_durations_s=tuple(wave_durations),
        total_gap_s=state.total_gap_s,
    )
    return outcome, shard_rows


async def run_address_ctid_waves(
    connection,
    base_relation: CompactAddressRelation,
    *,
    shard_sql_builder: Callable[[str, str], str],
    pool_factory,
    config: CtidWaveConfig | None = None,
) -> CtidWaveOutcome:
    """Scan a pinned address heap in synchronized cutover-safe ctid waves across parallel workers."""
    outcome, _ = await _run_wave_batches(
        connection,
        base_relation,
        shard_sql_builder=shard_sql_builder,
        pool_factory=pool_factory,
        config=config,
        should_fetch_row=False,
    )
    return outcome


async def run_address_ctid_wave_rows(
    connection,
    base_relation: CompactAddressRelation,
    *,
    shard_sql_builder: Callable[[str, str], str],
    pool_factory,
    config: CtidWaveConfig | None = None,
) -> tuple[CtidWaveOutcome, list[dict[str, Any]]]:
    """Run synchronized ctid-wave aggregate queries returning one dict per completed shard."""
    outcome, fetched_rows = await _run_wave_batches(
        connection,
        base_relation,
        shard_sql_builder=shard_sql_builder,
        pool_factory=pool_factory,
        config=config,
        should_fetch_row=True,
    )
    return outcome, [dict(record) for record in fetched_rows if record is not None]

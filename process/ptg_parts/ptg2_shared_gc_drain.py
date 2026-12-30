# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Bounded draining and amortized V4 reachability sweep for PTG shared GC."""

from __future__ import annotations

import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Any

from db.connection import db
from process.ptg_parts.db_tables import _quote_ident
from process.ptg_parts.ptg2_lifecycle_lock import acquire_ptg2_lifecycle_lock
from process.ptg_parts.ptg2_v4_finalizer_maps import PTG2_V4_FINALIZER_MAP_ROOT_TABLE

PTG2_SHARED_GC_DRAIN_WINDOW_MAX_ROWS = 65_536
PTG2_SHARED_GC_DRAIN_DEFAULT_MAX_BATCHES = 10_000


@dataclass(frozen=True)
class PTG2SharedGCDrainOptions:
    """Bounded execution controls for a draining PTG shared-GC run."""

    building_max_age_seconds: int | None = None
    grace_seconds: int | None = None
    max_layouts: int | None = None
    max_rows: int | None = None
    max_bytes: int | None = None
    max_batches: int = PTG2_SHARED_GC_DRAIN_DEFAULT_MAX_BATCHES
    max_seconds: float | None = None
    reachability_window_rows: int | None = None
    monotonic: Callable[[], float] = time.monotonic


@dataclass(frozen=True)
class PTG2SharedGCDrainStats:
    """Aggregate totals and scan telemetry across a bounded draining GC run."""

    layouts: Any
    sweep: Any
    layout_batches: int = 0
    sweep_batches: int = 0
    reachability_scans: int = 0
    packs_decoded: int = 0
    is_complete: bool = True


@dataclass(frozen=True)
class _AmortizedSweepWindow:
    """One read-only candidate window paired with its immutable sealed-root watermark."""

    eligible_rows: tuple[dict[str, Any], ...]
    reachable_hashes: frozenset[bytes]
    sealed_snapshot_keys: frozenset[int]
    v4_tables_available: bool
    finalizer_tables_available: bool
    packs_decoded: int


@dataclass(frozen=True)
class _LayoutDrainConfig:
    """Resolved bounds for draining unbound shared layouts."""

    schema_name: str
    building_max_age_seconds: int | None
    grace_seconds: int | None
    layout_limit: int
    max_batches: int
    deadline: float | None
    monotonic: Callable[[], float]
    require_shared: bool


@dataclass(frozen=True)
class _SweepWindowConfig:
    """Resolved bounds governing one amortized block-sweep drain."""

    schema_name: str
    row_limit: int
    byte_limit: int
    window_rows: int
    max_batches: int
    deadline: float | None
    monotonic: Callable[[], float]


def _is_budget_exhausted(
    batches_run: int,
    max_batches: int,
    deadline: float | None,
    monotonic: Callable[[], float],
) -> bool:
    if batches_run >= max_batches:
        return True
    return deadline is not None and monotonic() >= deadline


def _reachability_window_rows(row_limit: int, window_rows: int | None) -> int:
    if window_rows is not None:
        parsed = int(window_rows)
        if parsed <= 0:
            raise ValueError("reachability_window_rows must be positive")
        return min(parsed, PTG2_SHARED_GC_DRAIN_WINDOW_MAX_ROWS)
    return min(max(row_limit * 16, row_limit), PTG2_SHARED_GC_DRAIN_WINDOW_MAX_ROWS)


def _row_snapshot_keys(raw_rows: Sequence[Any]) -> list[int]:
    keys: list[int] = []
    for raw_row in raw_rows:
        row_data = raw_row if isinstance(raw_row, dict) else dict(raw_row._mapping)
        if row_data.get("snapshot_key") is not None:
            keys.append(int(row_data["snapshot_key"]))
    return keys


async def _sealed_v4_snapshot_keys(
    executor: Any,
    schema_name: str,
    *,
    v4_tables_available: bool,
    finalizer_tables_available: bool,
) -> frozenset[int]:
    """Return immutable sealed V4 snapshot keys whose map packs cannot change."""

    if not v4_tables_available:
        return frozenset()
    schema = _quote_ident(schema_name)
    finalizer_predicate = (
        f"""
        AND NOT EXISTS (
            SELECT 1
              FROM {schema}.{_quote_ident(PTG2_V4_FINALIZER_MAP_ROOT_TABLE)} AS froot
             WHERE froot.snapshot_key = root.snapshot_key
               AND froot.state <> 'complete'
        )
        """
        if finalizer_tables_available
        else ""
    )
    sealed_rows = await executor.all(
        f"""
        SELECT root.snapshot_key
          FROM {schema}.ptg2_v4_snapshot_map_root AS root
          JOIN {schema}.ptg2_v3_snapshot_layout AS layout
            ON layout.snapshot_key = root.snapshot_key
         WHERE root.state = 'complete'
           AND layout.state = 'sealed'
           {finalizer_predicate}
        """
    )
    return frozenset(_row_snapshot_keys(sealed_rows))


async def _delta_v4_snapshot_keys(
    executor: Any,
    schema_name: str,
    *,
    scanned_sealed_keys: frozenset[int],
    v4_tables_available: bool,
    finalizer_tables_available: bool,
) -> tuple[int, ...]:
    """Return live V4 snapshot keys not covered by the immutable sealed watermark."""

    if not v4_tables_available:
        return ()
    schema = _quote_ident(schema_name)
    finalizer_union = (
        f"""
        UNION
        SELECT froot.snapshot_key
          FROM {schema}.{_quote_ident(PTG2_V4_FINALIZER_MAP_ROOT_TABLE)} AS froot
        """
        if finalizer_tables_available
        else ""
    )
    live_rows = await executor.all(
        f"""
        SELECT DISTINCT live.snapshot_key
          FROM (
                SELECT root.snapshot_key
                  FROM {schema}.ptg2_v4_snapshot_map_root AS root
                {finalizer_union}
          ) AS live
         WHERE NOT (live.snapshot_key = ANY(CAST(:scanned_keys AS bigint[])))
         ORDER BY live.snapshot_key
        """,
        scanned_keys=sorted(scanned_sealed_keys),
    )
    return tuple(_row_snapshot_keys(live_rows))


async def _scan_sweep_window(
    executor: Any,
    *,
    schema_name: str,
    max_bytes: int,
    window_rows: int,
    shared_gc: Any,
) -> _AmortizedSweepWindow:
    """Read one candidate window and run one amortized V4 map-pack reachability scan."""

    raw_rows = await executor.all(
        shared_gc._eligible_blocks_sql(schema_name, lock_rows=False),
        max_bytes=max_bytes,
        max_rows=window_rows,
    )
    normalized_rows = tuple(shared_gc._row_mapping(raw_row) for raw_row in raw_rows)
    if not normalized_rows:
        return _AmortizedSweepWindow((), frozenset(), frozenset(), False, False, 0)
    v4_ok = await shared_gc._has_v4_map_tables(executor, schema_name)
    finalizer_ok = await shared_gc._has_v4_finalizer_map_tables(executor, schema_name)
    if finalizer_ok and not v4_ok:
        raise RuntimeError("PTG V4 finalizer map GC requires base V4 map tables")
    sealed_keys = await _sealed_v4_snapshot_keys(
        executor,
        schema_name,
        v4_tables_available=v4_ok,
        finalizer_tables_available=finalizer_ok,
    )
    candidate_hashes = {bytes(row_data.get("block_hash") or b"") for row_data in normalized_rows}
    reachable_hashes, packs_decoded = await shared_gc._v4_reachable_hashes_counted(
        executor,
        schema_name=schema_name,
        snapshot_keys=sorted(sealed_keys) if sealed_keys else (),
        candidate_hashes=candidate_hashes,
    )
    return _AmortizedSweepWindow(
        eligible_rows=normalized_rows,
        reachable_hashes=frozenset(reachable_hashes),
        sealed_snapshot_keys=sealed_keys,
        v4_tables_available=v4_ok,
        finalizer_tables_available=finalizer_ok,
        packs_decoded=packs_decoded,
    )


async def _delete_selected_window_blocks(
    connection: Any,
    *,
    schema_name: str,
    window: _AmortizedSweepWindow,
    selected: Any,
    subbatch_size: int,
    shared_gc: Any,
) -> Any:
    """Delete selected unreachable CAS blocks and prune orphaned candidate entries."""

    deleted_rows: list[Any] = []
    if selected.selected_hashes:
        deleted_rows = await connection.all(
            shared_gc._delete_blocks_sql(
                schema_name,
                v4_tables_available=window.v4_tables_available,
                finalizer_tables_available=window.finalizer_tables_available,
            ),
            block_hashes=list(selected.selected_hashes),
        )
    await connection.status(
        shared_gc._remove_orphan_candidates_sql(schema_name),
        max_rows=subbatch_size,
    )
    deleted_bytes_by_hash = {
        bytes(shared_gc._row_mapping(deleted_row).get("block_hash") or b""): int(
            shared_gc._row_mapping(deleted_row).get("stored_byte_count") or 0
        )
        for deleted_row in deleted_rows
        if shared_gc._row_mapping(deleted_row).get("block_hash")
    }
    deleted_hashes = tuple(block_hash for block_hash in selected.selected_hashes if block_hash in deleted_bytes_by_hash)
    return shared_gc.PTG2SharedBlockSweepPlan(
        selected_hashes=deleted_hashes,
        stored_bytes=sum(deleted_bytes_by_hash[block_hash] for block_hash in deleted_hashes),
    )


async def _delete_window_subbatch(
    connection: Any,
    *,
    schema_name: str,
    window: _AmortizedSweepWindow,
    subbatch_rows: Sequence[dict[str, Any]],
    max_bytes: int,
    shared_gc: Any,
) -> tuple[Any, int]:
    """Verify concurrent delta V4 roots under exclusive lock and delete one sub-batch."""

    schema = _quote_ident(schema_name)
    subbatch_hashes = {bytes(row_data.get("block_hash") or b"") for row_data in subbatch_rows}
    subbatch_hashes.discard(b"")
    if not subbatch_hashes:
        return shared_gc.PTG2SharedBlockSweepPlan(), 0
    delta_keys = await _delta_v4_snapshot_keys(
        connection,
        schema_name,
        scanned_sealed_keys=window.sealed_snapshot_keys,
        v4_tables_available=window.v4_tables_available,
        finalizer_tables_available=window.finalizer_tables_available,
    )
    delta_reachable_hashes: set[bytes] = set()
    delta_packs = 0
    if delta_keys:
        delta_reachable_hashes, delta_packs = await shared_gc._v4_reachable_hashes_counted(
            connection,
            schema_name=schema_name,
            snapshot_keys=delta_keys,
            candidate_hashes=subbatch_hashes,
        )
    batch_reachable_hashes = (subbatch_hashes & window.reachable_hashes) | delta_reachable_hashes
    if batch_reachable_hashes:
        await connection.status(
            f"DELETE FROM {schema}.ptg2_v3_gc_candidate AS candidate "
            "WHERE candidate.block_hash = ANY(CAST(:block_hashes AS bytea[]))",
            block_hashes=sorted(batch_reachable_hashes),
        )
    filtered_rows = [
        row_data for row_data in subbatch_rows if bytes(row_data.get("block_hash") or b"") not in batch_reachable_hashes
    ]
    selected = shared_gc._select_hashes_under_byte_cap(filtered_rows, max_bytes=max_bytes)
    plan = await _delete_selected_window_blocks(
        connection,
        schema_name=schema_name,
        window=window,
        selected=selected,
        subbatch_size=len(subbatch_rows),
        shared_gc=shared_gc,
    )
    return plan, delta_packs


async def _run_subbatch_transaction(
    *,
    executor: Any | None,
    window: _AmortizedSweepWindow,
    subbatch_rows: Sequence[dict[str, Any]],
    config: _SweepWindowConfig,
    shared_gc: Any,
) -> tuple[Any, int]:
    """Run one sub-batch deletion on the supplied executor or a fresh exclusive tx."""

    if executor is not None and executor is not db:
        return await _delete_window_subbatch(
            executor,
            schema_name=config.schema_name,
            window=window,
            subbatch_rows=subbatch_rows,
            max_bytes=config.byte_limit,
            shared_gc=shared_gc,
        )
    async with db.acquire() as connection:
        await acquire_ptg2_lifecycle_lock(connection)
        return await _delete_window_subbatch(
            connection,
            schema_name=config.schema_name,
            window=window,
            subbatch_rows=subbatch_rows,
            max_bytes=config.byte_limit,
            shared_gc=shared_gc,
        )


async def _read_next_sweep_window(
    executor: Any | None,
    config: _SweepWindowConfig,
    shared_gc: Any,
) -> _AmortizedSweepWindow:
    if executor is not None and executor is not db:
        return await _scan_sweep_window(
            executor,
            schema_name=config.schema_name,
            max_bytes=config.byte_limit,
            window_rows=config.window_rows,
            shared_gc=shared_gc,
        )
    async with db.acquire() as scan_connection:
        return await _scan_sweep_window(
            scan_connection,
            schema_name=config.schema_name,
            max_bytes=config.byte_limit,
            window_rows=config.window_rows,
            shared_gc=shared_gc,
        )


async def _drain_layout_batches(
    config: _LayoutDrainConfig,
    *,
    executor: Any | None,
    shared_gc: Any,
) -> tuple[Any, int, bool]:
    """Drain eligible unbound layouts in bounded transactions until empty or budgeted."""

    if config.layout_limit == 0:
        return shared_gc.PTG2SharedLayoutGCStats(), 0, True
    total_layouts = 0
    total_hashes = 0
    total_bytes = 0
    batches = 0
    is_complete = True
    while True:
        if _is_budget_exhausted(batches, config.max_batches, config.deadline, config.monotonic):
            is_complete = False
            break
        batch_stats, has_more_work = await shared_gc._release_unbound_layouts_step(
            schema_name=config.schema_name,
            executor=executor,
            building_max_age_seconds=config.building_max_age_seconds,
            grace_seconds=config.grace_seconds,
            max_layouts=config.layout_limit,
            require_shared=config.require_shared,
        )
        if not batch_stats.tables_available:
            return batch_stats, batches, True
        if batch_stats.logical_layout_count or batch_stats.candidate_hash_count or has_more_work:
            batches += 1
        total_layouts += batch_stats.logical_layout_count
        total_hashes += batch_stats.candidate_hash_count
        total_bytes += batch_stats.stored_bytes
        if not has_more_work:
            break
    stats = shared_gc.PTG2SharedLayoutGCStats(
        logical_layout_count=total_layouts,
        candidate_hash_count=total_hashes,
        stored_bytes=total_bytes,
    )
    return stats, batches, is_complete


async def _execute_window_subbatches(
    window: _AmortizedSweepWindow,
    *,
    config: _SweepWindowConfig,
    executor: Any | None,
    shared_gc: Any,
    batches_so_far: int,
) -> tuple[list[bytes], int, int, int, bool]:
    deleted_hashes: list[bytes] = []
    deleted_bytes = 0
    batches_run = 0
    delta_packs_total = 0
    is_window_complete = True
    for offset in range(0, len(window.eligible_rows), config.row_limit):
        if _is_budget_exhausted(batches_so_far + batches_run, config.max_batches, config.deadline, config.monotonic):
            is_window_complete = False
            break
        subbatch = window.eligible_rows[offset : offset + config.row_limit]
        subbatch_plan, delta_packs = await _run_subbatch_transaction(
            executor=executor,
            window=window,
            subbatch_rows=subbatch,
            config=config,
            shared_gc=shared_gc,
        )
        delta_packs_total += delta_packs
        batches_run += 1
        if subbatch_plan.selected_hashes:
            deleted_hashes.extend(subbatch_plan.selected_hashes)
            deleted_bytes += subbatch_plan.stored_bytes
    return deleted_hashes, deleted_bytes, batches_run, delta_packs_total, is_window_complete


async def _drain_sweep_batches(
    config: _SweepWindowConfig,
    *,
    executor: Any | None,
    shared_gc: Any,
) -> tuple[Any, int, int, int, bool]:
    """Drain eligible CAS blocks using amortized read-only V4 map-pack windows."""

    if config.row_limit == 0 or config.byte_limit == 0:
        return shared_gc.PTG2SharedBlockSweepPlan(), 0, 0, 0, True
    deleted_hashes: list[bytes] = []
    deleted_bytes = 0
    sweep_batches = 0
    reachability_scans = 0
    packs_decoded = 0
    is_complete = True
    while True:
        if _is_budget_exhausted(sweep_batches, config.max_batches, config.deadline, config.monotonic):
            is_complete = False
            break
        window = await _read_next_sweep_window(executor, config, shared_gc)
        if not window.eligible_rows:
            break
        reachability_scans += 1
        packs_decoded += window.packs_decoded
        batch_hashes, batch_bytes, batches_run, delta_packs, completed_window = await _execute_window_subbatches(
            window,
            config=config,
            executor=executor,
            shared_gc=shared_gc,
            batches_so_far=sweep_batches,
        )
        deleted_hashes.extend(batch_hashes)
        deleted_bytes += batch_bytes
        sweep_batches += batches_run
        packs_decoded += delta_packs
        if not completed_window:
            is_complete = False
            break
        if not batch_hashes and not window.reachable_hashes:
            break
        if len(window.eligible_rows) < config.window_rows and not window.reachable_hashes:
            break
    plan = shared_gc.PTG2SharedBlockSweepPlan(
        selected_hashes=tuple(deleted_hashes),
        stored_bytes=deleted_bytes,
    )
    return plan, sweep_batches, reachability_scans, packs_decoded, is_complete


def _build_drain_configs(
    *,
    schema_name: str | None,
    opts: PTG2SharedGCDrainOptions,
    require_shared: bool,
    shared_gc: Any,
) -> tuple[_LayoutDrainConfig, _SweepWindowConfig]:
    if int(opts.max_batches) <= 0:
        raise ValueError("max_batches must be positive")
    if opts.max_seconds is not None and float(opts.max_seconds) <= 0:
        raise ValueError("max_seconds must be positive")
    resolved_schema = shared_gc.resolve_ptg2_schema(schema_name)
    layout_limit = shared_gc._layout_batch_rows(opts.max_layouts)
    row_limit = shared_gc._block_gc_max_rows(opts.max_rows)
    byte_limit = shared_gc._block_gc_max_bytes(opts.max_bytes)
    deadline = (opts.monotonic() + float(opts.max_seconds)) if opts.max_seconds is not None else None
    layout_config = _LayoutDrainConfig(
        schema_name=resolved_schema,
        building_max_age_seconds=opts.building_max_age_seconds,
        grace_seconds=opts.grace_seconds,
        layout_limit=layout_limit,
        max_batches=int(opts.max_batches),
        deadline=deadline,
        monotonic=opts.monotonic,
        require_shared=require_shared,
    )
    sweep_config = _SweepWindowConfig(
        schema_name=resolved_schema,
        row_limit=row_limit,
        byte_limit=byte_limit,
        window_rows=_reachability_window_rows(max(row_limit, 1), opts.reachability_window_rows),
        max_batches=int(opts.max_batches),
        deadline=deadline,
        monotonic=opts.monotonic,
    )
    return layout_config, sweep_config


async def drain_ptg2_shared_gc(
    *,
    schema_name: str | None = None,
    executor: Any | None = None,
    options: PTG2SharedGCDrainOptions | None = None,
    require_shared: bool = False,
) -> PTG2SharedGCDrainStats:
    """Drain unbound layouts and unreachable CAS blocks in bounded transactions."""

    from process.ptg_parts import ptg2_shared_gc as shared_gc

    layout_config, sweep_config = _build_drain_configs(
        schema_name=schema_name,
        opts=options or PTG2SharedGCDrainOptions(),
        require_shared=require_shared,
        shared_gc=shared_gc,
    )
    layouts, layout_batches, layouts_complete = await _drain_layout_batches(
        layout_config,
        executor=executor,
        shared_gc=shared_gc,
    )
    if not layouts.tables_available:
        return PTG2SharedGCDrainStats(
            layouts=layouts,
            sweep=shared_gc.PTG2SharedBlockSweepPlan(tables_available=False),
            layout_batches=layout_batches,
            is_complete=True,
        )
    sweep, sweep_batches, reachability_scans, packs_decoded, sweep_complete = await _drain_sweep_batches(
        sweep_config,
        executor=executor,
        shared_gc=shared_gc,
    )
    return PTG2SharedGCDrainStats(
        layouts=layouts,
        sweep=sweep,
        layout_batches=layout_batches,
        sweep_batches=sweep_batches,
        reachability_scans=reachability_scans,
        packs_decoded=packs_decoded,
        is_complete=layouts_complete and sweep_complete,
    )


__all__ = [
    "PTG2SharedGCDrainOptions",
    "PTG2SharedGCDrainStats",
    "PTG2_SHARED_GC_DRAIN_DEFAULT_MAX_BATCHES",
    "PTG2_SHARED_GC_DRAIN_WINDOW_MAX_ROWS",
    "drain_ptg2_shared_gc",
]

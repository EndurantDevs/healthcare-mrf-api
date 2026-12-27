# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Bounded parallel extraction, bulk organization prefetch, and source-chained relationship projection."""

from __future__ import annotations

import asyncio
import re
from collections.abc import Sequence
from contextlib import AsyncExitStack, suppress
from dataclasses import dataclass, field
from time import perf_counter
from typing import Any

import asyncpg

from db.plan_release_storage import storage_identifier
from process.network_phase_transactions import disable_coordinator_timeouts
from process.registry_fhir_catalog_reference_rollup import fhir_catalog_reference_workspace
from process.registry_fhir_catalog_sources import FHIRCatalogSourceDisposition
from process.registry_fhir_catalog_store import (
    TABLE_COLUMNS,
    _pool_worker_limit,
    fhir_catalog_copy_landings,
    write_fhir_catalog_rows,
)
from process.uhc_flex_practitioner_async_safety import drain_operation

_PARALLEL_CATALOG_WORKERS = 6
_EXPORT_BUFFER_MAX_BYTES = 8 * 1024 * 1024
_EXPORT_QUEUE_MAXSIZE = 12


@dataclass(frozen=True, slots=True)
class _WriteTargetContext:
    copy_target: Any
    loader_role: str
    control_schema: str


@dataclass(frozen=True, slots=True)
class _BufferedSourcePayload:
    index: int
    generation: str
    disposition: FHIRCatalogSourceDisposition
    batches: list[list]
    source_rows: int
    started: float


@dataclass(slots=True)
class _DirectExportState:
    buffered_batches: list[list] = field(default_factory=list)
    buffered_bytes: int = 0
    direct_stack: AsyncExitStack | None = None
    direct_conn: Any = None
    counts_by_kind: dict[str, Any] = field(
        default_factory=lambda: {"source_rows": 0, "observation_rows": 0, "copy_batches": 0, "payload_bytes": 0}
    )


def _unwrap_group_error(exc_group: BaseExceptionGroup) -> BaseException:
    current: BaseException = exc_group
    while isinstance(current, BaseExceptionGroup) and current.exceptions:
        current = current.exceptions[0]
    return current


def _estimated_batch_bytes(rows: Sequence[tuple]) -> int:
    total = 0
    for row in rows:
        for value in row:
            if isinstance(value, str):
                total += len(value)
            elif value is not None:
                total += 16
    return total


async def _write_buffered_source_observations(
    worker_conn,
    target_ctx: _WriteTargetContext,
    buffered_source: _BufferedSourcePayload,
) -> dict[str, Any]:
    """Write buffered observation batches and final source receipt atomically on one loader worker."""
    from process.registry_fhir_catalog_sync import _staged_source_row

    options_by_name = {"loader_role": target_ctx.loader_role, "control_schema": target_ctx.control_schema}
    counts_by_kind: dict[str, Any] = {
        "source_rows": buffered_source.source_rows,
        "observation_rows": 0,
        "copy_batches": 0,
        "payload_bytes": 0,
    }
    async with worker_conn.transaction():
        await disable_coordinator_timeouts(worker_conn)
        async with fhir_catalog_copy_landings(worker_conn, target_ctx.copy_target):
            for obs_batch in buffered_source.batches:
                receipt = await write_fhir_catalog_rows(
                    worker_conn,
                    target_ctx.copy_target,
                    "registry_fhir_catalog_observation",
                    obs_batch,
                    **options_by_name,
                )
                counts_by_kind["observation_rows"] += receipt["input_rows"]
                counts_by_kind["copy_batches"] += receipt["batches"]
                counts_by_kind["payload_bytes"] += receipt["payload_bytes"]
            await write_fhir_catalog_rows(
                worker_conn,
                target_ctx.copy_target,
                "registry_fhir_catalog_source",
                [_staged_source_row(buffered_source.disposition, buffered_source.generation, counts_by_kind)],
                columns=TABLE_COLUMNS["registry_fhir_catalog_source"][:-1],
                **options_by_name,
            )
    counts_by_kind["seconds"] = perf_counter() - buffered_source.started
    return counts_by_kind


async def _run_source_pool_extract_worker(
    source_pool,
    loader_pool,
    snapshot_id: str,
    queue: asyncio.Queue,
    target_ctx: _WriteTargetContext,
    extracted_by_index: dict[int, dict[str, Any]],
) -> None:
    """Drain extraction queue items using one snapshot-pinned source connection and per-source loader writes."""
    from process.registry_fhir_catalog_sync import stage_fhir_catalog_source

    async with AsyncExitStack() as stack:
        src_conn = await stack.enter_async_context(source_pool.acquire())
        workspace = await stack.enter_async_context(fhir_catalog_reference_workspace(src_conn))
        await stack.enter_async_context(src_conn.transaction(isolation="repeatable_read", readonly=True))
        await src_conn.execute(f"SET TRANSACTION SNAPSHOT '{snapshot_id}'")
        await src_conn.execute("SET LOCAL search_path = pg_catalog, pg_temp, public")
        await disable_coordinator_timeouts(src_conn)
        while True:
            queued = await queue.get()
            if queued is None:
                return
            idx, _generation, disposition = queued
            async with loader_pool.acquire() as ldr_conn, ldr_conn.transaction():
                await disable_coordinator_timeouts(ldr_conn)
                async with fhir_catalog_copy_landings(ldr_conn, target_ctx.copy_target):
                    extracted_by_index[idx] = await stage_fhir_catalog_source(
                        src_conn,
                        ldr_conn,
                        target_ctx.copy_target,
                        disposition,
                        loader_role=target_ctx.loader_role,
                        control_schema=target_ctx.control_schema,
                        reference_workspace=workspace,
                    )


async def _extract_via_source_pool(
    source_connection,
    source_pool,
    loader_pool_factory,
    target_ctx: _WriteTargetContext,
    pending_entries: Sequence[tuple[int, str, FHIRCatalogSourceDisposition, Any]],
) -> dict[int, dict[str, Any]] | None:
    """Extract sources concurrently across snapshot-pinned source_pool readers and loader_pool writers."""
    if (
        source_connection is None
        or source_pool is None
        or not isinstance(source_connection, (asyncpg.Connection, asyncpg.pool.PoolConnectionProxy))
        or not source_connection.is_in_transaction()
        or any(export is not None for _idx, _gen, _disp, export in pending_entries)
    ):
        return None
    pool_limit = _pool_worker_limit(source_pool, _PARALLEL_CATALOG_WORKERS + 1)
    # source_connection holds one slot of source_pool, so leave one slot headroom to avoid pool deadlock.
    source_slots = min(_PARALLEL_CATALOG_WORKERS, max(0, pool_limit - 1), len(pending_entries))
    if source_slots < 2:
        return None
    snapshot_id = str(await source_connection.fetchval("SELECT pg_catalog.pg_export_snapshot()") or "")
    if re.fullmatch(r"[0-9A-Fa-f-]+", snapshot_id) is None:
        return None
    queue: asyncio.Queue = asyncio.Queue()
    for idx, generation, disposition, _export in pending_entries:
        queue.put_nowait((idx, generation, disposition))
    extracted_by_index: dict[int, dict[str, Any]] = {}
    selected_error: BaseException | None = None
    async with loader_pool_factory(max_workers=source_slots) as loader_pool:
        worker_count = min(source_slots, _pool_worker_limit(loader_pool, source_slots))
        if worker_count < 2:
            return None
        for _ in range(worker_count):
            queue.put_nowait(None)
        try:
            async with asyncio.TaskGroup() as group:
                for _ in range(worker_count):
                    group.create_task(
                        _run_source_pool_extract_worker(
                            source_pool, loader_pool, snapshot_id, queue, target_ctx, extracted_by_index
                        )
                    )
        except BaseExceptionGroup as exc_group:
            selected_error = _unwrap_group_error(exc_group)
    if selected_error is not None:
        raise selected_error
    return extracted_by_index


async def _flush_direct_batch(state: _DirectExportState, target_ctx: _WriteTargetContext, batch: list) -> None:
    receipt = await write_fhir_catalog_rows(
        state.direct_conn,
        target_ctx.copy_target,
        "registry_fhir_catalog_observation",
        batch,
        loader_role=target_ctx.loader_role,
        control_schema=target_ctx.control_schema,
    )
    state.counts_by_kind["observation_rows"] += receipt["input_rows"]
    state.counts_by_kind["copy_batches"] += receipt["batches"]
    state.counts_by_kind["payload_bytes"] += receipt["payload_bytes"]


async def _open_direct_spill_stream(state: _DirectExportState, loader_pool, target_ctx: _WriteTargetContext) -> None:
    state.direct_stack = AsyncExitStack()
    state.direct_conn = await state.direct_stack.enter_async_context(loader_pool.acquire())
    await state.direct_stack.enter_async_context(state.direct_conn.transaction())
    await disable_coordinator_timeouts(state.direct_conn)
    await state.direct_stack.enter_async_context(fhir_catalog_copy_landings(state.direct_conn, target_ctx.copy_target))
    for pending_batch in state.buffered_batches:
        await _flush_direct_batch(state, target_ctx, pending_batch)
    state.buffered_batches.clear()


async def _rollback_direct_spill(direct_stack: AsyncExitStack) -> None:
    with suppress(BaseException):
        await direct_stack.__aexit__(RuntimeError, RuntimeError("replay_failed"), None)


async def _stream_single_export_entry(
    loader_pool,
    write_queue: asyncio.Queue,
    target_ctx: _WriteTargetContext,
    entry: tuple[int, str, FHIRCatalogSourceDisposition, Any],
) -> tuple[int, dict[str, Any]] | None:
    """Replay one source_export entry; queue bounded sources for parallel writers, stream huge ones directly."""
    from process.registry_fhir_catalog_sync import _staged_source_row

    idx, generation, disposition, export = entry
    if type(disposition) is not FHIRCatalogSourceDisposition or disposition.status != "accepted":
        raise ValueError("registry_fhir_catalog_source_not_accepted")
    started = perf_counter()
    state = _DirectExportState()

    async def _on_observations(observation_rows) -> None:
        batch_rows = list(observation_rows)
        if state.direct_conn is not None:
            await _flush_direct_batch(state, target_ctx, batch_rows)
            return
        state.buffered_bytes += _estimated_batch_bytes(batch_rows)
        state.buffered_batches.append(batch_rows)
        if state.buffered_bytes > _EXPORT_BUFFER_MAX_BYTES:
            await _open_direct_spill_stream(state, loader_pool, target_ctx)

    try:
        source_rows = await export["replay"](disposition.descriptor, _on_observations)
        if state.direct_conn is not None and state.direct_stack is not None:
            state.counts_by_kind["source_rows"] = source_rows
            await write_fhir_catalog_rows(
                state.direct_conn,
                target_ctx.copy_target,
                "registry_fhir_catalog_source",
                [_staged_source_row(disposition, generation, state.counts_by_kind)],
                columns=TABLE_COLUMNS["registry_fhir_catalog_source"][:-1],
                loader_role=target_ctx.loader_role,
                control_schema=target_ctx.control_schema,
            )
            await state.direct_stack.aclose()
            state.direct_stack = None
            state.counts_by_kind["seconds"] = perf_counter() - started
            return idx, state.counts_by_kind
    except BaseException:
        if state.direct_stack is not None:
            await drain_operation(_rollback_direct_spill(state.direct_stack), preserve_cancellation=True)
        raise
    await write_queue.put(
        _BufferedSourcePayload(idx, generation, disposition, state.buffered_batches, source_rows, started)
    )
    return None


async def _run_export_writer_worker(
    loader_pool,
    write_queue: asyncio.Queue,
    target_ctx: _WriteTargetContext,
    extracted_by_index: dict[int, dict[str, Any]],
) -> None:
    while True:
        buffered_source = await write_queue.get()
        if buffered_source is None:
            return
        async with loader_pool.acquire() as worker_conn:
            extracted_by_index[buffered_source.index] = await _write_buffered_source_observations(
                worker_conn, target_ctx, buffered_source
            )


async def _extract_via_source_export(
    loader_pool_factory,
    target_ctx: _WriteTargetContext,
    pending_entries: Sequence[tuple[int, str, FHIRCatalogSourceDisposition, Any]],
) -> dict[int, dict[str, Any]] | None:
    """Pipeline single-connection source_export replay into bounded concurrent loader_pool writers."""
    if any(export is None for _idx, _gen, _disp, export in pending_entries):
        return None
    requested = min(_PARALLEL_CATALOG_WORKERS, len(pending_entries))
    extracted_by_index: dict[int, dict[str, Any]] = {}
    selected_error: BaseException | None = None
    async with loader_pool_factory(max_workers=requested) as loader_pool:
        worker_count = min(requested, _pool_worker_limit(loader_pool, requested))
        if worker_count < 2:
            return None
        writer_workers = max(1, worker_count - 1) if worker_count >= 3 else worker_count
        write_queue: asyncio.Queue = asyncio.Queue(maxsize=_EXPORT_QUEUE_MAXSIZE)

        async def _producer() -> None:
            for entry in pending_entries:
                direct_result = await _stream_single_export_entry(loader_pool, write_queue, target_ctx, entry)
                if direct_result is not None:
                    extracted_by_index[direct_result[0]] = direct_result[1]
            for _ in range(writer_workers):
                await write_queue.put(None)

        try:
            async with asyncio.TaskGroup() as group:
                group.create_task(_producer())
                for _ in range(writer_workers):
                    group.create_task(
                        _run_export_writer_worker(loader_pool, write_queue, target_ctx, extracted_by_index)
                    )
        except BaseExceptionGroup as exc_group:
            selected_error = _unwrap_group_error(exc_group)
    if selected_error is not None:
        raise selected_error
    return extracted_by_index


async def extract_catalog_sources_parallel(
    source_connection,
    source_pool,
    loader_pool_factory,
    copy_target,
    pending_entries: Sequence[tuple[int, str, FHIRCatalogSourceDisposition, Any]],
    *,
    loader_role: str,
    control_schema: str,
) -> dict[int, dict[str, Any]] | None:
    """Extract pending catalog sources concurrently using either source_pool snapshot or source_export pipelining."""
    if loader_pool_factory is None or len(pending_entries) < 2:
        return None
    target_ctx = _WriteTargetContext(copy_target, loader_role, control_schema)
    if source_connection is not None and source_pool is not None:
        extracted = await _extract_via_source_pool(
            source_connection, source_pool, loader_pool_factory, target_ctx, pending_entries
        )
        if extracted is not None:
            return extracted
    if all(export is not None for _idx, _gen, _disp, export in pending_entries):
        return await _extract_via_source_export(loader_pool_factory, target_ctx, pending_entries)
    return None


async def prefetch_standard_network_organizations(
    connection, namespace: str, generations: Sequence[str]
) -> dict[str, list[dict[str, str]]]:
    """Fetch bounded automatic network Organization observations for standard sources in one ordered query."""
    from db.registry_fhir_catalog import AUTOMATIC_NETWORKS_PER_CATALOG, AUTOMATIC_NETWORKS_PER_SOURCE

    if not generations:
        return {}
    org_rows = await connection.fetch(
        "WITH wanted(source_generation) AS (SELECT unnest($1::text[])), "
        "edge_targets AS MATERIALIZED ("
        "SELECT DISTINCT o.source_generation,(o.document_json->>'network_resource_id') COLLATE \"C\" AS resource_id "
        f"FROM {namespace}.registry_fhir_catalog_observation o "
        "JOIN wanted w USING (source_generation) "
        "WHERE o.observation_kind='edge' AND o.document_json->>'network_resource_id' IS NOT NULL"
        "), matched AS ("
        "SELECT o.source_generation,o.resource_id,o.document_json::text AS document,"
        'row_number() OVER (PARTITION BY o.source_generation ORDER BY o.resource_id COLLATE "C") AS src_ord '
        f"FROM {namespace}.registry_fhir_catalog_observation o "
        "JOIN wanted w USING (source_generation) "
        "LEFT JOIN edge_targets et "
        'ON et.source_generation=o.source_generation AND et.resource_id=o.resource_id COLLATE "C" '
        "WHERE o.resource_type='Organization' AND o.observation_kind='organization' "
        "AND (o.document_json->'declared_network'='true'::jsonb OR et.resource_id IS NOT NULL)"
        ") "
        "SELECT source_generation,resource_id,document FROM matched "
        "WHERE src_ord <= $2 "
        'ORDER BY source_generation COLLATE "C",resource_id COLLATE "C" '
        "LIMIT $3",
        list(generations),
        AUTOMATIC_NETWORKS_PER_SOURCE + 1,
        AUTOMATIC_NETWORKS_PER_CATALOG + 1,
    )
    if len(org_rows) > AUTOMATIC_NETWORKS_PER_CATALOG:
        return {}
    organizations_by_generation: dict[str, list[dict[str, str]]] = {generation: [] for generation in generations}
    for org_row in org_rows:
        source_orgs = organizations_by_generation[org_row["source_generation"]]
        source_orgs.append({"resource_id": org_row["resource_id"], "document": org_row["document"]})
        if len(source_orgs) > AUTOMATIC_NETWORKS_PER_SOURCE:
            return {}
    return organizations_by_generation


async def _run_relationship_chain_worker(
    loader_pool,
    queue: asyncio.Queue,
    copy_target,
    snapshot: dict,
    options_by_name: dict[str, Any],
    counts_by_index: dict[int, int],
) -> None:
    from process.registry_fhir_catalog_sync import project_fhir_catalog_relationships

    while True:
        chain = await queue.get()
        if chain is None:
            return
        for idx, _generation, disposition, status in chain:
            async with loader_pool.acquire() as worker_conn, worker_conn.transaction():
                await disable_coordinator_timeouts(worker_conn)
                async with fhir_catalog_copy_landings(worker_conn, copy_target):
                    counts_by_index[idx] = await project_fhir_catalog_relationships(
                        worker_conn,
                        copy_target,
                        disposition,
                        snapshot,
                        grant=options_by_name["grant"],
                        loader_role=options_by_name["loader_role"],
                        status=status,
                        approved_maps=options_by_name["approved_maps"],
                    )


async def project_relationships_parallel(
    loader_pool_factory,
    copy_target,
    snapshot: dict,
    jobs: Sequence[tuple[int, str, FHIRCatalogSourceDisposition, str]],
    *,
    grant,
    loader_role: str,
    approved_maps: tuple[tuple, tuple],
) -> dict[int, int]:
    """Project relationships across 6 workers grouped by source_id chains to prevent relationship_id collisions."""
    if not jobs:
        return {}
    chains_by_source: dict[str, list[tuple[int, str, FHIRCatalogSourceDisposition, str]]] = {}
    for job in jobs:
        chains_by_source.setdefault(job[2].descriptor["coordinates"]["source_id"], []).append(job)
    chains = list(chains_by_source.values())
    requested = min(_PARALLEL_CATALOG_WORKERS, len(chains))
    counts_by_index: dict[int, int] = {}
    selected_error: BaseException | None = None
    options_by_name = {"grant": grant, "loader_role": loader_role, "approved_maps": approved_maps}
    async with loader_pool_factory(max_workers=requested) as loader_pool:
        worker_count = min(requested, _pool_worker_limit(loader_pool, requested))
        queue: asyncio.Queue = asyncio.Queue()
        for chain in chains:
            queue.put_nowait(chain)
        for _ in range(worker_count):
            queue.put_nowait(None)
        try:
            async with asyncio.TaskGroup() as group:
                for _ in range(worker_count):
                    group.create_task(
                        _run_relationship_chain_worker(
                            loader_pool, queue, copy_target, snapshot, options_by_name, counts_by_index
                        )
                    )
        except BaseExceptionGroup as exc_group:
            selected_error = _unwrap_group_error(exc_group)
    if selected_error is not None:
        raise selected_error
    return counts_by_index


async def _collect_pending_extracts(
    spec, ordered_entries, cached_generations: set[str], donor_by_generation: dict
) -> tuple[list[tuple[int, str, FHIRCatalogSourceDisposition, Any]], bool]:
    from process.registry_fhir_catalog_sync import _remove_stale_observations, _source_catalog_export
    from process.registry_fhir_plan_tier import needs_plan_tier_refresh
    from process.registry_native_network_catalog import is_native_catalog_source

    source_connection, _workspace, exports_by_profile = spec.source_reads
    pending_extracts: list[tuple[int, str, FHIRCatalogSourceDisposition, Any]] = []
    has_mutations = bool(donor_by_generation)
    for idx, (generation, disposition) in enumerate(ordered_entries):
        if is_native_catalog_source(disposition.descriptor):
            continue
        needs_refresh = needs_plan_tier_refresh(spec.previous, spec.snapshot, disposition.descriptor)
        if needs_refresh:
            await _remove_stale_observations(spec.loader, spec.copy_target, generation)
            has_mutations = True
        if generation in donor_by_generation:
            continue
        if generation not in cached_generations or needs_refresh:
            export = _source_catalog_export(disposition.descriptor, exports_by_profile)
            if export is None and source_connection is None:
                raise ValueError("registry_fhir_catalog_source_reader_required")
            pending_extracts.append((idx, generation, disposition, export))
    return pending_extracts, has_mutations


async def _stage_pending_extracts_for_parallel(
    spec,
    ordered_entries,
    cached_generations: set[str],
    donor_by_generation: dict,
    loader_pool_factory,
    source_pool,
) -> dict[int, dict[str, Any]]:
    """Run Stage 3A extraction across parallel workers (or inline fallback) before opening pg_temp tables."""
    from process.network_phase_transactions import commit_phase, held_phase
    from process.registry_fhir_catalog_reporting import current_fhir_catalog_report
    from process.registry_fhir_catalog_sync import stage_fhir_catalog_source

    pending_extracts, has_mutations = await _collect_pending_extracts(
        spec, ordered_entries, cached_generations, donor_by_generation
    )
    if not pending_extracts:
        return {}
    if report := current_fhir_catalog_report():
        for _idx, generation, _disp, _export in pending_extracts:
            report.source_started(generation)
    if has_mutations or len(pending_extracts) >= 2:
        await commit_phase(spec.loader)
        await disable_coordinator_timeouts(spec.loader)
    extracted = await extract_catalog_sources_parallel(
        spec.source_reads[0],
        source_pool,
        loader_pool_factory,
        spec.copy_target,
        pending_extracts,
        loader_role=spec.config.loader_role,
        control_schema=spec.config.grant.control_schema,
    )
    if extracted is not None:
        await commit_phase(spec.loader)
        await disable_coordinator_timeouts(spec.loader)
        return extracted
    extracted_by_index: dict[int, dict[str, Any]] = {}
    with held_phase(spec.loader):
        async with fhir_catalog_copy_landings(spec.loader, spec.copy_target):
            for idx, _generation, disposition, export in pending_extracts:
                export_options = {"source_export": export} if export is not None else {}
                extracted_by_index[idx] = await stage_fhir_catalog_source(
                    spec.source_reads[0],
                    spec.loader,
                    spec.copy_target,
                    disposition,
                    loader_role=spec.config.loader_role,
                    control_schema=spec.config.grant.control_schema,
                    reference_workspace=spec.source_reads[1],
                    **export_options,
                )
    await commit_phase(spec.loader)
    await disable_coordinator_timeouts(spec.loader)
    return extracted_by_index


@dataclass(slots=True)
class _Stage3BState:
    ordered_entries: list[tuple[str, FHIRCatalogSourceDisposition]]
    extracted_by_index: dict[int, dict[str, Any]]
    donor_by_generation: dict
    reusable_generations: set[str]


async def _stage3b_extraction_receipt(
    spec, state: _Stage3BState, idx: int, generation: str, disposition: FHIRCatalogSourceDisposition
) -> tuple[dict[str, Any], FHIRCatalogSourceDisposition]:
    """Resolve Stage 3A extraction or reuse receipt and refresh retained descriptors when needed."""
    from process.registry_fhir_catalog_reporting import current_fhir_catalog_report
    from process.registry_fhir_catalog_sync import _refresh_retained_descriptor

    if idx in state.extracted_by_index:
        return state.extracted_by_index[idx], disposition
    if report := current_fhir_catalog_report():
        report.source_started(generation)
    extraction_by_kind: dict[str, Any] = {"reused_observations": True}
    if generation in state.donor_by_generation:
        extraction_by_kind["reused_metadata_generation"] = state.donor_by_generation[generation]
    elif disposition.descriptor["profile"] == "retained_normalized":
        disposition = await _refresh_retained_descriptor(spec.loader, spec.copy_target, generation, disposition)
    return extraction_by_kind, disposition


async def _project_stage3b_relationships(
    spec,
    idx: int,
    entry: tuple[str, FHIRCatalogSourceDisposition],
    counts_by_kind: dict[str, Any],
    *,
    started: float,
    plan_tier_source_ids: set[str],
    pending_rel_jobs: list,
) -> None:
    """Reuse copied relationships, run inline for plan-tier sources, or enqueue for Stage 3C workers."""
    from process.registry_fhir_catalog_sync import (
        _can_reuse_published_source,
        _candidate_projection,
        _project_plan_tier_source,
        _reuse_published_relationships,
        project_fhir_catalog_relationships,
    )
    from process.registry_fhir_plan_tier import supports_plan_tiers

    generation, disposition = entry
    descriptor = disposition.descriptor
    scope = _candidate_projection(spec.loader, spec.copy_target, spec.snapshot)
    can_reuse = _can_reuse_published_source(spec.loader, spec.copy_target, spec.snapshot, descriptor)
    reused = await _reuse_published_relationships(
        spec.loader,
        spec.copy_target,
        scope["previous_schema"] if can_reuse and scope is not None else None,
        descriptor,
        spec.snapshot,
        spec.config.grant,
        spec.config.loader_role,
        bool(counts_by_kind.get("reused_organizations")),
    )
    status = "last_good" if descriptor["profile"] == "retained_normalized" else "current"
    if reused is not None:
        counts_by_kind.update(relationships=reused, reused_relationships=reused, seconds=perf_counter() - started)
        return
    if descriptor["coordinates"]["source_id"] not in plan_tier_source_ids:
        pending_rel_jobs.append((idx, generation, disposition, status))
        counts_by_kind["_started"] = started
        return
    counts_by_kind["relationships"] = await project_fhir_catalog_relationships(
        spec.loader,
        spec.copy_target,
        disposition,
        spec.snapshot,
        grant=spec.config.grant,
        loader_role=spec.config.loader_role,
        status=status,
    )
    if supports_plan_tiers(descriptor):
        typed_counts = await _project_plan_tier_source(
            spec.loader, spec.copy_target, disposition, spec.snapshot, spec.config.grant, spec.config.loader_role
        )
        for kind, count in typed_counts.items():
            counts_by_kind[kind] += count
    counts_by_kind["seconds"] = perf_counter() - started


async def _project_stage3b_entry(
    spec,
    state: _Stage3BState,
    idx: int,
    entry: tuple[str, FHIRCatalogSourceDisposition],
    *,
    plan_tier_source_ids: set[str],
    pending_rel_jobs: list,
) -> dict[str, Any]:
    """Project one source's organizations deterministically and dispatch its relationship stage."""
    from process.registry_fhir_catalog_sync import _project_source_organizations, _source_catalog_export

    generation, disposition = entry
    started = perf_counter()
    extraction_by_kind, disposition = await _stage3b_extraction_receipt(spec, state, idx, generation, disposition)
    export = _source_catalog_export(disposition.descriptor, spec.source_reads[2])
    counts_by_kind = await _project_source_organizations(
        spec.loader,
        spec.copy_target,
        disposition,
        spec.snapshot,
        grant=spec.config.grant,
        loader_role=spec.config.loader_role,
        source_connection=spec.source_reads[0],
        **({"source_export": export} if export is not None else {}),
    )
    await _project_stage3b_relationships(
        spec,
        idx,
        (generation, disposition),
        counts_by_kind,
        started=started,
        plan_tier_source_ids=plan_tier_source_ids,
        pending_rel_jobs=pending_rel_jobs,
    )
    return {"extraction": extraction_by_kind, "projection": counts_by_kind}


async def _prefetch_stage3b_standard_orgs(spec, state: _Stage3BState, receipts_by_index: dict) -> dict:
    """Bulk-prefetch Organization observations for unverified non-hygiene sources in one SQL query."""
    from process.registry_fhir_catalog_network_policy import automatic_network_hygiene_kind
    from process.registry_fhir_catalog_sync import _candidate_projection

    scope = _candidate_projection(spec.loader, spec.copy_target, spec.snapshot)
    verified_orgs = scope.get("verified_reused_organizations", {}) if scope is not None else {}
    standard_gens = [
        gen
        for idx, (gen, disp) in enumerate(state.ordered_entries)
        if idx not in receipts_by_index
        and gen not in verified_orgs
        and automatic_network_hygiene_kind(disp.descriptor) is None
    ]
    return await prefetch_standard_network_organizations(
        spec.loader, storage_identifier(spec.copy_target.schema_name), standard_gens
    )


async def _enter_stage3b_contexts(writes: AsyncExitStack, spec, reusable_generations: set[str]) -> None:
    """Enter held-phase temp tables and projection context vars for Stage 3B."""
    from db.registry_fhir_catalog import AUTOMATIC_NETWORKS_PER_CATALOG
    from process.network_phase_transactions import held_phase
    from process.registry_fhir_catalog_identity import fhir_catalog_identity_stage
    from process.registry_fhir_catalog_sync import (
        _AUTOMATIC_NETWORKS_REMAINING,
        _catalog_projection_inputs,
        _fhir_catalog_network_targets_stage,
    )

    writes.enter_context(held_phase(spec.loader))
    await writes.enter_async_context(fhir_catalog_copy_landings(spec.loader, spec.copy_target))
    await writes.enter_async_context(fhir_catalog_identity_stage(spec.loader))
    await writes.enter_async_context(_fhir_catalog_network_targets_stage(spec.loader))
    writes.enter_context(_AUTOMATIC_NETWORKS_REMAINING.set(AUTOMATIC_NETWORKS_PER_CATALOG))
    writes.enter_context(
        _catalog_projection_inputs(
            spec.loader, spec.copy_target, spec.previous, spec.snapshot, generations=reusable_generations
        )
    )


async def _run_stage3b_organizations(
    spec,
    state: _Stage3BState,
    accounting_by_phase: dict,
) -> tuple[dict[int, dict[str, Any]], list[tuple[int, str, FHIRCatalogSourceDisposition, str]], tuple[tuple, tuple]]:
    """Run Stage 3B manual, native, bulk-prefetched deterministic org allocation, and plan-tier projection."""
    from process.registry_fhir_catalog_sync import (
        _PREFETCHED_ORGANIZATIONS,
        _approved_maps,
        _invalidate_verified_reused_caches,
        _preverify_reusable_sources,
        _stage_native_catalog_batch,
        project_manual_fhir_catalog,
    )
    from process.registry_fhir_plan_tier import supports_plan_tiers
    from process.registry_native_network_catalog import is_native_catalog_source

    cached_generations = (
        {entry["source_generation"] for entry in spec.previous["source_vector_json"]} if spec.previous else set()
    )
    plan_tier_source_ids = {
        disp.descriptor["coordinates"]["source_id"]
        for _gen, disp in state.ordered_entries
        if not is_native_catalog_source(disp.descriptor) and supports_plan_tiers(disp.descriptor)
    }
    pending_rel_jobs: list[tuple[int, str, FHIRCatalogSourceDisposition, str]] = []
    async with AsyncExitStack() as writes:
        await _enter_stage3b_contexts(writes, spec, state.reusable_generations)
        accounting_by_phase["manual"] = await project_manual_fhir_catalog(
            spec.loader, spec.copy_target, spec.snapshot, **spec.options_by_name
        )
        receipts_by_index = await _stage_native_catalog_batch(
            spec.config, spec.loader, spec.copy_target, state.ordered_entries, spec.snapshot
        )
        await _preverify_reusable_sources(
            spec, state.ordered_entries, receipts_by_index, state.donor_by_generation, cached_generations
        )
        prefetch_token = _PREFETCHED_ORGANIZATIONS.set(
            await _prefetch_stage3b_standard_orgs(spec, state, receipts_by_index)
        )
        try:
            for idx, entry in enumerate(state.ordered_entries):
                if idx not in receipts_by_index:
                    receipts_by_index[idx] = await _project_stage3b_entry(
                        spec,
                        state,
                        idx,
                        entry,
                        plan_tier_source_ids=plan_tier_source_ids,
                        pending_rel_jobs=pending_rel_jobs,
                    )
        finally:
            _PREFETCHED_ORGANIZATIONS.reset(prefetch_token)
            _invalidate_verified_reused_caches(spec.loader, spec.copy_target, spec.snapshot)
        approved_maps = await _approved_maps(
            spec.loader, spec.config.grant.control_schema, spec.snapshot["metadata_approved_revision"]
        )
    return receipts_by_index, pending_rel_jobs, approved_maps


async def _run_parallel_tail_writes(spec, reusable_generations: set[str], accounting_by_phase: dict) -> None:
    """Run carried-relationship refresh and reviewed-product projection after Stage 3C commits."""
    from process.network_phase_transactions import held_phase
    from process.registry_fhir_catalog_sync import (
        _catalog_projection_inputs,
        project_reviewed_fhir_catalog_products,
        refresh_carried_fhir_catalog_relationships,
    )

    async with AsyncExitStack() as tail_writes:
        tail_writes.enter_context(held_phase(spec.loader))
        await tail_writes.enter_async_context(fhir_catalog_copy_landings(spec.loader, spec.copy_target))
        tail_writes.enter_context(
            _catalog_projection_inputs(
                spec.loader, spec.copy_target, spec.previous, spec.snapshot, generations=reusable_generations
            )
        )
        accounting_by_phase["carried_relationships"] = await refresh_carried_fhir_catalog_relationships(
            spec.loader,
            spec.copy_target,
            spec.snapshot,
            current_generations=tuple(spec.current_by_generation),
            grant=spec.config.grant,
            loader_role=spec.config.loader_role,
        )
        accounting_by_phase["products"] = await project_reviewed_fhir_catalog_products(
            spec.loader,
            spec.copy_target,
            spec.snapshot,
            grant=spec.config.grant,
            loader_role=spec.config.loader_role,
            source_generations=tuple(spec.current_by_generation),
        )


async def _run_stage3c_and_report(
    spec,
    ordered_entries,
    receipts_by_index: dict[int, dict[str, Any]],
    pending_rel_jobs: list,
    *,
    loader_pool_factory,
    approved_maps: tuple[tuple, tuple],
) -> None:
    """Commit Stage 3B, project pending relationships across source_id chains, and emit source reports."""
    from process.network_phase_transactions import commit_phase
    from process.registry_fhir_catalog_reporting import current_fhir_catalog_report

    await commit_phase(spec.loader)
    await disable_coordinator_timeouts(spec.loader)
    if pending_rel_jobs:
        rel_counts = await project_relationships_parallel(
            loader_pool_factory,
            spec.copy_target,
            spec.snapshot,
            pending_rel_jobs,
            grant=spec.config.grant,
            loader_role=spec.config.loader_role,
            approved_maps=approved_maps,
        )
        for idx, rel_count in rel_counts.items():
            proj = receipts_by_index[idx]["projection"]
            proj["relationships"] = rel_count
            proj["seconds"] = perf_counter() - proj.pop("_started", perf_counter())
        await commit_phase(spec.loader)
        await disable_coordinator_timeouts(spec.loader)
    if report := current_fhir_catalog_report():
        for idx, (generation, _disposition) in enumerate(ordered_entries):
            receipt = receipts_by_index[idx]
            if "projection" in receipt and "extraction" in receipt:
                report.source_prepared(generation, receipt["extraction"], receipt["projection"])


async def has_run_parallel_catalog_writes(
    spec,
    reusable_generations: set[str],
    accounting_by_phase: dict,
    *,
    loader_pool_factory,
    source_pool,
    needs_rel_staging_idx: bool,
) -> bool:
    """Execute 3-stage parallel extraction, deterministic org allocation, and chained relationship projection."""
    from process.network_phase_transactions import can_commit_phase
    from process.registry_fhir_catalog_sync import _reuse_catalog_observations, _transient_relationship_staging_indexes
    from process.registry_fhir_plan_tier import extraction_transform
    from process.registry_native_network_catalog import is_native_catalog_source

    if spec.source_companies_only or loader_pool_factory is None or not can_commit_phase(spec.loader):
        return False
    ordered_entries = list(spec.current_by_generation.items())
    pending_non_reused_generations = [
        gen
        for gen, disp in ordered_entries
        if not is_native_catalog_source(disp.descriptor) and gen not in reusable_generations
    ]
    if len(pending_non_reused_generations) <= 2:
        return False

    cached_generations = (
        {entry["source_generation"] for entry in spec.previous["source_vector_json"]} if spec.previous else set()
    )
    with extraction_transform(spec.snapshot["projector_version"]):
        donor_by_generation = await _reuse_catalog_observations(
            spec.config, spec.loader, spec.copy_target, spec.snapshot, spec.previous, spec.current_by_generation
        )
        extracted_by_index = await _stage_pending_extracts_for_parallel(
            spec, ordered_entries, cached_generations, donor_by_generation, loader_pool_factory, source_pool
        )
        async with _transient_relationship_staging_indexes(
            spec.loader, spec.copy_target.schema_name, is_incremental=needs_rel_staging_idx
        ):
            receipts_by_index, pending_rel_jobs, approved_maps = await _run_stage3b_organizations(
                spec,
                _Stage3BState(ordered_entries, extracted_by_index, donor_by_generation, reusable_generations),
                accounting_by_phase,
            )
            await _run_stage3c_and_report(
                spec,
                ordered_entries,
                receipts_by_index,
                pending_rel_jobs,
                loader_pool_factory=loader_pool_factory,
                approved_maps=approved_maps,
            )
            accounting_by_phase["sources"] = [receipts_by_index[idx] for idx in range(len(ordered_entries))]
            await _run_parallel_tail_writes(spec, reusable_generations, accounting_by_phase)
    return True

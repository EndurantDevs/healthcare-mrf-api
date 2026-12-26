# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Parallel final candidate validation over a shared exported REPEATABLE READ snapshot."""

from __future__ import annotations

import asyncio
import re
from dataclasses import dataclass
from uuid import UUID

import asyncpg

from process.network_address_projection import PinnedAddressSource, _has_binding_location_index, _identifier
from process.network_compact_custom_preparation import compact_carrier_receipt
from process.network_compact_dependencies import compact_slice_ref_digest
from process.network_compact_layout import is_independent_network_candidate
from process.network_compact_offices import CompactOfficeSources, OfficeRepin
from process.network_compact_readiness import _require, compact_readiness, is_compact_candidate
from process.network_compact_validation import (
    _check_typed_chunk,
    _typed_memberships_match,
    _validation_chunks,
    _verify_typed_memberships,
)
from process.network_ctid_waves import clamped_pool_workers
from process.network_em_provider_inputs import verify_candidate_em_provider_inputs
from process.network_factored_membership import is_factored_membership_candidate, require_factored_not_null_keys
from process.network_membership_validation import _json_object, _scope_report
from process.network_phase_transactions import (
    can_commit_phase,
    current_worker_pool_factory,
    disable_coordinator_timeouts,
    pin_phase_address,
)
from process.network_published_api_pin import pinned_candidate_layout
from process.registry_fhir_serving_preservation import SUMMARY_KEY as PRESERVATION_KEY
from process.registry_source_inventory_store import load_source_inventory
from process.registry_source_retention import verify_registry_source_retention_rows
from process.registry_typed_membership_parity import (
    has_order_index,
    is_typed_candidate,
    require_not_null_keys,
    require_order_index,
)

_SNAPSHOT_ID_RE = re.compile(r"^[0-9A-Fa-f-]+$")
_WORKER_VALIDATION_SETTINGS = (
    ("work_mem", "1GB"),
    ("max_parallel_workers_per_gather", "4"),
    ("jit", "off"),
)
_CHUNK_WORKER_SETTINGS = (
    ("work_mem", "512MB"),
    ("max_parallel_workers_per_gather", "2"),
    ("jit", "off"),
)
_MAX_CHUNK_WORKERS = 4


@dataclass(frozen=True, slots=True)
class _ValidationFanoutContext:
    copy_target: object
    candidate: object
    layout: object
    serving: dict
    control_schema: str
    should_load_inventory: bool


@dataclass(slots=True)
class _ChunkScanState:
    has_mismatch: bool = False


def can_defer_inventory_for_preservation(candidate) -> bool:
    """Return True when FHIR serving preservation is guaranteed absent and executes zero SQL."""
    try:
        if "source_generations" not in candidate or "validation_json" not in candidate:
            return False
        generations_by_source = _json_object(candidate["source_generations"])
        report_by_field = _json_object(candidate["validation_json"])
        has_expected_head = bool(candidate["expected_head"]) if "expected_head" in candidate else True
    except KeyError, TypeError, ValueError:
        return False
    if type(generations_by_source) is not dict or type(report_by_field) is not dict:
        return False
    if PRESERVATION_KEY in generations_by_source or PRESERVATION_KEY in report_by_field:
        return False
    return "imported_source_inventory" in generations_by_source or not has_expected_head


def _flatten_group_exceptions(exc_group: BaseExceptionGroup) -> list[BaseException]:
    leaves: list[BaseException] = []
    for member in exc_group.exceptions:
        if isinstance(member, BaseExceptionGroup):
            leaves.extend(_flatten_group_exceptions(member))
        else:
            leaves.append(member)
    return leaves


def _select_primary_group_error(exc_group: ExceptionGroup) -> BaseException:
    leaves = _flatten_group_exceptions(exc_group)
    for error in leaves:
        if getattr(error, "sqlstate", None) != "22023":
            return error
    return leaves[0]


async def can_export_validation_snapshot(connection, *, is_top_level_snapshot: bool) -> bool:
    """Return True when connection can safely call pg_export_snapshot without risking SQLSTATE 25001."""
    if (
        not isinstance(connection, asyncpg.Connection)
        or current_worker_pool_factory() is None
        or not (is_top_level_snapshot or can_commit_phase(connection))
    ):
        return False
    return await connection.fetchval("SELECT pg_catalog.pg_current_xact_id_if_assigned() IS NULL") is True


async def _export_validation_snapshot(connection) -> str:
    await disable_coordinator_timeouts(connection)
    snapshot_id = str(await connection.fetchval("SELECT pg_catalog.pg_export_snapshot()") or "")
    if not _SNAPSHOT_ID_RE.fullmatch(snapshot_id):
        raise RuntimeError(f"Invalid PostgreSQL exported snapshot identifier: {snapshot_id!r}")
    return snapshot_id


async def _run_in_exported_snapshot(pool, snapshot_id: str, settings, work_fn):
    async with pool.acquire() as worker_conn:
        async with worker_conn.transaction(isolation="repeatable_read", readonly=True):
            await worker_conn.execute(f"SET TRANSACTION SNAPSHOT '{snapshot_id}'")
            await disable_coordinator_timeouts(worker_conn)
            await worker_conn.execute("SET LOCAL client_connection_check_interval = '1s'")
            for setting_name, setting_value in settings:
                await worker_conn.execute("SELECT pg_catalog.set_config($1, $2, true)", setting_name, setting_value)
            return await work_fn(worker_conn)


async def _has_verified_slice_branch(worker_conn, ctx: _ValidationFanoutContext) -> bool:
    namespace = _identifier(ctx.copy_target.schema_name)
    binding_table = f"{namespace}.provider_location_binding"
    artifact_ids = [artifact.candidate_id for artifact in ctx.layout.artifacts]
    _require(
        await worker_conn.fetchval(
            f"SELECT NOT EXISTS(SELECT FROM {namespace}.network_slice_ref "
            "WHERE NOT artifact_candidate_id=ANY($1::uuid[]))",
            artifact_ids,
        )
    )
    if not await _has_binding_location_index(worker_conn, binding_table):
        return False
    _require(
        ctx.serving["slice_ref_sha256"]
        == await compact_slice_ref_digest(worker_conn, ctx.copy_target.schema_name, include_reuse_keys=True)
    )
    if is_factored_membership_candidate(ctx.candidate):
        await require_factored_not_null_keys(worker_conn, ctx.copy_target.schema_name)
    else:
        await require_not_null_keys(worker_conn, f"{namespace}.network_membership")
    if not is_independent_network_candidate(ctx.candidate):
        await require_order_index(worker_conn, f"{namespace}.network_membership")
    return True


async def _drain_chunk_worker(
    worker_conn,
    queue: asyncio.Queue[tuple[int | None, int | None]],
    namespace: str,
    layout,
    artifact_args: tuple[UUID, ...],
    scan_state: _ChunkScanState,
    chunk_totals: list[int],
) -> None:
    while not scan_state.has_mismatch:
        try:
            chunk = queue.get_nowait()
        except asyncio.QueueEmpty:
            return
        outcome = await _check_typed_chunk(worker_conn, namespace, layout, artifact_args, chunk)
        if not (outcome["bindings_ok"] and outcome["buckets_ok"] and outcome["sets_match"]):
            scan_state.has_mismatch = True
            return
        chunk_totals.append(int(outcome["ev_total"]))


async def _has_matching_non_independent_chunks(
    connection,
    namespace: str,
    layout,
    expected_rows: int,
    *,
    is_top_level_snapshot: bool,
) -> bool:
    """Compare non-independent typed membership chunks concurrently over an exported snapshot."""
    pool_factory = current_worker_pool_factory()
    if (
        pool_factory is None
        or not await has_order_index(connection, f"{namespace}.network_membership")
        or not await can_export_validation_snapshot(connection, is_top_level_snapshot=is_top_level_snapshot)
    ):
        return await _typed_memberships_match(connection, namespace, layout, expected_rows)
    refs = _identifier(layout.ref_map.schema_name) + ".network_slice_ref"
    ref_counts = [
        (entry["network_id"], entry["rows"])
        for entry in await connection.fetch(
            f"SELECT network_id,sum(row_count)::bigint AS rows FROM {refs} GROUP BY network_id ORDER BY network_id"
        )
    ]
    chunks = _validation_chunks(ref_counts)
    if len(chunks) <= 1:
        return await _typed_memberships_match(connection, namespace, layout, expected_rows)
    artifact_args = tuple(UUID(artifact.candidate_id) for artifact in layout.artifacts)
    snapshot_id = await _export_validation_snapshot(connection)
    queue: asyncio.Queue[tuple[int | None, int | None]] = asyncio.Queue()
    for chunk in chunks:
        queue.put_nowait(chunk)
    chunk_totals: list[int] = []
    scan_state = _ChunkScanState()
    requested_workers = min(_MAX_CHUNK_WORKERS, len(chunks))
    selected_error: BaseException | None = None
    async with pool_factory(max_workers=requested_workers) as pool:
        worker_count = min(clamped_pool_workers(requested_workers, pool), len(chunks))
        try:
            async with asyncio.TaskGroup() as group:
                for _ in range(worker_count):
                    group.create_task(
                        _run_in_exported_snapshot(
                            pool,
                            snapshot_id,
                            _CHUNK_WORKER_SETTINGS,
                            lambda worker_conn: _drain_chunk_worker(
                                worker_conn, queue, namespace, layout, artifact_args, scan_state, chunk_totals
                            ),
                        )
                    )
        except ExceptionGroup as exc_group:
            selected_error = _select_primary_group_error(exc_group)
    if selected_error is not None:
        raise selected_error
    return not scan_state.has_mismatch and sum(chunk_totals) == expected_rows


async def _has_fast_slice_fanout(connection, pool_factory, snapshot_id: str, ctx: _ValidationFanoutContext) -> bool:
    async def _coordinator_branch() -> None:
        if ctx.should_load_inventory:
            await load_source_inventory(connection, ctx.copy_target, ctx.candidate, control_schema=ctx.control_schema)
        await verify_candidate_em_provider_inputs(connection, ctx.candidate)

    selected_error: BaseException | None = None
    async with pool_factory(max_workers=2) as pool:
        try:
            async with asyncio.TaskGroup() as group:
                group.create_task(
                    _run_in_exported_snapshot(
                        pool,
                        snapshot_id,
                        _WORKER_VALIDATION_SETTINGS,
                        lambda worker_conn: verify_registry_source_retention_rows(
                            worker_conn, ctx.copy_target, ctx.candidate
                        ),
                    )
                )
                slice_task = group.create_task(
                    _run_in_exported_snapshot(
                        pool,
                        snapshot_id,
                        _WORKER_VALIDATION_SETTINGS,
                        lambda worker_conn: _has_verified_slice_branch(worker_conn, ctx),
                    )
                )
                group.create_task(_coordinator_branch())
        except ExceptionGroup as exc_group:
            selected_error = _select_primary_group_error(exc_group)
    if selected_error is not None:
        raise selected_error
    return slice_task.result()


async def _verify_non_independent_tail(
    connection,
    copy_target,
    candidate,
    layout,
    address_source: PinnedAddressSource,
    *,
    is_top_level_snapshot: bool,
) -> None:
    from process.network_typed_membership_accounting import _orphan_bindings

    namespace = _identifier(copy_target.schema_name)
    offices = CompactOfficeSources(address_source, layout.custom, layout.base, compact_carrier_receipt(candidate))
    repin = OfficeRepin(connection, offices)
    _require(await _orphan_bindings(connection, f"{namespace}.provider_location_binding", repin.sql, repin) == 0)
    await repin.release(needs_addresses=False)
    _require(
        await _has_matching_non_independent_chunks(
            connection,
            namespace,
            layout,
            candidate["accepted_rows"],
            is_top_level_snapshot=is_top_level_snapshot,
        )
    )


async def try_parallel_compact_final_proof(
    connection,
    copy_target,
    candidate,
    control_schema: str,
    *,
    should_load_inventory: bool,
    is_top_level_snapshot: bool,
) -> dict | None:
    """Run retention, slice digest/not-null proofs, and inventory/EM checks concurrently over one snapshot."""
    if not (is_compact_candidate(candidate) and is_typed_candidate(candidate)):
        return None
    report_by_field = _json_object(candidate["validation_json"])
    if type(report_by_field) is not dict:
        return None
    serving_by_field = report_by_field.get("serving_readiness")
    if type(serving_by_field) is not dict or serving_by_field.get("slice_ref_revision") != 2:
        return None
    pool_factory = current_worker_pool_factory()
    if pool_factory is None or not await can_export_validation_snapshot(
        connection, is_top_level_snapshot=is_top_level_snapshot
    ):
        return None
    address_source = PinnedAddressSource(**report_by_field["address_source"])
    _, verified_serving = compact_readiness(candidate, report_by_field, _scope_report(candidate, address_source))
    _require(candidate["accepted_rows"] == candidate["expected_rows"])
    pin_phase_address(connection, verified_serving.get("address_artifact"))
    layout = await pinned_candidate_layout(connection, candidate)
    snapshot_id = await _export_validation_snapshot(connection)
    ctx = _ValidationFanoutContext(
        copy_target, candidate, layout, verified_serving, control_schema, should_load_inventory
    )
    has_fast_slice_check = await _has_fast_slice_fanout(connection, pool_factory, snapshot_id, ctx)
    if not has_fast_slice_check:
        await _verify_typed_memberships(connection, copy_target, candidate, layout, address_source, verified_serving)
        return report_by_field
    if not is_independent_network_candidate(candidate):
        await _verify_non_independent_tail(
            connection,
            copy_target,
            candidate,
            layout,
            address_source,
            is_top_level_snapshot=is_top_level_snapshot,
        )
    return report_by_field

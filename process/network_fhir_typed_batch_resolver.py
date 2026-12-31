# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Single-pass batch office resolution and factored hyperedge mapping in Rust."""

from __future__ import annotations

import asyncio
import re
import time
from contextlib import AsyncExitStack
from dataclasses import dataclass
from uuid import uuid4

from process import network_fhir_typed_mapping as typed_mapping
from process.network_address_projection import _identifier
from process.network_binding_scratch_parallel import build_scratch_bindings_from_chunks
from process.network_fhir_typed_batch_lookup import resolve_batch_office_addresses
from process.network_fhir_typed_contract import PLAN_TIER_CONTRACT, require
from process.network_fhir_typed_hyperedge import hyperedge_pair_counts
from process.network_fhir_typed_hyperedge_mapping import (
    _FACTORED_COPY_CHUNK_BYTES,
    _FACTORED_OFFICE_COLUMNS,
    _ROLE_TID_CHUNK_BLOCKS,
    is_frozen_typed_capture_stage,
)
from process.network_fhir_typed_mapping import (
    _FROZEN_FACT_READERS,
    _MAPPING_DDL,
    BINDING_COLUMNS,
    TypedGraphMapping,
    _cancel_and_drain_tasks,
    _has_known_empty_provider_only_roles,
    _mapping_binding_rows,
    _native_mapping_class,
    _prepare_mapping_bindings,
    _PreparedBindingRows,
    _require_empty_membership_table,
    _split_membership_target,
    _stage_origin_source_id,
    require_catalog_graph_scope,
)
from process.network_fhir_typed_office_lookup import (
    _relation_block_count,
    copy_bytes_chunks,
    copy_from_query_to_consumer,
    office_lookup_names,
)
from process.network_phase_transactions import (
    current_worker_pool_factory,
    disable_coordinator_timeouts,
    has_truncated_for_copy_freeze,
    is_live_asyncpg_connection,
    optional_build_settings_scope,
    phase_savepoint,
)
from process.network_worker_resources import scaled_batch_buffer_bytes
from process.registry_network_import_progress import log_substep_elapsed, network_source_mapped
from process.uhc_flex_practitioner_async_safety import drain_operation

_MAX_BUFFERED_BYTES = scaled_batch_buffer_bytes()
_BINDING_COPY_CHUNK_BYTES = 8 * 1024 * 1024


@dataclass(frozen=True, slots=True)
class _BatchGraphEntry:
    index: int
    stage: object
    approval: object
    generation: str
    arguments: tuple
    bindings: object
    approved_copy_bytes: bytes | None
    is_frozen: bool


@dataclass(frozen=True, slots=True)
class _SourceGroupPlan:
    group_id_by_index: dict[int, int]
    last_index_by_group: dict[int, int]
    indices_by_group: dict[int, tuple[int, ...]]


@dataclass(frozen=True, slots=True)
class _ResolveBatchContext:
    address_source: object
    factored_interner: object
    membership_schema: str
    membership_name: str
    placeholder_by_kind: dict[str, str]
    scanner_cls: object
    spilled_count: int
    is_empty_membership_target: bool = False


def _native_batch_resolver_classes():
    scanner_cls = _native_mapping_class("TypedBatchGraphScanner")
    resolver_cls = _native_mapping_class("TypedBatchOfficeResolver")
    verifier_cls = _native_mapping_class("TypedOfficeMatchVerifier")
    if scanner_cls is None or resolver_cls is None or verifier_cls is None:
        return None
    return scanner_cls, resolver_cls, verifier_cls


async def can_use_batch_office_resolver(
    connection,
    inputs,
    *,
    membership_table,
    factored_interner,
    predecessor_reuse,
) -> bool:
    """Return True when the entire batch is eligible for unified single-pass Rust resolution."""
    if (
        predecessor_reuse is not None
        or factored_interner is None
        or membership_table is None
        or not is_live_asyncpg_connection(connection)
        or _native_batch_resolver_classes() is None
    ):
        return False
    for stage, _approval, table_names in inputs:
        if table_names is not None:
            return False
        stage_names = getattr(stage, "names", None) or getattr(getattr(stage, "stage", None), "names", {})
        if "roles" not in stage_names:
            return False
    return await connection.fetchval("SHOW transaction_read_only") != "on"


async def _create_shared_empty_placeholders(connection) -> dict[str, str]:
    """Create one shared set of empty pg_temp placeholder tables for the entire batch."""
    token = uuid4().hex
    offices_name = "tb_off_" + token
    lookup_names = office_lookup_names(offices_name)
    names_by_kind = {
        "provider_only": "tb_po_" + token,
        "offices": offices_name,
        "bindings": "tb_bnd_" + token,
        "office_keys": lookup_names["office_keys"],
        "office_matches": lookup_names["office_matches"],
    }
    ddl_parts = [
        f"CREATE TEMP TABLE {_identifier(names_by_kind['provider_only'])}({_MAPPING_DDL['provider_only']})",
        f"CREATE TEMP TABLE {_identifier(names_by_kind['offices'])}({_MAPPING_DDL['offices']})",
        f"CREATE TEMP TABLE {_identifier(names_by_kind['bindings'])}({_MAPPING_DDL['bindings']})",
        f"CREATE TEMP TABLE {_identifier(names_by_kind['office_keys'])}"
        "(provider_id text NOT NULL,address_key uuid NOT NULL,PRIMARY KEY(provider_id,address_key))",
        f"CREATE TEMP TABLE {_identifier(names_by_kind['office_matches'])}"
        "(provider_id text NOT NULL,address_key uuid NOT NULL,location_key text NOT NULL,"
        "PRIMARY KEY(provider_id,address_key,location_key))",
    ]
    await connection.execute(";".join(ddl_parts))
    return names_by_kind


async def _fetch_approved_copy_bytes(connection, bindings, arguments) -> bytes | None:
    """Capture one graph's sorted (source_key, network_id) bindings as a compact binary COPY buffer."""
    generation = arguments[-1]
    buf = bytearray()

    async def _collect(packet: bytes) -> None:
        buf.extend(packet)

    is_prepared = isinstance(bindings, _PreparedBindingRows)
    if is_prepared and bindings.count == 0:
        return None
    extra_settings = () if is_prepared else (("enable_nestloop", "off"),)
    async with optional_build_settings_scope(connection, extra_settings=extra_settings):
        if is_prepared:
            slot_clause = f"{bindings.slot_filter()} AND " if bindings.slot is not None else ""
            net_col = bindings.network_id_column()
            query = (
                f"SELECT source_key::text,{net_col}::integer FROM {bindings.relation} "
                f'WHERE {slot_clause}source_generation=$1::text ORDER BY source_key COLLATE "C",{net_col}'
            )
            await drain_operation(
                connection.copy_from_query(query, generation, output=_collect, format="binary"),
                preserve_cancellation=True,
            )
            return bytes(buf)
        generation_param = f"${len(arguments)}::text"
        query = (
            "SELECT source_key::text,network_id::integer FROM "
            + _mapping_binding_rows(bindings)
            + f' b WHERE b.source_generation={generation_param} ORDER BY b.source_key COLLATE "C",b.network_id'
        )
        await drain_operation(
            connection.copy_from_query(query, *arguments, output=_collect, format="binary"),
            preserve_cancellation=True,
        )
    return bytes(buf)


async def _prepare_batch_entries(connection, inputs, control_schema) -> list[_BatchGraphEntry]:
    """Validate scopes and approved bindings for every graph in the batch."""
    entries: list[_BatchGraphEntry] = []
    for idx, (stage, approval, table_names) in enumerate(inputs):
        stage.require_ready()
        generation = require_catalog_graph_scope(stage, approval.binding_coordinates, approval.catalog_descriptor)
        if approval.catalog_generation is not None and approval.catalog_bindings is None:
            require(
                type(approval.catalog_generation) is str and re.fullmatch(r"[0-9a-f]{64}", approval.catalog_generation),
                "catalog_generation",
            )
            generation = approval.catalog_generation
        arguments = (
            approval.approved_source.approved_revision,
            *approval.binding_coordinates.sql_parameters,
            generation,
        )
        is_plan_tier = stage.document["contract"] == PLAN_TIER_CONTRACT
        use_typed_rows = approval.catalog_bindings is not None and table_names is None and not is_plan_tier
        bindings = await typed_mapping.typed_graph_bindings(
            connection, approval, control_schema=control_schema, typed=use_typed_rows
        )
        if approval.catalog_bindings is not None and table_names is None:
            bindings, arguments = await _prepare_mapping_bindings(
                connection, bindings, arguments, typed=use_typed_rows, catalog_slot=approval.catalog_slot
            )
        else:
            await typed_mapping._approved_graph_keys(
                connection, bindings, arguments, allow_empty=False, plan_tiers=is_plan_tier
            )
        approved_bytes = await _fetch_approved_copy_bytes(connection, bindings, arguments)
        entries.append(
            _BatchGraphEntry(
                index=idx,
                stage=stage,
                approval=approval,
                generation=generation,
                arguments=arguments,
                bindings=bindings,
                approved_copy_bytes=approved_bytes,
                is_frozen=is_frozen_typed_capture_stage(stage),
            )
        )
    return entries


async def _stream_dictionaries(connection, stage, scanner) -> None:
    """Stream networks, 4-column locations, and network/location set dictionaries into a scanner."""
    streams = (
        (
            "networks",
            f"SELECT network_seq::integer,network_source_key::text FROM {stage.relation('networks')} ORDER BY network_seq",
        ),
        (
            "locations_4col",
            f"SELECT location_seq::integer,location_id::uuid,address_key::uuid,canonical_identity::text "
            f"FROM {stage.relation('locations')} ORDER BY location_seq",
        ),
        (
            "network_sets",
            f"SELECT network_set_id::integer,network_seqs::integer[],network_multiplicities::bigint[] "
            f"FROM {stage.relation('network_sets')} ORDER BY network_set_id",
        ),
        (
            "location_sets",
            f"SELECT location_set_id::integer,location_seqs::integer[],location_multiplicities::bigint[] "
            f"FROM {stage.relation('location_sets')} ORDER BY location_set_id",
        ),
    )
    async with optional_build_settings_scope(connection):
        for kind, query in streams:
            await copy_from_query_to_consumer(
                connection,
                query,
                consume=lambda chunk, table_kind=kind: scanner.feed_dictionary_copy_bytes(table_kind, chunk),
            )
    await drain_operation(asyncio.to_thread(scanner.finish_dictionaries), preserve_cancellation=True)


async def _stream_roles(connection, entry: _BatchGraphEntry, scanner) -> None:
    """Stream role rows in Tid-Range chunks into a scanner."""
    roles_relation = entry.stage.relation("roles")
    total_blocks = await _relation_block_count(connection, roles_relation)
    ranges = (
        [(None, None)]
        if total_blocks <= _ROLE_TID_CHUNK_BLOCKS
        else [
            (start, None if start + _ROLE_TID_CHUNK_BLOCKS >= total_blocks else start + _ROLE_TID_CHUNK_BLOCKS)
            for start in range(0, total_blocks, _ROLE_TID_CHUNK_BLOCKS)
        ]
    )
    if entry.is_frozen:
        select_cols = "provider_id::text,network_set_id::integer,location_set_id::integer"
        consume_roles = scanner.feed_roles_compact_copy_bytes
    else:
        select_cols = "provider_id::text,is_affiliation::boolean,resource_id::text,network_set_id::integer,location_set_id::integer"
        consume_roles = scanner.feed_roles_copy_bytes
    for start_block, end_block in ranges:
        if start_block is None:
            tid_filter = ""
        elif end_block is None:
            tid_filter = f" WHERE ctid>='({start_block},0)'::tid"
        else:
            tid_filter = f" WHERE ctid>='({start_block},0)'::tid AND ctid<'({end_block},0)'::tid"
        await copy_from_query_to_consumer(
            connection, f"SELECT {select_cols} FROM {roles_relation}{tid_filter}", consume=consume_roles
        )
        scanner.finish_roles_chunk()


async def _prepare_scanner_local(scanner) -> object:
    try:
        await drain_operation(asyncio.to_thread(scanner.prepare_pass1_local), preserve_cancellation=True)
    except ValueError as error:
        if str(error) == "office_collision":
            require(False, "office_collision")
        raise
    return scanner


def _init_scanner_approved(scanner_cls, approved_copy_bytes: bytes | None):
    if not approved_copy_bytes:
        return None
    scanner = scanner_cls()
    scanner.feed_approved_copy_bytes(approved_copy_bytes)
    scanner.finish_approved()
    if scanner.approved_count() == 0:
        return None
    return scanner


async def _scan_graph_on_connection(connection, entry: _BatchGraphEntry, scanner_cls):
    """Scan one graph on the coordinator connection, returning None if approved set is empty."""
    scanner = _init_scanner_approved(scanner_cls, entry.approved_copy_bytes)
    if scanner is None:
        return None
    await _stream_dictionaries(connection, entry.stage, scanner)
    await _stream_roles(connection, entry, scanner)
    return await _prepare_scanner_local(scanner)


async def _scan_frozen_graph_on_pool(pool, entry: _BatchGraphEntry, scanner_cls):
    """Stream one committed frozen graph on a read-only pool worker and finalize locally off-connection."""
    scanner = _init_scanner_approved(scanner_cls, entry.approved_copy_bytes)
    if scanner is None:
        return "empty"
    roles_relation = entry.stage.relation("roles")
    async with pool.acquire() as worker_conn, worker_conn.transaction(isolation="repeatable_read", readonly=True):
        await disable_coordinator_timeouts(worker_conn)
        if not await worker_conn.fetchval("SELECT to_regclass($1::text) IS NOT NULL", roles_relation):
            return "uncommitted"
        async with optional_build_settings_scope(worker_conn):
            await _stream_dictionaries(worker_conn, entry.stage, scanner)
            await _stream_roles(worker_conn, entry, scanner)
    return await _prepare_scanner_local(scanner)


def _fill_phase1_pool_window(
    pool,
    entries: list[_BatchGraphEntry],
    in_flight_by_index: dict[int, asyncio.Task],
    next_submit: int,
    scanner_cls,
) -> int:
    while next_submit < len(entries) and len(in_flight_by_index) < _FROZEN_FACT_READERS:
        submit_entry = entries[next_submit]
        if submit_entry.is_frozen:
            in_flight_by_index[next_submit] = asyncio.create_task(
                _scan_frozen_graph_on_pool(pool, submit_entry, scanner_cls)
            )
        next_submit += 1
    return next_submit


async def _resolve_phase1_scanner(connection, entry: _BatchGraphEntry, task: asyncio.Task | None, scanner_cls):
    if task is None:
        return await _scan_graph_on_connection(connection, entry, scanner_cls)
    scan_outcome = await task
    if scan_outcome == "empty":
        return None
    if scan_outcome == "uncommitted":
        return await _scan_graph_on_connection(connection, entry, scanner_cls)
    return scan_outcome


async def _run_phase1_scan(connection, entries: list[_BatchGraphEntry], resolver, scanner_cls) -> tuple[int, int, int]:
    """Scan every graph once (overlapping frozen reads on pool) and register into resolver in recipe order."""
    pool_factory = current_worker_pool_factory()
    has_frozen = any(entry.is_frozen and entry.approved_copy_bytes for entry in entries)
    started = time.monotonic()
    in_flight_by_index: dict[int, asyncio.Task] = {}
    async with AsyncExitStack() as stack:
        pool = None
        if pool_factory is not None and has_frozen:
            await disable_coordinator_timeouts(connection)
            pool = await stack.enter_async_context(pool_factory(max_workers=_FROZEN_FACT_READERS))
        next_submit = 0
        try:
            for drain_idx, entry in enumerate(entries):
                if pool is not None:
                    next_submit = _fill_phase1_pool_window(pool, entries, in_flight_by_index, next_submit, scanner_cls)
                scanner = await _resolve_phase1_scanner(
                    connection, entry, in_flight_by_index.pop(drain_idx, None), scanner_cls
                )
                if scanner is None:
                    resolver.mark_empty_approved(drain_idx)
                else:
                    await drain_operation(
                        asyncio.to_thread(resolver.ingest_scanned_graph, drain_idx, scanner),
                        preserve_cancellation=True,
                    )
                    scanner = None
        except BaseException:
            await _cancel_and_drain_tasks(in_flight_by_index.values())
            raise
    summary = await drain_operation(asyncio.to_thread(resolver.finish_pass1), preserve_cancellation=True)
    total_requested, buffered_count, spilled_count = summary
    log_substep_elapsed(
        "batch_resolver_pass1",
        time.monotonic() - started,
        metrics={
            "graphs": len(entries),
            "requested": total_requested,
            "buffered": buffered_count,
            "spilled": spilled_count,
        },
    )
    return summary


def _build_source_groups(entries: list[_BatchGraphEntry]) -> _SourceGroupPlan:
    """Group multi-recipe same-source_id graphs for in-Rust factored coalescing."""
    grouped_by_sid: dict[str, list[int]] = {}
    for entry in entries:
        source_id = _stage_origin_source_id(entry.stage)
        if source_id is None:
            return _SourceGroupPlan({}, {}, {})
        grouped_by_sid.setdefault(source_id, []).append(entry.index)
    group_id_by_index: dict[int, int] = {}
    last_index_by_group: dict[int, int] = {}
    indices_by_group: dict[int, tuple[int, ...]] = {}
    next_gid = 0
    for member_indices in grouped_by_sid.values():
        if len(member_indices) > 1:
            gid = next_gid
            next_gid += 1
            indices_by_group[gid] = tuple(member_indices)
            last_index_by_group[gid] = member_indices[-1]
            for idx in member_indices:
                group_id_by_index[idx] = gid
    return _SourceGroupPlan(group_id_by_index, last_index_by_group, indices_by_group)


async def _await_chunk_task(chunk_task):
    return await chunk_task


async def _drain_chunk_task(chunk_task) -> None:
    if chunk_task is None:
        return
    try:
        await drain_operation(_await_chunk_task(chunk_task), preserve_cancellation=True)
    except Exception:
        return


async def _drain_resolver_memberships(
    connection,
    resolver,
    *,
    target_schema: str,
    target_table: str,
    expected_rows: int | None = None,
    should_freeze: bool = False,
) -> int:
    """Stream pending factored membership rows from resolver into stage storage with overlapped encoding."""
    copied_total = 0
    copy_kwargs = {"freeze": True} if should_freeze else {}
    next_task = asyncio.create_task(asyncio.to_thread(resolver.take_memberships_copy_chunk, _FACTORED_COPY_CHUNK_BYTES))
    try:
        while True:
            chunk_payload = await drain_operation(_await_chunk_task(next_task), preserve_cancellation=True)
            next_task = None
            if chunk_payload is None:
                break
            chunk_bytes, chunk_rows = chunk_payload
            next_task = asyncio.create_task(
                asyncio.to_thread(resolver.take_memberships_copy_chunk, _FACTORED_COPY_CHUNK_BYTES)
            )
            status = await drain_operation(
                connection.copy_to_table(
                    target_table,
                    schema_name=target_schema,
                    columns=_FACTORED_OFFICE_COLUMNS,
                    source=copy_bytes_chunks(chunk_bytes),
                    format="binary",
                    **copy_kwargs,
                ),
                preserve_cancellation=True,
            )
            chunk_bytes = None
            require(status == f"COPY {chunk_rows}", "mapping_counts")
            copied_total += chunk_rows
    except BaseException:
        await _drain_chunk_task(next_task)
        raise
    if expected_rows is not None:
        require(copied_total == expected_rows, "mapping_counts")
    return copied_total


async def _empty_approved_totals(connection, stage) -> dict[str, int]:
    async with optional_build_settings_scope(connection):
        counts = await hyperedge_pair_counts(connection, stage)
    return {
        "mapped_pair_rows": 0,
        "mapped_reference_rows": 0,
        "unapproved_pair_rows": int(counts["rows"]),
        "unapproved_reference_rows": int(counts["refs"]),
        "unmatched_office_pair_rows": 0,
        "unmatched_office_reference_rows": 0,
    }


async def _resolve_single_graph(
    connection,
    entry: _BatchGraphEntry,
    resolver,
    factored_interner,
    *,
    group_id: int | None,
    spilled_task: asyncio.Task | None,
    scanner_cls,
) -> tuple[dict[str, int], int, int]:
    """Resolve one graph in recipe order (empty, buffered, or spilled Pass-2) and translate office collisions."""
    is_empty = (
        resolver.is_graph_empty_approved(entry.index)
        if hasattr(resolver, "is_graph_empty_approved")
        else (_init_scanner_approved(scanner_cls, entry.approved_copy_bytes) is None)
    )
    if is_empty:
        return await _empty_approved_totals(connection, entry.stage), 0, 0
    try:
        if not resolver.is_graph_spilled(entry.index):
            return await drain_operation(
                asyncio.to_thread(resolver.resolve_buffered_graph, entry.index, factored_interner, group_id),
                preserve_cancellation=True,
            )
        scanner = await _resolve_phase1_scanner(connection, entry, spilled_task, scanner_cls)
        if scanner is None:
            return await _empty_approved_totals(connection, entry.stage), 0, 0
        return await drain_operation(
            asyncio.to_thread(resolver.resolve_spilled_graph, entry.index, scanner, factored_interner, group_id),
            preserve_cancellation=True,
        )
    except ValueError as error:
        if str(error) == "office_collision":
            require(False, "office_collision")
        raise


async def _prepare_mapping_for_finalization(
    connection,
    entry: _BatchGraphEntry,
    placeholder_by_kind: dict[str, str],
    *,
    membership_schema: str,
    membership_name: str,
) -> TypedGraphMapping:
    """Create a TypedGraphMapping sharing empty placeholders, allocating provider_only only if populated."""
    table_name_by_kind = {**placeholder_by_kind, "memberships": membership_name}
    po_carry_directive = getattr(entry.approval, "po_carry_directive", None)
    should_skip_po = po_carry_directive[0] if po_carry_directive is not None else False
    if not _has_known_empty_provider_only_roles(entry.stage) and not should_skip_po:
        dedicated_po = "typed_map_provider_only_" + uuid4().hex
        await connection.execute(f"CREATE TEMP TABLE {_identifier(dedicated_po)}({_MAPPING_DDL['provider_only']})")
        table_name_by_kind["provider_only"] = dedicated_po
    return TypedGraphMapping(entry.stage, table_name_by_kind, {}, membership_schema=membership_schema)


def _fill_spilled_prefetch_window(
    pool,
    entries: list[_BatchGraphEntry],
    spilled_indices: list[int],
    spilled_task_by_index: dict[int, asyncio.Task],
    next_spill_pos: int,
    scanner_cls,
) -> int:
    while next_spill_pos < len(spilled_indices) and len(spilled_task_by_index) < _FROZEN_FACT_READERS:
        spill_idx = spilled_indices[next_spill_pos]
        if entries[spill_idx].is_frozen:
            spilled_task_by_index[spill_idx] = asyncio.create_task(
                _scan_frozen_graph_on_pool(pool, entries[spill_idx], scanner_cls)
            )
        next_spill_pos += 1
    return next_spill_pos


async def _has_flushed_source_group(
    connection,
    resolver,
    *,
    entry_index: int,
    group_id: int | None,
    group_plan: _SourceGroupPlan,
    context: _ResolveBatchContext,
    should_freeze: bool = False,
) -> bool:
    if group_id is None:
        await _drain_resolver_memberships(
            connection,
            resolver,
            target_schema=context.membership_schema,
            target_table=context.membership_name,
            should_freeze=should_freeze,
        )
        return False
    if group_plan.last_index_by_group[group_id] != entry_index:
        return False
    merged_count = await drain_operation(
        asyncio.to_thread(resolver.flush_source_group, group_id),
        preserve_cancellation=True,
    )
    await _drain_resolver_memberships(
        connection,
        resolver,
        target_schema=context.membership_schema,
        target_table=context.membership_name,
        expected_rows=merged_count,
        should_freeze=should_freeze,
    )
    return True


async def _resolve_and_finalize_one_graph(
    connection,
    entry: _BatchGraphEntry,
    resolver,
    *,
    group_plan: _SourceGroupPlan,
    spilled_task: asyncio.Task | None,
    context: _ResolveBatchContext,
    should_freeze: bool = False,
) -> tuple[TypedGraphMapping, int | None]:
    group_id = group_plan.group_id_by_index.get(entry.index)
    totals, matched_offices, missing_offices = await _resolve_single_graph(
        connection,
        entry,
        resolver,
        context.factored_interner,
        group_id=group_id,
        spilled_task=spilled_task,
        scanner_cls=context.scanner_cls,
    )
    is_group_flushed = await _has_flushed_source_group(
        connection,
        resolver,
        entry_index=entry.index,
        group_id=group_id,
        group_plan=group_plan,
        context=context,
        should_freeze=should_freeze,
    )
    mapping = await _prepare_mapping_for_finalization(
        connection,
        entry,
        context.placeholder_by_kind,
        membership_schema=context.membership_schema,
        membership_name=context.membership_name,
    )
    prepared = (mapping, entry.approval, entry.generation, entry.arguments, entry.bindings)
    finalized = await typed_mapping._finalize_mapping_record(
        connection,
        prepared,
        totals,
        context.address_source,
        has_membership_stage=True,
        matched_office_count=matched_offices,
        missing_office_count=missing_offices,
    )
    return finalized, (group_id if is_group_flushed else None)


def _mark_source_group_merged(
    mappings: list[TypedGraphMapping], group_plan: _SourceGroupPlan, flushed_group_id: int | None
) -> None:
    if flushed_group_id is None:
        return
    for member_idx in group_plan.indices_by_group[flushed_group_id]:
        mappings[member_idx].is_factored_source_group_merged = True


async def _resolve_and_finalize_graphs(
    connection,
    entries: list[_BatchGraphEntry],
    resolver,
    context: _ResolveBatchContext,
) -> list[TypedGraphMapping]:
    """Resolve all graphs in recipe order, coalesce multi-recipe source groups, and COPY factored memberships."""
    can_freeze_memberships = (
        await has_truncated_for_copy_freeze(
            connection,
            context.membership_schema,
            (context.membership_name,),
            _FACTORED_OFFICE_COLUMNS,
        )
        if context.is_empty_membership_target and context.membership_schema != "pg_temp"
        else False
    )
    group_plan = _build_source_groups(entries)
    pool_factory = current_worker_pool_factory()
    spilled_indices = (
        [entry.index for entry in entries if resolver.is_graph_spilled(entry.index)] if context.spilled_count else []
    )
    spilled_task_by_index: dict[int, asyncio.Task] = {}
    mappings: list[TypedGraphMapping] = []
    started = time.monotonic()
    async with AsyncExitStack() as stack:
        pool = None
        if spilled_indices and pool_factory is not None and any(entries[i].is_frozen for i in spilled_indices):
            await disable_coordinator_timeouts(connection)
            pool = await stack.enter_async_context(pool_factory(max_workers=_FROZEN_FACT_READERS))
        next_spill_pos = 0
        try:
            for entry in entries:
                if pool is not None:
                    next_spill_pos = _fill_spilled_prefetch_window(
                        pool, entries, spilled_indices, spilled_task_by_index, next_spill_pos, context.scanner_cls
                    )
                finalized, flushed_group_id = await _resolve_and_finalize_one_graph(
                    connection,
                    entry,
                    resolver,
                    group_plan=group_plan,
                    spilled_task=spilled_task_by_index.pop(entry.index, None),
                    context=context,
                    should_freeze=can_freeze_memberships,
                )
                mappings.append(finalized)
                _mark_source_group_merged(mappings, group_plan, flushed_group_id)
                await network_source_mapped()
        except BaseException:
            await _cancel_and_drain_tasks(spilled_task_by_index.values())
            raise
    log_substep_elapsed(
        "batch_resolver_phase3",
        time.monotonic() - started,
        metrics={"graphs": len(entries), "spilled": context.spilled_count, "frozen": int(can_freeze_memberships)},
    )
    return mappings


async def _emit_batch_bindings(
    connection,
    resolver,
    mappings: list[TypedGraphMapping],
    *,
    allow_direct_binding_scratch: bool,
) -> None:
    """Emit globally deduplicated and sorted office bindings once into scratch or one shared pg_temp table."""
    binding_count = await drain_operation(asyncio.to_thread(resolver.finish_all_graphs), preserve_cancellation=True)
    if allow_direct_binding_scratch:
        scratch = await build_scratch_bindings_from_chunks(
            connection,
            lambda: resolver.take_global_bindings_copy_chunk(_BINDING_COPY_CHUNK_BYTES),
            expected_count=binding_count,
            source_count=len(mappings),
        )
        if scratch is not None:
            for mapping in mappings:
                mapping.preconsolidated_binding_scratch = scratch
            return
    if binding_count > 0:
        batch_bindings_table = "typed_batch_bindings_" + uuid4().hex
        await connection.execute(
            f"CREATE TEMP TABLE {_identifier(batch_bindings_table)}("
            "provider_system text NOT NULL,provider_id text NOT NULL,location_id uuid NOT NULL,"
            "location_key text NOT NULL,entity_type text NOT NULL,entity_id text NOT NULL)"
        )
        copied_total = 0
        while True:
            chunk_payload = await drain_operation(
                asyncio.to_thread(resolver.take_global_bindings_copy_chunk, _BINDING_COPY_CHUNK_BYTES),
                preserve_cancellation=True,
            )
            if chunk_payload is None:
                break
            chunk_bytes, chunk_rows = chunk_payload
            status = await drain_operation(
                connection.copy_to_table(
                    batch_bindings_table,
                    schema_name="pg_temp",
                    columns=BINDING_COLUMNS,
                    source=copy_bytes_chunks(chunk_bytes),
                    format="binary",
                ),
                preserve_cancellation=True,
            )
            chunk_bytes = None
            require(status == f"COPY {chunk_rows}", "office_lookup_counts")
            copied_total += chunk_rows
        require(copied_total == binding_count, "office_lookup_counts")
        mappings[0].table_names["bindings"] = batch_bindings_table
    for mapping in mappings:
        mapping.is_preconsolidated_bindings_shared = True


async def map_typed_graph_batch_unified(
    connection,
    inputs,
    *,
    address_source,
    control_schema,
    membership_table,
    factored_interner,
    allow_direct_binding_scratch: bool = False,
) -> list[TypedGraphMapping]:
    """Run unified single-pass batch office resolution, address verification, and factored mapping."""
    require(bool(inputs), "mapping_inputs")
    classes = _native_batch_resolver_classes()
    require(classes is not None, "batch_resolver_unavailable")
    scanner_cls, resolver_cls, verifier_cls = classes
    membership_schema, membership_name = _split_membership_target(membership_table)
    is_empty_membership_target = not (factored_interner is not None and factored_interner.set_count() > 0)
    async with phase_savepoint(connection):
        if is_empty_membership_target:
            await _require_empty_membership_table(connection, membership_schema, membership_name)
        placeholder_by_kind = await _create_shared_empty_placeholders(connection)
        entries = await _prepare_batch_entries(connection, inputs, control_schema)
        resolver = resolver_cls(len(entries), _MAX_BUFFERED_BYTES)
        _total_requested, _buffered_count, spilled_count = await _run_phase1_scan(
            connection, entries, resolver, scanner_cls
        )
        await resolve_batch_office_addresses(connection, resolver, address_source, verifier_cls=verifier_cls)
        context = _ResolveBatchContext(
            address_source=address_source,
            factored_interner=factored_interner,
            membership_schema=membership_schema,
            membership_name=membership_name,
            placeholder_by_kind=placeholder_by_kind,
            scanner_cls=scanner_cls,
            spilled_count=spilled_count,
            is_empty_membership_target=is_empty_membership_target,
        )
        mappings = await _resolve_and_finalize_graphs(connection, entries, resolver, context)
        await _emit_batch_bindings(
            connection, resolver, mappings, allow_direct_binding_scratch=allow_direct_binding_scratch
        )
        return mappings

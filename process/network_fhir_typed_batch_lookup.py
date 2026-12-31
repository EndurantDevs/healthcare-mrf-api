# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Direct Phase-2 address lookup between PostgreSQL and Rust TypedBatchOfficeResolver."""

from __future__ import annotations

import asyncio
import time
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass
from uuid import UUID, uuid4

import asyncpg

from process import network_fhir_typed_office_lookup as office_lookup
from process.network_address_projection import _identifier
from process.network_fhir_typed_contract import ADDRESS_FIELDS, require
from process.network_fhir_typed_office_lookup import (
    _PARALLEL_PAGED_MIN_ROWS,
    _REQUEST_PAGE_ROWS,
    _address_chunk_clause,
    _address_scan_block_ranges,
    _parallel_lookup_schema,
    _relation_block_count,
    _run_address_scan_chunk,
    _scan_partition_rows,
    _supports_parallel_scan_shards,
    copy_bytes_chunks,
    copy_from_query_to_consumer,
)
from process.network_fhir_typed_office_lookup_parallel import (
    ParallelAddressScanRequest,
    ParallelPagedLookupRequest,
    can_use_parallel_address_lookup,
    has_run_parallel_address_scan_waves,
    has_run_parallel_paged_address_lookup,
)
from process.network_phase_transactions import (
    PAGE_COMMIT_SECONDS,
    commit_phase,
    current_worker_pool_factory,
    optional_build_settings_scope,
    phase_address_descriptor,
    phase_source_sql,
    register_phase_rollback_cleanup,
)
from process.registry_network_import_progress import log_substep_elapsed
from process.uhc_flex_practitioner_async_safety import drain_operation

_REQ_COPY_CHUNK_BYTES = 8 * 1024 * 1024
_UNLOGGED_REQ_COLUMNS = ("npi", "provider_id", "address_key")
_UNLOGGED_SEQ_REQ_COLUMNS = ("seq", "npi", "provider_id", "address_key")


async def _drop_temp_requested_safely(connection, target_rel: str) -> None:
    if hasattr(connection, "is_closed") and connection.is_closed():
        return
    if hasattr(connection, "is_in_transaction") and connection.is_in_transaction():
        return
    with suppress(asyncpg.PostgresError, asyncpg.InterfaceError, OSError):
        await drain_operation(connection.execute(f"DROP TABLE IF EXISTS {target_rel}"), preserve_cancellation=True)


def _start_requested_chunk_task(
    resolver, slot_range: tuple[int, int], *, with_seq: bool, ordered_by_address: bool
) -> asyncio.Task:
    start_pos, end_pos = slot_range
    return asyncio.create_task(
        asyncio.to_thread(
            resolver.take_requested_copy_chunk,
            start_pos,
            end_pos,
            _REQ_COPY_CHUNK_BYTES,
            with_seq,
            ordered_by_address,
        )
    )


async def _copy_requested_slice_to_table(
    connection,
    resolver,
    *,
    schema_name: str,
    table_name: str,
    slot_range: tuple[int, int],
    with_seq: bool,
    ordered_by_address: bool,
) -> int:
    """Stream one slice of deduplicated requested keys directly from Rust into PostgreSQL via binary COPY."""
    start_pos, end_pos = slot_range
    columns = _UNLOGGED_SEQ_REQ_COLUMNS if with_seq else _UNLOGGED_REQ_COLUMNS
    await drain_operation(
        asyncio.to_thread(resolver.reset_requested_export, start_pos, ordered_by_address),
        preserve_cancellation=True,
    )
    copied_total = 0
    next_task = _start_requested_chunk_task(
        resolver, slot_range, with_seq=with_seq, ordered_by_address=ordered_by_address
    )
    try:
        while True:
            chunk_bytes, chunk_rows = await drain_operation(next_task, preserve_cancellation=True)
            next_task = None
            if not chunk_rows:
                break
            next_task = _start_requested_chunk_task(
                resolver, slot_range, with_seq=with_seq, ordered_by_address=ordered_by_address
            )
            status = await drain_operation(
                connection.copy_to_table(
                    table_name,
                    schema_name=schema_name,
                    columns=columns,
                    source=copy_bytes_chunks(chunk_bytes),
                    format="binary",
                ),
                preserve_cancellation=True,
            )
            chunk_bytes = None
            require(status == f"COPY {chunk_rows}", "office_lookup_counts")
            copied_total += chunk_rows
    except BaseException:
        if next_task is not None:
            with suppress(Exception):
                await drain_operation(next_task, preserve_cancellation=True)
        raise
    require(copied_total == end_pos - start_pos, "office_lookup_counts")
    return copied_total


def _requested_table_coords(parallel_schema: str | None) -> tuple[str, str, str, bool]:
    if parallel_schema is not None:
        raw_schema = parallel_schema.strip('"').replace('""', '"')
        return raw_schema, "requested", f"{parallel_schema}.requested", False
    table_name = "typed_batch_req_" + uuid4().hex
    return "pg_temp", table_name, "pg_temp." + _identifier(table_name), True


async def _create_requested_table(
    connection, table_name: str, target_rel: str, *, is_temp: bool, with_seq: bool
) -> None:
    cols_ddl = (
        "seq bigint NOT NULL, npi bigint NOT NULL, provider_id text NOT NULL, address_key uuid NOT NULL"
        if with_seq
        else "npi bigint NOT NULL, provider_id text NOT NULL, address_key uuid NOT NULL"
    )
    if not is_temp:
        await connection.execute(f"DROP TABLE IF EXISTS {target_rel}")
        await connection.execute(f"CREATE UNLOGGED TABLE {target_rel} ({cols_ddl}) WITH (autovacuum_enabled = false)")
        return
    await connection.execute(f"CREATE TEMP TABLE {_identifier(table_name)} ({cols_ddl})")

    async def _rollback_drop() -> None:
        await _drop_temp_requested_safely(connection, target_rel)

    register_phase_rollback_cleanup(connection, _rollback_drop)


async def _drop_temp_requested_on_exit(connection, target_rel: str, *, has_failed: bool) -> None:
    if hasattr(connection, "is_closed") and connection.is_closed():
        return
    if has_failed:
        with suppress(asyncpg.PostgresError, asyncpg.InterfaceError, OSError):
            await drain_operation(connection.execute(f"DROP TABLE IF EXISTS {target_rel}"), preserve_cancellation=True)
        return
    await drain_operation(connection.execute(f"DROP TABLE IF EXISTS {target_rel}"), preserve_cancellation=True)


@asynccontextmanager
async def _materialized_requested_relation(
    connection,
    resolver,
    parallel_schema: str | None,
    slot_range: tuple[int, int],
    *,
    with_seq: bool,
    ordered_by_address: bool,
):
    """Materialize an UNLOGGED or rollback-cleaned pg_temp requested table with pre-parsed bigint NPI."""
    started = time.monotonic()
    raw_schema, table_name, target_rel, is_temp = _requested_table_coords(parallel_schema)
    await _create_requested_table(connection, table_name, target_rel, is_temp=is_temp, with_seq=with_seq)
    has_failed = False
    try:
        copied_rows = await _copy_requested_slice_to_table(
            connection,
            resolver,
            schema_name=raw_schema,
            table_name=table_name,
            slot_range=slot_range,
            with_seq=with_seq,
            ordered_by_address=ordered_by_address,
        )
        async with optional_build_settings_scope(connection):
            if with_seq:
                await connection.execute(f"CREATE UNIQUE INDEX requested_seq_idx ON {target_rel} (seq)")
            await connection.execute(f"ANALYZE {target_rel}")
        log_substep_elapsed(
            "batch_requested_materialize",
            time.monotonic() - started,
            metrics={"rows": copied_rows, "seq_idx": int(with_seq), "unlogged": int(not is_temp)},
        )
        yield target_rel, is_temp
    except BaseException:
        has_failed = True
        raise
    finally:
        if is_temp:
            await _drop_temp_requested_on_exit(connection, target_rel, has_failed=has_failed)


async def _scan_single_partition_serial(
    connection,
    address_source,
    req_rel: str,
    address_cols: str,
    verifier,
    *,
    partition_index: int,
) -> None:
    """Scan the address heap serially in Tid-Range chunks against the materialized requested table."""
    initial_address = await phase_source_sql(connection, address_source)
    ranges = _address_scan_block_ranges(await _relation_block_count(connection, initial_address))
    join_sql = f"JOIN {req_rel} req ON a.address_key=req.address_key AND a.npi=req.npi AND a.entity_id=req.provider_id"
    async with optional_build_settings_scope(
        connection, extra_settings=(("enable_nestloop", "off"), ("hash_mem_multiplier", "4.0"))
    ):
        for chunk_idx, range_pair in enumerate(ranges, 1):
            await _run_address_scan_chunk(
                connection,
                address_source,
                join_sql,
                (),
                address_cols,
                verifier,
                meta={"partition": partition_index, "chunk": chunk_idx, "chunks": len(ranges)},
                range_pair=range_pair,
            )


@dataclass(frozen=True, slots=True)
class _ParallelScanArgs:
    address_source: object
    req_rel: str
    address_cols: str
    verifier: object
    verifier_cls: object
    parallel_schema: str | None
    partition_count: int
    partition_index: int


async def _has_run_scan_partition_parallel(connection, args: _ParallelScanArgs) -> bool:
    pool_factory = current_worker_pool_factory()
    if not (
        _supports_parallel_scan_shards(args.verifier_cls)
        and can_use_parallel_address_lookup(connection, args.address_source, args.parallel_schema, pool_factory)
    ):
        return False
    scan_request = ParallelAddressScanRequest(
        address_source=args.address_source,
        scan_requested=args.req_rel,
        address_cols=args.address_cols,
        partition_count=args.partition_count,
        partition_index=args.partition_index,
        base_chunk_blocks=office_lookup._ADDRESS_SCAN_CHUNK_BLOCKS,
        block_count_fn=_relation_block_count,
        chunk_clause_fn=_address_chunk_clause,
        copy_fn=copy_from_query_to_consumer,
    )
    return await has_run_parallel_address_scan_waves(
        connection, scan_request, verifier=args.verifier, pool_factory=pool_factory
    )


async def _run_scan_partition(
    connection,
    resolver,
    address_source,
    *,
    verifier_cls,
    parallel_schema: str | None,
    slot_range: tuple[int, int],
    partition_index: int,
) -> None:
    """Execute one scan partition (parallel waves or serial fallback) and ingest directly into resolver."""
    start_slot, end_slot = slot_range
    address_cols = ",".join(f"a.{field}::text" for field in ADDRESS_FIELDS)
    verifier = await drain_operation(
        asyncio.to_thread(resolver.create_scan_verifier, start_slot, end_slot),
        preserve_cancellation=True,
    )
    async with _materialized_requested_relation(
        connection, resolver, parallel_schema, slot_range, with_seq=False, ordered_by_address=False
    ) as (req_rel, is_temp):
        scan_args = _ParallelScanArgs(
            address_source=address_source,
            req_rel=req_rel,
            address_cols=address_cols,
            verifier=verifier,
            verifier_cls=verifier_cls,
            parallel_schema=parallel_schema,
            partition_count=end_slot - start_slot,
            partition_index=partition_index,
        )
        has_run_parallel = not is_temp and await _has_run_scan_partition_parallel(connection, scan_args)
        if not has_run_parallel:
            await _scan_single_partition_serial(
                connection, address_source, req_rel, address_cols, verifier, partition_index=partition_index
            )
    await drain_operation(
        asyncio.to_thread(resolver.ingest_scan_verifier, verifier, start_slot, end_slot),
        preserve_cancellation=True,
    )


async def _run_batch_scan_lookup(connection, resolver, address_source, *, verifier_cls, requested_count: int) -> None:
    """Resolve requested keys via bounded Tid-Range heap scan partitions directly into resolver."""
    partition_rows = _scan_partition_rows(verifier_cls)
    started = time.monotonic()
    partition_index = 0
    async with _parallel_lookup_schema(connection) as parallel_schema:
        for start_slot in range(0, requested_count, partition_rows):
            partition_index += 1
            end_slot = min(start_slot + partition_rows, requested_count)
            await _run_scan_partition(
                connection,
                resolver,
                address_source,
                verifier_cls=verifier_cls,
                parallel_schema=parallel_schema,
                slot_range=(start_slot, end_slot),
                partition_index=partition_index,
            )
    log_substep_elapsed(
        "batch_address_scan",
        time.monotonic() - started,
        metrics={"rows": requested_count, "partitions": partition_index},
    )


async def _has_run_batch_parallel_paged(
    connection, resolver, address_source, *, verifier_cls, requested_count: int
) -> bool:
    """Run parallel seq-indexed B-tree probes and ingest verified binary chunks directly into resolver."""
    pool_factory = current_worker_pool_factory()
    if requested_count < _PARALLEL_PAGED_MIN_ROWS or pool_factory is None:
        return False
    async with _parallel_lookup_schema(connection) as parallel_schema:
        if not can_use_parallel_address_lookup(connection, address_source, parallel_schema, pool_factory):
            return False
        async with _materialized_requested_relation(
            connection, resolver, parallel_schema, (0, requested_count), with_seq=True, ordered_by_address=True
        ) as (paged_rel, _is_temp):

            async def _ingest_verified_chunk(_conn, _verified_name, copy_bytes, accepted_count) -> None:
                if accepted_count:
                    inserted = await drain_operation(
                        asyncio.to_thread(resolver.ingest_verified_copy_bytes, copy_bytes),
                        preserve_cancellation=True,
                    )
                    require(inserted == accepted_count, "office_lookup_counts")

            paged_request = ParallelPagedLookupRequest(
                address_source=address_source,
                paged_requested=paged_rel,
                verified_name="",
                address_cols=",".join(f"a.{field}::text" for field in ADDRESS_FIELDS),
                address_fields=ADDRESS_FIELDS,
                verifier_cls=verifier_cls,
                requested_count=requested_count,
                copy_from_fn=copy_from_query_to_consumer,
                copy_verified_fn=_ingest_verified_chunk,
            )
            return await has_run_parallel_paged_address_lookup(connection, paged_request, pool_factory=pool_factory)


async def _run_batch_serial_paged(connection, resolver, address_source, *, verifier_cls, requested_count: int) -> None:
    """Probe entity_address_unified via unnest arrays with zero temporary tables."""
    address_cols = ",".join(f"a.{field}::text" for field in ADDRESS_FIELDS)
    address_fields_sql = ",".join(ADDRESS_FIELDS)
    verifier = verifier_cls()
    cursor = 0
    started = time.monotonic()
    async with optional_build_settings_scope(connection, extra_settings=(("enable_memoize", "off"),)):
        while cursor < requested_count:
            npis, provs, akey_bytes, next_cursor = await drain_operation(
                asyncio.to_thread(resolver.next_paged_request_arrays, cursor, _REQUEST_PAGE_ROWS),
                preserve_cancellation=True,
            )
            if not npis:
                break
            akey_uuids = [UUID(bytes=raw) for raw in akey_bytes]
            address = await phase_source_sql(connection, address_source)
            verifier.reset_page()
            page_query = (
                f"SELECT page.provider_id::text,page.address_key::uuid,a.location_key::text,{address_cols} "
                "FROM unnest($1::bigint[],$2::text[],$3::uuid[]) AS page(npi,provider_id,address_key) "
                f"JOIN LATERAL (SELECT location_key,{address_fields_sql} FROM {address} a "
                "WHERE a.address_key=page.address_key AND a.npi=page.npi "
                "AND a.entity_type='npi' AND a.entity_id=page.provider_id "
                "AND a.type='practice' AND a.address_precision='street' AND a.inferred_npi IS NULL "
                "LIMIT 2) a ON true"
            )
            await copy_from_query_to_consumer(
                connection, page_query, npis, provs, akey_uuids, consume=verifier.feed_page_copy_bytes
            )
            copy_bytes, accepted_count, _raw_count = await drain_operation(
                asyncio.to_thread(verifier.finish_page_copy_bytes), preserve_cancellation=True
            )
            if accepted_count:
                inserted = await drain_operation(
                    asyncio.to_thread(resolver.ingest_verified_copy_bytes, copy_bytes),
                    preserve_cancellation=True,
                )
                require(inserted == accepted_count, "office_lookup_counts")
            cursor = next_cursor
            if phase_address_descriptor(connection, address_source) is not None:
                await commit_phase(connection, after_seconds=PAGE_COMMIT_SECONDS)
    log_substep_elapsed("batch_address_paged_serial", time.monotonic() - started, metrics={"rows": requested_count})


async def _dispatch_batch_lookup(connection, resolver, address_source, *, verifier_cls, requested_count: int) -> None:
    scan_threshold = office_lookup._effective_address_scan_threshold(connection, address_source)
    if requested_count >= scan_threshold:
        await _run_batch_scan_lookup(
            connection, resolver, address_source, verifier_cls=verifier_cls, requested_count=requested_count
        )
        return
    if await _has_run_batch_parallel_paged(
        connection, resolver, address_source, verifier_cls=verifier_cls, requested_count=requested_count
    ):
        return
    if requested_count >= office_lookup._ADDRESS_SCAN_THRESHOLD:
        await _run_batch_scan_lookup(
            connection, resolver, address_source, verifier_cls=verifier_cls, requested_count=requested_count
        )
        return
    await _run_batch_serial_paged(
        connection, resolver, address_source, verifier_cls=verifier_cls, requested_count=requested_count
    )


async def resolve_batch_office_addresses(connection, resolver, address_source, *, verifier_cls) -> int:
    """Resolve all unique batch office requests directly into resolver and release address heap locks."""
    requested_count = resolver.requested_count()
    if requested_count > 0:
        await _dispatch_batch_lookup(
            connection, resolver, address_source, verifier_cls=verifier_cls, requested_count=requested_count
        )
    verified_count = await drain_operation(
        asyncio.to_thread(resolver.finish_address_lookup), preserve_cancellation=True
    )
    if phase_address_descriptor(connection, address_source) is not None:
        await commit_phase(connection)
    return verified_count

# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Bounded address lookup shared by one independently prepared mapping batch."""

import asyncio
import importlib
import logging
import time
from contextlib import asynccontextmanager, nullcontext, suppress
from dataclasses import dataclass
from uuid import UUID, uuid4

import asyncpg

from process.network_address_projection import _identifier
from process.network_fhir_typed_contract import ADDRESS_FIELDS, require
from process.network_phase_transactions import (
    PAGE_COMMIT_SECONDS,
    commit_phase,
    commit_phase_delta,
    current_phase_age_seconds,
    current_worker_pool_factory,
    is_phase_owner,
    optional_build_settings_scope,
    phase_address_descriptor,
    phase_savepoint,
    phase_source_sql,
    register_phase_rollback_cleanup,
    register_post_phase_cleanup,
)
from process.registry_network_import_progress import log_substep_elapsed
from process.uhc_flex_practitioner_async_safety import drain_operation

logger = logging.getLogger(__name__)
_PARALLEL_LOOKUP_SCHEMA_PREFIX = "typed_lookup_scratch_l_"
_PARALLEL_LOOKUP_SCHEMA_PATTERN = r"^typed_lookup_scratch_l_[0-9a-f]{32}$"
_PARALLEL_LOOKUP_LOCK_PREFIX = "typed_lookup_scratch_l:"
_PARALLEL_LOOKUP_MAX_LOCK_ATTEMPTS = 4
_PARALLEL_LOOKUP_SWEEP_SCAN_LIMIT = 256
_PARALLEL_LOOKUP_SWEEP_MAX_DROPS = 8

_REQUEST_PAGE_ROWS = 100_000
_DEFAULT_ADDRESS_SCAN_THRESHOLD = 1_000_000
_ADDRESS_SCAN_THRESHOLD = _DEFAULT_ADDRESS_SCAN_THRESHOLD
_PARALLEL_ADDRESS_SCAN_THRESHOLD = 3_000_000
_PARALLEL_PAGED_MIN_ROWS = 50_000
_ADDRESS_SCAN_CHUNK_BLOCKS = 1_048_576
# Chunked native verifiers with bounded scan-arena flushing stream verified rows in 8 MiB export chunks
# and pre-size to at most 2^26 hash buckets (~47M load limit), allowing full national batches to scan in one pass
# (estimated ~8 GiB verifier memory) without building a temporary requested-key primary key.
_ADDRESS_SCAN_PARTITION_ROWS = 40_000_000
_CHUNKED_SCAN_PARTITION_ROWS = 12_000_000
_LEGACY_SCAN_PARTITION_ROWS = 4_000_000
_COPY_IN_CHUNK_BYTES = 4 * 1024 * 1024
_VERIFIED_COPY_CHUNK_BYTES = 8 * 1024 * 1024
_VERIFIED_COLUMNS = ("provider_id", "address_key", "location_key", "canonical_identity")


@dataclass(frozen=True)
class VerifiedOfficeMatches:
    """Batch-verified unique office matches keyed by (provider_id, address_key)."""

    relation: str


async def copy_bytes_chunks(copy_bytes, *, chunk_bytes=None):
    """Stream one in-memory COPY buffer in bounded chunks below PostgreSQL's 1 GiB message cap."""
    limit = _COPY_IN_CHUNK_BYTES if chunk_bytes is None else chunk_bytes
    if limit <= 0:
        raise ValueError("copy_chunk_bytes_invalid")
    view = memoryview(copy_bytes)
    for offset in range(0, len(view), limit):
        yield view[offset : offset + limit]


_COPY_CONSUMER_BUFFER_BYTES = 2 * 1024 * 1024


class _BufferedCopyConsumer:
    """Keep at most one off-loop consumer batch in flight with bounded buffering."""

    def __init__(self, consume, *, buffer_bytes: int | None = None):
        self._consume = consume
        self._buffer_bytes = _COPY_CONSUMER_BUFFER_BYTES if buffer_bytes is None else max(1, int(buffer_bytes))
        self._buffer = bytearray()
        self._task = None
        self.errors = []

    @staticmethod
    async def _await_task(task):
        await task

    async def _drain_task(self):
        if self._task is None:
            return
        task = self._task
        self._task = None
        try:
            await drain_operation(self._await_task(task), preserve_cancellation=True)
        except Exception as error:
            if not self.errors:
                self.errors.append(error)

    async def flush(self):
        """Wait for any active batch and submit buffered bytes if no error occurred."""
        await self._drain_task()
        if not self._buffer or self.errors:
            self._buffer.clear()
            return
        payload = bytes(self._buffer)
        self._buffer.clear()
        self._task = asyncio.create_task(asyncio.to_thread(self._consume, payload))

    async def write_packet(self, packet):
        """Append one COPY packet and flush once the bounded buffer threshold is reached."""
        if self.errors:
            return
        self._buffer.extend(packet)
        if len(self._buffer) >= self._buffer_bytes:
            await self.flush()

    async def finish(self):
        """Flush trailing buffered bytes and wait for the final worker batch."""
        await self.flush()
        await self._drain_task()

    async def close(self):
        """Drain any in-flight worker batch without cancelling the underlying thread."""
        if self._task is None:
            return
        task = self._task
        self._task = None
        try:
            await drain_operation(self._await_task(task), preserve_cancellation=True)
        except Exception:
            return


async def copy_from_query_to_consumer(connection, query, *arguments, consume, buffer_bytes: int | None = None):
    """Stream one binary COPY query into a consumer off the event loop with bounded buffering."""
    consumer = _BufferedCopyConsumer(consume, buffer_bytes=buffer_bytes)
    try:
        await drain_operation(
            connection.copy_from_query(query, *arguments, output=consumer.write_packet, format="binary"),
            preserve_cancellation=True,
        )
        await consumer.finish()
    finally:
        await consumer.close()
    if consumer.errors:
        raise consumer.errors[0]


def _native_office_verifier_cls():
    try:
        native_module = importlib.import_module("ptg2_address_canon")
    except ImportError:
        return None
    return getattr(native_module, "TypedOfficeMatchVerifier", None)


def office_lookup_names(office_name):
    """Keep lookup companions under the owning mapping workspace's exact names."""
    return {"office_keys": office_name + "_keys", "office_matches": office_name + "_matches"}


async def create_office_lookup_tables(connection, office_name):
    """Create companions before a caller enters a read-only snapshot."""
    names_by_kind = office_lookup_names(office_name)
    requested = "pg_temp." + _identifier(names_by_kind["office_keys"])
    matches = "pg_temp." + _identifier(names_by_kind["office_matches"])
    await connection.execute(
        f"CREATE TEMP TABLE {requested}(provider_id text NOT NULL,address_key uuid NOT NULL,PRIMARY KEY(provider_id,address_key));"
        f"CREATE TEMP TABLE {matches}(provider_id text NOT NULL,address_key uuid NOT NULL,location_key text NOT NULL,PRIMARY KEY(provider_id,address_key,location_key))"
    )


def _parse_insert_count(command_status: str) -> int:
    """Extract the inserted row count from a PostgreSQL INSERT command tag."""
    parts = command_status.split()
    require(len(parts) == 3 and parts[0] == "INSERT" and parts[2].isdigit(), "office_lookup_counts")
    return int(parts[2])


def _supports_chunked_scan(verifier_cls) -> bool:
    return hasattr(verifier_cls, "finish_scan") and hasattr(verifier_cls, "take_scan_copy_chunk")


def _supports_bounded_scan_flush(verifier_cls) -> bool:
    probe = getattr(verifier_cls, "supports_bounded_scan_flush", None)
    return bool(callable(probe) and probe())


def _supports_parallel_scan_shards(verifier_cls) -> bool:
    probe = getattr(verifier_cls, "supports_parallel_scan_shards", None)
    return bool(
        callable(probe)
        and probe()
        and hasattr(verifier_cls, "new_scan_shard")
        and hasattr(verifier_cls, "merge_scan_shard")
    )


def _scan_partition_rows(verifier_cls) -> int:
    if _supports_chunked_scan(verifier_cls) and _supports_bounded_scan_flush(verifier_cls):
        return _ADDRESS_SCAN_PARTITION_ROWS
    if _supports_chunked_scan(verifier_cls):
        return min(_ADDRESS_SCAN_PARTITION_ROWS, _CHUNKED_SCAN_PARTITION_ROWS)
    return min(_ADDRESS_SCAN_PARTITION_ROWS, _LEGACY_SCAN_PARTITION_ROWS)


async def _ensure_requested_primary_key(connection, requested: str) -> None:
    pk_started = time.monotonic()
    async with optional_build_settings_scope(connection):
        await connection.execute(f"ALTER TABLE {requested} ADD PRIMARY KEY(provider_id,address_key)")
    log_substep_elapsed("requested_keys_pk", time.monotonic() - pk_started)


async def _requested_keys(
    connection, offices, requested, *, defer_primary_key: bool = False, build_primary_key: bool = True
) -> int:
    if not offices:
        return 0
    arms = " UNION ALL ".join(f"SELECT provider_id,address_key FROM {relation}" for relation in offices)
    started = time.monotonic()
    async with optional_build_settings_scope(connection, extra_settings=(("hash_mem_multiplier", "4.0"),)):
        if defer_primary_key:
            constraint_name = await connection.fetchval(
                "SELECT conname FROM pg_catalog.pg_constraint WHERE conrelid = $1::regclass AND contype = 'p'",
                requested,
            )
            if constraint_name is not None:
                await connection.execute(f"ALTER TABLE {requested} DROP CONSTRAINT {_identifier(constraint_name)}")
            status = await connection.execute(
                f"INSERT INTO {requested}(provider_id,address_key) "
                f"SELECT provider_id,address_key FROM ({arms}) combined_offices "
                "GROUP BY provider_id,address_key"
            )
            count = _parse_insert_count(status)
            log_substep_elapsed(
                "requested_keys_insert",
                time.monotonic() - started,
                metrics={"rows": count, "sources": len(offices), "deferred_pk": 1},
            )
            if build_primary_key:
                await _ensure_requested_primary_key(connection, requested)
            return count
        status = await connection.execute(
            f"INSERT INTO {requested}(provider_id,address_key) "
            f"SELECT provider_id,address_key FROM ({arms}) combined_offices "
            "GROUP BY provider_id,address_key ORDER BY provider_id,address_key"
        )
    count = _parse_insert_count(status)
    log_substep_elapsed(
        "requested_keys_insert",
        time.monotonic() - started,
        metrics={"rows": count, "sources": len(offices), "deferred_pk": 0},
    )
    return count


async def _address_matches(connection, address_source, requested, matches):
    """Keep at most two exact candidates per key, enough to distinguish a unique match.

    A phased build commits between pages and reads the pinned heap under its current name.
    """
    after = "", UUID(int=0)
    async with optional_build_settings_scope(connection, extra_settings=(("enable_memoize", "off"),)):
        while True:
            address = await phase_source_sql(connection, address_source)
            page = await connection.fetchrow(
                f"""WITH page AS MATERIALIZED (
                    SELECT provider_id,address_key FROM {requested}
                    WHERE (provider_id,address_key)>($1::text,$2::uuid)
                    ORDER BY provider_id,address_key LIMIT {_REQUEST_PAGE_ROWS}
                ), inserted AS (
                    INSERT INTO {matches}
                    SELECT page.provider_id,page.address_key,a.location_key FROM page
                    JOIN LATERAL (SELECT location_key FROM {address} a
                        WHERE a.address_key=page.address_key AND a.npi=page.provider_id::bigint
                            AND a.entity_type='npi' AND a.entity_id=page.provider_id
                            AND a.type='practice' AND a.address_precision='street' AND a.inferred_npi IS NULL
                        LIMIT 2) a ON true
                    RETURNING 1
                ) SELECT scanned,last.provider_id AS last_provider,last.address_key AS last_address,
                    (SELECT count(*) FROM inserted) AS matched
                FROM (SELECT count(*) AS scanned FROM page) totals
                LEFT JOIN LATERAL (SELECT provider_id,address_key FROM page
                    ORDER BY provider_id DESC,address_key DESC LIMIT 1) last ON true""",
                *after,
            )
            require(0 <= page["scanned"] <= _REQUEST_PAGE_ROWS and page["matched"] >= 0, "office_lookup_counts")
            if not page["scanned"]:
                require(page["last_provider"] is None and page["last_address"] is None, "office_lookup_cursor")
                return
            following = page["last_provider"], page["last_address"]
            require(
                type(following[0]) is str and isinstance(following[1], UUID) and following > after,
                "office_lookup_cursor",
            )
            after = following
            if phase_address_descriptor(connection, address_source) is not None:
                await commit_phase(connection, after_seconds=PAGE_COMMIT_SECONDS)


async def _copy_verified_bytes(connection, verified_name, copy_bytes, accepted_count):
    if not accepted_count:
        return
    copied = await drain_operation(
        connection.copy_to_table(
            verified_name,
            schema_name="pg_temp",
            columns=_VERIFIED_COLUMNS,
            source=copy_bytes_chunks(copy_bytes),
            format="binary",
        ),
        preserve_cancellation=True,
    )
    require(copied == "COPY " + str(accepted_count), "office_lookup_counts")


async def _next_requested_page_bound_with_count(connection, requested, after, *, page_rows=None):
    """Return (upper_bound, scanned_count) for the next keyset page, or (None, 0) when done."""
    limit_rows = _REQUEST_PAGE_ROWS if page_rows is None else page_rows
    page_bounds = await connection.fetchrow(
        f"""WITH page AS MATERIALIZED (
            SELECT provider_id,address_key FROM {requested}
            WHERE (provider_id,address_key)>($1::text,$2::uuid)
            ORDER BY provider_id,address_key LIMIT {limit_rows}
        ) SELECT (SELECT count(*) FROM page) AS scanned,
            last.provider_id AS last_provider,last.address_key AS last_address
        FROM (SELECT 1) anchor
        LEFT JOIN LATERAL (SELECT provider_id,address_key FROM page
            ORDER BY provider_id DESC,address_key DESC LIMIT 1) last ON true""",
        *after,
    )
    scanned = int(page_bounds["scanned"])
    require(0 <= scanned <= limit_rows, "office_lookup_counts")
    if not scanned:
        require(
            page_bounds["last_provider"] is None and page_bounds["last_address"] is None,
            "office_lookup_cursor",
        )
        return None, 0
    following = page_bounds["last_provider"], page_bounds["last_address"]
    require(
        type(following[0]) is str and isinstance(following[1], UUID) and following > after,
        "office_lookup_cursor",
    )
    return following, scanned


async def _next_requested_page_bound(connection, requested, after, *, page_rows=None):
    """Return the upper (provider_id, address_key) bound for the next keyset page, or None when done."""
    following, _scanned = await _next_requested_page_bound_with_count(connection, requested, after, page_rows=page_rows)
    return following


async def _verified_address_matches_paged(connection, address_source, requested, verified_name, verifier):
    """Fetch bounded keyset pages with address fields and canonicalize unique matches in Rust."""
    address_cols = ",".join(f"a.{field}::text" for field in ADDRESS_FIELDS)
    after = "", UUID(int=0)
    async with optional_build_settings_scope(connection, extra_settings=(("enable_memoize", "off"),)):
        while (following := await _next_requested_page_bound(connection, requested, after)) is not None:
            address = await phase_source_sql(connection, address_source)
            verifier.reset_page()
            page_query = (
                f"SELECT page.provider_id::text,page.address_key::uuid,a.location_key::text,{address_cols} "
                f"FROM (SELECT provider_id,address_key FROM {requested} "
                "WHERE (provider_id,address_key)>($1::text,$2::uuid) "
                "AND (provider_id,address_key)<=($3::text,$4::uuid)) page "
                f"JOIN LATERAL (SELECT location_key,{','.join(ADDRESS_FIELDS)} FROM {address} a "
                "WHERE a.address_key=page.address_key AND a.npi=page.provider_id::bigint "
                "AND a.entity_type='npi' AND a.entity_id=page.provider_id "
                "AND a.type='practice' AND a.address_precision='street' AND a.inferred_npi IS NULL "
                "LIMIT 2) a ON true"
            )
            await copy_from_query_to_consumer(
                connection, page_query, *after, *following, consume=verifier.feed_page_copy_bytes
            )
            copy_bytes, accepted_count, _raw_count = await drain_operation(
                asyncio.to_thread(verifier.finish_page_copy_bytes), preserve_cancellation=True
            )
            await _copy_verified_bytes(connection, verified_name, copy_bytes, accepted_count)
            after = following
            if phase_address_descriptor(connection, address_source) is not None:
                await commit_phase(connection, after_seconds=PAGE_COMMIT_SECONDS)


async def _relation_block_count(connection, relation):
    metrics = await connection.fetchrow(
        "SELECT pg_relation_size($1::regclass)::bigint AS rel_bytes,current_setting('block_size')::bigint AS block_size",
        relation,
    )
    rel_bytes, block_size = int(metrics["rel_bytes"]), int(metrics["block_size"])
    return (rel_bytes + block_size - 1) // block_size if rel_bytes > 0 else 0


def _address_chunk_clause(start_block, end_block) -> tuple[str, int]:
    if start_block is None:
        return "", 0
    if end_block is None:
        return f"a.ctid>='({start_block},0)'::tid AND ", -1
    return f"a.ctid>='({start_block},0)'::tid AND a.ctid<'({end_block},0)'::tid AND ", end_block - start_block


async def _run_address_scan_chunk(
    connection, address_source, join_sql, arguments, address_cols, verifier, *, meta: dict[str, int], range_pair
) -> None:
    start_block, end_block = range_pair
    chunk_started = time.monotonic()
    outcome = "ok"
    copy_elapsed = 0.0
    verify_elapsed = 0.0
    committed = 0
    tx_age_before_commit = int(current_phase_age_seconds(connection))
    tid_clause, chunk_blocks = _address_chunk_clause(start_block, end_block)
    try:
        address = await phase_source_sql(connection, address_source)
        scan_query = (
            f"SELECT a.entity_id::text,a.npi::bigint,a.address_key::uuid,a.location_key::text,{address_cols} "
            f"FROM {address} a {join_sql} WHERE {tid_clause}"
            "a.entity_type='npi' AND a.type='practice' AND a.address_precision='street' "
            "AND a.inferred_npi IS NULL AND a.address_key IS NOT NULL AND a.npi IS NOT NULL"
        )
        verifier.reset_scan_chunk()
        copy_started = time.monotonic()
        await copy_from_query_to_consumer(
            connection, scan_query, *arguments, consume=verifier.feed_address_scan_copy_bytes
        )
        copy_elapsed = time.monotonic() - copy_started
        verify_started = time.monotonic()
        await drain_operation(asyncio.to_thread(verifier.finish_scan_chunk), preserve_cancellation=True)
        verify_elapsed = time.monotonic() - verify_started
        tx_age_before_commit = int(current_phase_age_seconds(connection))
        if phase_address_descriptor(connection, address_source) is not None:
            committed = await commit_phase_delta(connection, after_seconds=PAGE_COMMIT_SECONDS)
    except BaseException:
        outcome = "error"
        raise
    finally:
        log_substep_elapsed(
            "address_scan_chunk",
            time.monotonic() - chunk_started,
            outcome=outcome,
            metrics={
                **meta,
                "blocks": chunk_blocks,
                "copy_ms": int(copy_elapsed * 1000),
                "verify_ms": int(verify_elapsed * 1000),
                "committed": committed,
                "tx_age_s": tx_age_before_commit,
            },
        )


async def _scan_address_partition(
    context: _AddressScanContext,
    verifier,
    requested: str,
    bounds,
    *,
    ranges: list,
    partition_index: int = 0,
    use_preparsed_npi: bool = False,
):
    """Stream matched Tid Range chunks via an in-PostgreSQL Hash Join against the requested partition."""
    npi_join_expr = "req.npi" if use_preparsed_npi else "btrim(req.provider_id)::bigint"
    if bounds is None:
        join_sql = (
            f"JOIN {requested} req "
            f"ON a.address_key=req.address_key AND a.npi={npi_join_expr} AND a.entity_id=req.provider_id"
        )
        arguments = ()
    else:
        join_sql = (
            f"JOIN (SELECT provider_id,address_key FROM {requested} "
            "WHERE (provider_id,address_key)>($1::text,$2::uuid) "
            "AND (provider_id,address_key)<=($3::text,$4::uuid)) req "
            f"ON a.address_key=req.address_key AND a.npi={npi_join_expr} AND a.entity_id=req.provider_id"
        )
        arguments = bounds
    async with optional_build_settings_scope(
        context.connection, extra_settings=(("enable_nestloop", "off"), ("hash_mem_multiplier", "4.0"))
    ):
        for chunk_idx, range_pair in enumerate(ranges, 1):
            await _run_address_scan_chunk(
                context.connection,
                context.address_source,
                join_sql,
                arguments,
                context.address_cols,
                verifier,
                meta={"partition": partition_index, "chunk": chunk_idx, "chunks": len(ranges)},
                range_pair=range_pair,
            )


async def _drain_verified_scan_matches(connection, verified_name, verifier, *, supports_chunked: bool) -> None:
    """Drain finalized verified office matches in bounded COPY chunks (or single buffer on legacy builds)."""
    if supports_chunked:
        expected_verified = await drain_operation(asyncio.to_thread(verifier.finish_scan), preserve_cancellation=True)
        copied_total = 0
        while True:
            copy_bytes, chunk_rows = await drain_operation(
                asyncio.to_thread(verifier.take_scan_copy_chunk, _VERIFIED_COPY_CHUNK_BYTES),
                preserve_cancellation=True,
            )
            if not chunk_rows:
                break
            await _copy_verified_bytes(connection, verified_name, copy_bytes, chunk_rows)
            copy_bytes = None
            copied_total += chunk_rows
        require(copied_total == expected_verified, "office_lookup_counts")
        return
    copy_bytes, accepted_count = await drain_operation(
        asyncio.to_thread(verifier.finish_scan_copy_bytes), preserve_cancellation=True
    )
    await _copy_verified_bytes(connection, verified_name, copy_bytes, accepted_count)


@dataclass(frozen=True)
class _AddressScanContext:
    connection: object
    address_source: object
    ranges: list
    address_cols: str
    verifier_cls: object
    requested: str
    verified_name: str
    supports_chunked: bool
    parallel_schema: str | None = None


def _is_connection_idle(connection) -> bool:
    is_closed = hasattr(connection, "is_closed") and connection.is_closed()
    in_tx = hasattr(connection, "is_in_transaction") and connection.is_in_transaction()
    return not is_closed and not in_tx


async def _drop_scratch_schema_safely(connection, quoted_schema: str) -> None:
    if not _is_connection_idle(connection):
        return
    with suppress(Exception):
        async with connection.transaction():
            await connection.execute("SET LOCAL lock_timeout = '5s'")
            await connection.execute(f"DROP SCHEMA IF EXISTS {quoted_schema} CASCADE")


async def _unlock_scratch_schema_safely(connection, schema_name: str, lock_key: str) -> None:
    """Release a session advisory lock only after confirming the scratch schema no longer exists."""
    if not _is_connection_idle(connection):
        logger.warning("parallel_lookup_scratch_unlock_skipped reason=connection_not_idle")
        return
    try:
        is_absent = await connection.fetchval(
            "SELECT pg_catalog.to_regnamespace($1::text) IS NULL", _identifier(schema_name)
        )
        if is_absent is not True:
            logger.warning("parallel_lookup_scratch_unlock_skipped reason=schema_present")
            return
        unlocked = await connection.fetchval(
            "SELECT pg_catalog.pg_advisory_unlock(pg_catalog.hashtextextended($1, 0))", lock_key
        )
        if unlocked is not True:
            logger.warning("parallel_lookup_scratch_unlock_not_held")
    except Exception as error:
        logger.warning("parallel_lookup_scratch_unlock_failed error=%s", type(error).__name__)


async def _acquire_parallel_lookup_schema_lock(connection, *, use_session_lock: bool) -> tuple[str, str] | None:
    lock_fn = "pg_catalog.pg_try_advisory_lock" if use_session_lock else "pg_catalog.pg_try_advisory_xact_lock"
    for _ in range(_PARALLEL_LOOKUP_MAX_LOCK_ATTEMPTS):
        schema_name = _PARALLEL_LOOKUP_SCHEMA_PREFIX + uuid4().hex
        lock_key = _PARALLEL_LOOKUP_LOCK_PREFIX + schema_name
        acquired = await connection.fetchval(f"SELECT {lock_fn}(pg_catalog.hashtextextended($1, 0))", lock_key)
        if acquired is True:
            if use_session_lock:

                async def _unlock_after_phase() -> None:
                    await _unlock_scratch_schema_safely(connection, schema_name, lock_key)

                register_post_phase_cleanup(connection, _unlock_after_phase)
            return schema_name, lock_key
    return None


async def _cap_sweep_lock_timeout(connection) -> None:
    current_timeout = await connection.fetchval("SELECT pg_catalog.current_setting('lock_timeout')")
    if current_timeout == "0":
        await connection.execute("SET LOCAL lock_timeout = '250ms'")
        return
    await connection.execute(
        "SELECT CASE WHEN pg_catalog.current_setting('lock_timeout')::interval > interval '250 milliseconds' "
        "THEN pg_catalog.set_config('lock_timeout', '250ms', true) END"
    )


_ALLOWED_REQUESTED_INDEX_NAMES = frozenset({"requested_seq_idx", "requested_pkey"})


def _is_only_unlogged_requested(rel_rows) -> bool:
    table_rows = [row for row in rel_rows if row["relkind"] == "r"]
    if len(table_rows) != 1:
        return False
    req_row = table_rows[0]
    if req_row["relname"] != "requested" or req_row["relpersistence"] != "u" or req_row["relispartition"] is not False:
        return False
    req_oid = req_row["oid"]
    for row in rel_rows:
        if row is req_row:
            continue
        if (
            row["relkind"] != "i"
            or row["relpersistence"] != "u"
            or row["relispartition"] is not False
            or row["indrelid"] != req_oid
            or row["relname"] not in _ALLOWED_REQUESTED_INDEX_NAMES
        ):
            return False
    return True


async def _has_dropped_orphan_scratch_schema(connection, schema_name: str) -> bool:
    quoted_schema = _identifier(schema_name)
    lock_key = _PARALLEL_LOOKUP_LOCK_PREFIX + schema_name
    try:
        async with connection.transaction(isolation="read_committed"):
            await _cap_sweep_lock_timeout(connection)
            locked = await connection.fetchval(
                "SELECT pg_catalog.pg_try_advisory_xact_lock(pg_catalog.hashtextextended($1, 0))", lock_key
            )
            if locked is not True:
                return False
            namespace_oid = await connection.fetchval(
                "SELECT oid FROM pg_catalog.pg_namespace WHERE nspname = $1", schema_name
            )
            if namespace_oid is None:
                return False
            rel_sql = (
                "SELECT c.oid, c.relname, c.relkind::text AS relkind, "
                "c.relpersistence::text AS relpersistence, c.relispartition, ix.indrelid "
                "FROM pg_catalog.pg_class c "
                "LEFT JOIN pg_catalog.pg_index ix ON ix.indexrelid = c.oid "
                "WHERE c.relnamespace = $1"
            )
            rel_rows = await connection.fetch(rel_sql, namespace_oid)
            if rel_rows and not _is_only_unlogged_requested(rel_rows):
                return False
            if rel_rows:
                await connection.execute(f"LOCK TABLE ONLY {quoted_schema}.requested IN ACCESS EXCLUSIVE MODE NOWAIT")
                locked_rows = await connection.fetch(rel_sql, namespace_oid)
                if not _is_only_unlogged_requested(locked_rows):
                    return False
                await connection.execute(f"DROP TABLE {quoted_schema}.requested RESTRICT")
            await connection.execute(f"DROP SCHEMA {quoted_schema} RESTRICT")
            return True
    except asyncpg.PostgresError, asyncpg.InterfaceError, TimeoutError, OSError:
        return False


async def sweep_orphaned_parallel_lookup_schemas(
    connection, *, max_drops: int = _PARALLEL_LOOKUP_SWEEP_MAX_DROPS, deadline_seconds: float = 4.0
) -> int:
    """Drop up to max_drops abandoned versioned scratch schemas outside any active build transaction."""
    if max_drops <= 0 or not isinstance(connection, asyncpg.Connection) or not _is_connection_idle(connection):
        return 0
    candidate_rows = await connection.fetch(
        "SELECT nspname FROM pg_catalog.pg_namespace WHERE nspname ~ $1 ORDER BY nspname LIMIT $2",
        _PARALLEL_LOOKUP_SCHEMA_PATTERN,
        _PARALLEL_LOOKUP_SWEEP_SCAN_LIMIT,
    )
    deadline = time.monotonic() + deadline_seconds
    dropped_count = 0
    skipped_count = 0
    for candidate_row in candidate_rows:
        if dropped_count >= max_drops or time.monotonic() >= deadline:
            break
        if await _has_dropped_orphan_scratch_schema(connection, str(candidate_row["nspname"])):
            dropped_count += 1
        else:
            skipped_count += 1
    if dropped_count or skipped_count:
        logger.info("parallel_lookup_scratch_sweep dropped=%d skipped=%d", dropped_count, skipped_count)
    return dropped_count


@asynccontextmanager
async def _parallel_lookup_schema(connection):
    """Allocate a short-lived advisory-locked schema for an UNLOGGED requested table."""
    can_create = bool(
        isinstance(connection, asyncpg.Connection)
        and await connection.fetchval(
            "SELECT pg_catalog.has_database_privilege(current_user, pg_catalog.current_database(), 'CREATE')"
        )
    )
    if not can_create:
        yield None
        return
    use_session_lock = is_phase_owner(connection)
    if not use_session_lock and not (hasattr(connection, "is_in_transaction") and connection.is_in_transaction()):
        yield None
        return
    acquired_entry = await drain_operation(
        _acquire_parallel_lookup_schema_lock(connection, use_session_lock=use_session_lock),
        preserve_cancellation=True,
    )
    if acquired_entry is None:
        yield None
        return
    schema_name, _lock_key = acquired_entry
    quoted_schema = _identifier(schema_name)
    await connection.execute(f"CREATE SCHEMA {quoted_schema}")

    async def _cleanup_after_rollback() -> None:
        # Always drop on rollback: a phase commit during scan can commit CREATE while a later rollback undoes DROP.
        await _drop_scratch_schema_safely(connection, quoted_schema)

    register_phase_rollback_cleanup(connection, _cleanup_after_rollback)
    has_failed = False
    try:
        yield quoted_schema
    except BaseException:
        has_failed = True
        raise
    finally:
        if has_failed:
            if not (hasattr(connection, "is_closed") and connection.is_closed()):
                with suppress(asyncpg.PostgresError, asyncpg.InterfaceError):
                    await drain_operation(
                        connection.execute(f"DROP SCHEMA IF EXISTS {quoted_schema} CASCADE"),
                        preserve_cancellation=True,
                    )
        else:
            await drain_operation(
                connection.execute(f"DROP SCHEMA IF EXISTS {quoted_schema} CASCADE"),
                preserve_cancellation=True,
            )


async def _materialize_parallel_requested(
    connection,
    parallel_schema: str,
    requested: str,
    bounds,
    *,
    row_count: int | None = None,
    with_seq_index: bool = False,
) -> str:
    """Copy one scan or paged partition into an UNLOGGED non-temp relation with pre-parsed npi bigint."""
    target_rel = f"{parallel_schema}.requested"
    where_sql = ""
    arguments = ()
    if bounds is not None:
        where_sql = (
            " WHERE (provider_id,address_key)>($1::text,$2::uuid) AND (provider_id,address_key)<=($3::text,$4::uuid)"
        )
        arguments = bounds
    started = time.monotonic()
    await connection.execute(f"DROP TABLE IF EXISTS {target_rel}")
    async with optional_build_settings_scope(connection):
        if with_seq_index:
            await connection.execute(
                f"CREATE UNLOGGED TABLE {target_rel} ("
                "seq bigint NOT NULL, npi bigint NOT NULL, provider_id text NOT NULL, address_key uuid NOT NULL"
                ") WITH (autovacuum_enabled = false)"
            )
            await connection.execute(
                f"INSERT INTO {target_rel}(seq, npi, provider_id, address_key) "
                "SELECT row_number() OVER (ORDER BY address_key)::bigint, "
                f"provider_id::bigint, provider_id, address_key FROM {requested}{where_sql}",
                *arguments,
            )
            await connection.execute(f"CREATE UNIQUE INDEX requested_seq_idx ON {target_rel} (seq)")
        else:
            await connection.execute(
                f"CREATE UNLOGGED TABLE {target_rel} ("
                "npi bigint NOT NULL, provider_id text NOT NULL, address_key uuid NOT NULL"
                ") WITH (autovacuum_enabled = false)"
            )
            await connection.execute(
                f"INSERT INTO {target_rel}(npi, provider_id, address_key) "
                f"SELECT provider_id::bigint, provider_id, address_key FROM {requested}{where_sql}",
                *arguments,
            )
        await connection.execute(f"ANALYZE {target_rel}")
    metrics = None if row_count is None else {"rows": row_count, "seq_idx": int(with_seq_index)}
    log_substep_elapsed("address_scan_materialize", time.monotonic() - started, metrics=metrics)
    return target_rel


def _address_scan_block_ranges(total_blocks: int) -> list:
    if total_blocks <= _ADDRESS_SCAN_CHUNK_BLOCKS:
        return [(None, None)]
    return [
        (start, None if start + _ADDRESS_SCAN_CHUNK_BLOCKS >= total_blocks else start + _ADDRESS_SCAN_CHUNK_BLOCKS)
        for start in range(0, total_blocks, _ADDRESS_SCAN_CHUNK_BLOCKS)
    ]


async def _load_requested_into_verifier(
    context: _AddressScanContext, verifier, bounds, *, partition_count: int
) -> tuple[str, tuple | None, bool]:
    """Materialize optional UNLOGGED requested rows and stream this partition's keys into verifier."""
    scan_requested = context.requested
    scan_bounds = bounds
    use_preparsed_npi = False
    if context.parallel_schema is not None:
        scan_requested = await _materialize_parallel_requested(
            context.connection, context.parallel_schema, context.requested, bounds, row_count=partition_count
        )
        scan_bounds = None
        use_preparsed_npi = True
    req_sql = f"SELECT provider_id::text,address_key::uuid FROM {scan_requested}"
    req_args = ()
    if scan_bounds is not None:
        req_sql += (
            " WHERE (provider_id,address_key)>($1::text,$2::uuid) AND (provider_id,address_key)<=($3::text,$4::uuid)"
        )
        req_args = scan_bounds
    async with optional_build_settings_scope(context.connection):
        await copy_from_query_to_consumer(
            context.connection, req_sql, *req_args, consume=verifier.feed_requested_copy_bytes
        )
    verifier.finish_requested()
    return scan_requested, scan_bounds, use_preparsed_npi


async def _run_address_scan_partition(
    context: _AddressScanContext, *, partition_count: int, bounds, partition_index: int = 1
) -> None:
    """Scan one requested-key partition via parallel waves when eligible or serial Tid-Range chunks."""
    from process.network_fhir_typed_office_lookup_parallel import (
        ParallelAddressScanRequest,
        can_use_parallel_address_lookup,
        has_run_parallel_address_scan_waves,
    )

    verifier = context.verifier_cls()
    if hasattr(verifier, "reserve_requested"):
        verifier.reserve_requested(partition_count)
    scan_requested, scan_bounds, use_preparsed_npi = await _load_requested_into_verifier(
        context, verifier, bounds, partition_count=partition_count
    )
    pool_factory = current_worker_pool_factory()
    has_run_parallel_waves = False
    if (
        use_preparsed_npi
        and _supports_parallel_scan_shards(context.verifier_cls)
        and can_use_parallel_address_lookup(
            context.connection, context.address_source, context.parallel_schema, pool_factory
        )
    ):
        scan_request = ParallelAddressScanRequest(
            address_source=context.address_source,
            scan_requested=scan_requested,
            address_cols=context.address_cols,
            partition_count=partition_count,
            partition_index=partition_index,
            base_chunk_blocks=_ADDRESS_SCAN_CHUNK_BLOCKS,
            block_count_fn=_relation_block_count,
            chunk_clause_fn=_address_chunk_clause,
            copy_fn=copy_from_query_to_consumer,
        )
        has_run_parallel_waves = await has_run_parallel_address_scan_waves(
            context.connection, scan_request, verifier=verifier, pool_factory=pool_factory
        )
    if not has_run_parallel_waves:
        ranges = context.ranges
        if ranges is None:
            initial_address = await phase_source_sql(context.connection, context.address_source)
            ranges = _address_scan_block_ranges(await _relation_block_count(context.connection, initial_address))
        await _scan_address_partition(
            context,
            verifier,
            scan_requested,
            scan_bounds,
            ranges=ranges,
            partition_index=partition_index,
            use_preparsed_npi=use_preparsed_npi,
        )
    await _drain_verified_scan_matches(
        context.connection, context.verified_name, verifier, supports_chunked=context.supports_chunked
    )


async def _scan_all_address_partitions(context: _AddressScanContext, requested_count: int, partition_rows: int) -> int:
    if requested_count <= partition_rows:
        await _run_address_scan_partition(context, partition_count=requested_count, bounds=None)
        return 1
    partition_count_seen = 0
    after = "", UUID(int=0)
    while True:
        upper_bound, partition_count = await _next_requested_page_bound_with_count(
            context.connection, context.requested, after, page_rows=partition_rows
        )
        if upper_bound is None:
            return partition_count_seen
        partition_count_seen += 1
        await _run_address_scan_partition(
            context,
            partition_count=partition_count,
            bounds=(*after, *upper_bound),
            partition_index=partition_count_seen,
        )
        after = upper_bound


async def _verified_address_matches_scan(
    connection, address_source, requested, verified_name, verifier_cls, *, requested_count: int
):
    """Scan a large address heap in bounded Tid Range chunks across bounded requested-key partitions."""
    from process.network_fhir_typed_office_lookup_parallel import can_use_parallel_address_lookup

    address_cols = ",".join(f"a.{field}::text" for field in ADDRESS_FIELDS)
    supports_chunked = _supports_chunked_scan(verifier_cls)
    partition_rows = _scan_partition_rows(verifier_cls)
    scan_started = time.monotonic()
    async with _parallel_lookup_schema(connection) as parallel_schema:
        should_defer_ranges = _supports_parallel_scan_shards(verifier_cls) and can_use_parallel_address_lookup(
            connection, address_source, parallel_schema, current_worker_pool_factory()
        )
        ranges = (
            None
            if should_defer_ranges
            else _address_scan_block_ranges(
                await _relation_block_count(connection, await phase_source_sql(connection, address_source))
            )
        )
        context = _AddressScanContext(
            connection,
            address_source,
            ranges,
            address_cols,
            verifier_cls,
            requested,
            verified_name,
            supports_chunked,
            parallel_schema,
        )
        partition_count_seen = await _scan_all_address_partitions(context, requested_count, partition_rows)
        chunk_count = 0 if ranges is None else len(ranges)
        log_substep_elapsed(
            "address_scan",
            time.monotonic() - scan_started,
            metrics={
                "rows": requested_count,
                "partitions": partition_count_seen,
                "chunks_per_partition": chunk_count,
                "total_scans": partition_count_seen * chunk_count,
                "parallel_req": int(parallel_schema is not None),
            },
        )


async def _has_run_parallel_paged_lookup(
    connection, address_source, requested, verified_name, verifier_cls, *, requested_count: int
) -> bool:
    """Run parallel seq-indexed B-tree probes when phased pool workers and an UNLOGGED scratch schema are available."""
    from process.network_fhir_typed_office_lookup_parallel import (
        ParallelPagedLookupRequest,
        can_use_parallel_address_lookup,
        has_run_parallel_paged_address_lookup,
    )

    pool_factory = current_worker_pool_factory()
    if requested_count < _PARALLEL_PAGED_MIN_ROWS or pool_factory is None:
        return False
    async with _parallel_lookup_schema(connection) as parallel_schema:
        if not can_use_parallel_address_lookup(connection, address_source, parallel_schema, pool_factory):
            return False
        paged_requested = await _materialize_parallel_requested(
            connection,
            parallel_schema,
            requested,
            None,
            row_count=requested_count,
            with_seq_index=True,
        )
        paged_request = ParallelPagedLookupRequest(
            address_source=address_source,
            paged_requested=paged_requested,
            verified_name=verified_name,
            address_cols=",".join(f"a.{field}::text" for field in ADDRESS_FIELDS),
            address_fields=ADDRESS_FIELDS,
            verifier_cls=verifier_cls,
            requested_count=requested_count,
            copy_from_fn=copy_from_query_to_consumer,
            copy_verified_fn=_copy_verified_bytes,
        )
        return await has_run_parallel_paged_address_lookup(connection, paged_request, pool_factory=pool_factory)


def _effective_address_scan_threshold(connection, address_source) -> int:
    """Use the higher parallel-paged scan threshold unless a caller explicitly overrode _ADDRESS_SCAN_THRESHOLD."""
    from process.network_fhir_typed_office_lookup_parallel import can_use_parallel_address_lookup

    if _ADDRESS_SCAN_THRESHOLD != _DEFAULT_ADDRESS_SCAN_THRESHOLD:
        return _ADDRESS_SCAN_THRESHOLD
    if can_use_parallel_address_lookup(connection, address_source, "probe", current_worker_pool_factory()):
        return _PARALLEL_ADDRESS_SCAN_THRESHOLD
    return _ADDRESS_SCAN_THRESHOLD


async def _can_use_verified_lookup(connection, owned_workspace):
    if not owned_workspace or not isinstance(connection, asyncpg.Connection):
        return False
    if _native_office_verifier_cls() is None:
        return False
    return await connection.fetchval("SHOW transaction_read_only") != "on"


async def _has_requested_pk_after_verified_scan(
    connection,
    address_source,
    requested: str,
    verified_name: str,
    verifier_cls,
    *,
    requested_count: int,
    has_requested_pk: bool,
) -> bool:
    """Populate verified matches via address heap scan, building requested PK only for multi-partition scans."""
    if not has_requested_pk and requested_count > _scan_partition_rows(verifier_cls):
        await _ensure_requested_primary_key(connection, requested)
        has_requested_pk = True
    await _verified_address_matches_scan(
        connection, address_source, requested, verified_name, verifier_cls, requested_count=requested_count
    )
    return has_requested_pk


async def _has_requested_pk_after_verified_lookup(
    connection,
    address_source,
    requested: str,
    verified_name: str,
    verifier_cls,
    *,
    requested_count: int,
    has_requested_pk: bool,
) -> bool:
    """Populate verified office matches via scan or paged lookup and return whether requested PK exists."""
    scan_threshold = _effective_address_scan_threshold(connection, address_source)
    if requested_count >= scan_threshold:
        return await _has_requested_pk_after_verified_scan(
            connection,
            address_source,
            requested,
            verified_name,
            verifier_cls,
            requested_count=requested_count,
            has_requested_pk=has_requested_pk,
        )
    if requested_count <= 0:
        return has_requested_pk
    if await _has_run_parallel_paged_lookup(
        connection, address_source, requested, verified_name, verifier_cls, requested_count=requested_count
    ):
        return has_requested_pk
    if requested_count >= _ADDRESS_SCAN_THRESHOLD:
        return await _has_requested_pk_after_verified_scan(
            connection,
            address_source,
            requested,
            verified_name,
            verifier_cls,
            requested_count=requested_count,
            has_requested_pk=has_requested_pk,
        )
    if not has_requested_pk:
        await _ensure_requested_primary_key(connection, requested)
        has_requested_pk = True
    paged_started = time.monotonic()
    await _verified_address_matches_paged(connection, address_source, requested, verified_name, verifier_cls())
    log_substep_elapsed("address_paged", time.monotonic() - paged_started, metrics={"rows": requested_count})
    return has_requested_pk


@asynccontextmanager
async def _verified_office_lookup(
    connection,
    office_names,
    address_source,
    requested,
    matches,
    *,
    requested_count: int,
    has_deferred_requested_pk: bool = False,
):
    """Build, index, yield, and clean up the temporary verified office match table for one batch."""
    verified_name = office_names[0] + "_verified"
    verified_relation = "pg_temp." + _identifier(verified_name)
    verifier_cls = _native_office_verifier_cls()
    await connection.execute(
        f"CREATE TEMP TABLE {_identifier(verified_name)}"
        "(provider_id text NOT NULL,address_key uuid NOT NULL,location_key text NOT NULL,"
        "canonical_identity text NOT NULL)"
    )
    has_failed = False
    try:
        has_requested_pk = await _has_requested_pk_after_verified_lookup(
            connection,
            address_source,
            requested,
            verified_name,
            verifier_cls,
            requested_count=requested_count,
            has_requested_pk=not has_deferred_requested_pk,
        )
        pk_started = time.monotonic()
        async with optional_build_settings_scope(connection):
            await connection.execute(f"ALTER TABLE {verified_relation} ADD PRIMARY KEY(provider_id,address_key)")
            await connection.execute(f"ANALYZE {verified_relation}")
        log_substep_elapsed("verified_pk", time.monotonic() - pk_started, metrics={"requested_rows": requested_count})
        yield VerifiedOfficeMatches(verified_relation)
        await connection.execute(f"TRUNCATE {matches},{requested}")
        if not has_requested_pk:
            # Restore the empty lookup table PK so subsequent callers observe the initial workspace schema.
            await connection.execute(f"ALTER TABLE {requested} ADD PRIMARY KEY(provider_id,address_key)")
    except BaseException:
        has_failed = True
        raise
    finally:
        if has_failed:
            if not (hasattr(connection, "is_closed") and connection.is_closed()):
                with suppress(asyncpg.PostgresError, asyncpg.InterfaceError):
                    await drain_operation(
                        connection.execute(f"DROP TABLE IF EXISTS {verified_relation}"), preserve_cancellation=True
                    )
        else:
            await drain_operation(
                connection.execute(f"DROP TABLE IF EXISTS {verified_relation}"), preserve_cancellation=True
            )


@asynccontextmanager
async def typed_office_lookup(connection, office_names, address_source, *, owned_workspace=False):
    """Reuse empty lookup relations, with rollback owned by the caller for fresh batch workspaces."""
    names_by_kind = office_lookup_names(office_names[0])
    requested = "pg_temp." + _identifier(names_by_kind["office_keys"])
    matches = "pg_temp." + _identifier(names_by_kind["office_matches"])
    offices = ["pg_temp." + _identifier(name) for name in office_names]
    async with nullcontext() if owned_workspace else phase_savepoint(connection):
        require(
            await connection.fetchval(
                f"SELECT NOT EXISTS(SELECT FROM {requested}) AND NOT EXISTS(SELECT FROM {matches})"
            ),
            "office_lookup_not_empty",
        )
        can_defer_primary_key = (
            owned_workspace
            and isinstance(connection, asyncpg.Connection)
            and await connection.fetchval("SHOW transaction_read_only") != "on"
        )
        requested_count = await _requested_keys(
            connection,
            offices,
            requested,
            defer_primary_key=can_defer_primary_key,
            build_primary_key=False,
        )
        await connection.execute(f"ANALYZE {requested}")
        if await _can_use_verified_lookup(connection, owned_workspace):
            async with _verified_office_lookup(
                connection,
                office_names,
                address_source,
                requested,
                matches,
                requested_count=requested_count,
                has_deferred_requested_pk=can_defer_primary_key,
            ) as verified:
                yield verified
            return
        if can_defer_primary_key:
            await _ensure_requested_primary_key(connection, requested)
        await _address_matches(connection, address_source, requested, matches)
        await connection.execute(f"ANALYZE {matches}")
        yield matches
        if owned_workspace:
            await connection.execute(f"TRUNCATE {matches},{requested}")
        else:
            await connection.execute(f"DELETE FROM {matches}; DELETE FROM {requested}")

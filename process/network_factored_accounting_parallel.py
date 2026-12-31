# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Parallel sharded checked streaming for Stage 6B factored membership accounting."""

from __future__ import annotations

import asyncio
import contextlib
import re
import threading
import time
from collections.abc import Sequence
from dataclasses import dataclass

import asyncpg

from process.network_ctid_waves import heap_page_count, is_transaction_read_only
from process.network_phase_transactions import (
    can_commit_phase,
    commit_phase,
    current_worker_pool_factory,
    disable_coordinator_timeouts,
)
from process.network_worker_resources import scaled_worker_count
from process.registry_network_import_progress import log_substep_elapsed
from process.uhc_flex_practitioner_async_safety import drain_operation

_FACTORED_MEMBERSHIP_TABLE = "network_office_membership"
_FACTORED_SET_DICT_TABLE = "network_set_dict"
_PARALLEL_STREAM_WORKERS = scaled_worker_count(6, cpu_divisor=1.5, minimum=6, maximum=8)
_TARGET_SHARDS_PER_DOMINANT_SYSTEM = 24
_MAX_PARALLEL_SYSTEMS = 128
_MAX_FACTORED_SHARDS = 256
_MIN_PARALLEL_STREAM_PAGES = 64
_DOMINANT_SYSTEM_MIN_FREQ = 0.05
_MAX_UNWEIGHTED_SPLIT_SYSTEMS = 4
_WORKER_WORK_MEM = "256MB"
_WORKER_HASH_MEM_MULTIPLIER = "2.0"
_COPY_CONSUMER_BUFFER_BYTES = 512 * 1024
_COPY_CANCEL_GRACE_SECONDS = 1.0
_WORKER_ROLLBACK_TIMEOUT_SECONDS = 1.0
_SNAPSHOT_ID_RE = re.compile(r"^[0-9A-Fa-f-]+$")
_REPEATABLE_ISOLATIONS = frozenset({"repeatable read", "serializable"})

_LOCKABLE_SCHEMA_SQL = """SELECT mn.nspname AS schema_name
   FROM pg_class m
   JOIN pg_namespace mn ON mn.oid = m.relnamespace
   JOIN pg_class b ON b.oid = to_regclass($2::text)
   JOIN pg_class s ON s.oid = to_regclass($3::text)
   WHERE m.oid = to_regclass($1::text)
     AND b.relnamespace = m.relnamespace
     AND s.relnamespace = m.relnamespace
     AND m.relkind = 'r' AND b.relkind = 'r' AND s.relkind = 'r'
     AND NOT m.relhassubclass AND NOT b.relhassubclass AND NOT s.relhassubclass
     AND m.relpersistence IN ('p', 'u')
     AND b.relpersistence IN ('p', 'u')
     AND s.relpersistence IN ('p', 'u')"""

_ELIGIBLE_SCHEMA_SQL = """WITH rel_check AS (
       SELECT mn.nspname AS schema_name,
              (
                  m.relkind = 'r' AND b.relkind = 'r' AND s.relkind = 'r'
                  AND NOT m.relhassubclass AND NOT b.relhassubclass AND NOT s.relhassubclass
                  AND m.relpersistence IN ('p', 'u')
                  AND b.relpersistence IN ('p', 'u')
                  AND s.relpersistence IN ('p', 'u')
              ) AS rels_valid
       FROM pg_class m
       JOIN pg_namespace mn ON mn.oid = m.relnamespace
       JOIN pg_class b ON b.oid = to_regclass($2::text)
       JOIN pg_class s ON s.oid = to_regclass($3::text)
       WHERE m.oid = to_regclass($1::text)
         AND b.relnamespace = m.relnamespace
         AND s.relnamespace = m.relnamespace
   ),
   key_check AS (
       SELECT bool_and(
                  ma.atttypid = ba.atttypid
                  AND ma.attnotnull AND ba.attnotnull
                  AND NOT EXISTS (
                      SELECT 1 FROM pg_constraint con
                      WHERE con.conrelid = ma.attrelid AND con.contype = 'n'
                        AND con.conkey = ARRAY[ma.attnum] AND NOT con.convalidated
                  )
                  AND NOT EXISTS (
                      SELECT 1 FROM pg_constraint con
                      WHERE con.conrelid = ba.attrelid AND con.contype = 'n'
                        AND con.conkey = ARRAY[ba.attnum] AND NOT con.convalidated
                  )
                  AND ma.attcollation = ba.attcollation
                  AND (
                      ma.attname = 'location_id'
                      OR (
                          ma.atttypid IN ('text'::regtype, 'varchar'::regtype)
                          AND COALESCE(mc.collisdeterministic, false)
                      )
                  )
              ) AS keys_valid,
              count(*) AS matched_cols
       FROM pg_class m
       JOIN pg_class b ON b.oid = to_regclass($2::text)
       JOIN pg_attribute ma ON ma.attrelid = m.oid AND ma.attnum > 0 AND NOT ma.attisdropped
         AND ma.attname = ANY(ARRAY['provider_system', 'provider_id', 'location_id'])
       JOIN pg_attribute ba ON ba.attrelid = b.oid AND ba.attnum > 0 AND NOT ba.attisdropped
         AND ba.attname = ma.attname
       LEFT JOIN pg_collation mc ON mc.oid = ma.attcollation
       WHERE m.oid = to_regclass($1::text) AND m.relnamespace = b.relnamespace
   ),
   idx_check AS (
       SELECT count(DISTINCT rel.relid) AS valid_index_tables
       FROM unnest(ARRAY[to_regclass($1::text), to_regclass($2::text)]) AS rel(relid)
       WHERE EXISTS (
           SELECT 1
           FROM pg_index i
           JOIN pg_class ic ON ic.oid = i.indexrelid
           JOIN pg_am am ON am.oid = ic.relam
           JOIN pg_attribute a0 ON a0.attrelid = i.indrelid AND a0.attnum = i.indkey[0]
           JOIN pg_attribute a1 ON a1.attrelid = i.indrelid AND a1.attnum = i.indkey[1]
           JOIN pg_attribute a2 ON a2.attrelid = i.indrelid AND a2.attnum = i.indkey[2]
           JOIN pg_opclass oc0 ON oc0.oid = i.indclass[0]
           JOIN pg_opclass oc1 ON oc1.oid = i.indclass[1]
           JOIN pg_opclass oc2 ON oc2.oid = i.indclass[2]
           WHERE i.indrelid = rel.relid
             AND i.indisvalid AND i.indisready AND i.indislive
             AND i.indpred IS NULL AND i.indexprs IS NULL
             AND am.amname = 'btree'
             AND i.indnkeyatts >= 3
             AND a0.attname = 'provider_system' AND a1.attname = 'provider_id' AND a2.attname = 'location_id'
             AND i.indcollation[0] = a0.attcollation
             AND i.indcollation[1] = a1.attcollation
             AND i.indcollation[2] = a2.attcollation
             AND i.indoption[0] = 0 AND i.indoption[1] = 0 AND i.indoption[2] = 0
             AND oc0.opcdefault AND oc1.opcdefault AND oc2.opcdefault
       )
   )
   SELECT r.schema_name, r.rels_valid, k.keys_valid, k.matched_cols, ic.valid_index_tables
   FROM rel_check r CROSS JOIN key_check k CROSS JOIN idx_check ic"""


@dataclass(frozen=True, slots=True)
class _FactoredRangeShard:
    """One disjoint SQL query and parameter tuple for parallel checked streaming."""

    sql: str
    args: tuple[str, ...]
    is_gap: bool = False


class _ShardCopyConsumer:
    """Bounded off-loop COPY consumer that fails fast on native errors and drains safely on close."""

    def __init__(self, consume):
        self._consume = consume
        self._buffer = bytearray()
        self._task: asyncio.Task[None] | None = None
        self.error: BaseException | None = None
        self.error_event = asyncio.Event()

    @staticmethod
    async def _await_task(task: asyncio.Task[None]) -> None:
        await task

    def _record_error(self, error: BaseException) -> None:
        if self.error is None:
            self.error = error
        self.error_event.set()

    def _on_batch_done(self, task: asyncio.Task[None]) -> None:
        if task.cancelled():
            return
        exc = task.exception()
        if exc is not None:
            self._record_error(exc)

    async def _drain_task(self) -> None:
        if self._task is None:
            return
        task = self._task
        self._task = None
        try:
            await drain_operation(self._await_task(task), preserve_cancellation=True)
        except Exception as error:
            self._record_error(error)
            raise self.error from None

    async def flush(self) -> None:
        """Wait for any active batch, failing immediately on native errors, and submit buffered bytes."""
        await self._drain_task()
        if self.error is not None:
            self._buffer.clear()
            raise self.error
        if not self._buffer:
            return
        payload = bytes(self._buffer)
        self._buffer.clear()
        self._task = asyncio.create_task(asyncio.to_thread(self._consume, payload))
        self._task.add_done_callback(self._on_batch_done)

    async def write_packet(self, packet: bytes) -> None:
        """Append one COPY packet and flush once the bounded buffer threshold is reached."""
        if self.error is not None:
            raise self.error
        self._buffer.extend(packet)
        if len(self._buffer) >= _COPY_CONSUMER_BUFFER_BYTES:
            await self.flush()

    async def finish(self) -> None:
        """Flush trailing buffered bytes and wait for the final native callback."""
        await self.flush()
        await self._drain_task()

    async def close(self) -> None:
        """Drain any in-flight native thread batch without interrupting the underlying thread."""
        if self._task is None:
            return
        task = self._task
        self._task = None
        try:
            await drain_operation(self._await_task(task), preserve_cancellation=True)
        except Exception as error:
            self._record_error(error)


def can_stream_factored_checked_parallel(hasher_cls) -> bool:
    """Return True when the native NetworkSliceRefHasher wheel exposes sharded checked ingestion."""
    return (
        hasher_cls is not None
        and hasattr(hasher_cls, "feed_network_set_dict_copy_bytes")
        and hasattr(hasher_cls, "init_factored_office_shards")
        and hasattr(hasher_cls, "feed_factored_office_checked_shard_copy_bytes")
        and hasattr(hasher_cls, "finish_factored_office_shards")
        and hasattr(hasher_cls, "factored_binding_check_totals")
    )


def _clamped_pool_workers(requested_workers: int, pool) -> int:
    """Bound worker task count to a live pool's actual max_size so checkouts never starve."""
    workers = max(1, int(requested_workers))
    getter = getattr(pool, "get_max_size", None)
    if callable(getter):
        pool_max = getter()
        if type(pool_max) is int and pool_max > 0:
            workers = min(workers, pool_max)
    return workers


async def _has_repeatable_clean_transaction(connection) -> bool:
    """Return True when the coordinator uses transaction-level snapshot isolation with no writes."""
    isolation = str(await connection.fetchval("SHOW transaction_isolation") or "").strip().lower()
    if isolation not in _REPEATABLE_ISOLATIONS:
        return False
    has_assigned_xid = await connection.fetchval("SELECT pg_current_xact_id_if_assigned() IS NOT NULL")
    return has_assigned_xid is False


async def _resolve_lockable_schema(connection, schema: str) -> str | None:
    """Resolve canonical non-temp schema name when all three candidate tables are ordinary heaps."""
    schema_name = await connection.fetchval(
        _LOCKABLE_SCHEMA_SQL,
        f"{schema}.{_FACTORED_MEMBERSHIP_TABLE}",
        f"{schema}.provider_location_binding",
        f"{schema}.{_FACTORED_SET_DICT_TABLE}",
    )
    if not schema_name or str(schema_name).startswith("pg_temp"):
        return None
    return str(schema_name)


def _quote_pg_ident(identifier: str) -> str:
    """Safely double-quote one PostgreSQL identifier resolved from pg_namespace."""
    return '"' + identifier.replace('"', '""') + '"'


def _lock_tables_sql(quoted_schema: str, *, nowait: bool = False) -> str:
    suffix = " NOWAIT" if nowait else ""
    return (
        f"LOCK TABLE ONLY {quoted_schema}.{_FACTORED_MEMBERSHIP_TABLE}, "
        f"ONLY {quoted_schema}.provider_location_binding, "
        f"ONLY {quoted_schema}.{_FACTORED_SET_DICT_TABLE} "
        f"IN ACCESS SHARE MODE{suffix}"
    )


async def _resolve_eligible_schema(connection, schema: str) -> str | None:
    """Verify ordinary non-inherited tables, deterministic keys, and default B-tree prefixes."""
    eligibility = await connection.fetchrow(
        _ELIGIBLE_SCHEMA_SQL,
        f"{schema}.{_FACTORED_MEMBERSHIP_TABLE}",
        f"{schema}.provider_location_binding",
        f"{schema}.{_FACTORED_SET_DICT_TABLE}",
    )
    if (
        eligibility is None
        or not eligibility["rels_valid"]
        or int(eligibility["matched_cols"]) != 3
        or not eligibility["keys_valid"]
        or int(eligibility["valid_index_tables"]) != 2
    ):
        return None
    schema_name = str(eligibility["schema_name"])
    if schema_name.startswith("pg_temp"):
        return None
    return schema_name


async def _export_snapshot(connection) -> str:
    """Export the coordinator's active REPEATABLE READ snapshot identifier."""
    snapshot_id = str(await connection.fetchval("SELECT pg_export_snapshot()") or "")
    if not _SNAPSHOT_ID_RE.fullmatch(snapshot_id):
        raise RuntimeError(f"Invalid PostgreSQL exported snapshot identifier: {snapshot_id!r}")
    return snapshot_id


async def _discover_provider_systems(connection, mem_sql: str) -> list[str] | None:
    """Enumerate up to _MAX_PARALLEL_SYSTEMS distinct provider_system values via bounded skip-scan."""
    records = await connection.fetch(
        f"""WITH RECURSIVE systems(provider_system, depth) AS (
               (SELECT provider_system, 1 FROM ONLY {mem_sql} ORDER BY provider_system LIMIT 1)
               UNION ALL
               SELECT next_sys.provider_system, s.depth + 1
               FROM systems s
               CROSS JOIN LATERAL (
                   SELECT m.provider_system
                   FROM ONLY {mem_sql} m
                   WHERE m.provider_system > s.provider_system
                   ORDER BY m.provider_system
                   LIMIT 1
               ) next_sys
               WHERE s.depth <= $1
           )
           SELECT provider_system FROM systems ORDER BY provider_system""",
        _MAX_PARALLEL_SYSTEMS,
    )
    if not records or len(records) > _MAX_PARALLEL_SYSTEMS:
        return None
    return [str(entry["provider_system"]) for entry in records]


async def _has_binding_pg_stats(connection, schema_name: str) -> bool:
    """Return True when non-inherited pg_stats rows exist for provider_location_binding."""
    return (
        await connection.fetchval(
            """SELECT EXISTS(
                SELECT 1 FROM pg_stats
                WHERE schemaname = $1 AND tablename = 'provider_location_binding' AND NOT inherited
            )""",
            schema_name,
        )
        is True
    )


async def _fetch_dominant_systems(connection, schema_name: str, systems: Sequence[str]) -> set[str]:
    """Return provider_system values with sufficient share in pg_stats to justify range splitting."""
    stats_entry = await connection.fetchrow(
        """SELECT most_common_vals::text::text[] AS mcvs,
                  most_common_freqs::float4[] AS freqs
           FROM pg_stats
           WHERE schemaname = $1 AND tablename = $2 AND attname = 'provider_system' AND NOT inherited""",
        schema_name,
        _FACTORED_MEMBERSHIP_TABLE,
    )
    if stats_entry is not None and stats_entry["mcvs"] and stats_entry["freqs"]:
        discovered_systems = set(systems)
        dominant_systems = {
            str(sys_val)
            for sys_val, freq in zip(stats_entry["mcvs"], stats_entry["freqs"], strict=False)
            if sys_val is not None and str(sys_val) in discovered_systems and float(freq) >= _DOMINANT_SYSTEM_MIN_FREQ
        }
        if dominant_systems:
            return dominant_systems
    if len(systems) <= _MAX_UNWEIGHTED_SPLIT_SYSTEMS:
        return set(systems)
    return set()


async def _fetch_collation_sorted_bounds(connection, schema_name: str, mem_sql: str) -> list[str]:
    """Extract, deduplicate, order, and verify strictly increasing provider_id bounds inside PG."""
    records = await connection.fetch(
        f"""WITH raw_vals AS (
               SELECT unnest(
                   COALESCE(s.histogram_bounds::text::text[], ARRAY[]::text[])
                   || COALESCE(s.most_common_vals::text::text[], ARRAY[]::text[])
               ) AS bound_text
               FROM pg_stats s
               WHERE s.schemaname = $1 AND s.tablename = $2 AND s.attname = 'provider_id' AND NOT s.inherited
           ),
           typed_vals AS (
               SELECT DISTINCT (CASE WHEN false THEN (SELECT m.provider_id FROM ONLY {mem_sql} m LIMIT 1) ELSE r.bound_text END) AS bound
               FROM raw_vals r
               WHERE r.bound_text IS NOT NULL
           ),
           ordered_vals AS (
               SELECT bound, lag(bound) OVER (ORDER BY bound) AS prev_bound
               FROM typed_vals
           )
           SELECT bound, (prev_bound IS NULL OR bound > prev_bound) AS is_increasing
           FROM ordered_vals
           ORDER BY bound""",
        schema_name,
        _FACTORED_MEMBERSHIP_TABLE,
    )
    if not records or any(not entry["is_increasing"] for entry in records):
        return []
    return [str(entry["bound"]) for entry in records]


def _select_interior_cuts(sorted_bounds: Sequence[str], target_ranges: int) -> list[str]:
    """Select up to target_ranges - 1 interior cuts by index, preserving PostgreSQL collation order."""
    if len(sorted_bounds) < 2 or target_ranges < 2:
        return []
    interior_bounds = sorted_bounds[1:-1] if len(sorted_bounds) >= 3 else sorted_bounds[1:]
    max_cuts = target_ranges - 1
    if len(interior_bounds) <= max_cuts:
        return list(interior_bounds)
    selected_cuts: list[str] = []
    for idx in range(max_cuts):
        pos = ((idx + 1) * len(interior_bounds)) // (max_cuts + 1)
        candidate_bound = interior_bounds[pos]
        if not selected_cuts or candidate_bound != selected_cuts[-1]:
            selected_cuts.append(candidate_bound)
    return selected_cuts


def _shard_query_sql(schema: str, where_clauses: Sequence[str], bind_clauses: Sequence[str]) -> str:
    mem_sql = f"{schema}.{_FACTORED_MEMBERSHIP_TABLE}"
    bind_sql = f"{schema}.provider_location_binding"
    on_extra = "".join(f" AND {clause}" for clause in bind_clauses)
    where_sql = " AND ".join(where_clauses)
    return (
        "SELECT b.location_key::text, m.network_set_id::integer, m.membership_rows::bigint "
        f"FROM ONLY {mem_sql} m "
        f"LEFT JOIN ONLY {bind_sql} b "
        "ON (b.provider_system, b.provider_id, b.location_id) = (m.provider_system, m.provider_id, m.location_id)"
        f"{on_extra} "
        f"WHERE {where_sql}"
    )


def _system_range_shards(schema: str, system_value: str, cuts: Sequence[str]) -> list[_FactoredRangeShard]:
    """Build exhaustive disjoint provider_id shards for one provider_system."""
    if not cuts:
        return [
            _FactoredRangeShard(
                sql=_shard_query_sql(schema, ("m.provider_system = $1::text",), ("b.provider_system = $1::text",)),
                args=(system_value,),
            )
        ]
    shards: list[_FactoredRangeShard] = [
        _FactoredRangeShard(
            sql=_shard_query_sql(
                schema,
                ("m.provider_system = $1::text", "m.provider_id < $2::text"),
                ("b.provider_system = $1::text", "b.provider_id < $2::text"),
            ),
            args=(system_value, cuts[0]),
        )
    ]
    for idx in range(len(cuts) - 1):
        shards.append(
            _FactoredRangeShard(
                sql=_shard_query_sql(
                    schema,
                    ("m.provider_system = $1::text", "m.provider_id >= $2::text", "m.provider_id < $3::text"),
                    ("b.provider_system = $1::text", "b.provider_id >= $2::text", "b.provider_id < $3::text"),
                ),
                args=(system_value, cuts[idx], cuts[idx + 1]),
            )
        )
    shards.append(
        _FactoredRangeShard(
            sql=_shard_query_sql(
                schema,
                ("m.provider_system = $1::text", "m.provider_id >= $2::text"),
                ("b.provider_system = $1::text", "b.provider_id >= $2::text"),
            ),
            args=(system_value, cuts[-1]),
        )
    )
    return shards


def _build_exhaustive_shards(
    schema: str, systems: Sequence[str], dominant_systems: set[str], cuts: Sequence[str]
) -> list[_FactoredRangeShard]:
    """Build exhaustive disjoint shards covering all discovered systems plus inter-system gaps."""
    shards: list[_FactoredRangeShard] = [
        _FactoredRangeShard(
            sql=_shard_query_sql(schema, ("m.provider_system < $1::text",), ("b.provider_system < $1::text",)),
            args=(systems[0],),
            is_gap=True,
        )
    ]
    for idx, sys_val in enumerate(systems):
        system_cuts = cuts if sys_val in dominant_systems else ()
        shards.extend(_system_range_shards(schema, sys_val, system_cuts))
        if idx + 1 < len(systems):
            shards.append(
                _FactoredRangeShard(
                    sql=_shard_query_sql(
                        schema,
                        ("m.provider_system > $1::text", "m.provider_system < $2::text"),
                        ("b.provider_system > $1::text", "b.provider_system < $2::text"),
                    ),
                    args=(sys_val, systems[idx + 1]),
                    is_gap=True,
                )
            )
    shards.append(
        _FactoredRangeShard(
            sql=_shard_query_sql(schema, ("m.provider_system > $1::text",), ("b.provider_system > $1::text",)),
            args=(systems[-1],),
            is_gap=True,
        )
    )
    return shards


async def _plan_factored_shards(connection, quoted_schema: str, schema_name: str) -> list[_FactoredRangeShard] | None:
    """Plan bounded exhaustive disjoint shards over the locked snapshot, or return None to stay serial."""
    mem_sql = f"{quoted_schema}.{_FACTORED_MEMBERSHIP_TABLE}"
    systems = await _discover_provider_systems(connection, mem_sql)
    if not systems or not await _has_binding_pg_stats(connection, schema_name):
        return None
    dominant_systems = await _fetch_dominant_systems(connection, schema_name, systems)
    sorted_bounds = await _fetch_collation_sorted_bounds(connection, schema_name, mem_sql)
    cuts = _select_interior_cuts(sorted_bounds, _TARGET_SHARDS_PER_DOMINANT_SYSTEM)
    if not dominant_systems or not cuts:
        return None
    shards = _build_exhaustive_shards(quoted_schema, systems, dominant_systems, cuts)
    data_shard_count = sum(1 for shard in shards if not shard.is_gap)
    if data_shard_count < 2 or len(shards) > _MAX_FACTORED_SHARDS:
        return None
    return shards


async def _cancel_and_drain_tasks(tasks: Sequence[asyncio.Task[object]]) -> None:
    async def _finish() -> None:
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    await drain_operation(_finish(), preserve_cancellation=True)


def _supports_lockfree_factored_shards(hasher_cls) -> bool:
    """Return True when the native wheel supports concurrent &self sharded ingestion without a Python lock."""
    probe = getattr(hasher_cls, "supports_lockfree_factored_shards", None)
    return callable(probe) and bool(probe())


def _make_synchronized_shard_consumer(hasher, hasher_lock: threading.Lock | None, shard_idx: int):
    """Create an off-loop shard consumer, synchronizing with hasher_lock only for legacy wheels."""
    if hasher_lock is None:

        def _consume_lockfree(chunk: bytes) -> None:
            hasher.feed_factored_office_checked_shard_copy_bytes(shard_idx, chunk)

        return _consume_lockfree

    def _consume(chunk: bytes) -> None:
        with hasher_lock:
            hasher.feed_factored_office_checked_shard_copy_bytes(shard_idx, chunk)

    return _consume


def _terminate_worker_conn(worker_conn) -> None:
    """Terminate a dedicated pool connection safely even if already detached from its proxy."""
    with contextlib.suppress(asyncpg.InterfaceError):
        worker_conn.terminate()


def _should_rollback_worker(worker_conn) -> bool:
    """Return True when a worker connection is still attached, open, and inside a transaction."""
    try:
        return not worker_conn.is_closed() and worker_conn.is_in_transaction()
    except asyncpg.InterfaceError:
        return False


async def _abort_worker_copy(worker_conn, copy_task: asyncio.Task[object], consumer: _ShardCopyConsumer) -> None:
    """Bound asyncpg COPY cancellation, terminate stuck connections, and drain native threads."""
    if not copy_task.done():
        copy_task.cancel()
    try:
        await asyncio.wait_for(asyncio.shield(copy_task), timeout=_COPY_CANCEL_GRACE_SECONDS)
    except TimeoutError:
        _terminate_worker_conn(worker_conn)
        await asyncio.gather(copy_task, return_exceptions=True)
    except BaseException:
        await asyncio.gather(copy_task, return_exceptions=True)
    await consumer.close()
    if _should_rollback_worker(worker_conn):
        try:
            await asyncio.wait_for(worker_conn.execute("ROLLBACK"), timeout=_WORKER_ROLLBACK_TIMEOUT_SECONDS)
        except Exception:
            _terminate_worker_conn(worker_conn)


async def _stream_shard_copy(worker_conn, query: str, *arguments, consume) -> None:
    """Stream one COPY query with fail-fast native error propagation and bounded asyncpg abort."""
    consumer = _ShardCopyConsumer(consume)
    copy_task = asyncio.create_task(
        worker_conn.copy_from_query(query, *arguments, output=consumer.write_packet, format="binary")
    )
    error_waiter = asyncio.create_task(consumer.error_event.wait())
    try:
        await asyncio.wait({copy_task, error_waiter}, return_when=asyncio.FIRST_COMPLETED)
        if consumer.error is not None:
            raise consumer.error
        await copy_task
        await consumer.finish()
    except BaseException as exc:
        await drain_operation(_abort_worker_copy(worker_conn, copy_task, consumer), preserve_cancellation=True)
        if consumer.error is not None and not isinstance(exc, asyncio.CancelledError):
            raise consumer.error from None
        raise
    finally:
        if not error_waiter.done():
            error_waiter.cancel()
        await asyncio.gather(error_waiter, return_exceptions=True)


async def _run_worker_copy_tx(
    worker_conn,
    quoted_schema: str,
    snapshot_id: str,
    query: str,
    arguments: Sequence[object],
    *,
    consume,
    apply_join_settings: bool,
) -> None:
    """Run one snapshot-imported READ ONLY NOWAIT-locked worker COPY transaction."""
    await worker_conn.execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
    try:
        await worker_conn.execute(f"SET TRANSACTION SNAPSHOT '{snapshot_id}'")
        await worker_conn.execute(_lock_tables_sql(quoted_schema, nowait=True))
        await disable_coordinator_timeouts(worker_conn)
        if apply_join_settings:
            await worker_conn.execute("SELECT set_config('work_mem', $1, true)", _WORKER_WORK_MEM)
            await worker_conn.execute("SELECT set_config('hash_mem_multiplier', $1, true)", _WORKER_HASH_MEM_MULTIPLIER)
            await worker_conn.execute("SET LOCAL enable_nestloop = off")
            await worker_conn.execute("SET LOCAL jit = off")
            await worker_conn.execute("SET LOCAL max_parallel_workers_per_gather = 0")
            await worker_conn.execute("SET LOCAL client_connection_check_interval = '1s'")
        await _stream_shard_copy(worker_conn, query, *arguments, consume=consume)
        await worker_conn.execute("COMMIT")
    except BaseException:
        if _should_rollback_worker(worker_conn):

            async def _safe_rollback() -> None:
                try:
                    await asyncio.wait_for(worker_conn.execute("ROLLBACK"), timeout=_WORKER_ROLLBACK_TIMEOUT_SECONDS)
                except Exception:
                    _terminate_worker_conn(worker_conn)

            await drain_operation(_safe_rollback(), preserve_cancellation=True)
        raise


async def _stream_set_dict_via_pool(pool, quoted_schema: str, snapshot_id: str, hasher) -> None:
    """Stream network_set_dict on a dedicated worker under the exported snapshot so cancellation stays safe."""
    query = (
        f"SELECT network_set_id::integer,network_ids::integer[] FROM ONLY {quoted_schema}.{_FACTORED_SET_DICT_TABLE}"
    )
    async with pool.acquire() as dict_conn:
        await _run_worker_copy_tx(
            dict_conn,
            quoted_schema,
            snapshot_id,
            query,
            (),
            consume=hasher.feed_network_set_dict_copy_bytes,
            apply_join_settings=False,
        )


async def _execute_parallel_shard_workers(
    pool,
    quoted_schema: str,
    shards: Sequence[_FactoredRangeShard],
    *,
    worker_count: int,
    snapshot_id: str,
    hasher,
    use_lockfree: bool,
) -> None:
    """Stream all planned shards through a work-stealing worker pool into the factored hasher."""
    queue: asyncio.Queue[tuple[int, _FactoredRangeShard]] = asyncio.Queue()
    for shard_idx, shard in enumerate(shards):
        queue.put_nowait((shard_idx, shard))
    completed_flags = [False] * len(shards)
    hasher_lock = None if use_lockfree else threading.Lock()

    async def _worker() -> None:
        async with pool.acquire() as worker_conn:
            while True:
                try:
                    shard_idx, shard = queue.get_nowait()
                except asyncio.QueueEmpty:
                    return
                await _run_worker_copy_tx(
                    worker_conn,
                    quoted_schema,
                    snapshot_id,
                    shard.sql,
                    shard.args,
                    consume=_make_synchronized_shard_consumer(hasher, hasher_lock, shard_idx),
                    apply_join_settings=True,
                )
                completed_flags[shard_idx] = True

    worker_tasks = [asyncio.create_task(_worker()) for _ in range(worker_count)]
    try:
        pending_tasks: set[asyncio.Task[None]] = set(worker_tasks)
        while pending_tasks:
            done_tasks, pending_tasks = await asyncio.wait(pending_tasks, return_when=asyncio.FIRST_COMPLETED)
            for finished in done_tasks:
                finished.result()
    except BaseException:
        await _cancel_and_drain_tasks(worker_tasks)
        raise
    if not all(completed_flags):
        raise RuntimeError("Parallel factored checked stream ended with incomplete shard accounting")


async def has_streamed_factored_checked_parallel(connection, schema: str, hasher) -> bool:
    """Stream network_set_dict and checked factored offices in parallel when eligible; never mutates on False."""
    pool_factory = current_worker_pool_factory()
    if (
        pool_factory is None
        or not can_stream_factored_checked_parallel(type(hasher))
        or not can_commit_phase(connection)
        or await is_transaction_read_only(connection)
        or not await _has_repeatable_clean_transaction(connection)
    ):
        return False
    lockable_schema = await _resolve_lockable_schema(connection, schema)
    if lockable_schema is None:
        return False
    quoted_schema = _quote_pg_ident(lockable_schema)
    # Start a clean phase so ACCESS SHARE locks precede the REPEATABLE READ snapshot.
    await commit_phase(connection)
    await connection.execute(_lock_tables_sql(quoted_schema))
    schema_name = await _resolve_eligible_schema(connection, quoted_schema)
    if (
        schema_name is None
        or await heap_page_count(connection, f"{quoted_schema}.{_FACTORED_MEMBERSHIP_TABLE}")
        < _MIN_PARALLEL_STREAM_PAGES
    ):
        return False
    shards = await _plan_factored_shards(connection, quoted_schema, schema_name)
    if shards is None:
        return False
    started_at = time.monotonic()
    use_lockfree = _supports_lockfree_factored_shards(type(hasher))
    async with pool_factory(max_workers=_PARALLEL_STREAM_WORKERS) as pool:
        effective_workers = min(_clamped_pool_workers(_PARALLEL_STREAM_WORKERS, pool), len(shards))
        if effective_workers < 2:
            return False
        await disable_coordinator_timeouts(connection)
        snapshot_id = await _export_snapshot(connection)
        await _stream_set_dict_via_pool(pool, quoted_schema, snapshot_id, hasher)
        hasher.init_factored_office_shards(len(shards))
        await _execute_parallel_shard_workers(
            pool,
            quoted_schema,
            shards,
            worker_count=effective_workers,
            snapshot_id=snapshot_id,
            hasher=hasher,
            use_lockfree=use_lockfree,
        )
        await drain_operation(asyncio.to_thread(hasher.finish_factored_office_shards), preserve_cancellation=True)
    log_substep_elapsed(
        "factored_checked_stream_parallel",
        time.monotonic() - started_at,
        metrics={"lockfree": int(use_lockfree), "shards": len(shards), "workers": effective_workers},
    )
    return True

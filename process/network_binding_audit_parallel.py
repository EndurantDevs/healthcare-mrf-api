# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Synchronized cutover-safe ctid-wave orphan and multiplicity audit for provider_location_binding."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import re
import time
from collections.abc import Sequence
from dataclasses import dataclass, replace
from uuid import uuid4

from process.network_compact_layout import CompactAddressRelation, compact_identifier
from process.network_compact_offices import OfficeRepin, compact_bound_office_sql
from process.network_ctid_waves import (
    CtidWaveConfig,
    clamped_pool_workers,
    ctid_page_ranges,
    ctid_predicate,
    execute_wave_workers,
    export_repeatable_snapshot,
    has_dropped_tables_via_pool,
    has_unique_location_key_index,
    heap_page_count,
    is_transaction_read_only,
    qualified_relation,
    run_address_ctid_wave_rows,
    run_address_ctid_waves,
    wave_timing_metrics,
)
from process.network_phase_transactions import (
    can_commit_phase,
    commit_phase,
    commit_phase_delta,
    current_worker_pool_factory,
    disable_coordinator_timeouts,
    fetch_parallel_row,
    fetch_parallel_val,
    optional_build_settings_scope,
    phase_address_heap,
    register_phase_rollback_cleanup,
    register_post_phase_cleanup,
)
from process.registry_network_import_progress import log_substep_elapsed
from process.uhc_flex_practitioner_async_safety import drain_operation

logger = logging.getLogger(__name__)
AUDIT_TARGETS_TABLE = "_binding_audit_targets"
AUDIT_HITS_TABLE = "_binding_audit_hits"
_HIT_PARTITIONS = 16
_MIN_AUDIT_PAGES = 64
_TARGET_BUILD_WORKERS = 6
_TARGET_WORKER_BASE_WORK_MEM_MB = 256
_TARGET_WORKER_HASH_MEM_MULTIPLIER = "4.0"
_SERIAL_TARGET_HASH_MEM_MULTIPLIER = "4.0"
_TARGET_INDEX_SETTINGS = (
    ("maintenance_work_mem", "4GB"),
    ("max_parallel_maintenance_workers", "8"),
)
_DIRECT_PROBE_MIN_BASE_PAGES = 65_536
_DIRECT_PROBE_MAX_TARGET_GROUPS = 250_000
_DIRECT_PROBE_PAGE_RATIO = 16
_DIRECT_PROBE_WORKERS = 6
_SNAPSHOT_ID_RE = re.compile(r"^[0-9A-Fa-f-]+$")
_AUDIT_WAVE_CONFIG = CtidWaveConfig(
    worker_count=6,
    wave_shards=24,
    min_pages=_MIN_AUDIT_PAGES,
    work_mem="256MB",
    extra_worker_settings=(("enable_hashjoin", "off"), ("enable_mergejoin", "off")),
    target_blocks_per_shard=131_072,
    commit_interval_seconds=15.0,
)
_DIRECT_PROBE_CONFIG = CtidWaveConfig(
    worker_count=_DIRECT_PROBE_WORKERS,
    wave_shards=_DIRECT_PROBE_WORKERS * 4,
    min_pages=1,
    work_mem="256MB",
    extra_worker_settings=(("enable_hashjoin", "off"), ("enable_mergejoin", "off")),
)


@dataclass
class _AuditScratchCleanup:
    """Mutable completion flag shared between audit finalization and phase cleanup hooks."""

    is_completed: bool = False


async def _binding_table_audit_eligibility(connection, bindings: str, base_table: str) -> str | None:
    """Return non-temp binding schema when writable, validated NOT NULL, and collations match base_table."""
    eligibility = await connection.fetchrow(
        """SELECT n.nspname AS schema_name,
                  pg_catalog.has_schema_privilege(current_user, n.oid, 'CREATE') AS can_create_scratch,
                  bool_and(
                      ba.attnotnull
                      AND NOT EXISTS (
                          SELECT 1
                          FROM pg_constraint con
                          WHERE con.conrelid = ba.attrelid
                            AND con.contype = 'n'
                            AND con.conkey = ARRAY[ba.attnum]
                            AND NOT con.convalidated
                      )
                  ) AS all_not_null,
                  bool_and(ba.attcollation = ea.attcollation) AS collations_match,
                  count(*) AS matched_cols
           FROM pg_class bc
           JOIN pg_namespace n ON n.oid = bc.relnamespace
           JOIN pg_attribute ba ON ba.attrelid = bc.oid
             AND ba.attnum > 0 AND NOT ba.attisdropped
             AND ba.attname = ANY(ARRAY['location_key', 'entity_type', 'entity_id'])
           JOIN pg_attribute ea ON ea.attrelid = to_regclass($2::text)
             AND ea.attnum > 0 AND NOT ea.attisdropped
             AND ea.attname = ba.attname
           WHERE bc.oid = to_regclass($1::text)
           GROUP BY n.nspname, n.oid""",
        bindings,
        base_table,
    )
    if eligibility is None or int(eligibility["matched_cols"]) != 3:
        return None
    schema_name = str(eligibility["schema_name"])
    if (
        schema_name.startswith("pg_temp")
        or not eligibility["can_create_scratch"]
        or not eligibility["all_not_null"]
        or not eligibility["collations_match"]
    ):
        return None
    return schema_name


async def _vacuum_analyze_targets(pool_factory, targets_table: str) -> None:
    """Populate visibility map on unlogged targets so ctid-wave workers get Heap Fetches: 0."""

    async def _run() -> None:
        async with pool_factory(max_workers=1) as pool, pool.acquire() as conn:
            await conn.execute(
                f"VACUUM (ANALYZE, INDEX_CLEANUP OFF, TRUNCATE OFF, BUFFER_USAGE_LIMIT '256MB') {targets_table}"
            )

    await drain_operation(_run(), preserve_cancellation=True)


def _hit_insert_sql(hits_table: str, targets_table: str, source_sql: str, where_sql: str) -> str:
    return (
        f"INSERT INTO {hits_table} (location_key, entity_type, entity_id, binding_rows) "
        "SELECT t.location_key, t.entity_type, t.entity_id, t.binding_rows "
        f"FROM ONLY {source_sql} a "
        "CROSS JOIN LATERAL ("
        "SELECT t.location_key, t.entity_type, t.entity_id, t.binding_rows "
        f"FROM {targets_table} t "
        "WHERE t.location_key = a.location_key "
        "AND t.entity_type = a.entity_type "
        "AND t.entity_id = a.entity_id "
        "OFFSET 0"
        ") t "
        f"WHERE {where_sql}"
    )


def _aggregate_shard_sql(targets_table: str, source_sql: str, where_sql: str) -> str:
    return (
        "SELECT count(*)::bigint AS matched_groups, "
        "COALESCE(sum(t.binding_rows), 0)::bigint AS matched_rows "
        f"FROM ONLY {source_sql} a "
        "CROSS JOIN LATERAL ("
        f"SELECT t.binding_rows FROM {targets_table} t "
        "WHERE t.location_key = a.location_key "
        "AND t.entity_type = a.entity_type "
        "AND t.entity_id = a.entity_id "
        "OFFSET 0"
        ") t "
        f"WHERE {where_sql}"
    )


def _direct_probe_shard_sql(targets_table: str, source_sql: str, where_sql: str) -> str:
    return (
        "SELECT count(*)::bigint AS matched_groups, "
        "COALESCE(sum(t.binding_rows), 0)::bigint AS matched_rows "
        f"FROM {targets_table} t "
        "CROSS JOIN LATERAL ("
        f"SELECT 1 FROM ONLY {source_sql} a "
        "WHERE a.location_key = t.location_key "
        "AND a.entity_type = t.entity_type "
        "AND a.entity_id = t.entity_id "
        "AND a.row_origin <> 'network_custom' "
        "OFFSET 0"
        ") m "
        f"WHERE {where_sql}"
    )


def _custom_overlap_aggregate_sql(targets_table: str, custom_sql: str, base_sql: str) -> str:
    return (
        "SELECT count(*) FILTER (WHERE NOT base_match)::bigint AS custom_only_groups, "
        "COALESCE(sum(binding_rows) FILTER (WHERE NOT base_match), 0)::bigint AS custom_only_rows, "
        "COALESCE(bool_or(base_match), false) AS has_duplicates "
        "FROM ("
        "SELECT t.binding_rows, "
        f"EXISTS (SELECT 1 FROM ONLY {base_sql} a "
        "WHERE a.location_key = c.location_key "
        "AND a.entity_type = c.entity_type "
        "AND a.entity_id = c.entity_id "
        "AND a.row_origin <> 'network_custom') AS base_match "
        f"FROM ONLY {custom_sql} c "
        "CROSS JOIN LATERAL ("
        f"SELECT t.binding_rows FROM {targets_table} t "
        "WHERE t.location_key = c.location_key "
        "AND t.entity_type = c.entity_type "
        "AND t.entity_id = c.entity_id "
        "OFFSET 0"
        ") t"
        ") custom_hits"
    )


async def _can_hash_partition_location_key(connection, bindings: str) -> bool:
    """Return True when location_key is a validated non-null text/varchar column with deterministic collation."""
    return (
        await connection.fetchval(
            """SELECT EXISTS(
                SELECT 1
                FROM pg_attribute a
                JOIN pg_collation c ON c.oid = a.attcollation
                WHERE a.attrelid = to_regclass($1::text)
                  AND a.attnum > 0
                  AND NOT a.attisdropped
                  AND a.attname = 'location_key'
                  AND a.attnotnull
                  AND NOT EXISTS (
                      SELECT 1
                      FROM pg_constraint con
                      WHERE con.conrelid = a.attrelid
                        AND con.contype = 'n'
                        AND con.conkey = ARRAY[a.attnum]
                        AND NOT con.convalidated
                  )
                  AND a.atttypid IN ('text'::regtype, 'varchar'::regtype)
                  AND c.collisdeterministic
            )""",
            bindings,
        )
        is True
    )


async def _export_bindings_snapshot(connection, bindings: str) -> str:
    """Lock candidate bindings in ACCESS SHARE mode and export the coordinator's snapshot ID."""
    await connection.execute(f"LOCK TABLE {bindings} IN ACCESS SHARE MODE")
    snapshot_id = str(await connection.fetchval("SELECT pg_export_snapshot()") or "")
    if not _SNAPSHOT_ID_RE.fullmatch(snapshot_id):
        raise RuntimeError(f"Invalid PostgreSQL exported snapshot identifier: {snapshot_id!r}")
    return snapshot_id


def _target_shard_insert_sql(audit_targets_table: str, bindings: str, shard_count: int, shard_idx: int) -> str:
    return (
        f"INSERT INTO {audit_targets_table} (location_key, entity_type, entity_id, binding_rows) "
        "SELECT location_key, entity_type, entity_id, count(*)::bigint AS binding_rows "
        f"FROM {bindings} "
        f'WHERE (pg_catalog.hashtext(location_key::text COLLATE "C") & 2147483647) % {int(shard_count)} = {int(shard_idx)} '
        "GROUP BY location_key, entity_type, entity_id"
    )


async def _cancel_and_drain_tasks(tasks: Sequence[asyncio.Task[object]]) -> None:
    async def _finish() -> None:
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    await drain_operation(_finish(), preserve_cancellation=True)


async def _run_target_shard_workers(
    pool,
    bindings: str,
    audit_targets_table: str,
    *,
    shard_count: int,
    snapshot_id: str,
) -> int:
    """Populate disjoint hash-modulo target shards across parallel workers under one snapshot."""
    shard_counts: list[int | None] = [None] * shard_count
    worker_work_mem = f"{(_TARGET_WORKER_BASE_WORK_MEM_MB * _TARGET_BUILD_WORKERS) // shard_count}MB"

    async def _worker(shard_idx: int) -> None:
        async with pool.acquire() as worker_conn:
            async with worker_conn.transaction(isolation="repeatable_read"):
                await worker_conn.execute(f"SET TRANSACTION SNAPSHOT '{snapshot_id}'")
                await disable_coordinator_timeouts(worker_conn)
                await worker_conn.execute("SELECT set_config('work_mem', $1, true)", worker_work_mem)
                await worker_conn.execute(
                    "SELECT set_config('hash_mem_multiplier', $1, true)",
                    _TARGET_WORKER_HASH_MEM_MULTIPLIER,
                )
                await worker_conn.execute("SET LOCAL enable_sort = off")
                await worker_conn.execute("SET LOCAL jit = off")
                await worker_conn.execute("SET LOCAL max_parallel_workers_per_gather = 0")
                await worker_conn.execute("SET LOCAL client_connection_check_interval = '1s'")
                status = await worker_conn.execute(
                    _target_shard_insert_sql(audit_targets_table, bindings, shard_count, shard_idx)
                )
                shard_counts[shard_idx] = int(status.rsplit(" ", 1)[-1])

    tasks = [asyncio.create_task(_worker(shard_idx)) for shard_idx in range(shard_count)]
    try:
        pending_tasks: set[asyncio.Task[None]] = set(tasks)
        while pending_tasks:
            done_tasks, pending_tasks = await asyncio.wait(pending_tasks, return_when=asyncio.FIRST_COMPLETED)
            for finished in done_tasks:
                finished.result()
    except BaseException:
        await _cancel_and_drain_tasks(tasks)
        raise
    if any(count is None for count in shard_counts):
        raise RuntimeError("Parallel binding audit target build ended with incomplete shard accounting")
    return sum(int(count) for count in shard_counts if count is not None)


async def _try_populate_targets_parallel(
    connection,
    pool_factory,
    bindings: str,
    audit_targets_table: str,
    audit_hits_table: str,
) -> tuple[int, int] | None:
    """Populate _binding_audit_targets across parallel hash-modulo workers when eligible."""
    if (
        pool_factory is None
        or not can_commit_phase(connection)
        or await is_transaction_read_only(connection)
        or await heap_page_count(connection, bindings) < _MIN_AUDIT_PAGES
        or not await _can_hash_partition_location_key(connection, bindings)
    ):
        return None
    async with pool_factory(max_workers=_TARGET_BUILD_WORKERS) as pool:
        effective_workers = clamped_pool_workers(_TARGET_BUILD_WORKERS, pool)
        if effective_workers < 2:
            return None
        await connection.execute(f"DROP TABLE IF EXISTS {audit_hits_table}, {audit_targets_table}")
        await connection.execute(
            f"CREATE UNLOGGED TABLE {audit_targets_table} WITH (autovacuum_enabled = false) AS "
            "SELECT location_key, entity_type, entity_id, count(*)::bigint AS binding_rows "
            f"FROM {bindings} GROUP BY location_key, entity_type, entity_id WITH NO DATA"
        )
        if not await commit_phase_delta(connection):
            await connection.execute(f"DROP TABLE IF EXISTS {audit_hits_table}, {audit_targets_table}")
            return None
        await disable_coordinator_timeouts(connection)
        snapshot_id = await _export_bindings_snapshot(connection, bindings)
        target_groups = await _run_target_shard_workers(
            pool,
            bindings,
            audit_targets_table,
            shard_count=effective_workers,
            snapshot_id=snapshot_id,
        )
    if not await commit_phase_delta(connection):
        raise RuntimeError("Binding audit parallel target build could not refresh coordinator snapshot")
    await disable_coordinator_timeouts(connection)
    return target_groups, effective_workers


async def _create_audit_hits_partitions(
    connection, schema_ident: str, audit_targets_table: str, audit_hits_table: str, hits_name: str
) -> None:
    await connection.execute(
        f"CREATE TABLE {audit_hits_table} (LIKE {audit_targets_table}) "
        "PARTITION BY HASH (location_key, entity_type, entity_id)"
    )
    for part in range(_HIT_PARTITIONS):
        part_name = f"{schema_ident}.{compact_identifier(f'{hits_name}_p{part:02d}')}"
        await connection.execute(
            f"CREATE UNLOGGED TABLE {part_name} PARTITION OF {audit_hits_table} "
            f"FOR VALUES WITH (MODULUS {_HIT_PARTITIONS}, REMAINDER {part}) "
            "WITH (autovacuum_enabled = false)"
        )


def _is_usable_coordinator(connection) -> bool:
    return (
        callable(getattr(connection, "is_closed", None))
        and callable(getattr(connection, "is_in_transaction", None))
        and callable(getattr(connection, "execute", None))
    )


async def _has_dropped_audit_tables_on_coordinator(
    connection, qualified_tables: Sequence[str], *, pool_factory=None
) -> bool:
    """Drop committed scratch tables on the idle coordinator, falling back to pool if closed."""
    if not qualified_tables or not _is_usable_coordinator(connection):
        return False
    table_list_sql = ", ".join(qualified_tables)
    if connection.is_closed():
        if pool_factory is None:
            logger.warning("Skipping coordinator cleanup for closed connection on %s", table_list_sql)
            return False
        if not await has_dropped_tables_via_pool(pool_factory, qualified_tables):
            logger.warning("Failed dropping audit scratch tables %s via pool fallback", table_list_sql)
            return False
        return True
    if connection.is_in_transaction():
        logger.warning("Skipping coordinator cleanup for audit scratch tables %s", table_list_sql)
        return False

    async def _has_dropped_tx() -> bool:
        try:
            await connection.execute("BEGIN ISOLATION LEVEL READ COMMITTED")
            await connection.execute("SET LOCAL lock_timeout = '5s'")
            await connection.execute(f"DROP TABLE IF EXISTS {table_list_sql}")
            await connection.execute("COMMIT")
            return True
        except BaseException:
            if not connection.is_closed() and connection.is_in_transaction():
                with contextlib.suppress(Exception):
                    await connection.execute("ROLLBACK")
            raise

    try:
        return await drain_operation(_has_dropped_tx(), preserve_cancellation=True)
    except Exception:
        logger.warning("Failed dropping audit scratch tables %s on coordinator", table_list_sql, exc_info=True)
        return False


def _register_audit_scratch_cleanups(
    connection, qualified_tables: Sequence[str], *, pool_factory=None
) -> _AuditScratchCleanup:
    """Register rollback and post-phase cleanup hooks before creating committed scratch tables."""
    cleanup_state = _AuditScratchCleanup()

    async def _cleanup_if_remaining() -> None:
        if cleanup_state.is_completed:
            return
        if await _has_dropped_audit_tables_on_coordinator(connection, qualified_tables, pool_factory=pool_factory):
            cleanup_state.is_completed = True

    register_phase_rollback_cleanup(connection, _cleanup_if_remaining)
    register_post_phase_cleanup(connection, _cleanup_if_remaining)
    return cleanup_state


async def _create_audit_scratch_tables(
    connection,
    schema_ident: str,
    bindings: str,
    *,
    should_create_hits: bool = True,
    pool_factory=None,
    metrics_by_name: dict[str, int] | None = None,
    targets_name: str = AUDIT_TARGETS_TABLE,
    hits_name: str = AUDIT_HITS_TABLE,
) -> tuple[str, str, int]:
    """Create unlogged targets and optional 16-way hash-partitioned hits; return target group count."""
    audit_targets_table = f"{schema_ident}.{compact_identifier(targets_name)}"
    audit_hits_table = f"{schema_ident}.{compact_identifier(hits_name)}"
    parallel_result = await _try_populate_targets_parallel(
        connection, pool_factory, bindings, audit_targets_table, audit_hits_table
    )
    if parallel_result is not None:
        target_groups, target_workers = parallel_result
        if metrics_by_name is not None:
            metrics_by_name["parallel_targets"] = 1
            metrics_by_name["target_workers"] = target_workers
    else:
        await connection.execute(f"DROP TABLE IF EXISTS {audit_hits_table}, {audit_targets_table}")
        async with optional_build_settings_scope(
            connection,
            extra_settings=(("hash_mem_multiplier", _SERIAL_TARGET_HASH_MEM_MULTIPLIER),),
        ):
            create_status = await connection.execute(
                f"CREATE UNLOGGED TABLE {audit_targets_table} WITH (autovacuum_enabled = false) AS "
                "SELECT location_key, entity_type, entity_id, count(*)::bigint AS binding_rows "
                f"FROM {bindings} GROUP BY location_key, entity_type, entity_id"
            )
            target_groups = int(create_status.removeprefix("SELECT "))
        if metrics_by_name is not None:
            metrics_by_name["parallel_targets"] = 0
            metrics_by_name["target_workers"] = 1
    if target_groups == 0:
        return audit_targets_table, audit_hits_table, 0
    async with optional_build_settings_scope(connection, extra_settings=_TARGET_INDEX_SETTINGS):
        if should_create_hits:
            await connection.execute(
                f"CREATE UNIQUE INDEX ON {audit_targets_table} "
                "(location_key, entity_type, entity_id) INCLUDE (binding_rows)"
            )
        else:
            await connection.execute(
                f"CREATE INDEX ON {audit_targets_table} (location_key) INCLUDE (entity_type, entity_id, binding_rows)"
            )
    if should_create_hits:
        await _create_audit_hits_partitions(connection, schema_ident, audit_targets_table, audit_hits_table, hits_name)
    return audit_targets_table, audit_hits_table, target_groups


async def _compute_orphan_count(
    connection, audit_targets_table: str, target_groups: int, matched_groups: int, matched_rows: int
) -> int:
    """Return exact orphan count, skipping target rescan when every target group matched."""
    if matched_groups > target_groups:
        raise RuntimeError(f"Binding audit matched {matched_groups} groups above {target_groups} targets")
    if matched_groups == target_groups:
        return 0
    async with optional_build_settings_scope(connection):
        total_binding_rows = int(
            await fetch_parallel_val(
                connection, f"SELECT COALESCE(sum(binding_rows), 0)::bigint FROM {audit_targets_table}"
            )
            or 0
        )
    return total_binding_rows - matched_rows


async def _finalize_aggregate_audit(
    connection,
    audit_targets_table: str,
    shard_rows: list[dict],
    final_base: CompactAddressRelation,
    custom_relation: CompactAddressRelation | None,
    target_groups: int,
) -> tuple[CompactAddressRelation, int, bool]:
    """Fold shard totals, inspect optional custom overlap against base, and compute orphan count."""
    matched_groups = sum(int(shard_total["matched_groups"]) for shard_total in shard_rows)
    matched_rows = sum(int(shard_total["matched_rows"]) for shard_total in shard_rows)
    has_duplicates = False
    if custom_relation is not None:
        await disable_coordinator_timeouts(connection)
        final_base = await phase_address_heap(connection, final_base)
        custom_sql = qualified_relation(custom_relation)
        base_sql = qualified_relation(final_base)
        async with optional_build_settings_scope(
            connection, extra_settings=(("enable_hashjoin", "off"), ("enable_mergejoin", "off"))
        ):
            custom_overlap = await connection.fetchrow(
                _custom_overlap_aggregate_sql(audit_targets_table, custom_sql, base_sql)
            )
        matched_groups += int(custom_overlap["custom_only_groups"])
        matched_rows += int(custom_overlap["custom_only_rows"])
        has_duplicates = bool(custom_overlap["has_duplicates"])
        # Release address-table ACCESS SHARE before any target rescan for orphans.
        await commit_phase_delta(connection)
    await disable_coordinator_timeouts(connection)
    orphan_count = await _compute_orphan_count(
        connection, audit_targets_table, target_groups, matched_groups, matched_rows
    )
    return final_base, orphan_count, has_duplicates


async def _aggregate_audit_hits(
    connection,
    audit_hits_table: str,
    audit_targets_table: str,
    custom_relation: CompactAddressRelation | None,
    target_groups: int,
) -> tuple[int, bool]:
    """Insert optional custom hits and compute exact orphan count and duplicate multiplicity."""
    if custom_relation is not None:
        custom_sql = qualified_relation(custom_relation)
        async with optional_build_settings_scope(
            connection, extra_settings=(("enable_hashjoin", "off"), ("enable_mergejoin", "off"))
        ):
            await connection.execute(_hit_insert_sql(audit_hits_table, audit_targets_table, custom_sql, "TRUE"))
    async with optional_build_settings_scope(
        connection,
        extra_settings=(("enable_partitionwise_aggregate", "on"), ("work_mem", "512MB")),
    ):
        hit_totals = await fetch_parallel_row(
            connection,
            f"""SELECT
                count(*)::bigint AS matched_groups,
                COALESCE(sum(binding_rows), 0)::bigint AS matched_binding_rows,
                COALESCE(bool_or(matches > 1), false) AS has_duplicates
            FROM (
                SELECT location_key, entity_type, entity_id,
                       min(binding_rows) AS binding_rows,
                       count(*)::bigint AS matches
                FROM {audit_hits_table}
                GROUP BY location_key, entity_type, entity_id
            ) grouped_hits""",
        )
        # Every hit comes from the unique target set, so matching group counts prove zero orphans without rescanning.
        if int(hit_totals["matched_groups"]) == target_groups:
            orphan_count = 0
        else:
            total_binding_rows = int(
                await fetch_parallel_val(
                    connection, f"SELECT COALESCE(sum(binding_rows), 0)::bigint FROM {audit_targets_table}"
                )
                or 0
            )
            orphan_count = total_binding_rows - int(hit_totals["matched_binding_rows"])
    return orphan_count, bool(hit_totals["has_duplicates"])


async def _has_aggregate_audit_uniqueness(
    connection, bindings: str, base_sql: str, custom_relation: CompactAddressRelation | None
) -> bool:
    """Return True when base and optional custom enforce immediate unique location_key with matching collations."""
    if not await has_unique_location_key_index(connection, base_sql):
        return False
    if custom_relation is None:
        return True
    custom_sql = qualified_relation(custom_relation)
    if await _binding_table_audit_eligibility(connection, bindings, custom_sql) is None:
        return False
    return await has_unique_location_key_index(connection, custom_sql)


@dataclass(frozen=True, slots=True)
class _AuditRun:
    pool_factory: object
    office_sources: object
    current_base: CompactAddressRelation
    schema_name: str
    use_aggregate: bool
    repin: OfficeRepin
    base_pages: int


async def _resolve_audit_eligibility(connection, bindings: str, addresses: str, repin) -> _AuditRun | None:
    """Validate pool, transaction, heap size, binding collations, and aggregate-only uniqueness."""
    pool_factory = current_worker_pool_factory()
    if (
        pool_factory is None
        or not isinstance(repin, OfficeRepin)
        or addresses != compact_bound_office_sql(repin.office_sources)
        or not can_commit_phase(connection)
        or await is_transaction_read_only(connection)
    ):
        return None
    office_sources = repin.office_sources
    base_rel = office_sources.physical_base or CompactAddressRelation(
        office_sources.base.schema_name, office_sources.base.table_name
    )
    await disable_coordinator_timeouts(connection)
    current_base = await phase_address_heap(connection, base_rel)
    repin.office_sources = replace(office_sources, physical_base=current_base)
    office_sources = repin.office_sources
    base_sql = qualified_relation(current_base)
    base_pages = await heap_page_count(connection, base_sql)
    if base_pages < _MIN_AUDIT_PAGES:
        return None
    schema_name = await _binding_table_audit_eligibility(connection, bindings, base_sql)
    if schema_name is None:
        return None
    can_use_aggregate = await _has_aggregate_audit_uniqueness(connection, bindings, base_sql, office_sources.custom)
    return _AuditRun(pool_factory, office_sources, current_base, schema_name, can_use_aggregate, repin, base_pages)


def _should_use_direct_probe(run: _AuditRun, target_groups: int) -> bool:
    """Use direct PK probes when target groups are highly selective against a large base heap."""
    return (
        run.use_aggregate
        and run.base_pages >= _DIRECT_PROBE_MIN_BASE_PAGES
        and 0 < target_groups <= min(_DIRECT_PROBE_MAX_TARGET_GROUPS, run.base_pages // _DIRECT_PROBE_PAGE_RATIO)
    )


async def _run_direct_probe_audit(
    connection, run: _AuditRun, audit_targets_table: str
) -> tuple[CompactAddressRelation, list[dict], int]:
    """Probe the base heap's unique location_key index across parallel target ctid shards."""
    await disable_coordinator_timeouts(connection)
    resolved_base = await phase_address_heap(connection, run.current_base)
    target_pages = max(1, await heap_page_count(connection, audit_targets_table))
    resolved_base_sql = qualified_relation(resolved_base)
    snapshot_id = await export_repeatable_snapshot(connection, resolved_base_sql)
    async with run.pool_factory(max_workers=_DIRECT_PROBE_WORKERS) as pool:
        effective_workers = clamped_pool_workers(_DIRECT_PROBE_WORKERS, pool)
        shard_count = min(target_pages, max(1, effective_workers * 4))
        statements = [
            _direct_probe_shard_sql(audit_targets_table, resolved_base_sql, ctid_predicate("t", start_page, end_page))
            for start_page, end_page in ctid_page_ranges(target_pages, shard_count)
        ]
        _, shard_rows = await execute_wave_workers(
            pool,
            statements,
            worker_count=min(effective_workers, len(statements)),
            snapshot_id=snapshot_id,
            config=_DIRECT_PROBE_CONFIG,
            should_fetch_row=True,
        )
    await commit_phase(connection)
    return resolved_base, [dict(record) for record in shard_rows if record is not None], len(statements)


async def _execute_audit_waves(
    connection, run: _AuditRun, audit_targets_table: str, audit_hits_table: str
) -> tuple[object, list[dict]]:
    if run.use_aggregate:
        return await run_address_ctid_wave_rows(
            connection,
            run.current_base,
            shard_sql_builder=lambda resolved_base, ctid_clause: _aggregate_shard_sql(
                audit_targets_table, resolved_base, f"{ctid_clause} AND a.row_origin <> 'network_custom'"
            ),
            pool_factory=run.pool_factory,
            config=_AUDIT_WAVE_CONFIG,
        )
    wave_outcome = await run_address_ctid_waves(
        connection,
        run.current_base,
        shard_sql_builder=lambda resolved_base, ctid_clause: _hit_insert_sql(
            audit_hits_table,
            audit_targets_table,
            resolved_base,
            f"{ctid_clause} AND a.row_origin <> 'network_custom'",
        ),
        pool_factory=run.pool_factory,
        config=_AUDIT_WAVE_CONFIG,
    )
    return wave_outcome, []


async def _run_audit_waves_and_finalize(
    connection, run: _AuditRun, audit_targets_table: str, audit_hits_table: str, target_groups: int
) -> tuple[int, bool] | None:
    """Execute binding audit via selective PK probe, aggregate-only waves, or grouped hits fallback."""
    wave_started = time.monotonic()
    if _should_use_direct_probe(run, target_groups):
        resolved_base, shard_rows, probe_shards = await _run_direct_probe_audit(connection, run, audit_targets_table)
        log_substep_elapsed(
            "binding_audit_waves",
            time.monotonic() - wave_started,
            metrics={"agg_only": 1, "direct_probe": 1, "shards": probe_shards, "waves": 1},
        )
        agg_started = time.monotonic()
        final_base, orphan_count, has_duplicates = await _finalize_aggregate_audit(
            connection,
            audit_targets_table,
            shard_rows,
            resolved_base,
            run.office_sources.custom,
            target_groups,
        )
        run.repin.office_sources = replace(run.office_sources, physical_base=final_base)
        log_substep_elapsed(
            "binding_audit_aggregate",
            time.monotonic() - agg_started,
            metrics={"agg_only": 1, "direct_probe": 1, "target_groups": target_groups},
        )
        return orphan_count, has_duplicates
    wave_outcome, shard_rows = await _execute_audit_waves(connection, run, audit_targets_table, audit_hits_table)
    if not wave_outcome.used_parallel:
        run.repin.office_sources = replace(run.office_sources, physical_base=wave_outcome.final_base)
        await connection.execute(f"DROP TABLE IF EXISTS {audit_hits_table}, {audit_targets_table}")
        return None
    wave_metrics = wave_timing_metrics(wave_outcome)
    wave_metrics["agg_only"] = 1 if run.use_aggregate else 0
    log_substep_elapsed("binding_audit_waves", time.monotonic() - wave_started, metrics=wave_metrics)
    agg_started = time.monotonic()
    if run.use_aggregate:
        final_base, orphan_count, has_duplicates = await _finalize_aggregate_audit(
            connection,
            audit_targets_table,
            shard_rows,
            wave_outcome.final_base,
            run.office_sources.custom,
            target_groups,
        )
        run.repin.office_sources = replace(run.office_sources, physical_base=final_base)
    else:
        run.repin.office_sources = replace(run.office_sources, physical_base=wave_outcome.final_base)
        orphan_count, has_duplicates = await _aggregate_audit_hits(
            connection, audit_hits_table, audit_targets_table, run.office_sources.custom, target_groups
        )
    log_substep_elapsed(
        "binding_audit_aggregate",
        time.monotonic() - agg_started,
        metrics={"agg_only": 1 if run.use_aggregate else 0, "target_groups": target_groups},
    )
    return orphan_count, has_duplicates


async def _drop_and_commit_audit_scratch(
    connection,
    audit_hits_table: str,
    audit_targets_table: str,
    cleanup_state: _AuditScratchCleanup,
) -> None:
    await connection.execute(f"DROP TABLE IF EXISTS {audit_hits_table}, {audit_targets_table}")
    if await commit_phase_delta(connection):
        cleanup_state.is_completed = True
        await disable_coordinator_timeouts(connection)


async def _run_full_parallel_audit(connection, audit_run: _AuditRun, bindings: str) -> tuple[int, bool] | None:
    if not await commit_phase_delta(connection):
        return None
    await disable_coordinator_timeouts(connection)

    schema_ident = compact_identifier(audit_run.schema_name)
    run_suffix = uuid4().hex[:12]
    targets_name = f"{AUDIT_TARGETS_TABLE}_{run_suffix}"
    hits_name = f"{AUDIT_HITS_TABLE}_{run_suffix}"
    cleanup_state = _register_audit_scratch_cleanups(
        connection,
        (f"{schema_ident}.{compact_identifier(hits_name)}", f"{schema_ident}.{compact_identifier(targets_name)}"),
        pool_factory=audit_run.pool_factory,
    )

    targets_started = time.monotonic()
    target_metrics_by_name: dict[str, int] = {}
    audit_targets_table, audit_hits_table, target_groups = await _create_audit_scratch_tables(
        connection,
        schema_ident,
        bindings,
        should_create_hits=not audit_run.use_aggregate,
        pool_factory=audit_run.pool_factory,
        metrics_by_name=target_metrics_by_name,
        targets_name=targets_name,
        hits_name=hits_name,
    )
    log_substep_elapsed(
        "binding_audit_targets",
        time.monotonic() - targets_started,
        metrics={
            "agg_only": 1 if audit_run.use_aggregate else 0,
            "target_groups": target_groups,
            **target_metrics_by_name,
        },
    )
    if target_groups == 0:
        await _drop_and_commit_audit_scratch(connection, audit_hits_table, audit_targets_table, cleanup_state)
        return 0, False
    if not await commit_phase_delta(connection):
        await connection.execute(f"DROP TABLE IF EXISTS {audit_hits_table}, {audit_targets_table}")
        return None

    vacuum_started = time.monotonic()
    await _vacuum_analyze_targets(audit_run.pool_factory, audit_targets_table)
    log_substep_elapsed("binding_audit_vacuum", time.monotonic() - vacuum_started)
    audit_outcome = await _run_audit_waves_and_finalize(
        connection, audit_run, audit_targets_table, audit_hits_table, target_groups
    )
    await _drop_and_commit_audit_scratch(connection, audit_hits_table, audit_targets_table, cleanup_state)
    return audit_outcome


async def audit_bindings_parallel_ctid(
    connection, bindings: str, addresses: str, repin, *, candidate=None, control_schema=None
) -> tuple[int, bool] | None:
    """Audit binding orphans and 1:1 multiplicity via synchronized ctid waves, or return None."""
    audit_run = await _resolve_audit_eligibility(connection, bindings, addresses, repin)
    if audit_run is None:
        return None
    from process.network_binding_audit_delta import try_audit_bindings_scoped_delta

    delta_outcome = await try_audit_bindings_scoped_delta(
        connection, audit_run, candidate=candidate, control_schema=control_schema
    )
    if delta_outcome is not None:
        return delta_outcome
    # Release address-table ACCESS SHARE before candidate-only target grouping, indexing, and VACUUM.
    return await _run_full_parallel_audit(connection, audit_run, bindings)

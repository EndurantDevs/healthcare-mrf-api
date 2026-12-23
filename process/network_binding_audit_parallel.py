# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Synchronized cutover-safe ctid-wave orphan and multiplicity audit for provider_location_binding."""

from __future__ import annotations

from dataclasses import replace

from process.network_compact_layout import CompactAddressRelation, compact_identifier
from process.network_compact_offices import OfficeRepin, compact_bound_office_sql
from process.network_ctid_waves import (
    CtidWaveConfig,
    drop_tables_via_pool,
    heap_page_count,
    is_transaction_read_only,
    qualified_relation,
    run_address_ctid_waves,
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
)
from process.uhc_flex_practitioner_async_safety import drain_operation

AUDIT_TARGETS_TABLE = "_binding_audit_targets"
AUDIT_HITS_TABLE = "_binding_audit_hits"
_HIT_PARTITIONS = 16
_MIN_AUDIT_PAGES = 64
_AUDIT_WAVE_CONFIG = CtidWaveConfig(
    worker_count=4,
    wave_shards=16,
    min_pages=_MIN_AUDIT_PAGES,
    work_mem="256MB",
    extra_worker_settings=(("enable_hashjoin", "off"), ("enable_mergejoin", "off")),
)


async def _binding_table_audit_eligibility(connection, bindings: str, base_table: str) -> str | None:
    """Return non-temp binding schema when key columns are NOT NULL and collations match base_table."""
    row = await connection.fetchrow(
        """SELECT n.nspname AS schema_name,
                  bool_and(ba.attnotnull) AS all_not_null,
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
           GROUP BY n.nspname""",
        bindings,
        base_table,
    )
    if row is None or int(row["matched_cols"]) != 3:
        return None
    schema_name = str(row["schema_name"])
    if schema_name.startswith("pg_temp") or not row["all_not_null"] or not row["collations_match"]:
        return None
    return schema_name


async def _vacuum_analyze_targets(pool_factory, targets_table: str) -> None:
    """Populate visibility map on unlogged targets so ctid-wave workers get Heap Fetches: 0."""

    async def _run() -> None:
        async with pool_factory(max_workers=1) as pool, pool.acquire() as conn:
            await conn.execute(f"VACUUM (ANALYZE) {targets_table}")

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


async def _create_audit_scratch_tables(connection, schema_ident: str, bindings: str) -> tuple[str, str, int]:
    """Create unlogged targets + 16-way hash-partitioned hits tables and return exact target group count."""
    audit_targets_table = f"{schema_ident}.{compact_identifier(AUDIT_TARGETS_TABLE)}"
    audit_hits_table = f"{schema_ident}.{compact_identifier(AUDIT_HITS_TABLE)}"
    await connection.execute(f"DROP TABLE IF EXISTS {audit_hits_table}, {audit_targets_table}")
    async with optional_build_settings_scope(connection):
        create_status = await connection.execute(
            f"CREATE UNLOGGED TABLE {audit_targets_table} WITH (autovacuum_enabled = false) AS "
            "SELECT location_key, entity_type, entity_id, count(*)::bigint AS binding_rows "
            f"FROM {bindings} GROUP BY location_key, entity_type, entity_id"
        )
        target_groups = int(create_status.removeprefix("SELECT "))
        if target_groups == 0:
            return audit_targets_table, audit_hits_table, 0
        await connection.execute(
            f"CREATE UNIQUE INDEX ON {audit_targets_table} (location_key, entity_type, entity_id) INCLUDE (binding_rows)"
        )
    await connection.execute(
        f"CREATE TABLE {audit_hits_table} (LIKE {audit_targets_table}) "
        "PARTITION BY HASH (location_key, entity_type, entity_id)"
    )
    for part in range(_HIT_PARTITIONS):
        part_name = f"{schema_ident}.{compact_identifier(f'{AUDIT_HITS_TABLE}_p{part:02d}')}"
        await connection.execute(
            f"CREATE UNLOGGED TABLE {part_name} PARTITION OF {audit_hits_table} "
            f"FOR VALUES WITH (MODULUS {_HIT_PARTITIONS}, REMAINDER {part}) "
            "WITH (autovacuum_enabled = false)"
        )
    return audit_targets_table, audit_hits_table, target_groups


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


async def _resolve_audit_eligibility(connection, bindings: str, addresses: str, repin):
    """Validate pool, transaction, heap size, and binding column eligibility for ctid-wave audit."""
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
    base_sql = qualified_relation(current_base)
    if await heap_page_count(connection, base_sql) < _MIN_AUDIT_PAGES:
        return None
    schema_name = await _binding_table_audit_eligibility(connection, bindings, base_sql)
    if schema_name is None:
        return None
    return pool_factory, office_sources, current_base, schema_name


async def audit_bindings_parallel_ctid(connection, bindings: str, addresses: str, repin) -> tuple[int, bool] | None:
    """Audit binding orphans and 1:1 multiplicity via synchronized ctid waves, or return None."""
    eligible = await _resolve_audit_eligibility(connection, bindings, addresses, repin)
    if eligible is None:
        return None
    pool_factory, office_sources, current_base, schema_name = eligible

    audit_targets_table, audit_hits_table, target_groups = await _create_audit_scratch_tables(
        connection, compact_identifier(schema_name), bindings
    )
    if target_groups == 0:
        await connection.execute(f"DROP TABLE IF EXISTS {audit_hits_table}, {audit_targets_table}")
        return 0, False
    if not await commit_phase_delta(connection):
        await connection.execute(f"DROP TABLE IF EXISTS {audit_hits_table}, {audit_targets_table}")
        return None

    try:
        await _vacuum_analyze_targets(pool_factory, audit_targets_table)
        wave_outcome = await run_address_ctid_waves(
            connection,
            current_base,
            shard_sql_builder=lambda resolved_base, ctid_clause: _hit_insert_sql(
                audit_hits_table,
                audit_targets_table,
                resolved_base,
                f"{ctid_clause} AND a.row_origin <> 'network_custom'",
            ),
            pool_factory=pool_factory,
            config=_AUDIT_WAVE_CONFIG,
        )
        if not wave_outcome.used_parallel:
            await connection.execute(f"DROP TABLE IF EXISTS {audit_hits_table}, {audit_targets_table}")
            return None
        repin.office_sources = replace(office_sources, physical_base=wave_outcome.final_base)
        orphan_count, has_duplicates = await _aggregate_audit_hits(
            connection, audit_hits_table, audit_targets_table, office_sources.custom, target_groups
        )
        await connection.execute(f"DROP TABLE IF EXISTS {audit_hits_table}, {audit_targets_table}")
        await commit_phase(connection)
        return orphan_count, has_duplicates
    except BaseException:
        await drop_tables_via_pool(pool_factory, (audit_hits_table, audit_targets_table))
        raise

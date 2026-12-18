# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Parallel LOO scoring, sorted CTAS, and LPT index builds for network_geo_search."""

from __future__ import annotations

import asyncio
import contextlib
import re
from collections.abc import Sequence
from dataclasses import dataclass

from process.network_compact_layout import CompactAddressRelation, CompactNetworkLayout, compact_identifier
from process.network_phase_transactions import (
    build_settings_scope,
    commit_phase,
    commit_phase_delta,
    current_worker_pool_factory,
)
from process.uhc_flex_practitioner_async_safety import drain_operation

LOO_SCORES_TABLE = "network_geo_search_loo_scores"
LOO_CARRY_COLUMNS: tuple[str, ...] = (
    "_loo_npi",
    "_loo_inferred_npi",
    "_loo_type",
    "_loo_address_source_mask",
    "_loo_global_logit",
    "_loo_building_key",
    "_loo_distinct_payer_count",
    "_loo_payer_positive_logits",
)
_LOO_CARRY_COLUMN_SET = frozenset(LOO_CARRY_COLUMNS)
_LOO_CARRY_DEFAULTS = (
    ("address_source_mask", "NULL::bigint"),
    ("global_logit", "NULL::real"),
    ("building_key", "NULL::varchar(128)"),
    ("distinct_payer_count", "0::integer"),
    ("payer_positive_logits", "NULL::jsonb"),
)
_LOO_SOURCE_CASTS: tuple[tuple[str, str, str], ...] = (
    ("_loo_npi", "npi", "bigint"),
    ("_loo_inferred_npi", "inferred_npi", "bigint"),
    ("_loo_type", "type", "text"),
    ("_loo_address_source_mask", "address_source_mask", "bigint"),
    ("_loo_global_logit", "global_logit", "real"),
    ("_loo_building_key", "building_key", "varchar(128)"),
    ("_loo_distinct_payer_count", "distinct_payer_count", "integer"),
    ("_loo_payer_positive_logits", "payer_positive_logits", "jsonb"),
)
_MIN_PARALLEL_LOO_PAGES = 64
_LOO_WORKER_COUNT = 4
_INDEX_WORKER_COUNT = 3
_SNAPSHOT_ID_RE = re.compile(r"^[0-9A-Fa-f-]+$")


@dataclass(frozen=True, slots=True)
class GeoIndexJob:
    """One index build statement with its memory and maintenance worker budget."""

    name: str
    statement: str
    extra_settings: tuple[tuple[str, str], ...]


def _qualified(relation: CompactAddressRelation) -> str:
    return compact_identifier(relation.schema_name) + "." + compact_identifier(relation.table_name)


def loo_carry_shape_select_sql() -> str:
    """Return typed NULL projections for the 8 private LOO carry columns on staged."""
    return ",".join(
        f"NULL::{pg_type} AS {compact_identifier(col_name)}" for col_name, _src, pg_type in _LOO_SOURCE_CASTS
    )


def is_loo_carry_column(column_name: str) -> bool:
    """Return True when column_name is an internal LOO staging carry column."""
    return column_name in _LOO_CARRY_COLUMN_SET


def filter_public_staged_columns(staged_columns: Sequence[str]) -> tuple[str, ...]:
    """Strip internal LOO carry columns when projecting staged rows into network_geo_search."""
    return tuple(col for col in staged_columns if col not in _LOO_CARRY_COLUMN_SET)


def _with_optional_score_defaults(inner_sql: str, *, include_display_optionals: bool) -> str:
    """Provide typed fallback values for optional address and score columns on older heaps."""
    pairs = list(_LOO_CARRY_DEFAULTS)
    if include_display_optionals:
        pairs = [("county_fips", "NULL::text"), ("source_count", "NULL::integer"), *pairs]
    values_sql = ",".join(default_sql for _col, default_sql in pairs)
    names_sql = ",".join(compact_identifier(col) for col, _default in pairs)
    return (
        f"SELECT office.* FROM (VALUES ({values_sql})) AS legacy({names_sql}) CROSS JOIN LATERAL ({inner_sql}) office"
    )


def _scoped_address_arm_sql(relation_sql: str, required_cols_sql: str, where_sql: str) -> str:
    """Select display columns plus all 8 LOO carry columns in one scan of an address heap."""
    required_names = {"npi", "inferred_npi", "type"}
    loo_selects = ",".join(
        f"{'a.' + src_col if src_col in required_names else src_col}::{pg_type} AS {compact_identifier(carry_col)}"
        for carry_col, src_col, pg_type in _LOO_SOURCE_CASTS
    )
    inner = (
        f"SELECT {required_cols_sql},county_fips::text AS county_fips,source_count::integer AS source_count,"
        f"{loo_selects} FROM ONLY {relation_sql} a WHERE {where_sql}"
    )
    return _with_optional_score_defaults(inner, include_display_optionals=True)


def _scoped_base_score_fallback_sql(base_relation_sql: str) -> str:
    """Select the exact 8-column base scoring tuple for an unweighted custom row (no row_origin filter)."""
    required_names = {"npi", "inferred_npi", "type"}
    score_cols = ",".join(
        f"{'s.' + src_col if src_col in required_names else src_col}::{pg_type} AS {compact_identifier(src_col)}"
        for _carry, src_col, pg_type in _LOO_SOURCE_CASTS
    )
    inner = (
        f"SELECT {score_cols} FROM ONLY {base_relation_sql} s "
        "WHERE c._loo_payer_positive_logits IS NULL AND s.location_key=c.location_key LIMIT 1"
    )
    return _with_optional_score_defaults(inner, include_display_optionals=False)


def office_page_arms_with_loo_sql(
    layout: CompactNetworkLayout,
    required_cols_sql: str,
    display_cols: Sequence[str],
) -> str:
    """Build display + exact score_address_rows provenance arms for staged geo-search paging."""
    base_rel = _qualified(layout.base)
    if layout.custom is None:
        where_sql = "a.location_key=ANY(ka.keys) AND a.row_origin<>'network_custom'"
        return f"({_scoped_address_arm_sql(base_rel, required_cols_sql, where_sql)} OFFSET 0)"
    custom_rel = _qualified(layout.custom)
    base_where = (
        "a.location_key=ANY(ka.keys) AND a.row_origin<>'network_custom' "
        f"AND NOT EXISTS(SELECT FROM ONLY {custom_rel} custom WHERE custom.location_key=a.location_key)"
    )
    base_arm = _scoped_address_arm_sql(base_rel, required_cols_sql, base_where)
    custom_raw = _scoped_address_arm_sql(custom_rel, required_cols_sql, "a.location_key=ANY(ka.keys)")
    base_fallback = _scoped_base_score_fallback_sql(base_rel)
    display_select = ",".join(f"c.{compact_identifier(col)}" for col in display_cols)
    # Match score_address_rows all-or-nothing provenance: custom wins iff payer_positive_logits IS NOT NULL.
    loo_select = ",".join(
        f"CASE WHEN c._loo_payer_positive_logits IS NOT NULL THEN c.{compact_identifier(carry_col)} "
        f"ELSE sb.{compact_identifier(src_col)} END AS {compact_identifier(carry_col)}"
        for carry_col, src_col, _pg_type in _LOO_SOURCE_CASTS
    )
    custom_arm = (
        f"SELECT {display_select},{loo_select} FROM ({custom_raw}) c LEFT JOIN LATERAL ({base_fallback}) sb ON true"
    )
    return f"({base_arm} OFFSET 0) UNION ALL ({custom_arm} OFFSET 0)"


def carried_score_lateral_sql(all_ids_sql: str) -> str:
    """Expose carried _loo_* columns from staged under the exact alias shape expected by LOO SQL."""
    return (
        "LEFT JOIN LATERAL ("
        "SELECT g.location_key, g._loo_npi AS npi, g._loo_inferred_npi AS inferred_npi, "
        "g._loo_type AS type, g._loo_address_source_mask AS address_source_mask, "
        "g._loo_global_logit AS global_logit, g._loo_building_key AS building_key, "
        "g._loo_distinct_payer_count AS distinct_payer_count, "
        "g._loo_payer_positive_logits AS payer_positive_logits"
        ") AS a ON g._loo_global_logit IS NOT NULL "
        "AND g._loo_building_key IS NOT NULL "
        f"AND g.canonical_network_ids && {all_ids_sql}"
    )


def _ctid_page_ranges(total_pages: int, shard_count: int) -> list[tuple[int | None, int | None]]:
    """Split [0, total_pages) into disjoint contiguous ctid page ranges."""
    if total_pages <= 0 or shard_count <= 1:
        return [(None, None)]
    clamped = min(shard_count, total_pages)
    ranges: list[tuple[int | None, int | None]] = []
    for idx in range(clamped):
        start = (idx * total_pages) // clamped
        end = None if idx + 1 == clamped else ((idx + 1) * total_pages) // clamped
        ranges.append((start, end))
    return ranges


def _ctid_predicate(alias: str, start_page: int | None, end_page: int | None) -> str:
    clauses: list[str] = []
    if start_page is not None:
        clauses.append(f"{alias}.ctid >= '({int(start_page)},0)'::tid")
    if end_page is not None:
        clauses.append(f"{alias}.ctid < '({int(end_page)},0)'::tid")
    return " AND ".join(clauses)


async def _heap_page_count(connection, qualified_table: str) -> int:
    stats = await connection.fetchrow(
        "SELECT pg_relation_size(to_regclass($1::text))::bigint AS rel_bytes, "
        "current_setting('block_size')::bigint AS block_size",
        qualified_table,
    )
    if not stats or not stats["rel_bytes"]:
        return 0
    block_size = int(stats["block_size"])
    return (int(stats["rel_bytes"]) + block_size - 1) // block_size


def _loo_shard_insert_sql(
    loo_scores_table: str,
    staged_table: str,
    parent_cte_hdr: str,
    parent_values_sql: str,
    all_ids_sql: str,
    lateral_sql: str,
    ctid_clause: str,
) -> str:
    where_ctid = f" AND {ctid_clause}" if ctid_clause else ""
    return f"""
    WITH {parent_cte_hdr} AS (
        VALUES {parent_values_sql}
    )
    INSERT INTO {loo_scores_table} (location_key, network_scores, max_network_score)
    SELECT g.location_key, loo.scores, loo.max_score
      FROM {staged_table} AS g
      {carried_score_lateral_sql(all_ids_sql)}
      JOIN LATERAL {lateral_sql} AS loo ON a.location_key IS NOT NULL
     WHERE g._loo_global_logit IS NOT NULL
       AND g._loo_building_key IS NOT NULL
       AND g.canonical_network_ids && {all_ids_sql}{where_ctid}
       AND loo.scores IS NOT NULL
       AND loo.max_score IS NOT NULL
    """


async def _export_repeatable_snapshot_id(connection, credit_table: str | None) -> str | None:
    """Pin one shared REPEATABLE READ snapshot when workers read a mutable legacy credit table."""
    if not credit_table:
        return None
    await connection.execute(f"LOCK TABLE {credit_table} IN ACCESS SHARE MODE")
    snapshot_id = str(await connection.fetchval("SELECT pg_export_snapshot()") or "")
    if not _SNAPSHOT_ID_RE.fullmatch(snapshot_id):
        raise RuntimeError(f"Invalid PostgreSQL exported snapshot identifier: {snapshot_id!r}")
    return snapshot_id


async def _drop_table_via_pool(pool, qualified_table: str) -> None:
    """Drop a committed scratch table on an autocommit worker connection without masking errors."""
    with contextlib.suppress(Exception):

        async def _drop() -> None:
            async with pool.acquire() as cleanup_conn:
                await cleanup_conn.execute(f"DROP TABLE IF EXISTS {qualified_table}")

        await drain_operation(_drop(), preserve_cancellation=True)


async def drop_table_best_effort(pool_factory, qualified_table: str) -> None:
    """Best-effort autocommit scratch table drop via a short-lived worker connection."""
    with contextlib.suppress(Exception):

        async def _drop() -> None:
            async with pool_factory(max_workers=1) as pool:
                async with pool.acquire() as cleanup_conn:
                    await cleanup_conn.execute(f"DROP TABLE IF EXISTS {qualified_table}")

        await drain_operation(_drop(), preserve_cancellation=True)


async def _run_loo_worker_queue(
    pool,
    statements: Sequence[str],
    *,
    worker_count: int,
    snapshot_id: str | None,
) -> None:
    """Execute disjoint ctid LOO shard inserts across a fixed worker queue with completion verification."""
    queue: asyncio.Queue[str] = asyncio.Queue()
    for statement in statements:
        queue.put_nowait(statement)
    completed_shards: list[int] = []

    async def _worker() -> None:
        async with pool.acquire() as worker_conn:
            while True:
                try:
                    statement = queue.get_nowait()
                except asyncio.QueueEmpty:
                    return
                async with worker_conn.transaction(isolation="repeatable_read"):
                    if snapshot_id is not None:
                        await worker_conn.execute(f"SET TRANSACTION SNAPSHOT '{snapshot_id}'")
                    await worker_conn.execute("SET LOCAL work_mem = '512MB'")
                    await worker_conn.execute("SET LOCAL jit = off")
                    await worker_conn.execute("SET LOCAL max_parallel_workers_per_gather = 0")
                    await worker_conn.execute(statement)
                completed_shards.append(1)

    tasks: list[asyncio.Task[None]] = []
    try:
        async with asyncio.TaskGroup() as group:
            tasks = [group.create_task(_worker()) for _ in range(worker_count)]
    except* Exception as exc_group:
        raise exc_group.exceptions[0] from None
    for task in tasks:
        task.result()
    if len(completed_shards) != len(statements):
        raise RuntimeError(f"Parallel LOO queue finished {len(completed_shards)} of {len(statements)} shards")


def _build_loo_shard_statements(
    loo_table: str,
    staged_table: str,
    loo_plan,
    *,
    total_pages: int,
    worker_count: int,
) -> list[str]:
    from process.network_geo_search_loo import _loo_lateral_subquery_sql, _parent_nets_cte_and_all_ids

    has_priority = bool(loo_plan.fallback_networks_by_parent)
    parent_values_sql, all_ids_sql = _parent_nets_cte_and_all_ids(
        loo_plan.direct_networks_by_parent,
        fallback_networks_by_parent=loo_plan.fallback_networks_by_parent if has_priority else None,
    )
    parent_cte_hdr = (
        "parent_nets(parent_key, net_ids, match_priority)" if has_priority else "parent_nets(parent_key, net_ids)"
    )
    lateral_sql = _loo_lateral_subquery_sql(
        loo_plan.credit_table,
        has_inline_logits=loo_plan.has_inline_logits,
        has_priority_column=has_priority,
    )
    return [
        _loo_shard_insert_sql(
            loo_table,
            staged_table,
            parent_cte_hdr,
            parent_values_sql,
            all_ids_sql,
            lateral_sql,
            _ctid_predicate("g", start_page, end_page),
        )
        for start_page, end_page in _ctid_page_ranges(total_pages, worker_count * 4)
    ]


async def compute_parallel_loo_scores(
    connection,
    schema_name: str,
    staged_table: str,
    layout: CompactNetworkLayout,
    *,
    control_schema: str | None,
    pool_factory,
) -> tuple[object | None, str | None]:
    """Compute sparse per-location LOO scores in parallel under one consistent transaction snapshot."""
    from process.network_geo_search_loo import _resolve_loo_score_plan

    total_pages = await _heap_page_count(connection, staged_table)
    if total_pages < _MIN_PARALLEL_LOO_PAGES:
        return None, None
    loo_table = compact_identifier(schema_name) + "." + compact_identifier(LOO_SCORES_TABLE)
    await connection.execute(f"DROP TABLE IF EXISTS {loo_table}")
    await connection.execute(
        f"CREATE UNLOGGED TABLE {loo_table} ("
        "location_key text NOT NULL, "
        "network_scores smallint[] NOT NULL, "
        "max_network_score smallint NOT NULL"
        ") WITH (autovacuum_enabled = false)"
    )
    if not await commit_phase_delta(connection):
        await connection.execute(f"DROP TABLE IF EXISTS {loo_table}")
        return None, None
    # Prevent idle_in_transaction_session_timeout from terminating coordinator while parallel workers run.
    await connection.execute("SET LOCAL idle_in_transaction_session_timeout = '0'")
    # Resolve mutable scoring inputs and export the legacy snapshot inside the exact same transaction.
    loo_plan = await _resolve_loo_score_plan(
        connection, layout.base, custom_relation=layout.custom, control_schema=control_schema
    )
    if loo_plan is None:
        await drop_table_best_effort(pool_factory, loo_table)
        return None, None
    worker_count = min(_LOO_WORKER_COUNT, max(1, total_pages // 16))
    statements = _build_loo_shard_statements(
        loo_table, staged_table, loo_plan, total_pages=total_pages, worker_count=worker_count
    )
    try:
        snapshot_id = await _export_repeatable_snapshot_id(connection, loo_plan.credit_table)
    except BaseException:
        await drop_table_best_effort(pool_factory, loo_table)
        raise
    async with pool_factory(max_workers=worker_count) as pool:
        try:
            await _run_loo_worker_queue(pool, statements, worker_count=worker_count, snapshot_id=snapshot_id)
        except BaseException:
            await _drop_table_via_pool(pool, loo_table)
            raise
    # Restart the REPEATABLE READ coordinator transaction so it sees all committed LOO worker rows.
    await commit_phase(connection)
    await connection.execute(f"ANALYZE {loo_table}")
    return loo_plan, loo_table


def _parallel_enrichment_joins_and_exprs(enrichment) -> tuple[list[str], dict[str, str]]:
    """Build parallel-safe non-CTE joins for NPI facts and ZCTA validity."""
    joins: list[str] = []
    expr_by_col = {
        "entity_type_code": "NULL::integer AS entity_type_code",
        "primary_taxonomy_array": "NULL::integer[] AS primary_taxonomy_array",
        "npi_exists": "false::boolean AS npi_exists",
        "zip5_valid": "true::boolean AS zip5_valid",
    }
    if enrichment is None:
        return joins, expr_by_col
    if enrichment.has_provider_facts:
        joins.append(f"LEFT JOIN {enrichment.npi_table} AS _npi ON _npi.npi = g.npi")
        joins.append(
            "LEFT JOIN ("
            "SELECT t.npi, "
            "array_agg(DISTINCT n.int_code ORDER BY n.int_code) FILTER (WHERE n.int_code IS NOT NULL) AS int_codes "
            f"FROM {enrichment.npi_taxonomy_table} AS t "
            f"JOIN {enrichment.nucc_table} AS n ON n.code = t.healthcare_provider_taxonomy_code "
            "WHERE UPPER(COALESCE(t.healthcare_provider_primary_taxonomy_switch, '')) = 'Y' "
            "AND t.healthcare_provider_taxonomy_code IS NOT NULL "
            "GROUP BY t.npi"
            ") AS _pt ON _pt.npi = g.npi"
        )
        expr_by_col["entity_type_code"] = "_npi.entity_type_code::integer AS entity_type_code"
        expr_by_col["primary_taxonomy_array"] = "_pt.int_codes::integer[] AS primary_taxonomy_array"
        expr_by_col["npi_exists"] = "(_npi.npi IS NOT NULL)::boolean AS npi_exists"
    if enrichment.zcta_table:
        joins.append(
            "LEFT JOIN ("
            f"SELECT DISTINCT CAST(zcta5ce AS text) AS zcta5ce FROM {enrichment.zcta_table} WHERE zcta5ce IS NOT NULL"
            ") AS _zcta ON _zcta.zcta5ce = g.zip5"
        )
        expr_by_col["zip5_valid"] = "(g.zip5 IS NULL OR _zcta.zcta5ce IS NOT NULL)::boolean AS zip5_valid"
    return joins, expr_by_col


def render_parallel_geo_ctas_sql(
    target_table: str,
    staged_table: str,
    loo_scores_table: str | None,
    public_columns: Sequence[str],
    enrichment,
    *,
    default_min_score: int = 45,
) -> str:
    """Render a parallel-safe Gather-Merge CTAS joining staged, precomputed LOO scores, and enrichment."""
    enrichment_joins, expr_by_col = _parallel_enrichment_joins_and_exprs(enrichment)
    select_exprs: list[str] = []
    for col in public_columns:
        ident = compact_identifier(col)
        if col == "max_network_score":
            expr = (
                "COALESCE(lo.max_network_score, g.max_network_score)::smallint AS max_network_score"
                if loo_scores_table
                else "g.max_network_score::smallint AS max_network_score"
            )
            select_exprs.append(expr)
        elif col == "network_scores":
            expr = (
                "COALESCE(lo.network_scores, g.network_scores)::smallint[] AS network_scores"
                if loo_scores_table
                else "g.network_scores::smallint[] AS network_scores"
            )
            select_exprs.append(expr)
        elif col in expr_by_col:
            select_exprs.append(expr_by_col[col])
        else:
            select_exprs.append(f"g.{ident}")
    loo_join = (
        f"\n      LEFT JOIN {loo_scores_table} AS lo ON lo.location_key = g.location_key" if loo_scores_table else ""
    )
    join_suffix = ("\n      " + "\n      ".join(enrichment_joins)) if enrichment_joins else ""
    order_score = "COALESCE(lo.max_network_score, g.max_network_score)" if loo_scores_table else "g.max_network_score"
    return f"""
    CREATE TABLE {target_table} WITH (autovacuum_enabled = false) AS
    SELECT
        {",\n        ".join(select_exprs)}
      FROM {staged_table} AS g{loo_join}{join_suffix}
     ORDER BY ({order_score} >= {int(default_min_score)}) DESC,
              public.ST_GeoHash(g.geo::public.geometry), g.location_key
    """


async def table_column_signature(connection, qualified_table: str) -> list[tuple[str, str, bool]]:
    """Return ordered (attname, format_type, attnotnull) triples for schema-parity verification."""
    rows = await connection.fetch(
        """
        SELECT attname, format_type(atttypid, atttypmod) AS type_name, attnotnull
          FROM pg_catalog.pg_attribute
         WHERE attrelid = to_regclass($1::text)
           AND attnum > 0
           AND NOT attisdropped
         ORDER BY attnum
        """,
        qualified_table,
    )
    return [(str(entry["attname"]), str(entry["type_name"]), bool(entry["attnotnull"])) for entry in rows]


def lpt_geo_index_jobs(
    qualified_table: str,
    *,
    table_name: str,
    predicate: str,
    default_min_score: int,
    default_score_index: str,
    taxonomy_score_index: str,
    city_index: str,
    network_index: str,
) -> tuple[GeoIndexJob, ...]:
    """Return the six geo-search indexes ordered largest-processing-time first with per-index memory budgets."""
    gist_base = "USING gist (geo,canonical_network_ids public.gist__intbig_ops"
    btree_settings = (("maintenance_work_mem", "1GB"), ("max_parallel_maintenance_workers", "4"))
    specs = (
        (
            f"{table_name}_gn",
            f"{gist_base}) INCLUDE (max_network_score) WHERE {predicate}",
            (("maintenance_work_mem", "3GB"),),
        ),
        (
            taxonomy_score_index,
            f"{gist_base},taxonomy_array public.gist__intbig_ops) WHERE {predicate} AND max_network_score >= {default_min_score}",
            (("maintenance_work_mem", "2GB"),),
        ),
        (network_index, "USING gin (canonical_network_ids public.gin__int_ops)", (("maintenance_work_mem", "2GB"),)),
        (
            default_score_index,
            f"{gist_base}) WHERE {predicate} AND max_network_score >= {default_min_score}",
            (("maintenance_work_mem", "2GB"),),
        ),
        (f"{table_name}_pkey", "(location_key)", btree_settings),
        (
            city_index,
            "(state_name,city_name,(coalesce(npi,inferred_npi))) INCLUDE (max_network_score) "
            "WHERE type IN ('primary','secondary','practice','site')",
            btree_settings,
        ),
    )
    return tuple(
        GeoIndexJob(
            name=name,
            statement=f"CREATE {'UNIQUE ' if name == f'{table_name}_pkey' else ''}INDEX {name} ON {qualified_table} {clause}",
            extra_settings=settings,
        )
        for name, clause, settings in specs
    )


async def _run_index_queue(pool, jobs: Sequence[GeoIndexJob], *, worker_count: int) -> None:
    """Build committed-table indexes across a fixed worker queue with completion verification."""
    queue: asyncio.Queue[GeoIndexJob] = asyncio.Queue()
    for job in jobs:
        queue.put_nowait(job)
    completed_jobs: list[str] = []

    async def _worker() -> None:
        async with pool.acquire() as worker_conn:
            while True:
                try:
                    job = queue.get_nowait()
                except asyncio.QueueEmpty:
                    return
                async with worker_conn.transaction():
                    async with build_settings_scope(worker_conn, extra_settings=job.extra_settings):
                        await worker_conn.execute(job.statement)
                completed_jobs.append(job.name)

    tasks: list[asyncio.Task[None]] = []
    try:
        async with asyncio.TaskGroup() as group:
            tasks = [group.create_task(_worker()) for _ in range(worker_count)]
    except* Exception as exc_group:
        raise exc_group.exceptions[0] from None
    for task in tasks:
        task.result()
    if len(completed_jobs) != len(jobs):
        raise RuntimeError(f"Parallel index queue built {len(completed_jobs)} of {len(jobs)} indexes")


async def build_geo_search_indexes_parallel(
    connection,
    qualified_table: str,
    jobs: Sequence[GeoIndexJob],
    *,
    table_name: str,
    index_pool=None,
) -> int:
    """Build geo-search indexes in parallel when a phase commit publishes the table; return built count."""
    pool_factory = current_worker_pool_factory() if index_pool is None else None
    if index_pool is None and pool_factory is None:
        return 0
    if not await commit_phase_delta(connection):
        return 0
    # Prevent idle_in_transaction_session_timeout from terminating coordinator while index workers build.
    await connection.execute("SET LOCAL idle_in_transaction_session_timeout = '0'")
    worker_count = min(_INDEX_WORKER_COUNT, len(jobs))
    if index_pool is not None:
        await _run_index_queue(index_pool, jobs, worker_count=worker_count)
    else:
        async with pool_factory(max_workers=worker_count) as pool:
            await _run_index_queue(pool, jobs, worker_count=worker_count)
    # Refresh the REPEATABLE READ coordinator snapshot so pg_index sees all newly built indexes.
    await commit_phase(connection)
    await connection.execute(f"ALTER TABLE {qualified_table} ADD PRIMARY KEY USING INDEX {table_name}_pkey")
    await connection.execute(f"ANALYZE {qualified_table}")
    return len(jobs)

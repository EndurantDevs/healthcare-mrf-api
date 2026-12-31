# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Parallel LOO scoring, sorted CTAS, and LPT index builds for network_geo_search."""

from __future__ import annotations

import asyncio
import contextlib
import re
import time
from collections.abc import Awaitable, Callable, Mapping, Sequence
from contextvars import ContextVar
from dataclasses import dataclass, field
from typing import Any

from process.network_compact_layout import CompactAddressRelation, CompactNetworkLayout, compact_identifier
from process.network_ctid_waves import clamped_pool_workers
from process.network_geo_search_loo_native import (
    NativeLooShardContext,
    build_native_loo_lookup,
    execute_native_loo_shard_tx,
)
from process.network_phase_transactions import (
    build_settings_scope,
    can_commit_phase,
    commit_phase,
    commit_phase_delta,
    current_worker_pool_factory,
    disable_coordinator_timeouts,
    fetch_parallel_val,
    optional_build_settings_scope,
    phase_address_heap,
    register_phase_rollback_cleanup,
)
from process.registry_network_import_progress import log_substep_elapsed
from process.uhc_flex_practitioner_async_safety import drain_operation

LOO_SCORES_TABLE = "network_geo_search_loo_scores"
NPI_ENRICHMENT_TABLE = "network_geo_search_npi_enrichment"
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
OFFICE_STAGED_CARRY_COLUMNS: tuple[str, ...] = ("_office_premise_key",)
_ALL_PRIVATE_STAGED_COLUMNS = frozenset((*LOO_CARRY_COLUMNS, *OFFICE_STAGED_CARRY_COLUMNS))
_LOO_CARRY_DEFAULTS = (
    ("address_source_mask", "NULL::bigint"),
    ("global_logit", "NULL::real"),
    ("building_key", "NULL::varchar(128)"),
    ("distinct_payer_count", "0::integer"),
    ("payer_positive_logits", "NULL::jsonb"),
    ("premise_key", "NULL::uuid"),
    ("row_origin", "'base'::text"),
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
_LOO_WORKER_COUNT = 6
_NATIVE_LOO_TARGET_PAGES_PER_SHARD = 4096
_INDEX_WORKER_COUNT = 6
# intbig_gkey has an 8-byte header (4B varlena + 4B flag); 120B -> 128B and 56B -> 64B align on MAXALIGN(8).
GIST_GN_COMPACT_SIGLEN = 120
GIST_TAXONOMY_SIGLEN = 56
_SNAPSHOT_ID_RE = re.compile(r"^[0-9A-Fa-f-]+$")


@dataclass(frozen=True, slots=True)
class GeoIndexJob:
    """One index build statement with its memory and maintenance worker budget."""

    name: str
    statement: str
    extra_settings: tuple[tuple[str, str], ...] = ()


@dataclass(frozen=True, slots=True)
class _ParallelLooRun:
    """Immutable parameters for executing legacy and inline parallel LOO scoring passes."""

    loo_table: str
    staged_table: str
    loo_plan: Any
    total_pages: int
    worker_count: int
    setup_sql: str
    inline_parent_keys: tuple[str, ...]
    has_legacy_rows: bool
    legacy_snapshot: str | None
    schema_name: str = ""
    native_lookup: Any = None


def _qualified(relation: CompactAddressRelation) -> str:
    return compact_identifier(relation.schema_name) + "." + compact_identifier(relation.table_name)


def loo_carry_shape_select_sql() -> str:
    """Return typed NULL projections for the 8 private LOO carry columns on staged."""
    return ",".join(
        f"NULL::{pg_type} AS {compact_identifier(col_name)}" for col_name, _src, pg_type in _LOO_SOURCE_CASTS
    )


def office_carry_shape_select_sql() -> str:
    """Return typed NULL projection for private office_key staging carry columns on staged."""
    return "NULL::uuid AS " + compact_identifier("_office_premise_key")


def is_loo_carry_column(column_name: str) -> bool:
    """Return True when column_name is an internal LOO staging carry column."""
    return column_name in _LOO_CARRY_COLUMN_SET


def filter_public_staged_columns(staged_columns: Sequence[str]) -> tuple[str, ...]:
    """Strip internal LOO and office-planning carry columns when projecting staged rows into network_geo_search."""
    return tuple(col for col in staged_columns if col not in _ALL_PRIVATE_STAGED_COLUMNS)


def _with_optional_score_defaults(inner_sql: str, *, include_display_optionals: bool) -> str:
    """Provide typed fallback values for optional address and score columns on older heaps."""
    pairs = list(_LOO_CARRY_DEFAULTS)
    if include_display_optionals:
        pairs = [
            ("county_fips", "NULL::text"),
            ("source_count", "NULL::integer"),
            ("is_telehealth_only", "FALSE::boolean"),
            *pairs,
        ]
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
        f"COALESCE(is_telehealth_only,false)::boolean AS is_telehealth_only,"
        f"{loo_selects},premise_key::uuid AS {compact_identifier('_office_premise_key')} "
        f"FROM ONLY {relation_sql} a WHERE {where_sql}"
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
        f"SELECT {score_cols},"
        "CASE WHEN COALESCE(row_origin, 'base') <> 'network_custom' THEN premise_key::uuid END AS premise_key "
        f"FROM ONLY {base_relation_sql} s "
        "WHERE (c._loo_payer_positive_logits IS NULL OR c._office_premise_key IS NULL) "
        "AND s.location_key=c.location_key LIMIT 1"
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
        f"SELECT {display_select},{loo_select},"
        f"COALESCE(c.{compact_identifier('_office_premise_key')},sb.premise_key)::uuid "
        f"AS {compact_identifier('_office_premise_key')} "
        f"FROM ({custom_raw}) c LEFT JOIN LATERAL ({base_fallback}) sb ON true"
    )
    return f"({base_arm} OFFSET 0) UNION ALL ({custom_arm} OFFSET 0)"


def carried_score_lateral_sql(all_ids_sql: str, *, has_inline_logits: bool = False) -> str:
    """Expose carried _loo_* columns from staged under the exact alias shape expected by LOO SQL."""
    match_predicate = (
        f"(g.canonical_network_ids && {all_ids_sql} "
        "OR (jsonb_typeof(g._loo_payer_positive_logits) = 'object' "
        "AND g._loo_payer_positive_logits ? '_unmatched_score'))"
        if has_inline_logits
        else f"g.canonical_network_ids && {all_ids_sql}"
    )
    return (
        "LEFT JOIN LATERAL ("
        "SELECT g.location_key, g._loo_npi AS npi, g._loo_inferred_npi AS inferred_npi, "
        "g._loo_type AS type, g._loo_address_source_mask AS address_source_mask, "
        "g._loo_global_logit AS global_logit, g._loo_building_key AS building_key, "
        "g._loo_distinct_payer_count AS distinct_payer_count, "
        "g._loo_payer_positive_logits AS payer_positive_logits"
        ") AS a ON g._loo_global_logit IS NOT NULL "
        "AND g._loo_building_key IS NOT NULL "
        f"AND {match_predicate}"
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


def _carried_score_alias_sql() -> str:
    """Expose carried _loo_* columns under the alias shape expected by _loo_score_expr without && filtering."""
    return (
        "CROSS JOIN LATERAL ("
        "SELECT g.location_key, g._loo_npi AS npi, g._loo_inferred_npi AS inferred_npi, "
        "g._loo_type AS type, g._loo_address_source_mask AS address_source_mask, "
        "g._loo_global_logit AS global_logit, g._loo_building_key AS building_key, "
        "g._loo_distinct_payer_count AS distinct_payer_count, "
        "g._loo_payer_positive_logits AS payer_positive_logits"
        ") AS a"
    )


def _build_parent_map_setup_sql(loo_plan) -> tuple[str, list[str]]:
    """Build a single per-shard ON COMMIT DROP inverted network->parent lookup table and inline filter keys."""
    from process.network_geo_search_loo import _sql_text_literal

    has_priority = bool(loo_plan.fallback_networks_by_parent)
    parent_rows: list[str] = []
    inline_parent_keys: set[str] = set()
    for priority, mapping in (
        (0, loo_plan.direct_networks_by_parent),
        (1, loo_plan.fallback_networks_by_parent if has_priority else {}),
    ):
        for parent_key in sorted(mapping):
            ids = sorted({int(nid) for nid in mapping[parent_key]})
            if not ids:
                continue
            if not parent_key.startswith("_"):
                inline_parent_keys.add(parent_key)
            id_list = ",".join(str(nid) for nid in ids)
            parent_rows.append(
                f"({_sql_text_literal(parent_key)}::text, {priority}::smallint, ARRAY[{id_list}]::integer[])"
            )
    if loo_plan.has_inline_logits:
        inline_parent_keys.add("_unmatched_score")
    if not parent_rows:
        if not loo_plan.has_inline_logits:
            return "", []
        empty_setup_sql = (
            "CREATE TEMP TABLE loo_np("
            "network_id integer NOT NULL, parent_key text NOT NULL, "
            "match_priority smallint NOT NULL, card integer NOT NULL, "
            "PRIMARY KEY (network_id, parent_key, match_priority)) ON COMMIT DROP; "
            "ANALYZE pg_temp.loo_np;"
        )
        return empty_setup_sql, sorted(inline_parent_keys)
    values_sql = ", ".join(parent_rows)
    setup_sql = (
        "CREATE TEMP TABLE loo_np("
        "network_id integer NOT NULL, parent_key text NOT NULL, "
        "match_priority smallint NOT NULL, card integer NOT NULL, "
        "PRIMARY KEY (network_id, parent_key, match_priority)) ON COMMIT DROP; "
        "INSERT INTO pg_temp.loo_np (network_id, parent_key, match_priority, card) "
        "SELECT u.nid, v.parent_key, v.match_priority, cardinality(v.net_ids) "
        f"FROM (VALUES {values_sql}) AS v(parent_key, match_priority, net_ids) "
        "CROSS JOIN LATERAL unnest(v.net_ids) AS u(nid); "
        "ANALYZE pg_temp.loo_np;"
    )
    return setup_sql, sorted(inline_parent_keys)


def _loo_inverted_lateral_sql(credit_source_sql: str, *, has_inline_logits: bool) -> str:
    """Resolve row network->parent memberships once before scoring, avoiding intarray && overlap."""
    from process.network_geo_search_loo import _loo_score_expr, _unmatched_score_sql

    loo_score_sql = _loo_score_expr("c", has_inline_logits=has_inline_logits)
    unmatched_cte = (
        ", unmatched_meta AS (\n"
        "            SELECT LEAST(100, GREATEST(0, COALESCE(g.confidence_score, 0)::int))::smallint AS base_fb,\n"
        f"                   {_unmatched_score_sql()} AS unmatched_clamped\n        )"
        if has_inline_logits
        else ""
    )
    fallback_expr = (
        "LEAST(um.base_fb, COALESCE(um.unmatched_clamped, um.base_fb))"
        if has_inline_logits
        else "LEAST(100, GREATEST(0, COALESCE(g.confidence_score, 0)::int))::smallint"
    )
    from_clause = (
        "unmatched_meta AS um\n              CROSS JOIN row_net_parents AS rnp"
        if has_inline_logits
        else "row_net_parents AS rnp"
    )
    where_clause = (
        "WHERE EXISTS (SELECT 1 FROM parent_scores)\n"
        "                OR (um.unmatched_clamped IS NOT NULL AND um.unmatched_clamped < um.base_fb)"
        if has_inline_logits
        else "WHERE EXISTS (SELECT 1 FROM parent_scores)"
    )
    return f"""(
        WITH row_net_parents AS MATERIALIZED (
            SELECT u.ord, np.parent_key, np.match_priority, np.card
              FROM unnest(g.canonical_network_ids) WITH ORDINALITY AS u(network_id, ord)
              LEFT JOIN pg_temp.loo_np AS np ON np.network_id = u.network_id
        ), parent_scores AS MATERIALIZED (
            SELECT rp.parent_key, rp.match_priority, rp.card,
                LEAST(COALESCE(g.confidence_score, 100), LEAST(100, GREATEST(0, CASE
                    WHEN LOWER(COALESCE(g.address_precision, '')) = 'unknown' THEN 0
                    WHEN LOWER(COALESCE(g.address_precision, '')) = 'city_zip' THEN LEAST(10, {loo_score_sql})
                    ELSE {loo_score_sql} END)))::smallint AS loo_score
              FROM ({credit_source_sql}) AS c
              JOIN (
                SELECT DISTINCT parent_key, match_priority, card
                  FROM row_net_parents
                 WHERE parent_key IS NOT NULL
              ) AS rp ON rp.parent_key = c.parent_key
        ){unmatched_cte}, best_per_ord AS (
            SELECT DISTINCT ON (rnp.ord) rnp.ord,
                COALESCE(ps.loo_score, {fallback_expr}) AS score
              FROM {from_clause}
              LEFT JOIN parent_scores AS ps
                ON ps.parent_key = rnp.parent_key AND ps.match_priority = rnp.match_priority
             {where_clause}
             ORDER BY rnp.ord, ps.match_priority ASC, ps.card ASC, ps.loo_score ASC
        )
        SELECT array_agg(score ORDER BY ord) AS scores, MAX(score)::smallint AS max_score
          FROM best_per_ord
         HAVING COUNT(*) > 0
    )"""


def _loo_inline_shard_insert_sql(loo_scores_table: str, staged_table: str, ctid_clause: str) -> str:
    where_ctid = f" AND {ctid_clause}" if ctid_clause else ""
    credit_source_sql = (
        "SELECT matched_kv.parent_key, matched_kv.raw_val::double precision AS pos_logit "
        "FROM ("
        "SELECT j.key AS parent_key, j.value AS raw_val "
        "FROM (SELECT 1 AS ok FROM row_net_parents WHERE parent_key IS NOT NULL LIMIT 1) AS _gate "
        "CROSS JOIN LATERAL jsonb_each_text("
        "CASE WHEN _gate.ok = 1 THEN a.payer_positive_logits END"
        ") AS j(key, value) "
        "JOIN (SELECT DISTINCT parent_key FROM row_net_parents WHERE parent_key IS NOT NULL) AS rpk "
        "  ON rpk.parent_key = j.key "
        "WHERE left(j.key, 1) <> '_' OFFSET 0"
        ") AS matched_kv"
    )
    lateral_sql = _loo_inverted_lateral_sql(credit_source_sql, has_inline_logits=True)
    return f"""
    INSERT INTO {loo_scores_table} (location_key, network_scores, max_network_score)
    SELECT g.location_key, loo.scores, loo.max_score
      FROM ONLY {staged_table} AS g
      {_carried_score_alias_sql()}
      CROSS JOIN LATERAL {lateral_sql} AS loo
     WHERE g._loo_global_logit IS NOT NULL
       AND g._loo_building_key IS NOT NULL
       AND g._loo_payer_positive_logits IS NOT NULL
       AND CASE
             WHEN jsonb_typeof(g._loo_payer_positive_logits) = 'object'
               THEN g._loo_payer_positive_logits <> '{{}}'::jsonb
                AND g._loo_payer_positive_logits ?| $1::text[]
             ELSE EXISTS (
               SELECT 1 FROM pg_temp.loo_np AS np WHERE np.network_id = ANY(g.canonical_network_ids)
             )
           END{where_ctid}
       AND loo.scores IS NOT NULL
       AND loo.max_score IS NOT NULL
    """


def _loo_legacy_shard_insert_sql(
    loo_scores_table: str,
    staged_table: str,
    credit_table: str,
    *,
    require_null_logits: bool,
    ctid_clause: str = "",
) -> str:
    where_ctid = f" AND {ctid_clause}" if ctid_clause else ""
    null_logits_clause = " AND g._loo_payer_positive_logits IS NULL" if require_null_logits else ""
    credit_source_sql = (
        f"SELECT legacy.parent_key, legacy.pos_logit::double precision AS pos_logit FROM {credit_table} AS legacy "
        "WHERE legacy.npi = COALESCE(a.npi, a.inferred_npi) "
        "AND legacy.building_key = a.building_key "
        "AND EXISTS (SELECT 1 FROM row_net_parents WHERE parent_key IS NOT NULL)"
    )
    lateral_sql = _loo_inverted_lateral_sql(credit_source_sql, has_inline_logits=False)
    return f"""
    INSERT INTO {loo_scores_table} (location_key, network_scores, max_network_score)
    SELECT g.location_key, loo.scores, loo.max_score
      FROM ONLY {staged_table} AS g
      {_carried_score_alias_sql()}
      CROSS JOIN LATERAL {lateral_sql} AS loo
     WHERE g._loo_global_logit IS NOT NULL
       AND g._loo_building_key IS NOT NULL{null_logits_clause}
       AND EXISTS (SELECT 1 FROM pg_temp.loo_np AS np WHERE np.network_id = ANY(g.canonical_network_ids)){where_ctid}
       AND loo.scores IS NOT NULL
       AND loo.max_score IS NOT NULL
    """


async def _export_repeatable_snapshot_id(connection, credit_table: str | None = None) -> str:
    """Export the coordinator's REPEATABLE READ snapshot, optionally locking a legacy credit table first."""
    if credit_table:
        await connection.execute(f"LOCK TABLE {credit_table} IN ACCESS SHARE MODE")
    snapshot_id = str(await connection.fetchval("SELECT pg_export_snapshot()") or "")
    if not _SNAPSHOT_ID_RE.fullmatch(snapshot_id):
        raise RuntimeError(f"Invalid PostgreSQL exported snapshot identifier: {snapshot_id!r}")
    return snapshot_id


def _is_coordinator_closed(coordinator) -> bool:
    if coordinator is None or not hasattr(coordinator, "is_closed"):
        return False
    try:
        return bool(coordinator.is_closed())
    except Exception:
        return True


async def _drop_table_on_coordinator(connection, qualified_table: str) -> None:
    """Drop a committed scratch table on the rolled-back coordinator while it still holds its session lock."""
    if _is_coordinator_closed(connection):
        return
    try:
        in_tx = hasattr(connection, "is_in_transaction") and connection.is_in_transaction()
    except Exception:
        return
    if in_tx:
        return
    with contextlib.suppress(Exception):
        async with connection.transaction():
            await connection.execute("SET LOCAL lock_timeout = '5s'")
            await connection.execute(f"DROP TABLE IF EXISTS {qualified_table}")


async def drop_table_best_effort(pool_factory, qualified_table: str, *, coordinator=None) -> None:
    """Best-effort autocommit scratch table drop while the coordinator still holds its session lock."""
    if _is_coordinator_closed(coordinator):
        return
    with contextlib.suppress(Exception):

        async def _drop() -> None:
            async with pool_factory(max_workers=1) as pool:
                async with pool.acquire() as cleanup_conn:
                    if not _is_coordinator_closed(coordinator):
                        await cleanup_conn.execute(f"DROP TABLE IF EXISTS {qualified_table}")

        await drain_operation(_drop(), preserve_cancellation=True)


async def _execute_loo_shard_tx(
    worker_conn,
    ctid_clause: str,
    statement: str,
    *,
    snapshot_id: str | None,
    staged_table: str | None,
    setup_sql: str | None,
    query_params: tuple[Any, ...],
    forbid_legacy_null_logits: bool,
) -> tuple[int, int]:
    """Run one disjoint ctid LOO shard transaction with temp lookup setup and coverage counting."""
    async with worker_conn.transaction(isolation="repeatable_read"):
        if snapshot_id is not None:
            await worker_conn.execute(f"SET TRANSACTION SNAPSHOT '{snapshot_id}'")
        await disable_coordinator_timeouts(worker_conn)
        await worker_conn.execute("SET LOCAL work_mem = '512MB'")
        await worker_conn.execute("SET LOCAL jit = off")
        await worker_conn.execute("SET LOCAL max_parallel_workers_per_gather = 0")
        if setup_sql:
            await worker_conn.execute("SET LOCAL random_page_cost = 1.1")
            await worker_conn.execute(setup_sql)
        scanned = 0
        if staged_table is not None:
            where_ctid = f" WHERE {ctid_clause}" if ctid_clause else ""
            if forbid_legacy_null_logits:
                counts = await worker_conn.fetchrow(
                    f"SELECT count(*)::bigint AS total_rows, "
                    "count(*) FILTER (WHERE _loo_global_logit IS NOT NULL "
                    "AND _loo_building_key IS NOT NULL AND _loo_payer_positive_logits IS NULL)::bigint "
                    f"AS legacy_null_rows FROM ONLY {staged_table} AS g{where_ctid}"
                )
                scanned = int(counts["total_rows"] or 0) if counts else 0
                if counts and int(counts["legacy_null_rows"] or 0) > 0:
                    raise RuntimeError("Parallel LOO inline pass encountered unscored legacy NULL-logit rows")
            else:
                scanned = int(
                    await worker_conn.fetchval(f"SELECT count(*)::bigint FROM ONLY {staged_table} AS g{where_ctid}")
                    or 0
                )
        status = (
            await worker_conn.execute(statement, *query_params)
            if query_params
            else await worker_conn.execute(statement)
        )
    tail = status.rsplit(" ", 1)[-1] if isinstance(status, str) else ""
    return scanned, int(tail) if tail.isdigit() else 0


@dataclass(frozen=True, slots=True)
class _LooSqlShardOptions:
    """Shared SQL execution options for non-native parallel LOO shards."""

    staged_table: str | None = None
    setup_sql: str | None = None
    query_params: tuple[Any, ...] = ()
    forbid_legacy_null_logits: bool = False


async def _execute_one_loo_shard(
    worker_conn,
    ctid_clause: str,
    statement: str,
    *,
    snapshot_id: str | None,
    sql_options: _LooSqlShardOptions,
    native_context: NativeLooShardContext | None,
) -> tuple[int, int]:
    if native_context is not None and hasattr(worker_conn, "copy_from_query") and hasattr(worker_conn, "copy_to_table"):
        scanned, inserted, used_fallback = await execute_native_loo_shard_tx(
            worker_conn, ctid_clause, statement, snapshot_id=snapshot_id, context=native_context
        )
        if used_fallback:
            native_context.fallback_counts[0] += 1
        return scanned, inserted
    return await _execute_loo_shard_tx(
        worker_conn,
        ctid_clause,
        statement,
        snapshot_id=snapshot_id,
        staged_table=sql_options.staged_table,
        setup_sql=sql_options.setup_sql,
        query_params=sql_options.query_params,
        forbid_legacy_null_logits=sql_options.forbid_legacy_null_logits,
    )


async def _run_loo_worker_queue(
    pool,
    shard_statements: Sequence[str | tuple[str, str]],
    *,
    worker_count: int,
    snapshot_id: str | None,
    sql_options: _LooSqlShardOptions | None = None,
    native_context: NativeLooShardContext | None = None,
) -> tuple[int, int]:
    """Execute disjoint ctid LOO shard inserts across a fixed worker queue with coverage accounting."""
    options = sql_options or _LooSqlShardOptions()
    queue: asyncio.Queue[tuple[int, str, str]] = asyncio.Queue()
    for idx, entry in enumerate(shard_statements):
        ctid_clause, statement = entry if isinstance(entry, tuple) else ("", entry)
        queue.put_nowait((idx, ctid_clause, statement))
    scanned_counts: list[int | None] = [None] * len(shard_statements)
    inserted_counts: list[int | None] = [None] * len(shard_statements)
    effective_workers = min(clamped_pool_workers(worker_count, pool), max(1, len(shard_statements)))

    async def _worker() -> None:
        async with pool.acquire() as worker_conn:
            while True:
                try:
                    shard_idx, ctid_clause, statement = queue.get_nowait()
                except asyncio.QueueEmpty:
                    return
                scanned, inserted = await _execute_one_loo_shard(
                    worker_conn,
                    ctid_clause,
                    statement,
                    snapshot_id=snapshot_id,
                    sql_options=options,
                    native_context=native_context,
                )
                scanned_counts[shard_idx] = scanned
                inserted_counts[shard_idx] = inserted

    tasks: list[asyncio.Task[None]] = []
    try:
        async with asyncio.TaskGroup() as group:
            tasks = [group.create_task(_worker()) for _ in range(effective_workers)]
    except* Exception as exc_group:
        raise exc_group.exceptions[0] from None
    for task in tasks:
        task.result()
    if any(count is None for count in scanned_counts) or any(count is None for count in inserted_counts):
        raise RuntimeError("Parallel LOO queue ended with incomplete shard accounting")
    total_scanned = sum(int(count) for count in scanned_counts if count is not None)
    total_inserted = sum(int(count) for count in inserted_counts if count is not None)
    return total_scanned, total_inserted


async def _parallel_only_count(connection, relation: str) -> int:
    async with optional_build_settings_scope(connection):
        return int(await fetch_parallel_val(connection, f"SELECT count(*)::bigint FROM ONLY {relation}") or 0)


def _build_inline_loo_shard_statements(
    loo_table: str,
    staged_table: str,
    *,
    total_pages: int,
    worker_count: int,
    use_native_sharding: bool = False,
) -> list[tuple[str, str]]:
    shard_count = worker_count * 4
    if use_native_sharding:
        shard_count = max(
            shard_count,
            (total_pages + _NATIVE_LOO_TARGET_PAGES_PER_SHARD - 1) // _NATIVE_LOO_TARGET_PAGES_PER_SHARD,
        )
    specs: list[tuple[str, str]] = []
    for start_page, end_page in _ctid_page_ranges(total_pages, shard_count):
        ctid_clause = _ctid_predicate("g", start_page, end_page)
        specs.append((ctid_clause, _loo_inline_shard_insert_sql(loo_table, staged_table, ctid_clause)))
    return specs


def _build_legacy_loo_shard_statements(
    loo_table: str,
    staged_table: str,
    credit_table: str,
    *,
    total_pages: int,
    worker_count: int,
    require_null_logits: bool = False,
) -> list[tuple[str, str]]:
    specs: list[tuple[str, str]] = []
    for start_page, end_page in _ctid_page_ranges(total_pages, worker_count * 4):
        ctid_clause = _ctid_predicate("g", start_page, end_page)
        specs.append(
            (
                ctid_clause,
                _loo_legacy_shard_insert_sql(
                    loo_table,
                    staged_table,
                    credit_table,
                    require_null_logits=require_null_logits,
                    ctid_clause=ctid_clause,
                ),
            )
        )
    return specs


async def _has_legacy_null_logit_rows(connection, staged_table: str) -> bool:
    """Return True when staged contains any scored row lacking inline payer_positive_logits."""
    async with optional_build_settings_scope(connection):
        return bool(
            await fetch_parallel_val(
                connection,
                f"SELECT EXISTS(SELECT 1 FROM ONLY {staged_table} "
                "WHERE _loo_global_logit IS NOT NULL AND _loo_building_key IS NOT NULL "
                "AND _loo_payer_positive_logits IS NULL)",
            )
        )


async def _run_legacy_loo_pass(
    pool,
    run: _ParallelLooRun,
    *,
    require_null_logits: bool,
    substep_label: str,
    count_scanned: bool,
) -> tuple[int, int]:
    """Run sharded legacy credit-table LOO scoring under the coordinator's exported snapshot."""
    started = time.monotonic()
    specs = _build_legacy_loo_shard_statements(
        run.loo_table,
        run.staged_table,
        run.loo_plan.credit_table,
        total_pages=run.total_pages,
        worker_count=run.worker_count,
        require_null_logits=require_null_logits,
    )
    scanned, inserted = await _run_loo_worker_queue(
        pool,
        specs,
        worker_count=run.worker_count,
        snapshot_id=run.legacy_snapshot,
        sql_options=_LooSqlShardOptions(
            staged_table=run.staged_table if count_scanned else None,
            setup_sql=run.setup_sql,
        ),
    )
    metric_by_name = {"shards": len(specs), "inserted": inserted}
    if count_scanned:
        metric_by_name["scanned"] = scanned
    log_substep_elapsed(substep_label, time.monotonic() - started, metrics=metric_by_name)
    return scanned, inserted


def _native_context_for_run(run: _ParallelLooRun, *, forbid_legacy: bool) -> NativeLooShardContext | None:
    if run.native_lookup is None or not run.schema_name:
        return None
    return NativeLooShardContext(
        lookup=run.native_lookup,
        schema_name=run.schema_name,
        loo_table_name=LOO_SCORES_TABLE,
        loo_table=run.loo_table,
        staged_table=run.staged_table,
        setup_sql=run.setup_sql,
        query_params=(list(run.inline_parent_keys),),
        forbid_legacy_null_logits=forbid_legacy,
    )


async def _execute_parallel_loo_passes(connection, pool, run: _ParallelLooRun) -> tuple[int, int]:
    """Execute full-legacy or mixed legacy-tail plus snapshot-pinned inline parallel LOO scoring passes."""
    if not run.loo_plan.has_inline_logits:
        return await _run_legacy_loo_pass(
            pool, run, require_null_logits=False, substep_label="loo_legacy_workers", count_scanned=True
        )
    legacy_inserted = 0
    if run.has_legacy_rows and run.loo_plan.credit_table:
        _ignored_scanned, legacy_inserted = await _run_legacy_loo_pass(
            pool, run, require_null_logits=True, substep_label="loo_legacy_tail", count_scanned=False
        )
        await commit_phase_delta(connection)
        await disable_coordinator_timeouts(connection)
    inline_snapshot = await _export_repeatable_snapshot_id(connection, None)
    inline_started = time.monotonic()
    forbid_legacy = bool(run.loo_plan.credit_table and not run.has_legacy_rows)
    native_context = _native_context_for_run(run, forbid_legacy=forbid_legacy)
    inline_specs = _build_inline_loo_shard_statements(
        run.loo_table,
        run.staged_table,
        total_pages=run.total_pages,
        worker_count=run.worker_count,
        use_native_sharding=native_context is not None,
    )
    total_scanned, inline_inserted = await _run_loo_worker_queue(
        pool,
        inline_specs,
        worker_count=run.worker_count,
        snapshot_id=inline_snapshot,
        sql_options=_LooSqlShardOptions(
            staged_table=run.staged_table,
            setup_sql=run.setup_sql,
            query_params=(list(run.inline_parent_keys),),
            forbid_legacy_null_logits=forbid_legacy,
        ),
        native_context=native_context,
    )
    log_substep_elapsed(
        "loo_inline_workers",
        time.monotonic() - inline_started,
        metrics={
            "shards": len(inline_specs),
            "scanned": total_scanned,
            "inserted": inline_inserted,
            "native": 1 if native_context is not None else 0,
            "sql_fallbacks": native_context.fallback_counts[0] if native_context is not None else 0,
        },
    )
    return total_scanned, legacy_inserted + inline_inserted


async def _verify_and_analyze_loo_scores(
    connection,
    loo_table: str,
    *,
    total_scanned: int,
    expected_staged_rows: int,
    total_inserted: int,
) -> None:
    """Confirm complete input shard coverage and output row count after coordinator snapshot refresh."""
    started = time.monotonic()
    await commit_phase(connection)
    actual_loo_rows = await _parallel_only_count(connection, loo_table)
    if total_scanned != expected_staged_rows or total_inserted != actual_loo_rows:
        await connection.execute(f"DROP TABLE IF EXISTS {loo_table}")
        raise RuntimeError(
            f"Parallel LOO coverage mismatch: scanned {total_scanned}/{expected_staged_rows}, "
            f"inserted {total_inserted}/{actual_loo_rows}"
        )
    await connection.execute(f"ANALYZE {loo_table}")
    log_substep_elapsed("loo_verify_analyze", time.monotonic() - started, metrics={"rows": actual_loo_rows})


async def _create_parallel_loo_table(connection, schema_name: str) -> str | None:
    """Create and commit the unlogged parallel LOO scratch table, or return None if phase commit is blocked."""
    loo_table = compact_identifier(schema_name) + "." + compact_identifier(LOO_SCORES_TABLE)
    await connection.execute(f"DROP TABLE IF EXISTS {loo_table}")
    await connection.execute(
        f"CREATE UNLOGGED TABLE {loo_table} ("
        "location_key text NOT NULL, network_scores smallint[] NOT NULL, max_network_score smallint NOT NULL"
        ") WITH (autovacuum_enabled = false)"
    )
    if not await commit_phase_delta(connection):
        await connection.execute(f"DROP TABLE IF EXISTS {loo_table}")
        return None
    return loo_table


@dataclass(frozen=True, slots=True)
class _ParallelLooPrepareOptions:
    """Bounded preparation options for resolving a parallel LOO run."""

    schema_name: str = ""
    control_schema: str | None = None
    total_pages: int = 0
    expected_staged_rows: int | None = None
    has_legacy_null_logits: bool | None = None


async def _should_run_legacy_loo_pass(
    connection, staged_table: str, loo_plan, *, precomputed_legacy_null_logits: bool | None
) -> bool:
    """Return True when legacy credit-table LOO scoring must run for staged rows."""
    if loo_plan.has_inline_logits and loo_plan.credit_table:
        if precomputed_legacy_null_logits is not None:
            return precomputed_legacy_null_logits
        return await _has_legacy_null_logit_rows(connection, staged_table)
    return bool(loo_plan.credit_table and not loo_plan.has_inline_logits)


async def _prepare_parallel_loo_run(
    connection,
    staged_table: str,
    layout: CompactNetworkLayout,
    loo_table: str,
    options: _ParallelLooPrepareOptions,
) -> tuple[_ParallelLooRun, int] | None:
    """Inspect address shape, release the address lock, then resolve plan and legacy snapshot together."""
    from process.network_geo_search_loo import _resolve_loo_score_plan

    resolved_base = await phase_address_heap(connection, layout.base) if layout.base is not None else None

    async def _release_address_lock() -> None:
        if resolved_base is not None and await commit_phase_delta(connection):
            await disable_coordinator_timeouts(connection)

    loo_plan = await _resolve_loo_score_plan(
        connection,
        resolved_base,
        custom_relation=layout.custom,
        control_schema=options.control_schema,
        pre_plan_hook=_release_address_lock if resolved_base is not None else None,
    )
    if loo_plan is None or (not loo_plan.has_inline_logits and not loo_plan.credit_table):
        return None
    setup_sql, inline_parent_keys = _build_parent_map_setup_sql(loo_plan)
    if not setup_sql:
        return None
    staged_rows = (
        options.expected_staged_rows
        if options.expected_staged_rows is not None
        else await _parallel_only_count(connection, staged_table)
    )
    has_legacy_rows = await _should_run_legacy_loo_pass(
        connection, staged_table, loo_plan, precomputed_legacy_null_logits=options.has_legacy_null_logits
    )
    legacy_snapshot = (
        await _export_repeatable_snapshot_id(connection, loo_plan.credit_table) if has_legacy_rows else None
    )
    return (
        _ParallelLooRun(
            loo_table=loo_table,
            staged_table=staged_table,
            loo_plan=loo_plan,
            total_pages=options.total_pages,
            worker_count=min(_LOO_WORKER_COUNT, max(1, options.total_pages // 16)),
            setup_sql=setup_sql,
            inline_parent_keys=tuple(inline_parent_keys),
            has_legacy_rows=has_legacy_rows,
            legacy_snapshot=legacy_snapshot,
            schema_name=options.schema_name,
            native_lookup=build_native_loo_lookup(loo_plan) if loo_plan.has_inline_logits else None,
        ),
        staged_rows,
    )


async def compute_parallel_loo_scores(
    connection,
    schema_name: str,
    staged_table: str,
    layout: CompactNetworkLayout,
    *,
    control_schema: str | None,
    pool_factory,
    expected_staged_rows: int | None = None,
    has_legacy_null_logits: bool | None = None,
) -> tuple[Any, str | None]:
    """Compute sparse per-location LOO scores in parallel under coordinator-owned REPEATABLE READ snapshots."""
    total_pages = await _heap_page_count(connection, staged_table)
    if total_pages < _MIN_PARALLEL_LOO_PAGES:
        return None, None
    loo_table = await _create_parallel_loo_table(connection, schema_name)
    if loo_table is None:
        return None, None

    async def _drop_loo_after_rollback() -> None:
        await _drop_table_on_coordinator(connection, loo_table)

    register_phase_rollback_cleanup(connection, _drop_loo_after_rollback)
    await disable_coordinator_timeouts(connection)
    prepared = await _prepare_parallel_loo_run(
        connection,
        staged_table,
        layout,
        loo_table,
        _ParallelLooPrepareOptions(
            schema_name=schema_name,
            control_schema=control_schema,
            total_pages=total_pages,
            expected_staged_rows=expected_staged_rows,
            has_legacy_null_logits=has_legacy_null_logits,
        ),
    )
    if prepared is None:
        await connection.execute(f"DROP TABLE IF EXISTS {loo_table}")
        await commit_phase_delta(connection)
        return None, None
    loo_run, staged_rows = prepared
    async with pool_factory(max_workers=loo_run.worker_count) as pool:
        total_scanned, total_inserted = await _execute_parallel_loo_passes(connection, pool, loo_run)
    await _verify_and_analyze_loo_scores(
        connection,
        loo_table,
        total_scanned=total_scanned,
        expected_staged_rows=staged_rows,
        total_inserted=total_inserted,
    )
    return loo_run.loo_plan, loo_table


def render_npi_enrichment_table_sql(enrichment_table: str, enrichment, *, npi_filter_table: str | None = None) -> str:
    """Render an unlogged full-join NPI and primary-taxonomy enrichment staging table."""
    if npi_filter_table:
        return (
            f"CREATE UNLOGGED TABLE {enrichment_table} WITH (autovacuum_enabled = false) AS\n"
            "WITH active_npis AS MATERIALIZED (\n"
            f"    SELECT DISTINCT npi FROM ONLY {npi_filter_table} WHERE npi IS NOT NULL\n"
            ")\n"
            "SELECT\n"
            "    a.npi::bigint AS npi,\n"
            "    _npi.entity_type_code::integer AS entity_type_code,\n"
            "    _pt.int_codes::integer[] AS primary_taxonomy_array,\n"
            "    (_npi.npi IS NOT NULL)::boolean AS npi_exists\n"
            "  FROM active_npis AS a\n"
            f"  LEFT JOIN {enrichment.npi_table} AS _npi ON _npi.npi = a.npi\n"
            "  LEFT JOIN (\n"
            "      SELECT t.npi,\n"
            "             array_agg(DISTINCT n.int_code ORDER BY n.int_code)\n"
            "               FILTER (WHERE n.int_code IS NOT NULL) AS int_codes\n"
            "        FROM active_npis AS an\n"
            f"        JOIN {enrichment.npi_taxonomy_table} AS t ON t.npi = an.npi\n"
            f"        JOIN {enrichment.nucc_table} AS n ON n.code = t.healthcare_provider_taxonomy_code\n"
            "       WHERE UPPER(COALESCE(t.healthcare_provider_primary_taxonomy_switch, '')) = 'Y'\n"
            "         AND t.healthcare_provider_taxonomy_code IS NOT NULL\n"
            "       GROUP BY t.npi\n"
            "  ) AS _pt ON _pt.npi = a.npi\n"
            " WHERE _npi.npi IS NOT NULL OR _pt.npi IS NOT NULL"
        )
    return (
        f"CREATE UNLOGGED TABLE {enrichment_table} WITH (autovacuum_enabled = false) AS\n"
        "SELECT\n"
        "    COALESCE(_npi.npi, _pt.npi)::bigint AS npi,\n"
        "    _npi.entity_type_code::integer AS entity_type_code,\n"
        "    _pt.int_codes::integer[] AS primary_taxonomy_array,\n"
        "    (_npi.npi IS NOT NULL)::boolean AS npi_exists\n"
        f"  FROM {enrichment.npi_table} AS _npi\n"
        "  FULL JOIN (\n"
        "      SELECT t.npi,\n"
        "             array_agg(DISTINCT n.int_code ORDER BY n.int_code)\n"
        "               FILTER (WHERE n.int_code IS NOT NULL) AS int_codes\n"
        f"        FROM {enrichment.npi_taxonomy_table} AS t\n"
        f"        JOIN {enrichment.nucc_table} AS n ON n.code = t.healthcare_provider_taxonomy_code\n"
        "       WHERE UPPER(COALESCE(t.healthcare_provider_primary_taxonomy_switch, '')) = 'Y'\n"
        "         AND t.healthcare_provider_taxonomy_code IS NOT NULL\n"
        "         AND t.npi IS NOT NULL\n"
        "       GROUP BY t.npi\n"
        "  ) AS _pt ON _pt.npi = _npi.npi\n"
        " WHERE COALESCE(_npi.npi, _pt.npi) IS NOT NULL"
    )


async def materialize_npi_enrichment_on_worker(
    pool_factory, schema_name: str, enrichment, *, npi_filter_table: str | None = None
) -> tuple[str, dict[str, object] | None]:
    """Materialize NPI and primary-taxonomy facts on one pooled worker in a locked REPEATABLE READ snapshot."""
    from process.network_geo_search_loo import _read_npi_generation_key

    enrichment_table = compact_identifier(schema_name) + "." + compact_identifier(NPI_ENRICHMENT_TABLE)
    lock_tables = [enrichment.npi_table, enrichment.npi_taxonomy_table, enrichment.nucc_table]
    if enrichment.npi_generation_table:
        lock_tables.append(enrichment.npi_generation_table)
    if npi_filter_table:
        lock_tables.append(npi_filter_table)
    locked_sql = ", ".join(dict.fromkeys(table for table in lock_tables if table))
    started = time.monotonic()
    async with pool_factory(max_workers=1) as pool:
        async with pool.acquire() as worker_conn:
            async with worker_conn.transaction(isolation="repeatable_read"):
                await worker_conn.execute("SET LOCAL client_connection_check_interval = '1s'")
                await worker_conn.execute(f"LOCK TABLE {locked_sql} IN ACCESS SHARE MODE")
                await disable_coordinator_timeouts(worker_conn)
                is_small_filter = bool(
                    npi_filter_table and await _heap_page_count(worker_conn, npi_filter_table) <= 4096
                )
                extra_settings = (
                    (("work_mem", "1GB"), ("hash_mem_multiplier", "4.0"), ("enable_nestloop", "on"))
                    if is_small_filter
                    else (("work_mem", "1GB"), ("hash_mem_multiplier", "4.0"))
                )
                async with build_settings_scope(worker_conn, extra_settings=extra_settings):
                    await worker_conn.execute(
                        render_npi_enrichment_table_sql(enrichment_table, enrichment, npi_filter_table=npi_filter_table)
                    )
                    await worker_conn.execute(f"ANALYZE {enrichment_table}")
                npi_input_during = await _read_npi_generation_key(worker_conn, enrichment.npi_generation_table)
                await record_snapshot_ref_generations(worker_conn)
    log_substep_elapsed(
        "geo_npi_enrichment",
        time.monotonic() - started,
        metrics={"overlapped": 1, "scoped": int(bool(npi_filter_table))},
    )
    return enrichment_table, npi_input_during


def _parallel_enrichment_joins_and_exprs(
    enrichment, *, npi_enrichment_table: str | None = None
) -> tuple[list[str], dict[str, str]]:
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
        if npi_enrichment_table:
            joins.append(f"LEFT JOIN {npi_enrichment_table} AS _enr ON _enr.npi = g.npi")
            expr_by_col["entity_type_code"] = "_enr.entity_type_code::integer AS entity_type_code"
            expr_by_col["primary_taxonomy_array"] = "_enr.primary_taxonomy_array::integer[] AS primary_taxonomy_array"
            expr_by_col["npi_exists"] = "COALESCE(_enr.npi_exists, false)::boolean AS npi_exists"
        else:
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


def _parallel_ctas_column_expr(
    col: str,
    *,
    loo_scores_table: str | None,
    office_exprs: Mapping[str, str],
    expr_by_col: Mapping[str, str],
) -> str:
    if col == "max_network_score":
        return (
            "COALESCE(lo.max_network_score, g.max_network_score)::smallint AS max_network_score"
            if loo_scores_table
            else "g.max_network_score::smallint AS max_network_score"
        )
    if col == "network_scores":
        return (
            "COALESCE(lo.network_scores, g.network_scores)::smallint[] AS network_scores"
            if loo_scores_table
            else "g.network_scores::smallint[] AS network_scores"
        )
    if col in office_exprs:
        return office_exprs[col]
    if col in expr_by_col:
        return expr_by_col[col]
    return f"g.{compact_identifier(col)}"


def render_parallel_geo_select_sql(
    staged_table: str,
    loo_scores_table: str | None,
    public_columns: Sequence[str],
    enrichment,
    *,
    default_min_score: int = 45,
    office_map_table: str | None = None,
    npi_enrichment_table: str | None = None,
) -> str:
    """Render the sorted parallel-safe SELECT joining staged, LOO scores, office map, and enrichment."""
    from process.network_geo_search_office import office_map_select_expressions

    enrichment_joins, expr_by_col = _parallel_enrichment_joins_and_exprs(
        enrichment, npi_enrichment_table=npi_enrichment_table
    )
    office_exprs = office_map_select_expressions(office_map_table)
    select_exprs = [
        _parallel_ctas_column_expr(
            col, loo_scores_table=loo_scores_table, office_exprs=office_exprs, expr_by_col=expr_by_col
        )
        for col in public_columns
    ]
    loo_join = (
        f"\n      LEFT JOIN {loo_scores_table} AS lo ON lo.location_key = g.location_key" if loo_scores_table else ""
    )
    office_join = (
        f"\n      LEFT JOIN {office_map_table} AS om ON om.npi = g.npi AND om.address_key = g.address_key"
        if office_map_table
        else ""
    )
    join_suffix = ("\n      " + "\n      ".join(enrichment_joins)) if enrichment_joins else ""
    order_score = "COALESCE(lo.max_network_score, g.max_network_score)" if loo_scores_table else "g.max_network_score"
    order_band = (
        f"CASE WHEN {order_score} IS NULL THEN '0' WHEN {order_score} >= {int(default_min_score)} THEN '1' ELSE '2' END"
    )
    return f"""
    SELECT
        {",\n        ".join(select_exprs)}
      FROM {staged_table} AS g{loo_join}{office_join}{join_suffix}
     ORDER BY ({order_band} || COALESCE(public.ST_GeoHash(g.geo::public.geometry), '~')) COLLATE "C",
              g.location_key COLLATE "C"
    """


def render_parallel_geo_ctas_sql(
    target_table: str,
    staged_table: str,
    loo_scores_table: str | None,
    public_columns: Sequence[str],
    enrichment,
    *,
    default_min_score: int = 45,
    office_map_table: str | None = None,
    npi_enrichment_table: str | None = None,
) -> str:
    """Render a parallel-safe Gather-Merge CTAS joining staged, precomputed LOO scores, office map, and enrichment."""
    select_sql = render_parallel_geo_select_sql(
        staged_table,
        loo_scores_table,
        public_columns,
        enrichment,
        default_min_score=default_min_score,
        office_map_table=office_map_table,
        npi_enrichment_table=npi_enrichment_table,
    )
    return f"CREATE TABLE {target_table} WITH (autovacuum_enabled = false) AS\n{select_sql}"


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
    gist_base = f"USING gist (geo,canonical_network_ids public.gist__intbig_ops(siglen={GIST_GN_COMPACT_SIGLEN})"
    gist_opts = "WITH (buffering = off, fillfactor = 100)"
    gist_settings = (("maintenance_work_mem", "2GB"), ("effective_cache_size", "64GB"))
    btree_settings = (("maintenance_work_mem", "1GB"), ("max_parallel_maintenance_workers", "2"))
    specs = (
        (
            f"{table_name}_gn",
            f"{gist_base}) INCLUDE (max_network_score) {gist_opts} WHERE {predicate}",
            gist_settings,
        ),
        (
            taxonomy_score_index,
            f"{gist_base},taxonomy_array public.gist__intbig_ops(siglen={GIST_TAXONOMY_SIGLEN})) "
            f"{gist_opts} WHERE {predicate} AND max_network_score >= {default_min_score}",
            gist_settings,
        ),
        (
            network_index,
            "USING gin (canonical_network_ids public.gin__int_ops) WITH (fastupdate = off)",
            (("maintenance_work_mem", "4GB"), ("max_parallel_maintenance_workers", "2")),
        ),
        (
            default_score_index,
            f"{gist_base}) {gist_opts} WHERE {predicate} AND max_network_score >= {default_min_score}",
            gist_settings,
        ),
        (f"{table_name}_pkey", "(location_key) WITH (fillfactor = 100)", btree_settings),
        (
            city_index,
            "(state_name,city_name,(coalesce(npi,inferred_npi))) INCLUDE (max_network_score) "
            "WITH (fillfactor = 100) WHERE type IN ('primary','secondary','practice','site')",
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


@dataclass
class _DynamicIndexChannel:
    """Bounded follow-up job channel allowing idle geo-index workers to absorb committed stats indexes."""

    extra_queue: asyncio.Queue[GeoIndexJob | None] = field(default_factory=asyncio.Queue)
    submitted_extra_names: list[str] = field(default_factory=list)
    completed_extra_names: list[str] = field(default_factory=list)
    completed_initial_names: set[str] = field(default_factory=set)
    attached: bool = False
    is_closed: bool = False
    verified_extra_complete: bool = False
    has_queue_exited: bool = False
    abort_error: BaseException | None = None
    state_changed: asyncio.Event = field(default_factory=asyncio.Event)

    def notify_change(self) -> None:
        """Wake waiters observing initial or follow-up index job completion."""
        self.state_changed.set()

    def mark_queue_exited(self) -> None:
        """Record queue termination and wake any blocked completion waiters."""
        self.has_queue_exited = True
        self.state_changed.set()

    def mark_queue_aborted(self, error: BaseException) -> None:
        """Record the first worker failure or cancellation and wake all waiters immediately."""
        if self.abort_error is None:
            self.abort_error = error
        self.has_queue_exited = True
        self.state_changed.set()

    def close(self, worker_count: int) -> None:
        """Close the follow-up queue idempotently and wake every worker with sentinel items."""
        if self.is_closed:
            return
        self.is_closed = True
        for _ in range(max(1, int(worker_count))):
            self.extra_queue.put_nowait(None)

    def has_all_extra_completed(self) -> bool:
        """Return True when the active index queue attached and completed every submitted follow-up job."""
        return (
            self.attached
            and bool(self.submitted_extra_names)
            and len(self.completed_extra_names) == len(self.submitted_extra_names)
            and set(self.completed_extra_names) == set(self.submitted_extra_names)
        )

    async def has_completed_jobs(
        self, job_names: frozenset[str], raise_if_failed: Callable[[], None], *, is_initial: bool = False
    ) -> bool:
        """Wait until all named jobs commit or the queue exits, propagating index failures immediately."""
        while True:
            raise_if_failed()
            if self.abort_error is not None:
                raise self.abort_error
            completed = self.completed_initial_names if is_initial else set(self.completed_extra_names)
            if job_names <= completed:
                return True
            if self.has_queue_exited:
                return False
            self.state_changed.clear()
            raise_if_failed()
            if self.abort_error is not None:
                raise self.abort_error
            completed = self.completed_initial_names if is_initial else set(self.completed_extra_names)
            if job_names <= completed:
                return True
            if self.has_queue_exited:
                return False
            await self.state_changed.wait()


@dataclass(frozen=True, slots=True)
class SubmittedIndexBatch:
    """Handle reporting whether a dynamically submitted follow-up index batch completed in the active pool."""

    _channel: _DynamicIndexChannel
    _job_names: frozenset[str]
    _raise_if_failed: Callable[[], None] = field(default=lambda: None)

    def is_completed(self) -> bool:
        """Return True only when the active index pool ran and verified every job in this batch."""
        return self._channel.verified_extra_complete and self._job_names <= set(self._channel.completed_extra_names)

    async def has_completed_batch(self) -> bool:
        """Wait for every job in this batch to commit while sibling initial index jobs may still run."""
        return await self._channel.has_completed_jobs(self._job_names, self._raise_if_failed, is_initial=False)


_INDEX_QUEUE_CHANNEL: ContextVar[_DynamicIndexChannel | None] = ContextVar(
    "network_geo_index_queue_channel", default=None
)
_INDEX_JOB_SUBMITTER: ContextVar[Callable[[Sequence[GeoIndexJob]], Awaitable[SubmittedIndexBatch | None]] | None] = (
    ContextVar("network_geo_index_job_submitter", default=None)
)
_INITIAL_INDEX_WAITER: ContextVar[Callable[[str], Awaitable[bool]] | None] = ContextVar(
    "network_geo_initial_index_waiter", default=None
)
_REF_GEN_OBSERVATIONS: ContextVar[tuple[str, list[dict[str, list[object]]]] | None] = ContextVar(
    "network_geo_ref_gen_observations", default=None
)


@contextlib.contextmanager
def ref_generation_observation_scope(schema_name: str):
    """Collect logical reference-family generation markers observed inside consumption snapshots."""
    observations: list[dict[str, list[object]]] = []
    token = _REF_GEN_OBSERVATIONS.set((schema_name, observations))
    try:
        yield observations
    finally:
        _REF_GEN_OBSERVATIONS.reset(token)


async def record_snapshot_ref_generations(connection) -> None:
    """Capture logical nucc/tiger reference generations in the caller's active REPEATABLE READ snapshot."""
    target = _REF_GEN_OBSERVATIONS.get()
    if target is None:
        return
    from process.network_geo_search_delta import read_geo_ref_generations

    ref_schema, observations = target
    observations.append(await read_geo_ref_generations(connection, ref_schema))


def current_index_job_submitter() -> Callable[[Sequence[GeoIndexJob]], Awaitable[SubmittedIndexBatch | None]] | None:
    """Return the active coordinator follow-up index job submitter, or None outside overlapped indexing."""
    return _INDEX_JOB_SUBMITTER.get()


def current_initial_index_waiter() -> Callable[[str], Awaitable[bool]] | None:
    """Return the active initial-index completion waiter, or None outside overlapped indexing."""
    return _INITIAL_INDEX_WAITER.get()


async def _execute_index_job(worker_conn, job: GeoIndexJob) -> None:
    started = time.monotonic()
    async with worker_conn.transaction():
        await disable_coordinator_timeouts(worker_conn)
        await worker_conn.execute("SET LOCAL client_connection_check_interval = '1s'")
        async with build_settings_scope(worker_conn, extra_settings=job.extra_settings):
            await worker_conn.execute(job.statement)
    log_substep_elapsed(f"index:{job.name}", time.monotonic() - started)


async def _drain_dynamic_index_jobs(pool, channel: _DynamicIndexChannel) -> None:
    while True:
        extra_job = await channel.extra_queue.get()
        if extra_job is None:
            return
        async with pool.acquire() as worker_conn:
            await _execute_index_job(worker_conn, extra_job)
        channel.completed_extra_names.append(extra_job.name)
        channel.notify_change()


async def _drain_initial_index_jobs(
    pool,
    queue: asyncio.Queue[GeoIndexJob],
    completed_jobs: list[str],
    channel: _DynamicIndexChannel | None,
) -> None:
    async with pool.acquire() as worker_conn:
        while True:
            try:
                job = queue.get_nowait()
            except asyncio.QueueEmpty:
                return
            await _execute_index_job(worker_conn, job)
            completed_jobs.append(job.name)
            if channel is not None:
                channel.completed_initial_names.add(job.name)
                channel.notify_change()


async def _run_index_queue(pool, jobs: Sequence[GeoIndexJob], *, worker_count: int) -> None:
    """Build committed-table indexes across a fixed worker queue with completion verification."""
    channel = _INDEX_QUEUE_CHANNEL.get()
    if channel is not None:
        channel.attached = True
    queue: asyncio.Queue[GeoIndexJob] = asyncio.Queue()
    for job in jobs:
        queue.put_nowait(job)
    completed_jobs: list[str] = []
    clamped_workers = clamped_pool_workers(worker_count, pool)
    effective_workers = clamped_workers if channel is not None else min(clamped_workers, len(jobs))
    parent_task = asyncio.current_task()
    worker_failures: list[BaseException] = []

    async def _worker() -> None:
        try:
            if jobs:
                await _drain_initial_index_jobs(pool, queue, completed_jobs, channel)
            if channel is not None:
                await _drain_dynamic_index_jobs(pool, channel)
        except asyncio.CancelledError as exc:
            is_parent_cancelling = parent_task is not None and parent_task.cancelling() > 0
            if not is_parent_cancelling and not worker_failures:
                err = RuntimeError("Parallel geo-search index worker was cancelled")
                if channel is not None:
                    channel.mark_queue_aborted(err)
                raise err from exc
            raise
        except BaseException as exc:
            worker_failures.append(exc)
            if channel is not None:
                channel.mark_queue_aborted(exc)
            raise

    tasks: list[asyncio.Task[None]] = []
    failure: Exception | None = None
    try:
        async with asyncio.TaskGroup() as group:
            tasks = [group.create_task(_worker()) for _ in range(effective_workers)]
    except* Exception as exc_group:
        failure = exc_group.exceptions[0]
    if failure is not None:
        raise failure
    for task in tasks:
        task.result()
    if len(completed_jobs) != len(jobs):
        raise RuntimeError(f"Parallel index queue built {len(completed_jobs)} of {len(jobs)} indexes")
    if channel is not None and len(channel.completed_extra_names) != len(channel.submitted_extra_names):
        raise RuntimeError(
            f"Parallel index queue built {len(channel.completed_extra_names)} "
            f"of {len(channel.submitted_extra_names)} follow-up indexes"
        )


async def parallel_index_job_count(
    connection,
    jobs: Sequence[GeoIndexJob],
    *,
    max_workers: int = _INDEX_WORKER_COUNT,
    index_pool=None,
) -> int:
    """Publish committed tables and execute index jobs across parallel workers; return built count."""
    if not jobs:
        return 0
    pool_factory = current_worker_pool_factory() if index_pool is None else None
    if index_pool is None and pool_factory is None:
        return 0
    if not await commit_phase_delta(connection):
        return 0
    await disable_coordinator_timeouts(connection)
    worker_count = max(1, min(int(max_workers), len(jobs)))
    if index_pool is not None:
        await _run_index_queue(index_pool, jobs, worker_count=worker_count)
    else:
        assert pool_factory is not None
        async with pool_factory(max_workers=worker_count) as pool:
            await _run_index_queue(pool, jobs, worker_count=worker_count)
    # Refresh the REPEATABLE READ coordinator snapshot so pg_index sees all newly built indexes.
    await commit_phase(connection)
    return len(jobs)


def _make_extra_job_submitter(
    connection,
    channel: _DynamicIndexChannel,
    initial_job_names: frozenset[str],
    raise_if_failed: Callable[[], None],
) -> Callable[[Sequence[GeoIndexJob]], Awaitable[SubmittedIndexBatch | None]]:
    async def _submit_extra_jobs(extra_jobs: Sequence[GeoIndexJob]) -> SubmittedIndexBatch | None:
        raise_if_failed()
        if channel.is_closed or not extra_jobs:
            return None
        batch_names = frozenset(job.name for job in extra_jobs)
        if len(batch_names) != len(extra_jobs) or batch_names & (
            initial_job_names | set(channel.submitted_extra_names)
        ):
            raise ValueError("Duplicate follow-up index job name submitted to parallel index queue")
        if not await commit_phase_delta(connection):
            return None
        await disable_coordinator_timeouts(connection)
        raise_if_failed()
        if channel.is_closed:
            return None
        if batch_names & set(channel.submitted_extra_names):
            raise ValueError("Duplicate follow-up index job name submitted to parallel index queue")
        for job in extra_jobs:
            channel.submitted_extra_names.append(job.name)
            channel.extra_queue.put_nowait(job)
        return SubmittedIndexBatch(channel, batch_names, raise_if_failed)

    return _submit_extra_jobs


def _check_index_task_result(index_task: asyncio.Task[None]) -> None:
    if not index_task.done():
        return
    if index_task.cancelled():
        current = asyncio.current_task()
        if current is None or current.cancelling() == 0:
            raise RuntimeError("Parallel geo-search index queue was cancelled")
    index_task.result()


async def _cancel_and_drain_index_queue(
    channel: _DynamicIndexChannel, index_task: asyncio.Task[None], worker_count: int
) -> None:
    channel.close(worker_count)
    if not index_task.done():
        index_task.cancel()
    with contextlib.suppress(BaseException):
        await index_task


async def _run_index_queue_with_coordinator(
    connection,
    pool,
    jobs: Sequence[GeoIndexJob],
    *,
    worker_count: int,
    coordinator_work,
) -> None:
    """Run index workers concurrently with coordinator-owned work, preserving primary errors."""
    channel = _DynamicIndexChannel()
    channel_token = _INDEX_QUEUE_CHANNEL.set(channel)
    try:
        index_task = asyncio.create_task(_run_index_queue(pool, jobs, worker_count=worker_count))
    finally:
        _INDEX_QUEUE_CHANNEL.reset(channel_token)
    index_task.add_done_callback(lambda _task: channel.mark_queue_exited())
    raise_if_failed = lambda: _check_index_task_result(index_task)

    async def _has_initial_job_completed(job_name: str) -> bool:
        return await channel.has_completed_jobs(frozenset((job_name,)), raise_if_failed, is_initial=True)

    submitter_token = _INDEX_JOB_SUBMITTER.set(
        _make_extra_job_submitter(connection, channel, frozenset(job.name for job in jobs), raise_if_failed)
    )
    waiter_token = _INITIAL_INDEX_WAITER.set(_has_initial_job_completed)
    try:
        try:
            await coordinator_work(raise_if_failed)
        finally:
            _INITIAL_INDEX_WAITER.reset(waiter_token)
            _INDEX_JOB_SUBMITTER.reset(submitter_token)
            channel.close(worker_count)
        raise_if_failed()
        if not index_task.done():
            await commit_phase(connection)
            await disable_coordinator_timeouts(connection)
        await index_task
        raise_if_failed()
        channel.verified_extra_complete = channel.has_all_extra_completed()
    except BaseException as exc:
        await drain_operation(
            _cancel_and_drain_index_queue(channel, index_task, worker_count), preserve_cancellation=True
        )
        if isinstance(exc, asyncio.CancelledError):
            current = asyncio.current_task()
            if current is None or current.cancelling() == 0:
                raise RuntimeError("Parallel geo-search index queue was cancelled") from None
        raise


async def build_geo_search_indexes_parallel(
    connection,
    qualified_table: str,
    jobs: Sequence[GeoIndexJob],
    *,
    table_name: str,
    index_pool=None,
    coordinator_work=None,
) -> int:
    """Build geo-search indexes in parallel when a phase commit publishes the table; return built count."""
    if coordinator_work is None:
        built_count = await parallel_index_job_count(
            connection, jobs, max_workers=_INDEX_WORKER_COUNT, index_pool=index_pool
        )
        if not built_count:
            return 0
    else:
        pool_factory = current_worker_pool_factory() if index_pool is None else None
        if not jobs or (index_pool is None and pool_factory is None) or not can_commit_phase(connection):
            return 0
        # Populate key planner statistics before SHARE locks; full 36-column ANALYZE runs after indexing.
        await connection.execute(f"ANALYZE {qualified_table} (location_key, type, taxonomy_array)")
        if not await commit_phase_delta(connection):
            return 0
        await disable_coordinator_timeouts(connection)
        worker_count = max(1, min(_INDEX_WORKER_COUNT, len(jobs)))
        if index_pool is not None:
            await _run_index_queue_with_coordinator(
                connection, index_pool, jobs, worker_count=worker_count, coordinator_work=coordinator_work
            )
        else:
            assert pool_factory is not None
            async with pool_factory(max_workers=worker_count) as pool:
                await _run_index_queue_with_coordinator(
                    connection, pool, jobs, worker_count=worker_count, coordinator_work=coordinator_work
                )
        await commit_phase(connection)
        built_count = len(jobs)
    await connection.execute(f"ALTER TABLE {qualified_table} ADD PRIMARY KEY USING INDEX {table_name}_pkey")
    await connection.execute(f"ANALYZE {qualified_table}")
    return built_count

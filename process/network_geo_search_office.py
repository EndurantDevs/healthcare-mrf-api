# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Build sparse precomputed office_key mappings for network_geo_search via Rust planning."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from process.geo_search_office_key import (
    OFFICE_KEY_COLUMN,
    OFFICE_KEY_MIN_SCORE,
    OFFICE_LOCATION_KEYS_COLUMN,
    SHARES_OFFICE_COLUMN,
    create_office_map_table_sql,
    stream_plan_office_map_from_candidates,
)
from process.network_compact_layout import CompactAddressRelation, CompactNetworkLayout, compact_identifier
from process.network_phase_transactions import fetch_parallel_val

OFFICE_MAP_TABLE = "network_geo_search_office_map"
OFFICE_CANDIDATES_TABLE = "network_geo_search_office_candidates"
_OFFICE_VISIBLE_TABLE = "network_geo_search_office_visible"
_OFFICE_RAW_SITES_TABLE = "network_geo_search_office_raw_sites"
_OFFICE_SITE_ROWS_TABLE = "network_geo_search_office_site_rows"
_OFFICE_CAND_AKS_TABLE = "network_geo_search_office_cand_aks"
_OFFICE_CONFLICTS_TABLE = "network_geo_search_office_conflicts"
_OFFICE_ELIGIBLE_TABLE = "network_geo_search_office_eligible"
_OFFICE_CAND_SITES_TABLE = "network_geo_search_office_cand_sites"
_OFFICE_UNMAPPED_TABLE = "network_geo_search_office_unmapped"
_OFFICE_EXPANDED_TABLE = "network_geo_search_office_expanded"
_OFFICE_INTERMEDIATE_TABLES: tuple[str, ...] = (
    _OFFICE_VISIBLE_TABLE,
    _OFFICE_RAW_SITES_TABLE,
    _OFFICE_SITE_ROWS_TABLE,
    _OFFICE_CAND_AKS_TABLE,
    _OFFICE_CONFLICTS_TABLE,
    _OFFICE_ELIGIBLE_TABLE,
    _OFFICE_CAND_SITES_TABLE,
)
OFFICE_STAGE_TABLES: tuple[str, ...] = (
    OFFICE_MAP_TABLE,
    OFFICE_CANDIDATES_TABLE,
    *_OFFICE_INTERMEDIATE_TABLES,
    _OFFICE_UNMAPPED_TABLE,
    _OFFICE_EXPANDED_TABLE,
)
OFFICE_KEY_COLUMNS: tuple[str, ...] = (
    OFFICE_KEY_COLUMN,
    SHARES_OFFICE_COLUMN,
    OFFICE_LOCATION_KEYS_COLUMN,
)
OFFICE_STAGED_PREMISE_COLUMN = "_office_premise_key"

_SERVICE_TYPES_SQL = "('primary', 'secondary', 'practice', 'site')"

_OPTIONAL_TEXT_COLUMNS: tuple[tuple[str, str], ...] = (
    ("entity_type", "'npi'::text"),
    ("first_line", "''::text"),
    ("second_line", "''::text"),
    ("formatted_address", "''::text"),
    ("distinct_payer_count", "0::integer"),
    ("distinct_fhir_payer_count", "0::integer"),
    ("source_record_ids", "0::integer"),
    ("is_pmb", "false::boolean"),
    ("source_count", "0::integer"),
    ("row_origin", "'base'::text"),
)


def _qualified(relation: CompactAddressRelation) -> str:
    return compact_identifier(relation.schema_name) + "." + compact_identifier(relation.table_name)


async def _relation_columns(connection: Any, relation_sql: str, column_names: Sequence[str]) -> frozenset[str]:
    rows = await connection.fetch(
        "SELECT attname FROM pg_catalog.pg_attribute "
        "WHERE attrelid = to_regclass($1::text) AND attnum > 0 AND NOT attisdropped AND attname = ANY($2::text[])",
        relation_sql,
        list(column_names),
    )
    return frozenset(str(row["attname"]) for row in rows if "attname" in row)


def _optional_column_expr(
    alias: str,
    col: str,
    default_sql: str,
    available: frozenset[str],
    *,
    fallback_alias: str | None = None,
    fallback_available: frozenset[str] = frozenset(),
) -> str:
    if col == "source_record_ids":
        src = alias if col in available else (fallback_alias if fallback_alias and col in fallback_available else None)
        if src:
            return (
                f"COALESCE(cardinality({src}.{col}), 0)::integer AS srid_count, "
                f"{src}.{col}::text[] AS source_record_ids"
            )
        return "0::integer AS srid_count, NULL::text[] AS source_record_ids"
    if col in {"first_line", "second_line", "formatted_address"} and fallback_alias and col in fallback_available:
        primary_expr = f"NULLIF({alias}.{col}, '')" if col in available else "NULL::text"
        return f"COALESCE({primary_expr}, {fallback_alias}.{col}, '')::text AS {col}"
    src = alias if col in available else (fallback_alias if fallback_alias and col in fallback_available else None)
    if src is None:
        return f"{default_sql} AS {col}"
    if col == "source_count":
        return f"COALESCE({src}.{col}, 0)::integer AS {col}"
    if col == "is_pmb":
        return f"COALESCE({src}.{col}, false)::boolean AS {col}"
    return f"{src}.{col} AS {col}"


def _select_optional_columns(
    alias: str,
    available: frozenset[str],
    pairs: Sequence[tuple[str, str]],
    *,
    fallback_alias: str | None = None,
    fallback_available: frozenset[str] = frozenset(),
) -> str:
    return ", ".join(
        _optional_column_expr(
            alias,
            col,
            default_sql,
            available,
            fallback_alias=fallback_alias,
            fallback_available=fallback_available,
        )
        for col, default_sql in pairs
    )


_CANDIDATE_SELECT_COLUMNS: tuple[str, ...] = (
    "c.npi",
    "c.premise_key::text AS premise_key",
    "c.address_key::text AS address_key",
    "c.location_key",
    "c.entity_type",
    "c.type",
    "c.address_precision",
    "c.first_line",
    "c.second_line",
    "c.formatted_address",
    "c.confidence_score",
    "c.effective_score",
    "c.source_count",
    "c.distinct_payer_count",
    "c.distinct_fhir_payer_count",
    "c.srid_count",
    "c.ak_srid_count",
    "c.is_pmb",
    "c.is_inferred_npi",
    "c.has_conflicting_premise",
    "c.is_visible_eligible",
)


def _effective_npi_expr(available: frozenset[str]) -> tuple[str, str, str]:
    if "inferred_npi" in available:
        return "COALESCE(a.npi, a.inferred_npi)", "(a.npi IS NULL)", "COALESCE(a.npi, a.inferred_npi) IS NOT NULL"
    return "a.npi", "false::boolean", "a.npi IS NOT NULL"


def _base_source_arms(
    base_rel: str,
    base_cols: frozenset[str],
    *,
    custom_shadow_sql: str,
    candidate_sites_relation: str = "candidate_sites",
) -> list[str]:
    base_opt = _select_optional_columns("a", base_cols, _OPTIONAL_TEXT_COLUMNS)
    base_score = "a.confidence_score" if "confidence_score" in base_cols else "NULL::smallint AS confidence_score"
    base_origin_filter = " AND COALESCE(a.row_origin, 'base') <> 'network_custom'" if "row_origin" in base_cols else ""
    eff_npi, is_inferred_expr, npi_where = _effective_npi_expr(base_cols)
    return [
        (
            f"SELECT {eff_npi} AS npi, a.premise_key, a.address_key, a.location_key, a.type, a.address_precision, "
            f"{base_score}, {is_inferred_expr} AS is_inferred_npi, {base_opt} "
            f"FROM ONLY {base_rel} AS a "
            f"JOIN {candidate_sites_relation} AS cs ON cs.npi = {eff_npi} AND cs.premise_key = a.premise_key "
            f"WHERE {npi_where} AND a.premise_key IS NOT NULL AND a.address_key IS NOT NULL "
            f"AND a.type IN {_SERVICE_TYPES_SQL}{base_origin_filter}{custom_shadow_sql}"
        )
    ]


def _custom_source_arms(
    custom_rel: str,
    base_rel: str,
    custom_cols: frozenset[str],
    base_cols: frozenset[str],
    *,
    candidate_sites_relation: str = "candidate_sites",
) -> list[str]:
    custom_opt = _select_optional_columns(
        "a", custom_cols, _OPTIONAL_TEXT_COLUMNS, fallback_alias="sb", fallback_available=base_cols
    )
    eff_premise = (
        "COALESCE(a.premise_key, sb.premise_key)"
        if "premise_key" in custom_cols and "premise_key" in base_cols
        else "a.premise_key"
        if "premise_key" in custom_cols
        else "sb.premise_key"
    )
    eff_score = (
        "COALESCE(a.confidence_score, sb.confidence_score)"
        if "confidence_score" in custom_cols and "confidence_score" in base_cols
        else "a.confidence_score"
        if "confidence_score" in custom_cols
        else "sb.confidence_score"
        if "confidence_score" in base_cols
        else "NULL::smallint"
    )
    sb_origin_guard = " AND COALESCE(sb.row_origin, 'base') <> 'network_custom'" if "row_origin" in base_cols else ""
    eff_npi, is_inferred_expr, npi_where = _effective_npi_expr(custom_cols)
    return [
        (
            f"SELECT {eff_npi} AS npi, {eff_premise} AS premise_key, a.address_key, a.location_key, "
            f"a.type, a.address_precision, {eff_score} AS confidence_score, {is_inferred_expr} AS is_inferred_npi, "
            f"{custom_opt} "
            f"FROM ONLY {custom_rel} AS a "
            f"LEFT JOIN ONLY {base_rel} AS sb ON sb.location_key = a.location_key{sb_origin_guard} "
            f"JOIN {candidate_sites_relation} AS cs ON cs.npi = {eff_npi} AND cs.premise_key = {eff_premise} "
            f"WHERE {npi_where} AND {eff_premise} IS NOT NULL "
            f"AND a.address_key IS NOT NULL AND a.type IN {_SERVICE_TYPES_SQL}"
        )
    ]


def _effective_address_source_sql(
    layout: CompactNetworkLayout,
    base_cols: frozenset[str],
    custom_cols: frozenset[str],
    *,
    candidate_sites_relation: str = "candidate_sites",
) -> str:
    """Select public base + custom address columns for candidate sites with custom shadowing base."""
    base_rel = _qualified(layout.base)
    if layout.custom is None:
        arms = _base_source_arms(
            base_rel, base_cols, custom_shadow_sql="", candidate_sites_relation=candidate_sites_relation
        )
    else:
        custom_rel = _qualified(layout.custom)
        shadow_sql = f" AND NOT EXISTS (SELECT 1 FROM ONLY {custom_rel} AS c WHERE c.location_key = a.location_key)"
        arms = [
            *_base_source_arms(
                base_rel, base_cols, custom_shadow_sql=shadow_sql, candidate_sites_relation=candidate_sites_relation
            ),
            *_custom_source_arms(
                custom_rel, base_rel, custom_cols, base_cols, candidate_sites_relation=candidate_sites_relation
            ),
        ]
    if len(arms) == 1:
        return arms[0]
    return " UNION ALL ".join(f"({arm})" for arm in arms)


def _inline_loo_visible_serving_cte_sql(
    staged_table: str,
    base_where: str,
    loo_plan: Any,
    layout: CompactNetworkLayout,
    *,
    has_carried_loo: bool,
) -> tuple[str, str]:
    from process.network_geo_search_loo import (
        _loo_address_join_sql,
        _loo_lateral_subquery_sql,
        _parent_nets_cte_and_all_ids,
        score_address_rows,
    )

    has_priority = bool(loo_plan.fallback_networks_by_parent)
    parent_values_sql, all_ids_sql = _parent_nets_cte_and_all_ids(
        loo_plan.direct_networks_by_parent,
        fallback_networks_by_parent=loo_plan.fallback_networks_by_parent if has_priority else None,
    )
    parent_cte_hdr = (
        "parent_nets(parent_key, net_ids, match_priority)" if has_priority else "parent_nets(parent_key, net_ids)"
    )
    lateral_sql = _loo_lateral_subquery_sql(
        loo_plan.credit_table, has_inline_logits=loo_plan.has_inline_logits, has_priority_column=has_priority
    )
    address_join_sql = _loo_address_join_sql(score_address_rows(layout), all_ids_sql, uses_carried_loo=has_carried_loo)
    distinct_payer_expr = "g._loo_distinct_payer_count" if has_carried_loo else "NULL::integer"
    return (
        f"{parent_cte_hdr} AS (\n    VALUES {parent_values_sql}\n),\n",
        f"""visible_serving AS MATERIALIZED (
    SELECT g.location_key, g.npi, g.{OFFICE_STAGED_PREMISE_COLUMN} AS premise_key, g.address_key,
           COALESCE(loo.max_score, g.max_network_score)::smallint AS effective_score,
           g.source_count, {distinct_payer_expr} AS staged_distinct_payer_count
      FROM ONLY {staged_table} AS g
      {address_join_sql}
      LEFT JOIN LATERAL {lateral_sql} AS loo ON a.location_key IS NOT NULL
     WHERE {base_where}
       AND COALESCE(loo.max_score, g.max_network_score) >= {OFFICE_KEY_MIN_SCORE}
)""",
    )


def _visible_serving_cte_sql(
    staged_table: str,
    *,
    loo_scores_table: str | None,
    loo_plan: Any,
    layout: CompactNetworkLayout,
    has_carried_loo: bool,
) -> tuple[str, str]:
    """Build CTEs producing visible >=45 network_geo_search rows with exact effective LOO max_network_score."""
    base_where = (
        "g.npi IS NOT NULL "
        "AND g.address_key IS NOT NULL "
        f"AND g.{OFFICE_STAGED_PREMISE_COLUMN} IS NOT NULL "
        "AND g.lat IS NOT NULL AND g.long IS NOT NULL "
        "AND g.type IN ('primary','secondary','practice','site') "
        "AND LOWER(BTRIM(COALESCE(g.address_precision, 'street'))) = 'street'"
    )
    if loo_scores_table is not None:
        return (
            "",
            f"""visible_serving AS MATERIALIZED (
    SELECT g.location_key, g.npi, g.{OFFICE_STAGED_PREMISE_COLUMN} AS premise_key, g.address_key,
           COALESCE(lo.max_network_score, g.max_network_score)::smallint AS effective_score,
           g.source_count, g._loo_distinct_payer_count AS staged_distinct_payer_count
      FROM ONLY {staged_table} AS g
      LEFT JOIN {loo_scores_table} AS lo ON lo.location_key = g.location_key
     WHERE {base_where}
       AND COALESCE(lo.max_network_score, g.max_network_score) >= {OFFICE_KEY_MIN_SCORE}
)""",
        )
    if loo_plan is not None:
        return _inline_loo_visible_serving_cte_sql(
            staged_table, base_where, loo_plan, layout, has_carried_loo=has_carried_loo
        )
    distinct_payer_expr = "g._loo_distinct_payer_count" if has_carried_loo else "NULL::integer"
    return (
        "",
        f"""visible_serving AS MATERIALIZED (
    SELECT g.location_key, g.npi, g.{OFFICE_STAGED_PREMISE_COLUMN} AS premise_key, g.address_key,
           g.max_network_score::smallint AS effective_score,
           g.source_count, {distinct_payer_expr} AS staged_distinct_payer_count
      FROM ONLY {staged_table} AS g
     WHERE {base_where}
       AND g.max_network_score >= {OFFICE_KEY_MIN_SCORE}
)""",
    )


async def _populate_unmapped_shared_identities(
    connection: Any, schema_name: str, office_map: str, staged_table: str
) -> None:
    """Record unmerged (npi, address_key) pairs on multiple physical rows via parallel CTAS before expansion."""
    unmapped_rel = _stage_rel(schema_name, _OFFICE_UNMAPPED_TABLE)
    await connection.execute(f"DROP TABLE IF EXISTS {unmapped_rel}")
    await connection.execute(
        f"""CREATE UNLOGGED TABLE {unmapped_rel} WITH (autovacuum_enabled = false) AS
SELECT g.npi, g.address_key
  FROM ONLY {staged_table} AS g
 WHERE g.npi IS NOT NULL
   AND g.address_key IS NOT NULL
 GROUP BY g.npi, g.address_key
HAVING min(g.location_key COLLATE "C") <> max(g.location_key COLLATE "C")"""
    )
    await connection.execute(
        f"""INSERT INTO {office_map} (npi, address_key, office_key, office_location_keys)
SELECT npi, address_key, address_key, NULL::text[]
  FROM {unmapped_rel}
ON CONFLICT (npi, address_key) DO NOTHING"""
    )
    await connection.execute(f"DROP TABLE IF EXISTS {unmapped_rel}")


async def _expand_office_location_keys(connection: Any, schema_name: str, office_map: str, staged_table: str) -> None:
    """Expand office_location_keys via parallel CTAS before updating the small office_map table."""
    expanded_rel = _stage_rel(schema_name, _OFFICE_EXPANDED_TABLE)
    await connection.execute(f"DROP TABLE IF EXISTS {expanded_rel}")
    await connection.execute(
        f"""CREATE UNLOGGED TABLE {expanded_rel} WITH (autovacuum_enabled = false) AS
SELECT om.npi,
       om.office_key,
       array_agg(DISTINCT g.location_key ORDER BY g.location_key) AS all_location_keys
  FROM {office_map} AS om
  JOIN ONLY {staged_table} AS g
    ON g.npi = om.npi
   AND g.address_key = om.address_key
 GROUP BY om.npi, om.office_key"""
    )
    await connection.execute(f"ANALYZE {expanded_rel}")
    await connection.execute(
        f"""UPDATE {office_map} AS om
   SET office_location_keys = ex.all_location_keys
  FROM {expanded_rel} AS ex
 WHERE om.npi = ex.npi
   AND om.office_key = ex.office_key"""
    )
    await connection.execute(f"DROP TABLE IF EXISTS {expanded_rel}")


async def _validate_office_map(connection: Any, office_map: str, staged_table: str) -> None:
    """Verify cluster symmetry, >=2 physical members, and exact physical-row completeness against staged_table."""
    bad_cluster = await fetch_parallel_val(
        connection,
        f"""SELECT EXISTS (
            SELECT 1
              FROM {office_map}
             GROUP BY npi, office_key
            HAVING bool_or(office_location_keys IS NULL)
                OR min(office_location_keys) <> max(office_location_keys)
                OR bool_or(cardinality(office_location_keys) < 2)
                OR (bool_or(address_key <> office_key) AND count(*) < 2)
        )""",
    )
    if bad_cluster:
        raise ValueError("Network geo search office_map cluster symmetry invariant failed")
    incomplete_member = await fetch_parallel_val(
        connection,
        f"""SELECT COALESCE(
            bool_or(
                om.office_location_keys IS NULL
                OR NOT (g.location_key = ANY(om.office_location_keys))
            ),
            false
        )
          FROM ONLY {staged_table} AS g
          JOIN {office_map} AS om
            ON om.npi = g.npi
           AND om.address_key = g.address_key""",
    )
    if incomplete_member:
        raise ValueError("Network geo search office_map physical location_key completeness invariant failed")


def _effective_conflict_probe_sql(
    layout: CompactNetworkLayout,
    base_cols: frozenset[str],
    custom_cols: frozenset[str],
    *,
    candidate_aks_relation: str = "candidate_aks",
) -> str:
    """Scan all premises in the full pinned address source for candidate_aks (catching out-of-projection conflicts)."""
    base_rel = _qualified(layout.base)
    base_origin = " AND COALESCE(a.row_origin, 'base') <> 'network_custom'" if "row_origin" in base_cols else ""
    shadow = (
        f" AND NOT EXISTS (SELECT 1 FROM ONLY {_qualified(layout.custom)} AS c WHERE c.location_key = a.location_key)"
        if layout.custom is not None
        else ""
    )
    common_base = f"a.type IN {_SERVICE_TYPES_SQL}{base_origin}{shadow}"
    base_npi, _, base_npi_where = _effective_npi_expr(base_cols)
    arms = [
        f"SELECT {base_npi} AS npi, a.address_key, a.premise_key FROM ONLY {base_rel} AS a "
        f"JOIN {candidate_aks_relation} AS ca ON ca.npi = {base_npi} AND ca.address_key = a.address_key "
        f"WHERE {base_npi_where} AND {common_base}"
    ]
    if layout.custom is not None:
        custom_rel = _qualified(layout.custom)
        sb_origin = " AND COALESCE(sb.row_origin, 'base') <> 'network_custom'" if "row_origin" in base_cols else ""
        eff_premise = (
            "COALESCE(a.premise_key, sb.premise_key)"
            if "premise_key" in custom_cols and "premise_key" in base_cols
            else "a.premise_key"
            if "premise_key" in custom_cols
            else "sb.premise_key"
        )
        custom_npi, _, custom_npi_where = _effective_npi_expr(custom_cols)
        arms.append(
            f"SELECT {custom_npi} AS npi, a.address_key, {eff_premise} AS premise_key "
            f"FROM ONLY {custom_rel} AS a "
            f"LEFT JOIN ONLY {base_rel} AS sb ON sb.location_key = a.location_key{sb_origin} "
            f"JOIN {candidate_aks_relation} AS ca ON ca.npi = {custom_npi} AND ca.address_key = a.address_key "
            f"WHERE {custom_npi_where} AND a.type IN {_SERVICE_TYPES_SQL}"
        )
    return " UNION ALL ".join(f"({arm})" for arm in arms)


def _office_candidates_projection_sql(
    *,
    site_source_relation: str,
    conflicts_relation: str,
    eligible_relation: str,
    candidate_sites_relation: str,
) -> str:
    return f"""ak_srid_counts AS (
    SELECT s.npi, s.premise_key, s.address_key,
           COUNT(DISTINCT u.srid)::integer AS ak_srid_count
      FROM {site_source_relation} AS s
      JOIN {eligible_relation} AS ev ON ev.location_key = s.location_key
     CROSS JOIN LATERAL unnest(COALESCE(s.source_record_ids, ARRAY[]::text[])) AS u(srid)
     WHERE NOT s.is_inferred_npi
       AND u.srid <> ''
     GROUP BY s.npi, s.premise_key, s.address_key
)
SELECT s.npi, s.premise_key, s.address_key, s.location_key, s.entity_type, s.type,
       s.address_precision, s.first_line, s.second_line, s.formatted_address,
       s.confidence_score::smallint AS confidence_score,
       v.effective_score::smallint AS effective_score,
       COALESCE(v.source_count, s.source_count, 0)::integer AS source_count,
       COALESCE(v.staged_distinct_payer_count, s.distinct_payer_count, 0)::integer AS distinct_payer_count,
       s.distinct_fhir_payer_count, s.srid_count,
       COALESCE(asc_cnt.ak_srid_count, s.srid_count, 0)::integer AS ak_srid_count,
       s.is_pmb, s.is_inferred_npi,
       (ck.npi IS NOT NULL) AS has_conflicting_premise,
       (v.location_key IS NOT NULL AND NOT s.is_inferred_npi) AS is_visible_eligible
  FROM {site_source_relation} AS s
  JOIN {candidate_sites_relation} AS cs ON cs.npi = s.npi AND cs.premise_key = s.premise_key
  LEFT JOIN ak_srid_counts AS asc_cnt
    ON asc_cnt.npi = s.npi AND asc_cnt.premise_key = s.premise_key AND asc_cnt.address_key = s.address_key
  LEFT JOIN {conflicts_relation} AS ck ON ck.npi = s.npi AND ck.address_key = s.address_key
  LEFT JOIN {eligible_relation} AS v ON v.location_key = s.location_key
 ORDER BY s.npi, s.premise_key, s.address_key, s.location_key"""


@dataclass(frozen=True, slots=True)
class _CandidatePlanContext:
    schema_name: str
    staged_table: str
    candidates: str
    layout: CompactNetworkLayout
    base_cols: frozenset[str]
    custom_cols: frozenset[str]
    loo_scores_table: str | None
    loo_plan: Any
    has_carried_loo: bool


def _stage_rel(schema_name: str, table_name: str) -> str:
    return compact_identifier(schema_name) + "." + compact_identifier(table_name)


async def _materialize_office_visible_and_sites(
    connection: Any,
    ctx: _CandidatePlanContext,
    relation_by_stage: Mapping[str, str],
) -> str | None:
    """Materialize visible serving rows and multi-address raw sites; return raw_sites relation or None if empty."""
    prefix_cte, visible_cte = _visible_serving_cte_sql(
        ctx.staged_table,
        loo_scores_table=ctx.loo_scores_table,
        loo_plan=ctx.loo_plan,
        layout=ctx.layout,
        has_carried_loo=ctx.has_carried_loo,
    )
    visible_rel = relation_by_stage[_OFFICE_VISIBLE_TABLE]
    raw_sites_rel = relation_by_stage[_OFFICE_RAW_SITES_TABLE]
    await connection.execute(
        f"CREATE UNLOGGED TABLE {visible_rel} WITH (autovacuum_enabled = false) AS "
        f"WITH {prefix_cte}{visible_cte} SELECT * FROM visible_serving"
    )
    await connection.execute(f"ANALYZE {visible_rel}")
    await connection.execute(
        f"""CREATE UNLOGGED TABLE {raw_sites_rel} WITH (autovacuum_enabled = false) AS
SELECT npi, premise_key
  FROM {visible_rel}
 GROUP BY npi, premise_key
HAVING min(address_key::text COLLATE "C") <> max(address_key::text COLLATE "C")"""
    )
    if await connection.fetchval(f"SELECT 1 FROM {raw_sites_rel} LIMIT 1") is None:
        return None
    await connection.execute(f"ANALYZE {raw_sites_rel}")
    return raw_sites_rel


async def _materialize_office_source_stages(
    connection: Any,
    ctx: _CandidatePlanContext,
    relation_by_stage: Mapping[str, str],
) -> None:
    """Populate analyzed site_rows, candidate address keys, and global premise conflicts."""
    raw_sites_rel = relation_by_stage[_OFFICE_RAW_SITES_TABLE]
    site_rows_rel = relation_by_stage[_OFFICE_SITE_ROWS_TABLE]
    cand_aks_rel = relation_by_stage[_OFFICE_CAND_AKS_TABLE]
    conflicts_rel = relation_by_stage[_OFFICE_CONFLICTS_TABLE]
    source_sql = _effective_address_source_sql(
        ctx.layout, ctx.base_cols, ctx.custom_cols, candidate_sites_relation=raw_sites_rel
    )
    conflict_probe_sql = _effective_conflict_probe_sql(
        ctx.layout, ctx.base_cols, ctx.custom_cols, candidate_aks_relation=cand_aks_rel
    )
    await connection.execute(f"CREATE UNLOGGED TABLE {site_rows_rel} WITH (autovacuum_enabled = false) AS {source_sql}")
    await connection.execute(f"ANALYZE {site_rows_rel}")
    await connection.execute(
        f"CREATE UNLOGGED TABLE {cand_aks_rel} WITH (autovacuum_enabled = false) AS "
        f"SELECT DISTINCT npi, address_key FROM {site_rows_rel}"
    )
    await connection.execute(f"ANALYZE {cand_aks_rel}")
    await connection.execute(
        f"""CREATE UNLOGGED TABLE {conflicts_rel} WITH (autovacuum_enabled = false) AS
SELECT npi, address_key
  FROM (
      SELECT g.npi, g.address_key, g.{OFFICE_STAGED_PREMISE_COLUMN} AS premise_key
        FROM ONLY {ctx.staged_table} AS g
        JOIN {cand_aks_rel} AS ca ON ca.npi = g.npi AND ca.address_key = g.address_key
       WHERE g.npi IS NOT NULL AND g.address_key IS NOT NULL
      UNION ALL
      {conflict_probe_sql}
  ) AS ak_premises
 GROUP BY npi, address_key
HAVING bool_or(premise_key IS NULL)
    OR min(premise_key::text COLLATE "C") <> max(premise_key::text COLLATE "C")"""
    )
    await connection.execute(f"ANALYZE {conflicts_rel}")


async def _materialize_eligible_and_candidate_sites(
    connection: Any, relation_by_stage: Mapping[str, str]
) -> tuple[str, str]:
    """Materialize analyzed eligible_visible and multi-address candidate_sites tables for projection."""
    eligible_rel = relation_by_stage[_OFFICE_ELIGIBLE_TABLE]
    cand_sites_rel = relation_by_stage[_OFFICE_CAND_SITES_TABLE]
    visible_rel = relation_by_stage[_OFFICE_VISIBLE_TABLE]
    raw_sites_rel = relation_by_stage[_OFFICE_RAW_SITES_TABLE]
    conflicts_rel = relation_by_stage[_OFFICE_CONFLICTS_TABLE]
    await connection.execute(
        f"""CREATE UNLOGGED TABLE {eligible_rel} WITH (autovacuum_enabled = false) AS
SELECT v.*
  FROM {visible_rel} AS v
  JOIN {raw_sites_rel} AS rcs ON rcs.npi = v.npi AND rcs.premise_key = v.premise_key
 WHERE NOT EXISTS (
     SELECT 1 FROM {conflicts_rel} AS ck WHERE ck.npi = v.npi AND ck.address_key = v.address_key
 )"""
    )
    await connection.execute(f"ANALYZE {eligible_rel}")
    await connection.execute(
        f"""CREATE UNLOGGED TABLE {cand_sites_rel} WITH (autovacuum_enabled = false) AS
SELECT npi, premise_key
  FROM {eligible_rel}
 GROUP BY npi, premise_key
HAVING min(address_key::text COLLATE "C") <> max(address_key::text COLLATE "C")"""
    )
    await connection.execute(f"ANALYZE {cand_sites_rel}")
    return eligible_rel, cand_sites_rel


async def _stage_and_plan_office_candidates(connection: Any, ctx: _CandidatePlanContext) -> None:
    from process.network_geo_search_parallel import build_settings_scope
    from process.network_phase_transactions import commit_phase

    relation_by_stage = {name: _stage_rel(ctx.schema_name, name) for name in _OFFICE_INTERMEDIATE_TABLES}
    drop_intermediates_sql = "DROP TABLE IF EXISTS " + ", ".join(relation_by_stage.values())
    no_nestloop = (("enable_nestloop", "off"),)
    await connection.execute(drop_intermediates_sql)
    has_candidates = False
    async with build_settings_scope(connection, extra_settings=no_nestloop):
        if await _materialize_office_visible_and_sites(connection, ctx, relation_by_stage) is not None:
            await _materialize_office_source_stages(connection, ctx, relation_by_stage)
            eligible_rel, cand_sites_rel = await _materialize_eligible_and_candidate_sites(
                connection, relation_by_stage
            )
            projection_sql = _office_candidates_projection_sql(
                site_source_relation=relation_by_stage[_OFFICE_SITE_ROWS_TABLE],
                conflicts_relation=relation_by_stage[_OFFICE_CONFLICTS_TABLE],
                eligible_relation=eligible_rel,
                candidate_sites_relation=cand_sites_rel,
            )
            await connection.execute(
                f"CREATE UNLOGGED TABLE {ctx.candidates} WITH (autovacuum_enabled = false) AS WITH {projection_sql}"
            )
            has_candidates = True
        # Drop all intermediate stages before commit_phase so rollback can never strand or resurrect them.
        await connection.execute(drop_intermediates_sql)
    # Release AccessShareLock on the pinned address heap before indexing candidates and running Rust planning.
    await commit_phase(connection)
    if not has_candidates:
        return
    async with build_settings_scope(connection):
        await connection.execute(f"CREATE INDEX ON {ctx.candidates} (npi, premise_key, address_key, location_key)")
        await connection.execute(f"ANALYZE {ctx.candidates}")
    await stream_plan_office_map_from_candidates(
        connection,
        schema_name=ctx.schema_name,
        office_map_table_name=OFFICE_MAP_TABLE,
        candidates_relation=ctx.candidates,
        projection_name="network_geo_search",
        candidate_columns=_CANDIDATE_SELECT_COLUMNS,
    )
    await connection.execute(f"DROP TABLE IF EXISTS {ctx.candidates}")


async def build_network_geo_office_map(
    connection: Any,
    schema_name: str,
    staged_table: str,
    layout: CompactNetworkLayout,
    *,
    loo_scores_table: str | None,
    loo_plan: Any,
    has_carried_loo: bool,
    has_staged_premise_key: bool,
) -> str:
    """Build unlogged sparse office_map table for network_geo_search using Rust planning + binary COPY."""
    from process.network_geo_search_parallel import build_settings_scope

    office_map = _stage_rel(schema_name, OFFICE_MAP_TABLE)
    candidates = _stage_rel(schema_name, OFFICE_CANDIDATES_TABLE)
    await connection.execute(f"DROP TABLE IF EXISTS {office_map}, {candidates}")
    await connection.execute(create_office_map_table_sql(office_map))
    col_probe_names = ("premise_key", "inferred_npi", "confidence_score", *(col for col, _ in _OPTIONAL_TEXT_COLUMNS))
    base_cols = await _relation_columns(connection, _qualified(layout.base), col_probe_names)
    custom_cols = (
        await _relation_columns(connection, _qualified(layout.custom), col_probe_names)
        if layout.custom is not None
        else frozenset()
    )
    if has_staged_premise_key and {"premise_key", "first_line", "second_line"} <= base_cols:
        plan_ctx = _CandidatePlanContext(
            schema_name,
            staged_table,
            candidates,
            layout,
            base_cols,
            custom_cols,
            loo_scores_table,
            loo_plan,
            has_carried_loo,
        )
        await _stage_and_plan_office_candidates(connection, plan_ctx)
    no_nestloop = (("enable_nestloop", "off"),)
    async with build_settings_scope(connection, extra_settings=no_nestloop):
        await connection.execute(f"CREATE UNIQUE INDEX ON {office_map} (npi, address_key)")
        await _populate_unmapped_shared_identities(connection, schema_name, office_map, staged_table)
        await connection.execute(f"ANALYZE {office_map}")
        await _expand_office_location_keys(connection, schema_name, office_map, staged_table)
        await connection.execute(f"ANALYZE {office_map}")
        await _validate_office_map(connection, office_map, staged_table)
    return office_map


def office_map_select_expressions(office_map_table: str | None) -> Mapping[str, str]:
    """Return SELECT expressions for office_key, shares_office, and office_location_keys."""
    if not office_map_table:
        return {
            OFFICE_KEY_COLUMN: "g.address_key::uuid AS office_key",
            SHARES_OFFICE_COLUMN: "false::boolean AS shares_office",
            OFFICE_LOCATION_KEYS_COLUMN: "NULL::text[] AS office_location_keys",
        }
    return {
        OFFICE_KEY_COLUMN: "COALESCE(om.office_key, g.address_key)::uuid AS office_key",
        SHARES_OFFICE_COLUMN: "(om.npi IS NOT NULL)::boolean AS shares_office",
        OFFICE_LOCATION_KEYS_COLUMN: "om.office_location_keys::text[] AS office_location_keys",
    }


async def has_validated_geo_search_office_columns(connection: Any, schema_name: str) -> bool:
    """Verify via O(1) catalog metadata that network_geo_search enforces non-null office_key invariants."""
    relation = compact_identifier(schema_name) + "." + compact_identifier("network_geo_search")
    rows = await connection.fetch(
        "SELECT attname, attnotnull FROM pg_catalog.pg_attribute "
        "WHERE attrelid = to_regclass($1::text) AND attnum > 0 AND NOT attisdropped "
        "AND attname = ANY($2::text[])",
        relation,
        list(OFFICE_KEY_COLUMNS),
    )
    not_null_by_col = {str(row["attname"]): bool(row["attnotnull"]) for row in rows if "attname" in row}
    if not (set(OFFICE_KEY_COLUMNS) <= set(not_null_by_col) and not_null_by_col.get(SHARES_OFFICE_COLUMN)):
        return False
    if not_null_by_col.get(OFFICE_KEY_COLUMN):
        return True
    has_check = await connection.fetchval(
        "SELECT EXISTS ("
        "SELECT 1 FROM pg_catalog.pg_constraint "
        "WHERE conrelid = to_regclass($1::text) AND contype = 'c' AND convalidated "
        "AND pg_catalog.pg_get_constraintdef(oid) ~ 'address_key IS NULL.*office_key IS NOT NULL'"
        ")",
        relation,
    )
    return bool(has_check)

# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Leave-one-payer-out (LOO) per-network address confidence scoring for network_geo_search."""

from __future__ import annotations

import json
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace

from process.network_compact_layout import CompactAddressRelation, CompactNetworkLayout, compact_identifier
from process.network_phase_transactions import commit_phase_delta, disable_coordinator_timeouts, with_build_settings

_DEFAULT_MIN_ADDRESS_SCORE = 45
_NPI_GENERATION_KEY = (
    "CASE WHEN origin_lineage_id IS NOT NULL AND origin_generation IS NOT NULL AND published_at IS NOT NULL THEN "
    "jsonb_build_object("
    "'origin_lineage_id', origin_lineage_id::text, "
    "'origin_generation', origin_generation, "
    "'published_at', published_at::text) END"
)


@dataclass(frozen=True, slots=True)
class _GeoSearchEnrichmentInputs:
    npi_table: str | None = None
    npi_taxonomy_table: str | None = None
    nucc_table: str | None = None
    npi_generation_table: str | None = None
    zcta_table: str | None = None

    @property
    def has_provider_facts(self) -> bool:
        """True when NPI, taxonomy, and NUCC source tables are all available."""
        return bool(self.npi_table and self.npi_taxonomy_table and self.nucc_table)


def _qualified(relation: CompactAddressRelation) -> str:
    return compact_identifier(relation.schema_name) + "." + compact_identifier(relation.table_name)


def score_address_rows(layout: CompactNetworkLayout) -> str:
    """Prefer a custom office's fitted weights. Legacy offices retain their base credit lookup."""
    from process.network_compact_layout import with_optional_address_columns

    base = _qualified(layout.base)
    if layout.custom is None:
        return f"ONLY {base}"
    columns = (
        "location_key",
        "npi",
        "inferred_npi",
        "type",
        "address_source_mask",
        "global_logit",
        "building_key",
        "distinct_payer_count",
        "payer_positive_logits",
    )
    fields = ",".join(columns)
    base_rows = with_optional_address_columns(f"SELECT {fields} FROM ONLY {base}", columns)
    custom_rows = with_optional_address_columns(
        f"SELECT {fields} FROM ONLY {_qualified(layout.custom)} WHERE payer_positive_logits IS NOT NULL", columns
    )
    return f"""(WITH weighted_custom AS NOT MATERIALIZED ({custom_rows})
        SELECT * FROM weighted_custom
        UNION ALL SELECT b.* FROM ({base_rows}) b
        WHERE NOT EXISTS(SELECT FROM weighted_custom c WHERE c.location_key=b.location_key))"""


def _sql_text_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _loo_score_expr(credit_alias: str = "c", *, has_inline_logits: bool = False) -> str:
    row_anchor_fallback = (
        "(COALESCE(a.address_source_mask, 0) & 20) <> 0 "
        "OR (LOWER(COALESCE(a.type, '')) = 'primary' AND (COALESCE(a.address_source_mask, 0) & 1) <> 0)"
    )
    if has_inline_logits:
        is_anchored_expr = (
            f"COALESCE((a.payer_positive_logits->>'_anchored')::double precision <> 0, ({row_anchor_fallback}))"
        )
        zero_ev_penalty = (
            "CASE WHEN a.payer_positive_logits @> '{\"_complete_debit\": 1}'::jsonb THEN 0.0 "
            f"WHEN COALESCE(a.distinct_payer_count, 0) <= 1 AND NOT ({is_anchored_expr}) THEN 1.50 ELSE 0.0 END"
        )
    else:
        is_anchored_expr = f"({row_anchor_fallback})"
        zero_ev_penalty = (
            f"CASE WHEN COALESCE(a.distinct_payer_count, 0) <= 1 AND NOT ({is_anchored_expr}) THEN 1.50 ELSE 0.0 END"
        )
    if has_inline_logits:
        base_loo_logit = (
            "CASE WHEN a.payer_positive_logits ? '_raw_logit' "
            "THEN LEAST(a.global_logit, "
            f"(a.payer_positive_logits->>'_raw_logit')::double precision - {credit_alias}.pos_logit - {zero_ev_penalty}) "
            f"ELSE a.global_logit - {credit_alias}.pos_logit - {zero_ev_penalty} END"
        )
        loo_logit = (
            f"CASE WHEN a.payer_positive_logits->>'_suite_pivotal_parent' = {credit_alias}.parent_key "
            f"THEN LEAST(({base_loo_logit}), -0.2412::double precision) "
            f"ELSE ({base_loo_logit}) END"
        )
    else:
        loo_logit = f"a.global_logit - {credit_alias}.pos_logit - {zero_ev_penalty}"
    return f"FLOOR(100.0 / (1.0 + exp(-GREATEST(-15.0, LEAST(15.0, {loo_logit})))) + 0.5)::int"


def _loo_credit_rows_sql(credit_table: str | None, *, has_inline_logits: bool) -> str:
    """Build UNION ALL arms supplying per-parent positive logits from inline JSONB or legacy credit table."""
    arms = []
    if has_inline_logits:
        arms.append(
            "SELECT key AS parent_key, value::double precision AS pos_logit "
            "FROM jsonb_each_text(a.payer_positive_logits) WHERE left(key, 1) <> '_'"
        )
    if credit_table:
        legacy_only = " AND a.payer_positive_logits IS NULL" if has_inline_logits else ""
        arms.append(
            f"SELECT parent_key, pos_logit::double precision AS pos_logit FROM {credit_table} legacy "
            "WHERE legacy.npi = COALESCE(a.npi, a.inferred_npi) AND legacy.building_key = a.building_key" + legacy_only
        )
    return " UNION ALL ".join(arms)


def _unmatched_score_sql() -> str:
    return (
        "CASE WHEN jsonb_typeof(a.payer_positive_logits) = 'object' "
        "AND a.payer_positive_logits ? '_unmatched_score' THEN "
        "CASE WHEN jsonb_typeof(a.payer_positive_logits->'_unmatched_score') = 'number' "
        "AND (a.payer_positive_logits->>'_unmatched_score') ~ '^[0-9]{1,3}$' THEN "
        "CASE WHEN (a.payer_positive_logits->>'_unmatched_score')::int <= 100 THEN "
        "CASE WHEN LOWER(COALESCE(g.address_precision, '')) = 'unknown' THEN 0::smallint "
        "WHEN LOWER(COALESCE(g.address_precision, '')) = 'city_zip' "
        "THEN LEAST(10, (a.payer_positive_logits->>'_unmatched_score')::int)::smallint "
        "ELSE (a.payer_positive_logits->>'_unmatched_score')::int::smallint END "
        "ELSE 0::smallint END ELSE 0::smallint END ELSE NULL::smallint END"
    )


def _parent_nets_cte_sql(parent_values_sql: str, *, has_priority: bool) -> str:
    hdr = "parent_nets(parent_key, net_ids, match_priority)" if has_priority else "parent_nets(parent_key, net_ids)"
    if parent_values_sql:
        return f"{hdr} AS (\n        VALUES {parent_values_sql}\n    )"
    empty_cols = "NULL::text, ARRAY[]::integer[], 0::integer" if has_priority else "NULL::text, ARRAY[]::integer[]"
    return f"{hdr} AS (\n        SELECT {empty_cols} WHERE FALSE\n    )"


def _inline_unmatched_clauses(has_inline_logits: bool) -> tuple[str, str, str, str]:
    if not has_inline_logits:
        return (
            "",
            "LEAST(100, GREATEST(0, COALESCE(g.confidence_score, 0)::int))::smallint",
            "unnest(g.canonical_network_ids) WITH ORDINALITY AS u(network_id, ord)",
            "WHERE EXISTS (SELECT 1 FROM matched)",
        )
    return (
        f", unmatched_meta AS (SELECT LEAST(100, GREATEST(0, COALESCE(g.confidence_score, 0)::int))::smallint AS base_fb, {_unmatched_score_sql()} AS unmatched_clamped)",
        "LEAST(um.base_fb, COALESCE(um.unmatched_clamped, um.base_fb))",
        "unmatched_meta AS um CROSS JOIN unnest(g.canonical_network_ids) WITH ORDINALITY AS u(network_id, ord)",
        "WHERE EXISTS (SELECT 1 FROM matched) OR (um.unmatched_clamped IS NOT NULL AND um.unmatched_clamped < um.base_fb)",
    )


def _loo_lateral_subquery_sql(
    credit_table: str | None,
    *,
    has_inline_logits: bool = False,
    has_priority_column: bool = False,
) -> str:
    """Render the per-office lateral LOO score aggregation subquery with single-pass score evaluation."""
    loo_score_sql = _loo_score_expr("c", has_inline_logits=has_inline_logits)
    credit_rows_sql = _loo_credit_rows_sql(credit_table, has_inline_logits=has_inline_logits)
    priority_col = "pn.match_priority" if has_priority_column else "0"
    order_clause = (
        "ORDER BY m.match_priority ASC, cardinality(m.net_ids) ASC, m.loo_score ASC"
        if has_priority_column
        else "ORDER BY cardinality(m.net_ids) ASC, m.loo_score ASC"
    )
    unmatched_cte, fallback_expr, from_clause, where_clause = _inline_unmatched_clauses(has_inline_logits)
    return f"""(
        WITH matched AS MATERIALIZED (
            SELECT pn.net_ids, {priority_col} AS match_priority,
                LEAST(COALESCE(g.confidence_score, 100), LEAST(100, GREATEST(0, CASE
                    WHEN LOWER(COALESCE(g.address_precision, '')) = 'unknown' THEN 0
                    WHEN LOWER(COALESCE(g.address_precision, '')) = 'city_zip' THEN LEAST(10, {loo_score_sql})
                    ELSE {loo_score_sql} END)))::smallint AS loo_score
              FROM ({credit_rows_sql}) AS c
              JOIN parent_nets AS pn ON pn.parent_key = c.parent_key
             WHERE g.canonical_network_ids && pn.net_ids
        ){unmatched_cte}
        SELECT array_agg(sc.score ORDER BY sc.ord) AS scores, MAX(sc.score)::smallint AS max_score
          FROM (
            SELECT u.ord, COALESCE(
                (SELECT m.loo_score FROM matched AS m WHERE u.network_id = ANY(m.net_ids) {order_clause} LIMIT 1),
                {fallback_expr}
            ) AS score
              FROM {from_clause}
             {where_clause}
            OFFSET 0
          ) AS sc
         HAVING COUNT(*) > 0
    )"""


def _parent_nets_cte_and_all_ids(
    networks_by_parent: Mapping[str, Sequence[int]],
    *,
    fallback_networks_by_parent: Mapping[str, Sequence[int]] | None = None,
) -> tuple[str, str]:
    parent_rows: list[str] = []
    all_ids: list[int] = []
    for priority, mapping in ((0, networks_by_parent), (1, fallback_networks_by_parent or {})):
        for parent_key in sorted(mapping):
            ids = sorted({int(nid) for nid in mapping[parent_key]})
            if not ids:
                continue
            all_ids.extend(ids)
            id_list = ",".join(str(nid) for nid in ids)
            suffix = f", {priority}" if fallback_networks_by_parent is not None else ""
            parent_rows.append(f"({_sql_text_literal(parent_key)}::text, ARRAY[{id_list}]::integer[]{suffix})")
    all_ids_sorted = ",".join(str(nid) for nid in sorted(set(all_ids)))
    return ", ".join(parent_rows), f"ARRAY[{all_ids_sorted}]::integer[]"


def network_loo_scores_update_sql(
    qualified_table: str,
    base_address_table: str,
    credit_table: str | None,
    network_parent_map_cte: str,
    *,
    has_inline_logits: bool = False,
    address_rows: str | None = None,
) -> str:
    """Apply exact O(1) per-network leave-one-payer-out scores from persisted credits.

    For each ``network_id`` in ``canonical_network_ids`` whose corporate parent has a
    persisted ``pos_logit`` in ``npi_building_payer_credit``, subtracts that parent's
    positive vote (plus ``-1.50`` when removing it leaves zero corroboration/anchors)
    so no payer corroborates its own directory listings.
    """
    lateral_sql = _loo_lateral_subquery_sql(credit_table, has_inline_logits=has_inline_logits)
    match_predicate = (
        "((am.all_ids IS NOT NULL AND g.canonical_network_ids && am.all_ids) "
        "OR (jsonb_typeof(a.payer_positive_logits) = 'object' AND a.payer_positive_logits ? '_unmatched_score'))"
        if has_inline_logits
        else "g.canonical_network_ids && am.all_ids"
    )
    return f"""
    WITH {network_parent_map_cte},
    parent_nets AS MATERIALIZED (
        SELECT parent_key, array_agg(DISTINCT network_id ORDER BY network_id) AS net_ids
          FROM network_parent_map
         GROUP BY parent_key
    ),
    all_mapped AS MATERIALIZED (
        SELECT array_agg(DISTINCT network_id ORDER BY network_id) AS all_ids
          FROM network_parent_map
    ),
    per_row AS (
        SELECT g.location_key, loo.scores, loo.max_score
          FROM {qualified_table} AS g
          CROSS JOIN all_mapped AS am
          JOIN {address_rows or f"ONLY {base_address_table}"} AS a ON a.location_key = g.location_key
          CROSS JOIN LATERAL {lateral_sql} AS loo
         WHERE {match_predicate}
           AND a.global_logit IS NOT NULL
           AND a.building_key IS NOT NULL
    )
    UPDATE {qualified_table} AS g
       SET network_scores = p.scores,
           max_network_score = p.max_score
      FROM per_row AS p
     WHERE g.location_key = p.location_key;
    """


def _enrichment_ctes_and_joins(
    enrichment: _GeoSearchEnrichmentInputs | None,
) -> tuple[list[str], list[str], dict[str, str]]:
    ctes: list[str] = []
    joins: list[str] = []
    expr_by_col = {
        "entity_type_code": "NULL::integer AS entity_type_code",
        "primary_taxonomy_array": "NULL::integer[] AS primary_taxonomy_array",
        "npi_exists": "false AS npi_exists",
        "zip5_valid": "true AS zip5_valid",
    }
    if enrichment is None:
        return ctes, joins, expr_by_col
    if enrichment.has_provider_facts:
        ctes.append(
            f"""_primary_tax AS (
        SELECT t.npi,
               array_agg(DISTINCT n.int_code ORDER BY n.int_code) FILTER (WHERE n.int_code IS NOT NULL) AS int_codes
          FROM {enrichment.npi_taxonomy_table} AS t
          JOIN {enrichment.nucc_table} AS n ON n.code = t.healthcare_provider_taxonomy_code
         WHERE UPPER(COALESCE(t.healthcare_provider_primary_taxonomy_switch, '')) = 'Y'
           AND t.healthcare_provider_taxonomy_code IS NOT NULL
         GROUP BY t.npi
    )"""
        )
        joins.append(f"LEFT JOIN {enrichment.npi_table} AS _npi ON _npi.npi = g.npi")
        joins.append("LEFT JOIN _primary_tax AS _pt ON _pt.npi = g.npi")
        expr_by_col["entity_type_code"] = "_npi.entity_type_code AS entity_type_code"
        expr_by_col["primary_taxonomy_array"] = "_pt.int_codes AS primary_taxonomy_array"
        expr_by_col["npi_exists"] = "(_npi.npi IS NOT NULL) AS npi_exists"
    if enrichment.zcta_table:
        ctes.append(
            f"""_zcta AS MATERIALIZED (
        SELECT DISTINCT CAST(zcta5ce AS text) AS zcta5ce
          FROM {enrichment.zcta_table}
         WHERE zcta5ce IS NOT NULL
    )"""
        )
        joins.append("LEFT JOIN _zcta ON _zcta.zcta5ce = g.zip5")
        expr_by_col["zip5_valid"] = "(g.zip5 IS NULL OR _zcta.zcta5ce IS NOT NULL) AS zip5_valid"
    return ctes, joins, expr_by_col


def _loo_column_expr(
    col: str,
    enrichment_exprs: Mapping[str, str],
    office_lookup: Mapping[str, str],
) -> str:
    if col == "max_network_score":
        return "COALESCE(loo.max_score, g.max_network_score) AS max_network_score"
    if col == "network_scores":
        return "COALESCE(loo.scores, g.network_scores) AS network_scores"
    if col in office_lookup:
        return office_lookup[col]
    if col in enrichment_exprs:
        return enrichment_exprs[col]
    return f"g.{compact_identifier(col)}"


def _loo_geo_select_expressions(
    columns: Sequence[str],
    enrichment_exprs: Mapping[str, str],
    *,
    office_exprs: Mapping[str, str] | None = None,
) -> str:
    """Build the ordered SELECT expression list for inline-LOO geo-search inserts."""
    office_lookup = office_exprs or {}
    return ",\n        ".join(_loo_column_expr(col, enrichment_exprs, office_lookup) for col in columns)


def _loo_address_join_sql(
    base_address_table: str, all_ids_sql: str, *, uses_carried_loo: bool, has_inline_logits: bool = False
) -> str:
    """Build the LEFT JOIN clause supplying score-provenance address columns for inline LOO."""
    from process.network_geo_search_parallel import carried_score_lateral_sql

    if uses_carried_loo:
        return carried_score_lateral_sql(all_ids_sql, has_inline_logits=has_inline_logits)
    addr_src = (
        base_address_table if base_address_table.lstrip().startswith(("(", "ONLY ")) else f"ONLY {base_address_table}"
    )
    match_pred = (
        f"(g.canonical_network_ids && {all_ids_sql} "
        "OR (jsonb_typeof(a.payer_positive_logits) = 'object' AND a.payer_positive_logits ? '_unmatched_score'))"
        if has_inline_logits
        else f"g.canonical_network_ids && {all_ids_sql}"
    )
    return (
        f"LEFT JOIN {addr_src} AS a ON a.location_key = g.location_key "
        f"AND a.global_logit IS NOT NULL AND a.building_key IS NOT NULL AND {match_pred}"
    )


def _render_loo_geo_insert_sql(
    target_table: str,
    staged_table: str,
    base_address_table: str,
    columns: Sequence[str],
    plan: _LooScorePlan,
    enrichment: _GeoSearchEnrichmentInputs | None = None,
    *,
    uses_carried_loo: bool = False,
    office_map_table: str | None = None,
) -> str:
    """Render the ordered inline-LOO geo-search INSERT for a resolved score plan."""
    from process.network_geo_search_office import office_map_select_expressions

    has_priority = bool(plan.fallback_networks_by_parent)
    parent_values_sql, all_ids_sql = _parent_nets_cte_and_all_ids(
        plan.direct_networks_by_parent,
        fallback_networks_by_parent=plan.fallback_networks_by_parent if has_priority else None,
    )
    lateral_sql = _loo_lateral_subquery_sql(
        plan.credit_table,
        has_inline_logits=plan.has_inline_logits,
        has_priority_column=has_priority,
    )
    enrichment_ctes, enrichment_joins, enrichment_exprs = _enrichment_ctes_and_joins(enrichment)
    office_exprs = office_map_select_expressions(office_map_table)
    col_list = ",".join(compact_identifier(col) for col in columns)
    select_list = _loo_geo_select_expressions(columns, enrichment_exprs, office_exprs=office_exprs)
    cte_blocks = [_parent_nets_cte_sql(parent_values_sql, has_priority=has_priority), *enrichment_ctes]
    address_join_sql = _loo_address_join_sql(
        base_address_table,
        all_ids_sql,
        uses_carried_loo=uses_carried_loo,
        has_inline_logits=plan.has_inline_logits,
    )
    office_join = (
        f"\n      LEFT JOIN {office_map_table} AS om ON om.npi = g.npi AND om.address_key = g.address_key"
        if office_map_table
        else ""
    )
    join_suffix = ("\n      " + "\n      ".join(enrichment_joins)) if enrichment_joins else ""
    return f"""
    WITH {", ".join(cte_blocks)}
    INSERT INTO {target_table} ({col_list})
    SELECT
        {select_list}
      FROM {staged_table} AS g
      {address_join_sql}
      LEFT JOIN LATERAL {lateral_sql} AS loo ON a.location_key IS NOT NULL{office_join}{join_suffix}
     ORDER BY (COALESCE(loo.max_score, g.max_network_score) >= {_DEFAULT_MIN_ADDRESS_SCORE}) DESC,
              public.ST_GeoHash(g.geo::public.geometry) COLLATE "C", g.location_key COLLATE "C"
    """


def network_loo_geo_insert_sql(
    target_table: str,
    staged_table: str,
    base_address_table: str,
    credit_table: str | None,
    columns: Sequence[str],
    networks_by_parent: Mapping[str, Sequence[int]],
    *,
    has_inline_logits: bool = False,
    enrichment: _GeoSearchEnrichmentInputs | None = None,
) -> str:
    """Build score-and-GeoHash-ordered INSERT into ``network_geo_search`` with inline LOO scores."""
    plan = _LooScorePlan(
        credit_table=credit_table,
        direct_networks_by_parent=networks_by_parent,
        fallback_networks_by_parent={},
        has_inline_logits=has_inline_logits,
    )
    return _render_loo_geo_insert_sql(target_table, staged_table, base_address_table, columns, plan, enrichment)


def _unique_schemas(*names: str | None) -> tuple[str, ...]:
    unique_schema_names: list[str] = []
    for name in names:
        if name and name not in unique_schema_names:
            unique_schema_names.append(name)
    return tuple(unique_schema_names)


async def _resolve_selectable_relation(connection, schemas: Sequence[str], table_name: str) -> str | None:
    for schema_name in schemas:
        can_read = bool(
            await connection.fetchval(
                """
                SELECT EXISTS (
                    SELECT 1
                      FROM pg_catalog.pg_namespace AS n
                      JOIN pg_catalog.pg_class AS c ON c.relnamespace = n.oid
                     WHERE n.nspname = $1::text
                       AND c.relname = $2::text
                       AND has_schema_privilege(current_user, n.oid, 'USAGE')
                       AND has_table_privilege(current_user, c.oid, 'SELECT')
                )
                """,
                schema_name,
                table_name,
            )
        )
        if can_read:
            return f"{compact_identifier(schema_name)}.{compact_identifier(table_name)}"
    return None


def _clone_alias_query_sql(
    source_stats_table: str,
    *,
    has_version: bool,
    target_scoring_version: int | None,
    exclude_scoring_version: int | None,
) -> tuple[str, tuple[int, ...]]:
    """Build channel-preferred clone alias SQL (FHIR precedes MRF before filtering NULL)."""
    where_clause = ""
    params: tuple[int, ...] = ()
    if has_version and target_scoring_version is not None:
        where_clause = " WHERE scoring_version = $1"
        params = (int(target_scoring_version),)
    elif has_version and exclude_scoring_version is not None:
        where_clause = " WHERE COALESCE(scoring_version, 0) <> $1"
        params = (int(exclude_scoring_version),)
    query_sql = f"""
        SELECT parent_key, canonical_parent_key
          FROM (
            SELECT DISTINCT ON (parent_key) parent_key, canonical_parent_key
              FROM {source_stats_table}{where_clause}
             ORDER BY parent_key, (channel = 'f') DESC, channel ASC
          ) AS preferred
         WHERE canonical_parent_key IS NOT NULL
           AND canonical_parent_key <> parent_key
    """
    return query_sql, params


async def _fetch_source_stats_column_flags(connection, source_stats_table: str) -> tuple[bool, bool]:
    """Return ``(has_canonical_parent_key, has_scoring_version)`` for a stats table."""
    stat_cols = await connection.fetchrow(
        """
        SELECT
            bool_or(attname = 'canonical_parent_key') AS has_canonical,
            bool_or(attname = 'scoring_version') AS has_version
          FROM pg_catalog.pg_attribute
         WHERE attrelid = to_regclass($1::text)
           AND attname IN ('canonical_parent_key', 'scoring_version')
           AND attnum > 0
           AND NOT attisdropped
        """,
        source_stats_table,
    )
    if not stat_cols:
        return False, False
    return bool(stat_cols["has_canonical"]), bool(stat_cols["has_version"])


async def _load_clone_alias_map(
    connection,
    source_stats_table: str | None,
    *,
    target_scoring_version: int | None = None,
    exclude_scoring_version: int | None = None,
) -> dict[str, str]:
    """Load channel-preferred clone parent aliases from payer corroboration stats."""
    if not source_stats_table:
        return {}
    has_canonical, has_version = await _fetch_source_stats_column_flags(connection, source_stats_table)
    if not has_canonical:
        return {}
    query_sql, params = _clone_alias_query_sql(
        source_stats_table,
        has_version=has_version,
        target_scoring_version=target_scoring_version,
        exclude_scoring_version=exclude_scoring_version,
    )
    alias_rows = await connection.fetch(query_sql, *params)
    return {str(alias_row["parent_key"]): str(alias_row["canonical_parent_key"]) for alias_row in alias_rows}


async def _load_layered_clone_alias_details(
    connection,
    source_stats_table: str | None,
    *,
    has_inline_logits: bool,
) -> tuple[dict[str, str], dict[str, str], dict[str, str]]:
    """Return ``(v9_authoritative, legacy_resolved, legacy_raw)`` clone parent alias maps."""
    from process.address_corroboration_scoring import SCORING_VERSION

    if not source_stats_table:
        return {}, {}, {}
    if not has_inline_logits:
        return await _load_clone_alias_map(connection, source_stats_table), {}, {}
    has_canonical, has_version = await _fetch_source_stats_column_flags(connection, source_stats_table)
    if not has_canonical:
        return {}, {}, {}
    if not has_version:
        return await _load_clone_alias_map(connection, source_stats_table), {}, {}
    preferred_rows = await connection.fetch(
        f"""
        SELECT DISTINCT ON (parent_key)
               parent_key,
               canonical_parent_key,
               scoring_version
          FROM {source_stats_table}
         ORDER BY parent_key,
                  (scoring_version = $1) DESC NULLS LAST,
                  (channel = 'f') DESC,
                  channel ASC,
                  scoring_version DESC NULLS LAST
        """,
        int(SCORING_VERSION),
    )
    v9_aliases_by_parent: dict[str, str] = {}
    legacy_raw_by_parent: dict[str, str] = {}
    for preferred_row in preferred_rows:
        parent_key = str(preferred_row["parent_key"])
        canonical = (
            str(preferred_row["canonical_parent_key"]) if preferred_row["canonical_parent_key"] is not None else None
        )
        if not canonical or canonical == parent_key:
            continue
        if preferred_row["scoring_version"] == SCORING_VERSION:
            v9_aliases_by_parent[parent_key] = canonical
        else:
            legacy_raw_by_parent[parent_key] = canonical
    legacy_fallback_by_parent: dict[str, str] = {}
    for src, dst in legacy_raw_by_parent.items():
        resolved = v9_aliases_by_parent.get(dst, dst)
        if resolved != src:
            legacy_fallback_by_parent[src] = resolved
    return v9_aliases_by_parent, legacy_fallback_by_parent, legacy_raw_by_parent


async def _load_layered_clone_alias_maps(
    connection,
    source_stats_table: str | None,
    *,
    has_inline_logits: bool,
) -> tuple[dict[str, str], dict[str, str]]:
    """Return ``(authoritative_aliases, legacy_fallback_aliases)`` for per-row mixed-generation LOO."""
    v9_aliases, legacy_resolved, _ = await _load_layered_clone_alias_details(
        connection, source_stats_table, has_inline_logits=has_inline_logits
    )
    return v9_aliases, legacy_resolved


async def _resolve_heap_clone_alias_map(
    connection,
    source_stats_table: str | None,
    relations: Sequence[str],
    *,
    has_inline_logits: bool,
) -> dict[str, str]:
    """Return merged authoritative and active legacy clone parent aliases."""
    _ = relations
    authoritative_by_parent, legacy_fallback_by_parent = await _load_layered_clone_alias_maps(
        connection,
        source_stats_table,
        has_inline_logits=has_inline_logits,
    )
    return {**legacy_fallback_by_parent, **authoritative_by_parent}


async def _has_canonical_api_base_column(connection, source_table: str) -> bool:
    """Return True when ``source_table`` has an active ``canonical_api_base`` column."""
    return bool(
        await connection.fetchval(
            """
            SELECT EXISTS (
                SELECT 1 FROM pg_attribute
                 WHERE attrelid = to_regclass($1)
                   AND attname = 'canonical_api_base'
                   AND NOT attisdropped
            )
            """,
            source_table,
        )
    )


async def _load_network_parent_candidates(
    connection,
    binding_table: str,
    source_table: str,
    *,
    clone_alias_by_parent: Mapping[str, str] | None = None,
) -> tuple[dict[int, str], dict[int, str]]:
    """Load canonical and distinct legacy ``api_base`` parent keys per active network."""
    from process.address_corroboration_scoring import (
        _UNICODE_WS_CHARS,
        _UNICODE_WS_SQL,
        normalize_payer_parent_key,
    )

    has_canonical_base = await _has_canonical_api_base_column(connection, source_table)
    api_base_expr = (
        f"COALESCE(NULLIF(BTRIM(s.canonical_api_base, {_UNICODE_WS_SQL}), ''), s.api_base)"
        if has_canonical_base
        else "s.api_base"
    )
    binding_rows = await connection.fetch(
        f"""
        SELECT DISTINCT ON (b.network_id)
            b.network_id,
            b.source_id,
            s.org_name,
            {api_base_expr} AS api_base,
            s.api_base AS raw_api_base
          FROM {binding_table} AS b
          LEFT JOIN {source_table} AS s ON s.source_id = b.source_id
         WHERE NOT COALESCE(b.archived, false)
           AND b.network_id IS NOT NULL
         ORDER BY b.network_id, b.created_at DESC NULLS LAST, b.source_id
        """
    )
    alias_lookup = clone_alias_by_parent or {}
    parent_by_network: dict[int, str] = {}
    legacy_parent_by_network: dict[int, str] = {}
    for binding_row in binding_rows:
        org_name = (binding_row["org_name"] or "").strip(_UNICODE_WS_CHARS)
        label = org_name or binding_row["source_id"]
        network_id = int(binding_row["network_id"])
        parent_key = normalize_payer_parent_key(label, binding_row["api_base"], None)
        if parent_key:
            parent_by_network[network_id] = alias_lookup.get(parent_key, parent_key)
        if has_canonical_base:
            legacy_key = normalize_payer_parent_key(label, binding_row["raw_api_base"], None)
            if legacy_key and legacy_key != parent_key:
                legacy_parent_by_network[network_id] = alias_lookup.get(legacy_key, legacy_key)
    return parent_by_network, legacy_parent_by_network


async def _load_network_parent_map(
    connection,
    binding_table: str,
    source_table: str,
    *,
    clone_alias_by_parent: Mapping[str, str] | None = None,
) -> dict[int, str]:
    parent_by_network, _legacy = await _load_network_parent_candidates(
        connection,
        binding_table,
        source_table,
        clone_alias_by_parent=clone_alias_by_parent,
    )
    return parent_by_network


@dataclass(frozen=True, slots=True)
class _LooScorePlan:
    credit_table: str | None
    direct_networks_by_parent: dict[str, tuple[int, ...]]
    fallback_networks_by_parent: dict[str, tuple[int, ...]]
    has_inline_logits: bool


def _merge_network_parent_groups(
    direct_by_parent: Mapping[str, tuple[int, ...]],
    fallback_by_parent: Mapping[str, tuple[int, ...]],
) -> dict[str, tuple[int, ...]]:
    merged_ids_by_parent: dict[str, set[int]] = {}
    for mapping in (direct_by_parent, fallback_by_parent):
        for parent_key, ids in mapping.items():
            merged_ids_by_parent.setdefault(parent_key, set()).update(ids)
    return {parent_key: tuple(sorted(ids)) for parent_key, ids in sorted(merged_ids_by_parent.items()) if ids}


def _split_direct_and_fallback_networks(
    direct_parent_by_net: Mapping[int, str],
    legacy_fallback_aliases: Mapping[str, str],
    *,
    legacy_raw_aliases: Mapping[str, str] | None = None,
    raw_parent_by_net: Mapping[int, str] | None = None,
    legacy_parent_by_net: Mapping[int, str] | None = None,
    authoritative_aliases: Mapping[str, str] | None = None,
) -> tuple[dict[str, tuple[int, ...]], dict[str, tuple[int, ...]]]:
    direct_ids_by_parent: dict[str, list[int]] = {}
    fallback_ids_by_parent: dict[str, list[int]] = {}
    raw_legacy = legacy_raw_aliases or {}
    authoritative_alias_map = authoritative_aliases or {}
    for network_id, parent_key in direct_parent_by_net.items():
        direct_ids_by_parent.setdefault(parent_key, []).append(network_id)
        fallback_keys: set[str] = set()
        raw_parent = raw_parent_by_net.get(network_id) if raw_parent_by_net else parent_key
        legacy_parent = legacy_parent_by_net.get(network_id) if legacy_parent_by_net else None
        for probe_key in (parent_key, raw_parent, legacy_parent):
            if not probe_key:
                continue
            if probe_key != parent_key:
                fallback_keys.add(probe_key)
            for alias_map in (authoritative_alias_map, legacy_fallback_aliases, raw_legacy):
                alias_target = alias_map.get(probe_key)
                if alias_target and alias_target != parent_key:
                    fallback_keys.add(alias_target)
        for fallback_key in fallback_keys:
            fallback_ids_by_parent.setdefault(fallback_key, []).append(network_id)
    direct_by_parent = {
        parent_key: tuple(sorted(set(ids))) for parent_key, ids in sorted(direct_ids_by_parent.items()) if ids
    }
    fallback_by_parent = {
        parent_key: tuple(sorted(set(ids))) for parent_key, ids in sorted(fallback_ids_by_parent.items()) if ids
    }
    return direct_by_parent, fallback_by_parent


async def _probe_loo_address_heap_shape(
    connection,
    base_relation: CompactAddressRelation | None,
    custom_relation: CompactAddressRelation | None,
) -> tuple[bool, bool]:
    """Inspect pinned address heap catalog columns for LOO scoring and inline-logit support."""
    relations = [_qualified(heap) for heap in (base_relation, custom_relation) if heap is not None]
    shape = await connection.fetchrow(
        """SELECT bool_or(has_scores) AS scored, bool_or(has_logits) AS inline
           FROM (
             SELECT count(*) FILTER (WHERE attname IN ('global_logit', 'building_key'))=2 AS has_scores,
                    bool_or(attname='payer_positive_logits' AND atttypid='jsonb'::regtype) AS has_logits
             FROM pg_attribute WHERE attrelid IN (SELECT to_regclass(name) FROM unnest($1::text[]) AS names(name))
               AND attnum>0 AND NOT attisdropped GROUP BY attrelid
           ) heaps""",
        relations,
    )
    return bool(shape["scored"]), bool(shape["inline"])


async def _resolve_loo_score_plan(
    connection,
    base_relation: CompactAddressRelation,
    *,
    custom_relation: CompactAddressRelation | None = None,
    control_schema: str | None = None,
    pre_plan_hook=None,
) -> _LooScorePlan | None:
    is_scored, has_inline_logits = await _probe_loo_address_heap_shape(connection, base_relation, custom_relation)
    if pre_plan_hook is not None:
        await pre_plan_hook()
    if not is_scored:
        return None
    base_candidates = _unique_schemas(base_relation.schema_name, "mrf")
    binding_candidates = _unique_schemas(control_schema, "registry", base_relation.schema_name)
    credit_table = await _resolve_selectable_relation(connection, base_candidates, "npi_building_payer_credit")
    source_table = await _resolve_selectable_relation(connection, base_candidates, "provider_directory_source")
    source_stats_table = await _resolve_selectable_relation(
        connection, base_candidates, "address_corroboration_source_stats"
    )
    binding_table = await _resolve_selectable_relation(connection, binding_candidates, "registry_network_binding")
    if not (source_table and binding_table and (has_inline_logits or credit_table)):
        return _LooScorePlan(credit_table, {}, {}, True) if has_inline_logits else None
    if not has_inline_logits and not await connection.fetchval(f"SELECT EXISTS (SELECT 1 FROM {credit_table})"):
        return None
    authoritative_aliases, legacy_fallback_aliases, legacy_raw_aliases = await _load_layered_clone_alias_details(
        connection, source_stats_table, has_inline_logits=has_inline_logits
    )
    raw_parent_by_net, legacy_parent_by_net = await _load_network_parent_candidates(
        connection, binding_table, source_table
    )
    if not raw_parent_by_net:
        return _LooScorePlan(credit_table, {}, {}, True) if has_inline_logits else None
    direct_parent_by_net = {
        net_id: authoritative_aliases.get(parent_key, parent_key) for net_id, parent_key in raw_parent_by_net.items()
    }
    direct_by_parent, fallback_by_parent = _split_direct_and_fallback_networks(
        direct_parent_by_net,
        legacy_fallback_aliases,
        legacy_raw_aliases=legacy_raw_aliases,
        raw_parent_by_net=raw_parent_by_net,
        legacy_parent_by_net=legacy_parent_by_net,
        authoritative_aliases=authoritative_aliases,
    )
    if direct_by_parent or has_inline_logits:
        return _LooScorePlan(credit_table, direct_by_parent, fallback_by_parent, has_inline_logits)
    return None


async def resolve_loo_score_inputs(
    connection,
    base_relation: CompactAddressRelation,
    *,
    custom_relation: CompactAddressRelation | None = None,
    control_schema: str | None = None,
) -> tuple[str | None, dict[str, tuple[int, ...]], bool] | None:
    """Resolve selectable credit and binding inputs for inline LOO scoring."""
    plan = await _resolve_loo_score_plan(
        connection,
        base_relation,
        custom_relation=custom_relation,
        control_schema=control_schema,
    )
    if plan is None:
        return None
    merged_networks = _merge_network_parent_groups(plan.direct_networks_by_parent, plan.fallback_networks_by_parent)
    if merged_networks or plan.has_inline_logits:
        return (plan.credit_table, merged_networks, plan.has_inline_logits)
    return None


async def _resolve_enrichment_inputs(connection, base_relation: CompactAddressRelation) -> _GeoSearchEnrichmentInputs:
    base_candidates = _unique_schemas(base_relation.schema_name, "mrf")
    npi_table = await _resolve_selectable_relation(connection, base_candidates, "npi")
    npi_taxonomy_table = await _resolve_selectable_relation(connection, base_candidates, "npi_taxonomy")
    nucc_table = await _resolve_selectable_relation(connection, base_candidates, "nucc_taxonomy")
    npi_generation_table = await _resolve_selectable_relation(connection, base_candidates, "npi_result_generation")
    if npi_table:
        has_entity_type = bool(
            await connection.fetchval(
                """
                SELECT EXISTS (
                    SELECT 1 FROM pg_catalog.pg_attribute
                     WHERE attrelid = to_regclass($1::text)
                       AND attname = 'entity_type_code'
                       AND attnum > 0 AND NOT attisdropped
                )
                """,
                npi_table,
            )
        )
        if not has_entity_type:
            npi_table = None
    if nucc_table:
        has_int_code = bool(
            await connection.fetchval(
                """
                SELECT EXISTS (
                    SELECT 1 FROM pg_catalog.pg_attribute
                     WHERE attrelid = to_regclass($1::text)
                       AND attname = 'int_code'
                       AND attnum > 0 AND NOT attisdropped
                )
                """,
                nucc_table,
            )
        )
        if not has_int_code:
            nucc_table = None
    zcta_table = await _resolve_selectable_relation(
        connection, _unique_schemas(base_relation.schema_name, "tiger"), "zcta5"
    )
    if zcta_table and not await connection.fetchval(f"SELECT EXISTS (SELECT 1 FROM {zcta_table})"):
        zcta_table = None
    return _GeoSearchEnrichmentInputs(
        npi_table=npi_table,
        npi_taxonomy_table=npi_taxonomy_table,
        nucc_table=nucc_table,
        npi_generation_table=npi_generation_table,
        zcta_table=zcta_table,
    )


async def _read_npi_generation_key(connection, npi_generation_table: str | None) -> dict[str, object] | None:
    if not npi_generation_table:
        return None
    raw = await connection.fetchval(f"SELECT ({_NPI_GENERATION_KEY})::text FROM {npi_generation_table} LIMIT 1")
    if not raw:
        return None
    parsed = json.loads(raw)
    if (
        type(parsed) is dict
        and set(parsed) == {"origin_lineage_id", "origin_generation", "published_at"}
        and type(parsed["origin_lineage_id"]) is str
        and type(parsed["origin_generation"]) is int
        and type(parsed["published_at"]) is str
    ):
        return parsed
    return None


def _plain_geo_insert_sql(
    target_table: str,
    staged_table: str,
    staged_columns: Sequence[str],
    extra_columns: Sequence[str],
    enrichment: _GeoSearchEnrichmentInputs,
) -> str:
    enrichment_ctes, enrichment_joins, enrichment_exprs = _enrichment_ctes_and_joins(enrichment)
    all_columns = (*staged_columns, *extra_columns)
    col_list = ",".join(compact_identifier(col) for col in all_columns)
    select_exprs = [
        enrichment_exprs[col] if col in enrichment_exprs else f"g.{compact_identifier(col)}" for col in all_columns
    ]
    cte_prefix = f"WITH {', '.join(enrichment_ctes)}\n    " if enrichment_ctes else ""
    join_suffix = ("\n      " + "\n      ".join(enrichment_joins)) if enrichment_joins else ""
    return f"""
    {cte_prefix}INSERT INTO {target_table} ({col_list})
    SELECT
        {",\n        ".join(select_exprs)}
      FROM {staged_table} AS g{join_suffix}
     ORDER BY (g.max_network_score >= {_DEFAULT_MIN_ADDRESS_SCORE}) DESC,
              public.ST_GeoHash(g.geo::public.geometry) COLLATE "C", g.location_key COLLATE "C"
    """


async def _materialize_npi_enrichment_table(
    connection,
    schema_name: str | None,
    enrichment: _GeoSearchEnrichmentInputs,
    *,
    npi_filter_table: str | None = None,
) -> tuple[str | None, dict[str, object] | None]:
    """Materialize NPI and primary-taxonomy facts once into an unlogged scratch table before CTAS."""
    if not (enrichment.has_provider_facts and schema_name):
        return None, None
    from process.network_geo_search_parallel import (
        NPI_ENRICHMENT_TABLE,
        build_settings_scope,
        render_npi_enrichment_table_sql,
    )
    from process.network_phase_transactions import commit_phase_delta, disable_coordinator_timeouts
    from process.registry_network_import_progress import log_substep_elapsed

    enrichment_table = compact_identifier(schema_name) + "." + compact_identifier(NPI_ENRICHMENT_TABLE)
    started = time.monotonic()
    await connection.execute(f"DROP TABLE IF EXISTS {enrichment_table}")
    if await commit_phase_delta(connection):
        # Lock NPI inputs before any SELECT fixes the fresh REPEATABLE READ snapshot.
        lock_tables = [enrichment.npi_table, enrichment.npi_taxonomy_table, enrichment.nucc_table]
        if enrichment.npi_generation_table:
            lock_tables.append(enrichment.npi_generation_table)
        locked_sql = ", ".join(table for table in lock_tables if table)
        await connection.execute(f"LOCK TABLE {locked_sql} IN ACCESS SHARE MODE")
        await disable_coordinator_timeouts(connection)
    from process.network_ctid_waves import heap_page_count

    is_small_filter = bool(npi_filter_table and await heap_page_count(connection, npi_filter_table) <= 4096)
    extra_settings = (
        (("work_mem", "1GB"), ("hash_mem_multiplier", "4.0"), ("enable_nestloop", "on"))
        if is_small_filter
        else (("work_mem", "1GB"), ("hash_mem_multiplier", "4.0"))
    )
    async with build_settings_scope(connection, extra_settings=extra_settings):
        await connection.execute(
            render_npi_enrichment_table_sql(enrichment_table, enrichment, npi_filter_table=npi_filter_table)
        )
        await connection.execute(f"ANALYZE {enrichment_table}")
    # Capture generation keys in the same REPEATABLE READ snapshot that materialized the facts.
    npi_input_during = await _read_npi_generation_key(connection, enrichment.npi_generation_table)
    from process.network_geo_search_parallel import record_snapshot_ref_generations

    await record_snapshot_ref_generations(connection)
    log_substep_elapsed("geo_npi_enrichment", time.monotonic() - started)
    if await commit_phase_delta(connection):
        await disable_coordinator_timeouts(connection)
    return enrichment_table, npi_input_during


async def _confirm_ctas_zcta_enrichment(
    connection, enrichment: _GeoSearchEnrichmentInputs
) -> _GeoSearchEnrichmentInputs:
    """Re-verify ZCTA availability inside the active CTAS snapshot before joining against it."""
    if not enrichment.zcta_table:
        return enrichment
    from process.network_geo_search_parallel import record_snapshot_ref_generations

    is_readable = bool(
        await connection.fetchval(
            "SELECT to_regclass($1::text) IS NOT NULL "
            "AND COALESCE(has_table_privilege(to_regclass($1::text), 'SELECT'), false)",
            enrichment.zcta_table,
        )
    )
    if not is_readable:
        await record_snapshot_ref_generations(connection)
        return replace(enrichment, zcta_table=None)
    has_zcta_rows = bool(await connection.fetchval(f"SELECT EXISTS (SELECT 1 FROM {enrichment.zcta_table})"))
    await record_snapshot_ref_generations(connection)
    return enrichment if has_zcta_rows else replace(enrichment, zcta_table=None)


async def _drop_geo_ctas_scratch_tables(connection, scratch_tables: Sequence[str | None]) -> None:
    """Drop dead unlogged CTAS scratch tables and commit phase so buffers are reclaimed before ALTER TABLE."""
    from process.network_phase_transactions import commit_phase_delta, disable_coordinator_timeouts

    drop_tables = [table for table in scratch_tables if table]
    if not drop_tables:
        return
    await connection.execute("DROP TABLE IF EXISTS " + ", ".join(drop_tables))
    if await commit_phase_delta(connection):
        await disable_coordinator_timeouts(connection)


def _geo_ctas_lock_tables(spec: _GeoTargetCopySpec, ctas_enrichment, npi_enrichment_table: str | None) -> list[str]:
    lock_tables = [
        spec.staged_table,
        spec.loo_scores_table,
        spec.office_map_table,
        npi_enrichment_table,
        ctas_enrichment.zcta_table if ctas_enrichment else None,
        ctas_enrichment.npi_table if (ctas_enrichment and not npi_enrichment_table) else None,
        ctas_enrichment.npi_taxonomy_table if (ctas_enrichment and not npi_enrichment_table) else None,
        ctas_enrichment.nucc_table if (ctas_enrichment and not npi_enrichment_table) else None,
    ]
    return [table for table in lock_tables if table]


async def _execute_parallel_geo_ctas(connection, spec: _GeoTargetCopySpec) -> str:
    """Populate pre-constrained network_geo_search via dual-worker COPY FREEZE or ordered INSERT fallback."""
    from process.network_geo_search_copy_freeze import (
        GeoCopyStreamSpec,
        populate_geo_target_copy_freeze,
        resolve_qualified_target_name,
    )
    from process.network_geo_search_parallel import render_parallel_geo_select_sql, table_column_signature

    expected_signature = await table_column_signature(connection, spec.target_table)
    if spec.prebuilt_npi_enrichment is not None:
        npi_enrichment_table, npi_input_during = spec.prebuilt_npi_enrichment
    else:
        npi_enrichment_table, npi_input_during = await _materialize_npi_enrichment_table(
            connection, spec.layout.ref_map.schema_name, spec.enrichment, npi_filter_table=spec.staged_table
        )
    if await commit_phase_delta(connection):
        await disable_coordinator_timeouts(connection)
    ctas_enrichment = await _confirm_ctas_zcta_enrichment(connection, spec.enrichment)
    if spec.enrichment_receipt is not None:
        spec.enrichment_receipt["has_materialized_npi"] = npi_enrichment_table is not None
        spec.enrichment_receipt["npi_input_during"] = npi_input_during
        spec.enrichment_receipt["zip5_valid_populated"] = bool(ctas_enrichment.zcta_table)
    select_sql = render_parallel_geo_select_sql(
        spec.staged_table,
        spec.loo_scores_table,
        spec.public_columns,
        ctas_enrichment,
        default_min_score=_DEFAULT_MIN_ADDRESS_SCORE,
        office_map_table=spec.office_map_table,
        npi_enrichment_table=npi_enrichment_table,
    )
    target_schema, target_table_name = await resolve_qualified_target_name(connection, spec.target_table)
    row_count = await populate_geo_target_copy_freeze(
        connection,
        target_schema,
        target_table_name,
        spec.public_columns,
        (GeoCopyStreamSpec(select_sql, extra_settings=(("work_mem", "1GB"), ("enable_nestloop", "off"))),),
        input_lock_tables=_geo_ctas_lock_tables(spec, ctas_enrichment, npi_enrichment_table),
        log_label="geo_ctas",
    )
    if spec.expected_staged_rows is not None and row_count != spec.expected_staged_rows:
        raise ValueError("Network geo search parallel CTAS row count differs")
    await _drop_geo_ctas_scratch_tables(
        connection,
        (
            npi_enrichment_table,
            spec.office_map_table,
            spec.loo_scores_table,
            spec.staged_table if spec.drop_staged_after_copy else None,
        ),
    )
    actual_signature = await table_column_signature(connection, spec.target_table)
    if expected_signature and actual_signature != expected_signature:
        raise ValueError("Network geo search parallel CTAS column signature differs")
    return f"INSERT 0 {row_count}"


async def _resolve_staged_loo_context(
    connection,
    staged_table: str,
    layout: CompactNetworkLayout,
    *,
    control_schema: str | None,
    expected_staged_rows: int | None = None,
    has_legacy_null_logits: bool | None = None,
) -> tuple[tuple[str, ...], bool, bool, _LooScorePlan | None, str | None]:
    from process.network_geo_search_office import OFFICE_STAGED_PREMISE_COLUMN
    from process.network_geo_search_parallel import (
        LOO_CARRY_COLUMNS,
        compute_parallel_loo_scores,
        filter_public_staged_columns,
    )
    from process.network_phase_transactions import current_worker_pool_factory

    attribute_rows = await connection.fetch(
        """
        SELECT attname
          FROM pg_attribute
         WHERE attrelid = to_regclass($1::text)
           AND attnum > 0
           AND NOT attisdropped
         ORDER BY attnum
        """,
        staged_table,
    )
    raw_staged_columns = tuple(str(attribute_row["attname"]) for attribute_row in attribute_rows)
    has_carried_loo = set(LOO_CARRY_COLUMNS) <= set(raw_staged_columns)
    has_staged_premise_key = OFFICE_STAGED_PREMISE_COLUMN in raw_staged_columns
    staged_columns = filter_public_staged_columns(raw_staged_columns)
    await connection.execute(f"ANALYZE {staged_table}")
    loo_scores_table: str | None = None
    pool_factory = current_worker_pool_factory()
    if has_carried_loo and pool_factory is not None:
        loo_plan, loo_scores_table = await compute_parallel_loo_scores(
            connection,
            layout.ref_map.schema_name,
            staged_table,
            layout,
            control_schema=control_schema,
            pool_factory=pool_factory,
            expected_staged_rows=expected_staged_rows,
            has_legacy_null_logits=has_legacy_null_logits,
        )
        if loo_scores_table is not None:
            return staged_columns, has_carried_loo, has_staged_premise_key, loo_plan, loo_scores_table
    from process import network_phase_transactions as phases

    resolved_base = await phases.phase_address_heap(connection, layout.base) if layout.base is not None else None
    loo_plan = await _resolve_loo_score_plan(
        connection, resolved_base, custom_relation=layout.custom, control_schema=control_schema
    )
    return staged_columns, has_carried_loo, has_staged_premise_key, loo_plan, None


async def _confirm_consistent_npi_input(
    connection,
    enrichment: _GeoSearchEnrichmentInputs,
    npi_input_before: dict[str, object] | None,
    *,
    enrichment_receipt: Mapping[str, object] | None = None,
) -> dict[str, object] | None:
    """Confirm npi_result_generation stayed unchanged across materialization and copy snapshots."""
    from process.network_phase_transactions import commit_phase_delta

    if npi_input_before is None:
        return None
    if enrichment_receipt and enrichment_receipt.get("has_materialized_npi"):
        if enrichment_receipt.get("npi_input_during") != npi_input_before:
            return None
    await commit_phase_delta(connection)
    npi_input_after = await _read_npi_generation_key(connection, enrichment.npi_generation_table)
    return npi_input_before if npi_input_before == npi_input_after else None


async def _resolve_target_extra_columns(connection, target_table: str) -> tuple[tuple[str, ...], bool]:
    from process.network_geo_search_office import OFFICE_KEY_COLUMNS
    from process.network_geo_search_parallel import table_column_signature

    target_cols = {name for name, _type, _nn in await table_column_signature(connection, target_table)}
    has_office_target = set(OFFICE_KEY_COLUMNS) <= target_cols
    extra_columns = (
        "entity_type_code",
        "primary_taxonomy_array",
        "npi_exists",
        "zip5_valid",
        *(OFFICE_KEY_COLUMNS if has_office_target else ()),
    )
    return extra_columns, has_office_target


@dataclass(frozen=True, slots=True)
class _GeoTargetCopySpec:
    target_table: str
    staged_table: str
    layout: CompactNetworkLayout
    public_columns: tuple[str, ...]
    loo_plan: _LooScorePlan | None
    loo_scores_table: str | None
    enrichment: _GeoSearchEnrichmentInputs
    has_carried_loo: bool
    office_map_table: str | None
    drop_staged_after_copy: bool = False
    expected_staged_rows: int | None = None
    enrichment_receipt: dict[str, object] | None = None
    prebuilt_npi_enrichment: tuple[str, dict[str, object] | None] | None = None


async def _materialize_geo_search_target(connection, spec: _GeoTargetCopySpec) -> str:
    """Write the sorted final network_geo_search table via parallel CTAS or inline LOO insert."""
    if spec.loo_plan is None or spec.loo_scores_table is not None:
        return await _execute_parallel_geo_ctas(connection, spec)
    effective_enrichment = await _confirm_ctas_zcta_enrichment(connection, spec.enrichment)
    if spec.enrichment_receipt is not None:
        spec.enrichment_receipt["zip5_valid_populated"] = bool(effective_enrichment.zcta_table)
    insert_sql = _render_loo_geo_insert_sql(
        spec.target_table,
        spec.staged_table,
        score_address_rows(spec.layout),
        spec.public_columns,
        spec.loo_plan,
        effective_enrichment,
        uses_carried_loo=spec.has_carried_loo,
        office_map_table=spec.office_map_table,
    )
    status = await with_build_settings(connection, insert_sql, extra_settings=(("work_mem", "1GB"),))
    from process.network_geo_search_parallel import record_snapshot_ref_generations

    await record_snapshot_ref_generations(connection)
    for scratch_table in (
        spec.prebuilt_npi_enrichment[0] if spec.prebuilt_npi_enrichment is not None else None,
        spec.office_map_table,
        spec.loo_scores_table,
        spec.staged_table if spec.drop_staged_after_copy else None,
    ):
        if scratch_table is not None:
            await connection.execute(f"DROP TABLE IF EXISTS {scratch_table}")
    return status


async def _materialize_inline_loo_scores_table(
    connection,
    schema_name: str,
    staged_table: str,
    layout: CompactNetworkLayout,
    loo_plan: _LooScorePlan,
    *,
    has_carried_loo: bool,
) -> str:
    """Materialize sparse inline LOO scores once so office planning and final CTAS read one consistent snapshot."""
    from process.network_geo_search_parallel import LOO_SCORES_TABLE, build_settings_scope

    loo_scores_table = compact_identifier(schema_name) + "." + compact_identifier(LOO_SCORES_TABLE)
    has_priority = bool(loo_plan.fallback_networks_by_parent)
    parent_values_sql, all_ids_sql = _parent_nets_cte_and_all_ids(
        loo_plan.direct_networks_by_parent,
        fallback_networks_by_parent=loo_plan.fallback_networks_by_parent if has_priority else None,
    )
    parent_cte_sql = _parent_nets_cte_sql(parent_values_sql, has_priority=has_priority)
    lateral_sql = _loo_lateral_subquery_sql(
        loo_plan.credit_table, has_inline_logits=loo_plan.has_inline_logits, has_priority_column=has_priority
    )
    address_join_sql = _loo_address_join_sql(
        score_address_rows(layout),
        all_ids_sql,
        uses_carried_loo=has_carried_loo,
        has_inline_logits=loo_plan.has_inline_logits,
    )
    await connection.execute(f"DROP TABLE IF EXISTS {loo_scores_table}")
    async with build_settings_scope(connection):
        await connection.execute(
            f"""CREATE UNLOGGED TABLE {loo_scores_table} WITH (autovacuum_enabled = false) AS
WITH {parent_cte_sql}
SELECT g.location_key,
       loo.scores AS network_scores,
       loo.max_score AS max_network_score
  FROM ONLY {staged_table} AS g
  {address_join_sql}
 CROSS JOIN LATERAL {lateral_sql} AS loo
 WHERE a.location_key IS NOT NULL"""
        )
        await connection.execute(f"CREATE UNIQUE INDEX ON {loo_scores_table} (location_key)")
        await connection.execute(f"ANALYZE {loo_scores_table}")
    return loo_scores_table


async def _prepare_optional_office_map(
    connection,
    layout: CompactNetworkLayout,
    staged_table: str,
    *,
    has_office_target: bool,
    loo_context: tuple[tuple[str, ...], bool, bool, _LooScorePlan | None, str | None],
    enrichment: _GeoSearchEnrichmentInputs | None = None,
) -> tuple[CompactNetworkLayout, str | None, str | None, tuple[str, dict[str, object] | None] | None]:
    """Materialize inline LOO once when needed, build sparse office_map, and optionally overlap NPI enrichment."""
    from process.network_geo_search_enrichment_overlap import run_office_map_with_overlapped_enrichment

    _staged_cols, has_carried_loo, _has_premise, loo_plan, loo_scores_table = loo_context
    if not has_office_target:
        return layout, None, loo_scores_table, None
    if loo_plan is not None and loo_scores_table is None:
        loo_scores_table = await _materialize_inline_loo_scores_table(
            connection,
            layout.ref_map.schema_name,
            staged_table,
            layout,
            loo_plan,
            has_carried_loo=has_carried_loo,
        )
    office_map_table, prebuilt_enrichment = await run_office_map_with_overlapped_enrichment(
        connection,
        layout,
        staged_table,
        loo_context,
        loo_scores_table=loo_scores_table,
        enrichment=enrichment,
    )
    return layout, office_map_table, loo_scores_table, prebuilt_enrichment


async def _cleanup_geo_search_scratch_tables(
    connection,
    schema_name: str,
    *,
    has_office_target: bool,
) -> None:
    """Drop LOO and office staging tables on the rolled-back coordinator while it holds the candidate lock."""
    from contextlib import suppress

    from process.network_geo_search_delta import DELTA_STAGE_TABLES
    from process.network_geo_search_office import OFFICE_STAGE_TABLES
    from process.network_geo_search_parallel import LOO_SCORES_TABLE, NPI_ENRICHMENT_TABLE

    is_closed = hasattr(connection, "is_closed") and connection.is_closed()
    in_tx = hasattr(connection, "is_in_transaction") and connection.is_in_transaction()
    if is_closed or in_tx:
        # Coordinator loss releases the session advisory lock; defer cleanup to the next locked startup.
        return
    scratch_names = (
        LOO_SCORES_TABLE,
        NPI_ENRICHMENT_TABLE,
        *DELTA_STAGE_TABLES,
        *(OFFICE_STAGE_TABLES if has_office_target else ()),
    )
    qualified_sql = ", ".join(
        compact_identifier(schema_name) + "." + compact_identifier(name) for name in scratch_names
    )
    with suppress(Exception):
        async with connection.transaction():
            await connection.execute("SET LOCAL lock_timeout = '5s'")
            await connection.execute(f"DROP TABLE IF EXISTS {qualified_sql}")


async def _copy_and_verify_geo_search(
    connection,
    copy_spec: _GeoTargetCopySpec,
    npi_input_before: dict[str, object] | None,
) -> tuple[str, dict[str, object]]:
    """Materialize the sorted geo-search target and verify consistent NPI input metadata."""
    from process.network_geo_search_delta import serialize_loo_plan_summary

    status = await _materialize_geo_search_target(connection, copy_spec)
    npi_input = await _confirm_consistent_npi_input(
        connection, copy_spec.enrichment, npi_input_before, enrichment_receipt=copy_spec.enrichment_receipt
    )
    receipt = copy_spec.enrichment_receipt or {}
    return status, {
        "zip5_valid_populated": bool(receipt.get("zip5_valid_populated")),
        "has_nucc_table": bool(getattr(copy_spec.enrichment, "nucc_table", None)),
        "provider_facts_populated": bool(copy_spec.enrichment.has_provider_facts and npi_input is not None),
        "npi_input": npi_input,
        "office_key_populated": bool(copy_spec.office_map_table),
        "loo_plan_summary": serialize_loo_plan_summary(
            copy_spec.loo_plan, has_legacy_null_logits=bool(receipt.get("has_legacy_null_logits"))
        ),
    }


def _initial_enrichment_receipt(
    enrichment: _GeoSearchEnrichmentInputs, has_legacy_null_logits: bool | None
) -> dict[str, object]:
    return {
        "zip5_valid_populated": bool(enrichment.zcta_table),
        "has_legacy_null_logits": bool(has_legacy_null_logits),
    }


async def _resolve_geo_enrichment_state(
    connection,
    staged_table: str,
    layout: CompactNetworkLayout,
    loo_context,
    has_legacy_null_logits: bool | None,
):
    from process import network_phase_transactions as phases
    from process.network_compact_layout import replace_compact_layout_base

    _, has_carried_loo, _, loo_plan, _ = loo_context
    has_resolved_legacy = has_legacy_null_logits
    if has_resolved_legacy is None and loo_plan is not None:
        if has_carried_loo and getattr(loo_plan, "has_inline_logits", False) and hasattr(connection, "fetchval"):
            from process.network_geo_search_delta import _has_legacy_null_logit_rows

            has_resolved_legacy = await _has_legacy_null_logit_rows(connection, staged_table)
        else:
            has_resolved_legacy = True
    pinned_layout = replace_compact_layout_base(layout, await phases.phase_address_heap(connection, layout.base))
    enrichment = await _resolve_enrichment_inputs(connection, pinned_layout.base)
    from process.network_geo_search_parallel import record_snapshot_ref_generations

    await record_snapshot_ref_generations(connection)
    gen_table = enrichment.npi_generation_table if enrichment.has_provider_facts else None
    npi_input_before = await _read_npi_generation_key(connection, gen_table)
    return pinned_layout, enrichment, npi_input_before, _initial_enrichment_receipt(enrichment, has_resolved_legacy)


async def copy_geo_search_with_loo_scores(
    connection,
    target_table: str,
    staged_table: str,
    layout: CompactNetworkLayout,
    *,
    control_schema: str | None = None,
    expected_staged_rows: int | None = None,
    drop_staged_after_copy: bool = False,
    has_legacy_null_logits: bool | None = None,
) -> tuple[str, dict[str, object]]:
    """Copy staged geo-search rows in score+GeoHash order, computing LOO scores, office keys, and v3 facts inline."""
    from process import network_phase_transactions as phases

    extra_columns, has_office_target = await _resolve_target_extra_columns(connection, target_table)
    phases.register_phase_rollback_cleanup(
        connection,
        lambda: _cleanup_geo_search_scratch_tables(
            connection, layout.ref_map.schema_name, has_office_target=has_office_target
        ),
    )
    loo_context = await _resolve_staged_loo_context(
        connection,
        staged_table,
        layout,
        control_schema=control_schema,
        expected_staged_rows=expected_staged_rows,
        has_legacy_null_logits=has_legacy_null_logits,
    )
    staged_columns, has_carried_loo, _has_premise, loo_plan, _initial_loo = loo_context
    layout, enrichment, npi_input_before, receipt_by_field = await _resolve_geo_enrichment_state(
        connection, staged_table, layout, loo_context, has_legacy_null_logits
    )
    layout, office_map_table, loo_scores_table, prebuilt_npi = await _prepare_optional_office_map(
        connection,
        layout,
        staged_table,
        has_office_target=has_office_target,
        loo_context=loo_context,
        enrichment=enrichment,
    )
    copy_spec = _GeoTargetCopySpec(
        target_table,
        staged_table,
        layout,
        (*staged_columns, *extra_columns),
        loo_plan,
        loo_scores_table,
        enrichment,
        has_carried_loo,
        office_map_table,
        drop_staged_after_copy=drop_staged_after_copy,
        expected_staged_rows=expected_staged_rows,
        enrichment_receipt=receipt_by_field,
        prebuilt_npi_enrichment=prebuilt_npi,
    )
    return await _copy_and_verify_geo_search(connection, copy_spec, npi_input_before)

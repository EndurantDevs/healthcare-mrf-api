# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Leave-one-payer-out (LOO) per-network address confidence scoring for network_geo_search."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass

from process.network_compact_layout import CompactAddressRelation, CompactNetworkLayout, compact_identifier
from process.network_phase_transactions import with_build_settings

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
        )
        SELECT array_agg(sc.score ORDER BY sc.ord) AS scores, MAX(sc.score)::smallint AS max_score
          FROM (
            SELECT u.ord, COALESCE(
                (SELECT m.loo_score FROM matched AS m WHERE u.network_id = ANY(m.net_ids) {order_clause} LIMIT 1),
                LEAST(100, GREATEST(0, COALESCE(g.confidence_score, 0)::int))::smallint
            ) AS score
              FROM unnest(g.canonical_network_ids) WITH ORDINALITY AS u(network_id, ord)
             WHERE EXISTS (SELECT 1 FROM matched)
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
            if fallback_networks_by_parent is not None:
                parent_rows.append(f"({_sql_text_literal(parent_key)}::text, ARRAY[{id_list}]::integer[], {priority})")
            else:
                parent_rows.append(f"({_sql_text_literal(parent_key)}::text, ARRAY[{id_list}]::integer[])")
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
         WHERE g.canonical_network_ids && am.all_ids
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


def _loo_geo_select_expressions(columns: Sequence[str], enrichment_exprs: Mapping[str, str]) -> str:
    """Build the ordered SELECT expression list for inline-LOO geo-search inserts."""
    select_exprs: list[str] = []
    for col in columns:
        ident = compact_identifier(col)
        if col == "max_network_score":
            select_exprs.append("COALESCE(loo.max_score, g.max_network_score) AS max_network_score")
        elif col == "network_scores":
            select_exprs.append("COALESCE(loo.scores, g.network_scores) AS network_scores")
        elif col in enrichment_exprs:
            select_exprs.append(enrichment_exprs[col])
        else:
            select_exprs.append(f"g.{ident}")
    return ",\n        ".join(select_exprs)


def _loo_address_join_sql(base_address_table: str, all_ids_sql: str, *, uses_carried_loo: bool) -> str:
    """Build the LEFT JOIN clause supplying score-provenance address columns for inline LOO."""
    from process.network_geo_search_parallel import carried_score_lateral_sql

    if uses_carried_loo:
        return carried_score_lateral_sql(all_ids_sql)
    address_source = (
        base_address_table if base_address_table.lstrip().startswith(("(", "ONLY ")) else f"ONLY {base_address_table}"
    )
    return (
        f"LEFT JOIN {address_source} AS a\n"
        "        ON a.location_key = g.location_key\n"
        "       AND a.global_logit IS NOT NULL\n"
        "       AND a.building_key IS NOT NULL\n"
        f"       AND g.canonical_network_ids && {all_ids_sql}"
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
) -> str:
    """Render the ordered inline-LOO geo-search INSERT for a resolved score plan."""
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
    col_list = ",".join(compact_identifier(col) for col in columns)
    select_list = _loo_geo_select_expressions(columns, enrichment_exprs)
    parent_cte_hdr = (
        "parent_nets(parent_key, net_ids, match_priority)" if has_priority else "parent_nets(parent_key, net_ids)"
    )
    cte_blocks = [f"{parent_cte_hdr} AS (\n        VALUES {parent_values_sql}\n    )", *enrichment_ctes]
    address_join_sql = _loo_address_join_sql(base_address_table, all_ids_sql, uses_carried_loo=uses_carried_loo)
    join_suffix = ("\n      " + "\n      ".join(enrichment_joins)) if enrichment_joins else ""
    return f"""
    WITH {", ".join(cte_blocks)}
    INSERT INTO {target_table} ({col_list})
    SELECT
        {select_list}
      FROM {staged_table} AS g
      {address_join_sql}
      LEFT JOIN LATERAL {lateral_sql} AS loo ON a.location_key IS NOT NULL{join_suffix}
     ORDER BY (COALESCE(loo.max_score, g.max_network_score) >= {_DEFAULT_MIN_ADDRESS_SCORE}) DESC,
              public.ST_GeoHash(g.geo::public.geometry), g.location_key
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


async def _resolve_loo_score_plan(
    connection,
    base_relation: CompactAddressRelation,
    *,
    custom_relation: CompactAddressRelation | None = None,
    control_schema: str | None = None,
) -> _LooScorePlan | None:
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
    if not shape["scored"]:
        return None
    has_inline_logits = bool(shape["inline"])
    base_candidates = _unique_schemas(base_relation.schema_name, "mrf")
    binding_candidates = _unique_schemas(control_schema, "registry", base_relation.schema_name)
    credit_table = await _resolve_selectable_relation(connection, base_candidates, "npi_building_payer_credit")
    source_table = await _resolve_selectable_relation(connection, base_candidates, "provider_directory_source")
    source_stats_table = await _resolve_selectable_relation(
        connection, base_candidates, "address_corroboration_source_stats"
    )
    binding_table = await _resolve_selectable_relation(connection, binding_candidates, "registry_network_binding")
    if not (source_table and binding_table and (has_inline_logits or credit_table)):
        return None
    if not has_inline_logits and not await connection.fetchval(f"SELECT EXISTS (SELECT 1 FROM {credit_table})"):
        return None
    authoritative_aliases, legacy_fallback_aliases, legacy_raw_aliases = await _load_layered_clone_alias_details(
        connection, source_stats_table, has_inline_logits=has_inline_logits
    )
    raw_parent_by_net, legacy_parent_by_net = await _load_network_parent_candidates(
        connection, binding_table, source_table
    )
    if not raw_parent_by_net:
        return None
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
    return (
        _LooScorePlan(credit_table, direct_by_parent, fallback_by_parent, has_inline_logits)
        if direct_by_parent
        else None
    )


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
    return (plan.credit_table, merged_networks, plan.has_inline_logits) if merged_networks else None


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
              public.ST_GeoHash(g.geo::public.geometry), g.location_key
    """


async def _execute_parallel_geo_ctas(
    connection,
    target_table: str,
    staged_table: str,
    loo_scores_table: str | None,
    public_columns: Sequence[str],
    enrichment: _GeoSearchEnrichmentInputs,
) -> str:
    """Create the sorted final geo-search table via parallel Gather-Merge CTAS with exact schema verification."""
    from process.network_geo_search_parallel import render_parallel_geo_ctas_sql, table_column_signature

    expected_signature = await table_column_signature(connection, target_table)
    ctas_sql = render_parallel_geo_ctas_sql(
        target_table,
        staged_table,
        loo_scores_table,
        public_columns,
        enrichment,
        default_min_score=_DEFAULT_MIN_ADDRESS_SCORE,
    )
    await connection.execute(f"DROP TABLE {target_table}")
    status = await with_build_settings(connection, ctas_sql, extra_settings=(("work_mem", "1GB"),))
    await connection.execute(
        f"ALTER TABLE {target_table} "
        "ALTER COLUMN canonical_network_ids SET NOT NULL, "
        "ALTER COLUMN npi_exists SET NOT NULL, "
        "ALTER COLUMN zip5_valid SET NOT NULL, "
        "ADD CHECK(cardinality(canonical_network_ids)>0 AND array_position(canonical_network_ids,NULL) IS NULL)"
    )
    actual_signature = await table_column_signature(connection, target_table)
    if expected_signature and actual_signature != expected_signature:
        raise ValueError("Network geo search parallel CTAS column signature differs")
    row_count = int(status.removeprefix("SELECT "))
    return f"INSERT 0 {row_count}"


async def _resolve_staged_loo_context(
    connection,
    staged_table: str,
    layout: CompactNetworkLayout,
    *,
    control_schema: str | None,
    expected_staged_rows: int | None = None,
) -> tuple[tuple[str, ...], bool, _LooScorePlan | None, str | None]:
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
        )
        if loo_scores_table is not None:
            return staged_columns, has_carried_loo, loo_plan, loo_scores_table
    loo_plan = await _resolve_loo_score_plan(
        connection, layout.base, custom_relation=layout.custom, control_schema=control_schema
    )
    return staged_columns, has_carried_loo, loo_plan, None


async def _confirm_consistent_npi_input(
    connection,
    enrichment: _GeoSearchEnrichmentInputs,
    npi_input_before: dict[str, object] | None,
) -> dict[str, object] | None:
    """Confirm npi_result_generation stayed unchanged across copy under a fresh phase snapshot."""
    from process.network_phase_transactions import commit_phase_delta

    if npi_input_before is None:
        return None
    await commit_phase_delta(connection)
    npi_input_after = await _read_npi_generation_key(connection, enrichment.npi_generation_table)
    return npi_input_before if npi_input_before == npi_input_after else None


async def copy_geo_search_with_loo_scores(
    connection,
    target_table: str,
    staged_table: str,
    layout: CompactNetworkLayout,
    *,
    control_schema: str | None = None,
    expected_staged_rows: int | None = None,
) -> tuple[str, dict[str, object]]:
    """Copy staged geo-search rows in score+GeoHash order, computing LOO scores and v3 facts inline."""
    from process.network_geo_search_parallel import drop_table_best_effort
    from process.network_phase_transactions import current_worker_pool_factory

    extra_columns = ("entity_type_code", "primary_taxonomy_array", "npi_exists", "zip5_valid")
    staged_columns, has_carried_loo, loo_plan, loo_scores_table = await _resolve_staged_loo_context(
        connection, staged_table, layout, control_schema=control_schema, expected_staged_rows=expected_staged_rows
    )
    enrichment = await _resolve_enrichment_inputs(connection, layout.base)
    npi_input_before = (
        await _read_npi_generation_key(connection, enrichment.npi_generation_table)
        if enrichment.has_provider_facts
        else None
    )
    try:
        if loo_plan is None or loo_scores_table is not None:
            status = await _execute_parallel_geo_ctas(
                connection,
                target_table,
                staged_table,
                loo_scores_table,
                (*staged_columns, *extra_columns),
                enrichment,
            )
        else:
            insert_sql = _render_loo_geo_insert_sql(
                target_table,
                staged_table,
                score_address_rows(layout),
                (*staged_columns, *extra_columns),
                loo_plan,
                enrichment,
                uses_carried_loo=has_carried_loo,
            )
            status = await with_build_settings(connection, insert_sql, extra_settings=(("work_mem", "1GB"),))
    except BaseException:
        pool_factory = current_worker_pool_factory()
        if loo_scores_table is not None and pool_factory is not None:
            await drop_table_best_effort(pool_factory, loo_scores_table)
        raise
    if loo_scores_table is not None:
        await connection.execute(f"DROP TABLE IF EXISTS {loo_scores_table}")
    npi_input = await _confirm_consistent_npi_input(connection, enrichment, npi_input_before)
    return status, {
        "zip5_valid_populated": bool(enrichment.zcta_table),
        "provider_facts_populated": bool(enrichment.has_provider_facts and npi_input is not None),
        "npi_input": npi_input,
    }

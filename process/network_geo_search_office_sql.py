# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""SQL builders for single-pass source extraction and streaming network_geo_search office planning."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

from process.network_compact_layout import CompactAddressRelation, CompactNetworkLayout, compact_identifier

SERVICE_TYPES_SQL = "('primary', 'secondary', 'practice', 'site')"

OPTIONAL_TEXT_COLUMNS: tuple[tuple[str, str], ...] = (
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

_SITE_OPTIONAL_TEXT_COLUMNS: tuple[tuple[str, str], ...] = tuple(
    pair for pair in OPTIONAL_TEXT_COLUMNS if pair[0] != "row_origin"
)

SITE_ROW_COLUMNS: tuple[str, ...] = (
    "npi",
    "premise_key",
    "address_key",
    "location_key",
    "type",
    "address_precision",
    "confidence_score",
    "is_inferred_npi",
    "entity_type",
    "first_line",
    "second_line",
    "formatted_address_len",
    "distinct_payer_count",
    "distinct_fhir_payer_count",
    "srid_count",
    "source_record_ids",
    "is_pmb",
    "source_count",
)


def create_site_rows_table_sql(site_rows_rel: str) -> str:
    """Return explicit DDL creating the unlogged site_rows staging table."""
    return (
        f"CREATE UNLOGGED TABLE {site_rows_rel} ("
        "npi bigint, "
        "premise_key uuid, "
        "address_key uuid, "
        "location_key text, "
        "type text, "
        "address_precision text, "
        "confidence_score smallint, "
        "is_inferred_npi boolean, "
        "entity_type text, "
        "first_line text, "
        "second_line text, "
        "formatted_address_len integer, "
        "distinct_payer_count integer, "
        "distinct_fhir_payer_count integer, "
        "srid_count integer, "
        "source_record_ids text[], "
        "is_pmb boolean, "
        "source_count integer"
        ") WITH (autovacuum_enabled = false)"
    )


def create_conflict_witnesses_table_sql(conflict_witnesses_rel: str) -> str:
    """Return explicit DDL creating the narrow unlogged conflict_witnesses table."""
    return (
        f"CREATE UNLOGGED TABLE {conflict_witnesses_rel} ("
        "npi bigint NOT NULL, "
        "address_key uuid NOT NULL"
        ") WITH (autovacuum_enabled = false)"
    )


def split_extract_writable_cte_sql(
    extract_select_sql: str,
    *,
    site_rows_rel: str,
    conflict_witnesses_rel: str,
) -> str:
    """Route extracted rows into site_rows and narrow conflict_witnesses independently in one scan."""
    site_cols_sql = ", ".join(SITE_ROW_COLUMNS)
    return (
        f"WITH extracted AS (\n{extract_select_sql}\n), "
        "ins_conflicts AS (\n"
        f"    INSERT INTO {conflict_witnesses_rel} (npi, address_key)\n"
        "    SELECT DISTINCT npi, address_key FROM extracted WHERE is_conflict_witness\n"
        "    RETURNING 1\n"
        "), "
        "ins_site AS (\n"
        f"    INSERT INTO {site_rows_rel} ({site_cols_sql})\n"
        f"    SELECT {site_cols_sql} FROM extracted WHERE is_site_row\n"
        "    RETURNING 1\n"
        ")\n"
        "SELECT (SELECT count(*)::bigint FROM ins_site) AS site_rows, "
        "(SELECT count(*)::bigint FROM ins_conflicts) AS conflict_rows"
    )


def qualified_relation(relation: CompactAddressRelation) -> str:
    """Return double-quoted schema.table SQL for a CompactAddressRelation."""
    return compact_identifier(relation.schema_name) + "." + compact_identifier(relation.table_name)


def effective_npi_expr(available: frozenset[str]) -> tuple[str, str, str]:
    """Return effective NPI expression, inferred-NPI flag expression, and non-null predicate."""
    if "inferred_npi" in available:
        return "COALESCE(a.npi, a.inferred_npi)", "(a.npi IS NULL)", "COALESCE(a.npi, a.inferred_npi) IS NOT NULL"
    return "a.npi", "false::boolean", "a.npi IS NOT NULL"


def _effective_text_expr(
    alias: str,
    col: str,
    available: frozenset[str],
    *,
    fallback_alias: str | None = None,
    fallback_available: frozenset[str] = frozenset(),
) -> str:
    if fallback_alias and col in fallback_available:
        primary = f"NULLIF({alias}.{col}, '')" if col in available else "NULL::text"
        return f"COALESCE({primary}, {fallback_alias}.{col}, '')::text"
    if col in available:
        return f"COALESCE({alias}.{col}, '')::text"
    return "''::text"


def _effective_premise_expr(
    custom_cols: frozenset[str],
    base_cols: frozenset[str],
) -> str:
    if "premise_key" in custom_cols and "premise_key" in base_cols:
        return "COALESCE(a.premise_key, sb.premise_key)"
    if "premise_key" in custom_cols:
        return "a.premise_key"
    return "sb.premise_key"


def _effective_score_expr(
    custom_cols: frozenset[str],
    base_cols: frozenset[str],
) -> str:
    if "confidence_score" in custom_cols and "confidence_score" in base_cols:
        return "COALESCE(a.confidence_score, sb.confidence_score)"
    if "confidence_score" in custom_cols:
        return "a.confidence_score"
    if "confidence_score" in base_cols:
        return "sb.confidence_score"
    return "NULL::smallint"


def _gated_optional_column_expr(
    alias: str,
    col: str,
    default_sql: str,
    available: frozenset[str],
    *,
    is_inferred_expr: str,
    fallback_alias: str | None = None,
    fallback_available: frozenset[str] = frozenset(),
) -> str:
    if col == "source_record_ids":
        src = alias if col in available else (fallback_alias if fallback_alias and col in fallback_available else None)
        if not src:
            return "0::integer AS srid_count, NULL::text[] AS source_record_ids"
        return (
            f"CASE WHEN cs.npi IS NOT NULL "
            f"THEN COALESCE(cardinality({src}.{col}), 0)::integer ELSE 0::integer END AS srid_count, "
            f"CASE WHEN cs.npi IS NOT NULL AND NOT ({is_inferred_expr}) "
            f"AND sv.location_key IS NOT NULL "
            f"AND (sv.is_multi_vis_ak OR COALESCE(cardinality({src}.{col}), 0) >= 2) "
            f"THEN {src}.{col}::text[] ELSE NULL::text[] END AS source_record_ids"
        )
    if col == "formatted_address":
        fmt_expr = _effective_text_expr(
            alias, col, available, fallback_alias=fallback_alias, fallback_available=fallback_available
        )
        return (
            f"CASE WHEN cs.npi IS NOT NULL THEN char_length({fmt_expr})::integer "
            f"ELSE 0::integer END AS formatted_address_len"
        )
    if col in {"first_line", "second_line"}:
        text_expr = _effective_text_expr(
            alias, col, available, fallback_alias=fallback_alias, fallback_available=fallback_available
        )
        return f"CASE WHEN cs.npi IS NOT NULL THEN {text_expr} END AS {col}"
    src = alias if col in available else (fallback_alias if fallback_alias and col in fallback_available else None)
    if src is None:
        return f"CASE WHEN cs.npi IS NOT NULL THEN {default_sql} END AS {col}"
    if col == "source_count":
        return f"CASE WHEN cs.npi IS NOT NULL THEN COALESCE({src}.{col}, 0)::integer END AS {col}"
    if col == "is_pmb":
        return f"CASE WHEN cs.npi IS NOT NULL THEN COALESCE({src}.{col}, false)::boolean END AS {col}"
    if col in {"distinct_payer_count", "distinct_fhir_payer_count"}:
        return f"CASE WHEN cs.npi IS NOT NULL THEN COALESCE({src}.{col}, 0)::integer END AS {col}"
    return f"CASE WHEN cs.npi IS NOT NULL THEN {src}.{col}::text END AS {col}"


def _gated_optional_columns_sql(
    alias: str,
    available: frozenset[str],
    *,
    is_inferred_expr: str,
    fallback_alias: str | None = None,
    fallback_available: frozenset[str] = frozenset(),
) -> str:
    return ", ".join(
        _gated_optional_column_expr(
            alias,
            col,
            default_sql,
            available,
            is_inferred_expr=is_inferred_expr,
            fallback_alias=fallback_alias,
            fallback_available=fallback_available,
        )
        for col, default_sql in _SITE_OPTIONAL_TEXT_COLUMNS
    )


def _visible_loc_dedupe_subquery(visible_on_raw_rel: str) -> str:
    return (
        f"(SELECT location_key, bool_or(is_multi_vis_ak) AS is_multi_vis_ak "
        f"FROM {visible_on_raw_rel} GROUP BY location_key)"
    )


@dataclass(frozen=True, slots=True)
class OfficeExtractStageRelations:
    """Qualified staging relations joined during base/custom office source extraction."""

    raw_npis: str
    raw_sites: str
    vis_aks: str
    visible_on_raw: str = ""
    sv_dedup: str | None = None
    base_rel_override: str | None = None


def _sv_join_target(stage_rels: OfficeExtractStageRelations) -> str:
    if stage_rels.sv_dedup is not None:
        return stage_rels.sv_dedup
    return _visible_loc_dedupe_subquery(stage_rels.visible_on_raw)


def render_base_extract_sql(
    layout: CompactNetworkLayout,
    base_cols: frozenset[str],
    stage_rels: OfficeExtractStageRelations,
    *,
    has_nonempty_custom: bool,
    ctid_clause: str = "",
    raw_npis_clause: str = "",
) -> str:
    """Build single-scan SQL over layout.base (or a repinned override) for site rows and conflict witnesses."""
    base_rel = stage_rels.base_rel_override or qualified_relation(layout.base)
    eff_npi, is_inferred_expr, npi_where = effective_npi_expr(base_cols)
    base_score = "a.confidence_score" if "confidence_score" in base_cols else "NULL::smallint"
    base_origin_filter = " AND COALESCE(a.row_origin, 'base') <> 'network_custom'" if "row_origin" in base_cols else ""
    custom_shadow_sql = (
        f" AND NOT EXISTS (SELECT 1 FROM ONLY {qualified_relation(layout.custom)} AS c "
        "WHERE c.location_key = a.location_key)"
        if has_nonempty_custom and layout.custom is not None
        else ""
    )
    opt_sql = _gated_optional_columns_sql("a", base_cols, is_inferred_expr=is_inferred_expr)
    sv_target = _sv_join_target(stage_rels)
    ctid_prefix = f"{ctid_clause} AND " if ctid_clause else ""
    raw_npis_prefix = f"{raw_npis_clause} AND " if raw_npis_clause else ""
    return (
        f"SELECT ({eff_npi})::bigint AS npi, "
        f"CASE WHEN cs.npi IS NOT NULL THEN a.premise_key::uuid END AS premise_key, "
        f"a.address_key::uuid AS address_key, "
        f"CASE WHEN cs.npi IS NOT NULL THEN a.location_key::text END AS location_key, "
        f"CASE WHEN cs.npi IS NOT NULL THEN a.type::text END AS type, "
        f"CASE WHEN cs.npi IS NOT NULL THEN a.address_precision::text END AS address_precision, "
        f"CASE WHEN cs.npi IS NOT NULL THEN ({base_score})::smallint END AS confidence_score, "
        f"({is_inferred_expr})::boolean AS is_inferred_npi, "
        f"(cs.npi IS NOT NULL)::boolean AS is_site_row, "
        f"(vca.npi IS NOT NULL)::boolean AS is_conflict_witness, "
        f"{opt_sql} "
        f"FROM ONLY {base_rel} AS a "
        f"JOIN {stage_rels.raw_npis} AS rn ON rn.npi = {eff_npi} "
        f"LEFT JOIN {stage_rels.raw_sites} AS cs ON cs.npi = {eff_npi} AND cs.premise_key = a.premise_key "
        f"LEFT JOIN {stage_rels.vis_aks} AS vca "
        f"  ON vca.npi = {eff_npi} AND vca.address_key = a.address_key "
        f" AND a.premise_key IS DISTINCT FROM vca.premise_key "
        f"LEFT JOIN {sv_target} AS sv ON sv.location_key = a.location_key "
        f"WHERE {raw_npis_prefix}{ctid_prefix}{npi_where} AND a.address_key IS NOT NULL AND a.type IN {SERVICE_TYPES_SQL}"
        f"{base_origin_filter}{custom_shadow_sql} "
        f"AND (cs.npi IS NOT NULL OR vca.npi IS NOT NULL)"
    )


def single_pass_base_extract_sql(
    layout: CompactNetworkLayout,
    base_cols: frozenset[str],
    *,
    raw_npis_rel: str,
    raw_sites_rel: str,
    vis_aks_rel: str,
    visible_on_raw_rel: str,
    has_nonempty_custom: bool,
) -> str:
    """Build single-scan SQL over layout.base emitting site rows and conflict witnesses."""
    stage_rels = OfficeExtractStageRelations(raw_npis_rel, raw_sites_rel, vis_aks_rel, visible_on_raw_rel)
    return render_base_extract_sql(layout, base_cols, stage_rels, has_nonempty_custom=has_nonempty_custom)


def render_custom_extract_sql(
    layout: CompactNetworkLayout,
    base_cols: frozenset[str],
    custom_cols: frozenset[str],
    stage_rels: OfficeExtractStageRelations,
) -> str:
    """Build PK-probe-friendly SQL over layout.custom with base fallback for site rows and conflict witnesses."""
    assert layout.custom is not None
    base_rel = stage_rels.base_rel_override or qualified_relation(layout.base)
    custom_rel = qualified_relation(layout.custom)
    eff_npi, is_inferred_expr, npi_where = effective_npi_expr(custom_cols)
    eff_premise = _effective_premise_expr(custom_cols, base_cols)
    eff_score = _effective_score_expr(custom_cols, base_cols)
    sb_origin_guard = " AND COALESCE(sb.row_origin, 'base') <> 'network_custom'" if "row_origin" in base_cols else ""
    opt_sql = _gated_optional_columns_sql(
        "a",
        custom_cols,
        is_inferred_expr=is_inferred_expr,
        fallback_alias="sb",
        fallback_available=base_cols,
    )
    sv_target = _sv_join_target(stage_rels)
    return (
        f"SELECT ({eff_npi})::bigint AS npi, "
        f"CASE WHEN cs.npi IS NOT NULL THEN ({eff_premise})::uuid END AS premise_key, "
        f"a.address_key::uuid AS address_key, "
        f"CASE WHEN cs.npi IS NOT NULL THEN a.location_key::text END AS location_key, "
        f"CASE WHEN cs.npi IS NOT NULL THEN a.type::text END AS type, "
        f"CASE WHEN cs.npi IS NOT NULL THEN a.address_precision::text END AS address_precision, "
        f"CASE WHEN cs.npi IS NOT NULL THEN ({eff_score})::smallint END AS confidence_score, "
        f"({is_inferred_expr})::boolean AS is_inferred_npi, "
        f"(cs.npi IS NOT NULL)::boolean AS is_site_row, "
        f"(vca.npi IS NOT NULL)::boolean AS is_conflict_witness, "
        f"{opt_sql} "
        f"FROM ONLY {custom_rel} AS a "
        f"LEFT JOIN ONLY {base_rel} AS sb ON sb.location_key = a.location_key{sb_origin_guard} "
        f"JOIN {stage_rels.raw_npis} AS rn ON rn.npi = {eff_npi} "
        f"LEFT JOIN {stage_rels.raw_sites} AS cs ON cs.npi = {eff_npi} AND cs.premise_key = {eff_premise} "
        f"LEFT JOIN {stage_rels.vis_aks} AS vca "
        f"  ON vca.npi = {eff_npi} AND vca.address_key = a.address_key "
        f" AND {eff_premise} IS DISTINCT FROM vca.premise_key "
        f"LEFT JOIN {sv_target} AS sv ON sv.location_key = a.location_key "
        f"WHERE {npi_where} AND a.address_key IS NOT NULL AND a.type IN {SERVICE_TYPES_SQL} "
        f"AND (cs.npi IS NOT NULL OR vca.npi IS NOT NULL)"
    )


def custom_resolved_extract_sql(
    layout: CompactNetworkLayout,
    base_cols: frozenset[str],
    custom_cols: frozenset[str],
    *,
    raw_npis_rel: str,
    raw_sites_rel: str,
    vis_aks_rel: str,
    visible_on_raw_rel: str,
) -> str:
    """Build PK-probe-friendly SQL over layout.custom with base fallback for site rows and conflict witnesses."""
    stage_rels = OfficeExtractStageRelations(raw_npis_rel, raw_sites_rel, vis_aks_rel, visible_on_raw_rel)
    return render_custom_extract_sql(layout, base_cols, custom_cols, stage_rels)


def fused_staged_flags_sql(
    staged_table: str,
    vis_aks_rel: str | None,
    *,
    premise_column: str,
) -> str:
    """Build pass-by-value staged_table aggregation for duplicate rows, staged conflicts, and member identities."""
    if vis_aks_rel is None:
        return (
            "SELECT g.npi, g.address_key, count(*)::bigint AS staged_rows, "
            "(count(*) > 1) AS has_multi_rows, false::boolean AS has_staged_conflict "
            f"FROM ONLY {staged_table} AS g "
            "WHERE g.npi IS NOT NULL AND g.address_key IS NOT NULL "
            "GROUP BY g.npi, g.address_key "
            "HAVING count(*) > 1"
        )
    conflict_expr = (
        "bool_or(COALESCE(vca.has_vis_conflict, false)) "
        f"OR bool_or(vca.npi IS NOT NULL AND g.{premise_column} IS DISTINCT FROM vca.premise_key)"
    )
    return (
        "SELECT g.npi, g.address_key, count(*)::bigint AS staged_rows, "
        f"(count(*) > 1) AS has_multi_rows, ({conflict_expr}) AS has_staged_conflict "
        f"FROM ONLY {staged_table} AS g "
        f"LEFT JOIN {vis_aks_rel} AS vca ON vca.npi = g.npi AND vca.address_key = g.address_key "
        "WHERE g.npi IS NOT NULL AND g.address_key IS NOT NULL "
        "GROUP BY g.npi, g.address_key "
        "HAVING count(*) > 1 OR bool_or(vca.npi IS NOT NULL)"
    )


def streaming_binary_candidates_sql(
    *,
    site_rows_rel: str,
    cand_sites_rel: str,
    conflicts_rel: str,
    eligible_rel: str,
) -> str:
    """Build flat parallel-safe ordered SELECT for native Rust binary COPY office planning."""
    return f"""SELECT s.npi::bigint,
       s.premise_key::uuid,
       s.address_key::uuid,
       s.location_key::text,
       s.entity_type::text,
       s.type::text,
       s.address_precision::text,
       s.first_line::text,
       s.second_line::text,
       s.formatted_address_len::integer,
       s.confidence_score::smallint,
       v.effective_score::smallint,
       COALESCE(v.source_count, s.source_count, 0)::integer,
       COALESCE(v.staged_distinct_payer_count, s.distinct_payer_count, 0)::integer,
       COALESCE(s.distinct_fhir_payer_count, 0)::integer,
       s.srid_count::integer,
       s.source_record_ids::text[],
       COALESCE(s.is_pmb, false)::boolean,
       COALESCE(s.is_inferred_npi, false)::boolean,
       (ck.npi IS NOT NULL)::boolean,
       (v.location_key IS NOT NULL AND NOT COALESCE(s.is_inferred_npi, false))::boolean
  FROM {site_rows_rel} AS s
  JOIN {cand_sites_rel} AS cs ON cs.npi = s.npi AND cs.premise_key = s.premise_key
  LEFT JOIN {conflicts_rel} AS ck ON ck.npi = s.npi AND ck.address_key = s.address_key
  LEFT JOIN {eligible_rel} AS v ON v.location_key = s.location_key
 ORDER BY s.npi, s.premise_key, s.address_key, s.location_key"""


def streaming_fallback_candidates_sql(
    *,
    site_rows_rel: str,
    cand_sites_rel: str,
    conflicts_rel: str,
    eligible_rel: str,
) -> str:
    """Build parallel two-level SRID-aggregated ordered SELECT for Python fallback planning."""
    return f"""WITH ak_srid_counts AS (
    SELECT d.npi, d.premise_key, d.address_key, count(*)::integer AS ak_srid_count
      FROM (
          SELECT DISTINCT s.npi, s.premise_key, s.address_key, u.srid
            FROM {site_rows_rel} AS s
            JOIN {cand_sites_rel} AS cs ON cs.npi = s.npi AND cs.premise_key = s.premise_key
            JOIN {eligible_rel} AS ev ON ev.location_key = s.location_key
           CROSS JOIN LATERAL unnest(COALESCE(s.source_record_ids, ARRAY[]::text[])) AS u(srid)
           WHERE NOT COALESCE(s.is_inferred_npi, false)
             AND u.srid <> ''
      ) AS d
     GROUP BY d.npi, d.premise_key, d.address_key
)
SELECT s.npi,
       s.premise_key::text AS premise_key,
       s.address_key::text AS address_key,
       s.location_key,
       s.entity_type,
       s.type,
       s.address_precision,
       s.first_line,
       s.second_line,
       s.formatted_address_len,
       s.confidence_score::smallint AS confidence_score,
       v.effective_score::smallint AS effective_score,
       COALESCE(v.source_count, s.source_count, 0)::integer AS source_count,
       COALESCE(v.staged_distinct_payer_count, s.distinct_payer_count, 0)::integer AS distinct_payer_count,
       COALESCE(s.distinct_fhir_payer_count, 0)::integer AS distinct_fhir_payer_count,
       s.srid_count,
       COALESCE(asc_cnt.ak_srid_count, s.srid_count, 0)::integer AS ak_srid_count,
       COALESCE(s.is_pmb, false) AS is_pmb,
       COALESCE(s.is_inferred_npi, false) AS is_inferred_npi,
       (ck.npi IS NOT NULL) AS has_conflicting_premise,
       (v.location_key IS NOT NULL AND NOT COALESCE(s.is_inferred_npi, false)) AS is_visible_eligible
  FROM {site_rows_rel} AS s
  JOIN {cand_sites_rel} AS cs ON cs.npi = s.npi AND cs.premise_key = s.premise_key
  LEFT JOIN ak_srid_counts AS asc_cnt
    ON asc_cnt.npi = s.npi AND asc_cnt.premise_key = s.premise_key AND asc_cnt.address_key = s.address_key
  LEFT JOIN {conflicts_rel} AS ck ON ck.npi = s.npi AND ck.address_key = s.address_key
  LEFT JOIN {eligible_rel} AS v ON v.location_key = s.location_key
 ORDER BY s.npi, s.premise_key, s.address_key, s.location_key"""


def drop_tables_sql(relations: Sequence[str]) -> str:
    """Return a single DROP TABLE IF EXISTS statement for all provided qualified relations."""
    return "DROP TABLE IF EXISTS " + ", ".join(relations)

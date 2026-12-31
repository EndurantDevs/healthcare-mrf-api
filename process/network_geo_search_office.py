# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Build sparse precomputed office_key mappings for network_geo_search via Rust planning."""

from __future__ import annotations

import logging
import time
from collections.abc import Callable, Mapping, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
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
from process.network_compact_layout import CompactNetworkLayout, compact_identifier
from process.network_geo_search_office_sql import (
    OPTIONAL_TEXT_COLUMNS as _OPTIONAL_TEXT_COLUMNS,
)
from process.network_geo_search_office_sql import (
    SERVICE_TYPES_SQL as _SERVICE_TYPES_SQL,
)
from process.network_geo_search_office_sql import (
    custom_resolved_extract_sql,
    drop_tables_sql,
    fused_staged_flags_sql,
    single_pass_base_extract_sql,
    streaming_binary_candidates_sql,
    streaming_fallback_candidates_sql,
)
from process.network_geo_search_office_sql import effective_npi_expr as _effective_npi_expr
from process.network_geo_search_office_sql import qualified_relation as _qualified
from process.network_phase_transactions import fetch_parallel_val
from process.registry_network_import_progress import log_substep_elapsed

logger = logging.getLogger(__name__)

OFFICE_MAP_TABLE = "network_geo_search_office_map"
OFFICE_CANDIDATES_TABLE = "network_geo_search_office_candidates"
_OFFICE_VISIBLE_TABLE = "network_geo_search_office_visible"
_OFFICE_RAW_SITES_TABLE = "network_geo_search_office_raw_sites"
_OFFICE_RAW_NPIS_TABLE = "network_geo_search_office_raw_npis"
_OFFICE_VIS_AKS_TABLE = "network_geo_search_office_vis_aks"
_OFFICE_VISIBLE_ON_RAW_TABLE = "network_geo_search_office_visible_on_raw"
_OFFICE_SV_DEDUP_TABLE = "network_geo_search_office_sv_dedup"
_OFFICE_CUSTOM_RESOLVED_TABLE = "network_geo_search_office_custom_resolved"
_OFFICE_SITE_ROWS_TABLE = "network_geo_search_office_site_rows"
_OFFICE_CONFLICT_WITNESSES_TABLE = "network_geo_search_office_conflict_witnesses"
_OFFICE_CAND_AKS_TABLE = "network_geo_search_office_cand_aks"
_OFFICE_CONFLICTS_TABLE = "network_geo_search_office_conflicts"
_OFFICE_ELIGIBLE_TABLE = "network_geo_search_office_eligible"
_OFFICE_CAND_SITES_TABLE = "network_geo_search_office_cand_sites"
_OFFICE_UNMAPPED_TABLE = "network_geo_search_office_unmapped"
_OFFICE_MEMBER_KEYS_TABLE = "network_geo_search_office_member_keys"
_OFFICE_EXPANDED_AK_TABLE = "network_geo_search_office_expanded_ak"
_OFFICE_EXPANDED_TABLE = "network_geo_search_office_expanded"
_OFFICE_PRECOMMIT_ONLY_TABLES: tuple[str, ...] = (
    _OFFICE_VISIBLE_TABLE,
    _OFFICE_RAW_SITES_TABLE,
    _OFFICE_RAW_NPIS_TABLE,
    _OFFICE_VIS_AKS_TABLE,
    _OFFICE_SV_DEDUP_TABLE,
    _OFFICE_CUSTOM_RESOLVED_TABLE,
)
_OFFICE_POSTCOMMIT_STAGE_TABLES: tuple[str, ...] = (
    _OFFICE_VISIBLE_ON_RAW_TABLE,
    _OFFICE_SITE_ROWS_TABLE,
    _OFFICE_CONFLICT_WITNESSES_TABLE,
    _OFFICE_CAND_AKS_TABLE,
    _OFFICE_CONFLICTS_TABLE,
    _OFFICE_ELIGIBLE_TABLE,
    _OFFICE_CAND_SITES_TABLE,
)
_OFFICE_INTERMEDIATE_TABLES: tuple[str, ...] = (
    *_OFFICE_PRECOMMIT_ONLY_TABLES,
    *_OFFICE_POSTCOMMIT_STAGE_TABLES,
)
OFFICE_STAGE_TABLES: tuple[str, ...] = (
    OFFICE_MAP_TABLE,
    OFFICE_CANDIDATES_TABLE,
    *_OFFICE_INTERMEDIATE_TABLES,
    _OFFICE_UNMAPPED_TABLE,
    _OFFICE_MEMBER_KEYS_TABLE,
    _OFFICE_EXPANDED_AK_TABLE,
    _OFFICE_EXPANDED_TABLE,
)
OFFICE_KEY_COLUMNS: tuple[str, ...] = (
    OFFICE_KEY_COLUMN,
    SHARES_OFFICE_COLUMN,
    OFFICE_LOCATION_KEYS_COLUMN,
)


@dataclass(frozen=True, slots=True)
class OfficeOverlapHooks:
    """Optional post-extract overlap callbacks scoped around build_network_geo_office_map."""

    on_post_extract: Callable[[], None] | None = None
    check_overlap_abort: Callable[[], None] | None = None


_OFFICE_OVERLAP_HOOKS: ContextVar[OfficeOverlapHooks | None] = ContextVar(
    "network_geo_search_office_overlap_hooks", default=None
)


@contextmanager
def office_overlap_hooks_scope(hooks: OfficeOverlapHooks | None):
    """Bind optional post-extract overlap callbacks for the active office-map build."""
    token = _OFFICE_OVERLAP_HOOKS.set(hooks)
    try:
        yield
    finally:
        _OFFICE_OVERLAP_HOOKS.reset(token)


OFFICE_STAGED_PREMISE_COLUMN = "_office_premise_key"

_OFFICE_BUILD_SETTINGS: tuple[tuple[str, str], ...] = (
    ("enable_nestloop", "off"),
    ("hash_mem_multiplier", "4.0"),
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


async def _relation_columns(connection: Any, relation_sql: str, column_names: Sequence[str]) -> frozenset[str]:
    rows = await connection.fetch(
        "SELECT attname FROM pg_catalog.pg_attribute "
        "WHERE attrelid = to_regclass($1::text) AND attnum > 0 AND NOT attisdropped AND attname = ANY($2::text[])",
        relation_sql,
        list(column_names),
    )
    return frozenset(str(entry["attname"]) for entry in rows if "attname" in entry)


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


def _inline_loo_visible_serving_cte_sql(
    staged_table: str,
    base_where: str,
    loo_plan: Any,
    layout: CompactNetworkLayout,
    *,
    has_carried_loo: bool,
    score_pushdown_sql: str,
) -> tuple[str, str]:
    from process.network_geo_search_loo import (
        _loo_address_join_sql,
        _loo_lateral_subquery_sql,
        _parent_nets_cte_and_all_ids,
        _parent_nets_cte_sql,
        score_address_rows,
    )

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
    distinct_payer_expr = "g._loo_distinct_payer_count" if has_carried_loo else "NULL::integer"
    return (
        f"{parent_cte_sql},\n",
        f"""visible_serving AS MATERIALIZED (
    SELECT g.location_key, g.npi, g.{OFFICE_STAGED_PREMISE_COLUMN} AS premise_key, g.address_key,
           COALESCE(loo.max_score, g.max_network_score)::smallint AS effective_score,
           g.source_count, {distinct_payer_expr} AS staged_distinct_payer_count
      FROM ONLY {staged_table} AS g
      {address_join_sql}
      LEFT JOIN LATERAL {lateral_sql} AS loo ON a.location_key IS NOT NULL
     WHERE {base_where}{score_pushdown_sql}
       AND COALESCE(loo.max_score, g.max_network_score) >= {OFFICE_KEY_MIN_SCORE}
)""",
    )


def _visible_serving_base_where(has_staged_telehealth_only: bool) -> str:
    telehealth_clause = " AND NOT COALESCE(g.is_telehealth_only, false)" if has_staged_telehealth_only else ""
    return (
        "g.npi IS NOT NULL "
        "AND g.address_key IS NOT NULL "
        f"AND g.{OFFICE_STAGED_PREMISE_COLUMN} IS NOT NULL "
        "AND g.lat IS NOT NULL AND g.long IS NOT NULL "
        "AND g.type IN ('primary','secondary','practice','site') "
        "AND (g.address_precision IS NULL OR g.address_precision = 'street' "
        f"OR LOWER(BTRIM(g.address_precision)) = 'street'){telehealth_clause}"
    )


def _visible_serving_cte_sql(
    staged_table: str,
    *,
    loo_scores_table: str | None,
    loo_plan: Any,
    layout: CompactNetworkLayout,
    has_carried_loo: bool,
    has_staged_confidence: bool,
    has_staged_telehealth_only: bool = False,
) -> tuple[str, str]:
    """Build CTEs producing visible >=45 network_geo_search rows with exact effective LOO max_network_score."""
    base_where = _visible_serving_base_where(has_staged_telehealth_only)
    score_pushdown_sql = (
        f" AND (g.max_network_score >= {OFFICE_KEY_MIN_SCORE} "
        f"OR g.confidence_score IS NULL OR g.confidence_score >= {OFFICE_KEY_MIN_SCORE})"
        if has_staged_confidence
        else ""
    )
    distinct_payer_expr = "g._loo_distinct_payer_count" if has_carried_loo else "NULL::integer"
    if loo_scores_table is not None:
        return (
            "",
            f"""visible_serving AS (
    SELECT g.location_key, g.npi, g.{OFFICE_STAGED_PREMISE_COLUMN} AS premise_key, g.address_key,
           COALESCE(lo.max_network_score, g.max_network_score)::smallint AS effective_score,
           g.source_count, {distinct_payer_expr} AS staged_distinct_payer_count
      FROM ONLY {staged_table} AS g
      LEFT JOIN (SELECT location_key, max_network_score FROM {loo_scores_table}) AS lo
        ON lo.location_key = g.location_key
     WHERE {base_where}{score_pushdown_sql}
       AND COALESCE(lo.max_network_score, g.max_network_score) >= {OFFICE_KEY_MIN_SCORE}
)""",
        )
    if loo_plan is not None:
        return _inline_loo_visible_serving_cte_sql(
            staged_table,
            base_where,
            loo_plan,
            layout,
            has_carried_loo=has_carried_loo,
            score_pushdown_sql=score_pushdown_sql,
        )
    return (
        "",
        f"""visible_serving AS (
    SELECT g.location_key, g.npi, g.{OFFICE_STAGED_PREMISE_COLUMN} AS premise_key, g.address_key,
           g.max_network_score::smallint AS effective_score,
           g.source_count, {distinct_payer_expr} AS staged_distinct_payer_count
      FROM ONLY {staged_table} AS g
     WHERE {base_where}
       AND g.max_network_score >= {OFFICE_KEY_MIN_SCORE}
)""",
    )


async def _validate_office_map_clusters(connection: Any, office_map: str) -> None:
    """Verify cluster symmetry, non-null arrays, and >=2 member invariants on office_map."""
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


async def _validate_office_map(connection: Any, office_map: str, staged_table: str) -> None:
    """Verify cluster symmetry, >=2 physical members, and exact physical-row completeness against staged_table."""
    await _validate_office_map_clusters(connection, office_map)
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
    has_staged_confidence: bool
    has_staged_telehealth_only: bool = False


def _stage_rel(schema_name: str, table_name: str) -> str:
    return compact_identifier(schema_name) + "." + compact_identifier(table_name)


async def _materialize_member_keys(connection: Any, staged_table: str, unmapped_rel: str, member_keys_rel: str) -> None:
    """Project narrow physical keys for flagged identities while staged_table is hot in cache."""
    await connection.execute(f"DROP TABLE IF EXISTS {member_keys_rel}")
    await connection.execute(
        f"""CREATE UNLOGGED TABLE {member_keys_rel} WITH (autovacuum_enabled = false) AS
SELECT g.npi, g.address_key, g.location_key
  FROM ONLY {staged_table} AS g
  JOIN {unmapped_rel} AS u
    ON u.npi = g.npi AND u.address_key = g.address_key"""
    )
    await connection.execute(f"ANALYZE {member_keys_rel}")


async def _materialize_staged_flags(
    connection: Any,
    ctx: _CandidatePlanContext,
    relation_by_stage: Mapping[str, str],
) -> None:
    """Compute pass-by-value staged flags, project narrow member keys, and narrow visible rows."""
    flags_started = time.monotonic()
    visible_rel = relation_by_stage[_OFFICE_VISIBLE_TABLE]
    vis_aks_rel = relation_by_stage[_OFFICE_VIS_AKS_TABLE]
    visible_on_raw_rel = relation_by_stage[_OFFICE_VISIBLE_ON_RAW_TABLE]
    unmapped_rel = relation_by_stage[_OFFICE_UNMAPPED_TABLE]
    member_keys_rel = relation_by_stage[_OFFICE_MEMBER_KEYS_TABLE]

    flags_sql = fused_staged_flags_sql(ctx.staged_table, vis_aks_rel, premise_column=OFFICE_STAGED_PREMISE_COLUMN)
    await connection.execute(f"CREATE UNLOGGED TABLE {unmapped_rel} WITH (autovacuum_enabled = false) AS {flags_sql}")
    await connection.execute(f"ANALYZE {unmapped_rel}")
    await _materialize_member_keys(connection, ctx.staged_table, unmapped_rel, member_keys_rel)
    await connection.execute(
        f"DELETE FROM {vis_aks_rel} AS vca USING {unmapped_rel} AS u "
        "WHERE u.has_staged_conflict AND vca.npi = u.npi AND vca.address_key = u.address_key"
    )
    await connection.execute(f"ANALYZE {vis_aks_rel}")
    await connection.execute(
        f"""CREATE UNLOGGED TABLE {visible_on_raw_rel} WITH (autovacuum_enabled = false) AS
SELECT v.location_key, v.npi, v.premise_key, v.address_key,
       v.effective_score, v.source_count, v.staged_distinct_payer_count,
       vca.is_multi_vis_ak
  FROM {visible_rel} AS v
  JOIN {vis_aks_rel} AS vca
    ON vca.npi = v.npi AND vca.address_key = v.address_key AND vca.premise_key = v.premise_key"""
    )
    await connection.execute(f"ANALYZE {visible_on_raw_rel}")
    await connection.execute(f"DROP TABLE IF EXISTS {visible_rel}")
    log_substep_elapsed("office_staged_flags", time.monotonic() - flags_started)


async def _materialize_office_visible_and_sites(
    connection: Any,
    ctx: _CandidatePlanContext,
    relation_by_stage: Mapping[str, str],
) -> str | None:
    """Build visible rows, multi-address raw sites, staged flags, and filtered visible_on_raw."""
    started = time.monotonic()
    prefix_cte, visible_cte = _visible_serving_cte_sql(
        ctx.staged_table,
        loo_scores_table=ctx.loo_scores_table,
        loo_plan=ctx.loo_plan,
        layout=ctx.layout,
        has_carried_loo=ctx.has_carried_loo,
        has_staged_confidence=ctx.has_staged_confidence,
        has_staged_telehealth_only=ctx.has_staged_telehealth_only,
    )
    visible_rel = relation_by_stage[_OFFICE_VISIBLE_TABLE]
    raw_sites_rel = relation_by_stage[_OFFICE_RAW_SITES_TABLE]
    raw_npis_rel = relation_by_stage[_OFFICE_RAW_NPIS_TABLE]
    vis_aks_rel = relation_by_stage[_OFFICE_VIS_AKS_TABLE]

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
        log_substep_elapsed("office_visible_and_sites", time.monotonic() - started, metrics={"empty": 1})
        return None
    await connection.execute(f"ANALYZE {raw_sites_rel}")
    await connection.execute(
        f"CREATE UNLOGGED TABLE {raw_npis_rel} WITH (autovacuum_enabled = false) AS "
        f"SELECT DISTINCT npi FROM {raw_sites_rel} ORDER BY npi"
    )
    await connection.execute(f"ALTER TABLE {raw_npis_rel} ADD PRIMARY KEY (npi)")
    await connection.execute(f"ANALYZE {raw_npis_rel}")
    await connection.execute(
        f"""CREATE UNLOGGED TABLE {vis_aks_rel} WITH (autovacuum_enabled = false) AS
SELECT v.npi,
       v.address_key,
       min(v.premise_key::text COLLATE "C")::uuid AS premise_key,
       (count(*) > 1) AS is_multi_vis_ak,
       (min(v.premise_key::text COLLATE "C") <> max(v.premise_key::text COLLATE "C")) AS has_vis_conflict
  FROM {visible_rel} AS v
  JOIN {raw_sites_rel} AS rs ON rs.npi = v.npi AND rs.premise_key = v.premise_key
 GROUP BY v.npi, v.address_key"""
    )
    await connection.execute(f"ANALYZE {vis_aks_rel}")
    log_substep_elapsed("office_visible_and_sites", time.monotonic() - started)
    await _materialize_staged_flags(connection, ctx, relation_by_stage)
    return raw_sites_rel


async def _materialize_office_source_stages(
    connection: Any,
    ctx: _CandidatePlanContext,
    relation_by_stage: Mapping[str, str],
) -> None:
    """Scan layout.base via parallel CTID waves (or serial fallback) into site_rows and conflict_witnesses."""
    from process.network_geo_search_office_parallel import (
        OfficeExtractInputs,
        OfficeExtractRelations,
        extract_office_sources,
    )

    has_nonempty_custom = (
        ctx.layout.custom is not None
        and await connection.fetchval(f"SELECT 1 FROM ONLY {_qualified(ctx.layout.custom)} LIMIT 1") is not None
    )
    inputs = OfficeExtractInputs(
        layout=ctx.layout,
        base_cols=ctx.base_cols,
        custom_cols=ctx.custom_cols,
        has_nonempty_custom=has_nonempty_custom,
    )
    relations = OfficeExtractRelations(
        raw_npis=relation_by_stage[_OFFICE_RAW_NPIS_TABLE],
        raw_sites=relation_by_stage[_OFFICE_RAW_SITES_TABLE],
        vis_aks=relation_by_stage[_OFFICE_VIS_AKS_TABLE],
        visible_on_raw=relation_by_stage[_OFFICE_VISIBLE_ON_RAW_TABLE],
        sv_dedup=relation_by_stage[_OFFICE_SV_DEDUP_TABLE],
        site_rows=relation_by_stage[_OFFICE_SITE_ROWS_TABLE],
        conflict_witnesses=relation_by_stage[_OFFICE_CONFLICT_WITNESSES_TABLE],
    )
    await extract_office_sources(connection, inputs, relations)


async def _materialize_postcommit_candidates(
    connection: Any,
    relation_by_stage: Mapping[str, str],
) -> tuple[str, str, str] | None:
    """Derive conflicts, eligible_visible, and multi-address candidate_sites from committed private stages."""
    started = time.monotonic()
    site_rows_rel = relation_by_stage[_OFFICE_SITE_ROWS_TABLE]
    conflict_witnesses_rel = relation_by_stage[_OFFICE_CONFLICT_WITNESSES_TABLE]
    visible_on_raw_rel = relation_by_stage[_OFFICE_VISIBLE_ON_RAW_TABLE]
    unmapped_rel = relation_by_stage[_OFFICE_UNMAPPED_TABLE]
    conflicts_rel = relation_by_stage[_OFFICE_CONFLICTS_TABLE]
    eligible_rel = relation_by_stage[_OFFICE_ELIGIBLE_TABLE]
    cand_sites_rel = relation_by_stage[_OFFICE_CAND_SITES_TABLE]

    await connection.execute(f"ANALYZE {site_rows_rel}")
    await connection.execute(f"ANALYZE {conflict_witnesses_rel}")
    await connection.execute(
        f"""CREATE UNLOGGED TABLE {conflicts_rel} WITH (autovacuum_enabled = false) AS
SELECT npi, address_key FROM {conflict_witnesses_rel}
UNION
SELECT npi, address_key FROM {unmapped_rel} WHERE has_staged_conflict"""
    )
    await connection.execute(f"ANALYZE {conflicts_rel}")
    await connection.execute(
        f"""CREATE UNLOGGED TABLE {eligible_rel} WITH (autovacuum_enabled = false) AS
SELECT v.location_key, v.npi, v.premise_key, v.address_key,
       v.effective_score, v.source_count, v.staged_distinct_payer_count
  FROM {visible_on_raw_rel} AS v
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
    has_sites = await connection.fetchval(f"SELECT 1 FROM {cand_sites_rel} LIMIT 1") is not None
    if has_sites:
        await connection.execute(f"ANALYZE {cand_sites_rel}")
    log_substep_elapsed("office_conflicts_and_eligible", time.monotonic() - started)
    if not has_sites:
        return None
    return conflicts_rel, eligible_rel, cand_sites_rel


async def _run_postcommit_office_planning(
    connection: Any,
    ctx: _CandidatePlanContext,
    relation_by_stage: Mapping[str, str],
) -> None:
    """Derive conflicts, eligible sites, and stream-plan office_map after base lock release."""
    from process.network_geo_search_parallel import build_settings_scope

    postcommit_drop_sql = drop_tables_sql([relation_by_stage[name] for name in _OFFICE_POSTCOMMIT_STAGE_TABLES])
    plan_started = time.monotonic()
    async with build_settings_scope(connection, extra_settings=_OFFICE_BUILD_SETTINGS):
        resolved = await _materialize_postcommit_candidates(connection, relation_by_stage)
        if resolved is not None:
            conflicts_rel, eligible_rel, cand_sites_rel = resolved
            site_rows_rel = relation_by_stage[_OFFICE_SITE_ROWS_TABLE]
            binary_sql = streaming_binary_candidates_sql(
                site_rows_rel=site_rows_rel,
                cand_sites_rel=cand_sites_rel,
                conflicts_rel=conflicts_rel,
                eligible_rel=eligible_rel,
            )
            fallback_sql = streaming_fallback_candidates_sql(
                site_rows_rel=site_rows_rel,
                cand_sites_rel=cand_sites_rel,
                conflicts_rel=conflicts_rel,
                eligible_rel=eligible_rel,
            )
            await stream_plan_office_map_from_candidates(
                connection,
                schema_name=ctx.schema_name,
                office_map_table_name=OFFICE_MAP_TABLE,
                candidates_relation=ctx.candidates,
                projection_name="network_geo_search",
                candidate_columns=_CANDIDATE_SELECT_COLUMNS,
                binary_copy_query=binary_sql,
                fallback_query=fallback_sql,
            )
        await connection.execute(postcommit_drop_sql)
    log_substep_elapsed("office_stream_plan", time.monotonic() - plan_started)


async def _stage_and_plan_office_candidates(connection: Any, ctx: _CandidatePlanContext) -> str | None:
    """Extract candidate sites in one source pass, release base lock, then stream-plan office_map."""
    from process.network_geo_search_parallel import build_settings_scope
    from process.network_phase_transactions import can_commit_phase, commit_phase, disable_coordinator_timeouts

    all_stage_names = (*_OFFICE_INTERMEDIATE_TABLES, _OFFICE_UNMAPPED_TABLE, _OFFICE_MEMBER_KEYS_TABLE)
    relation_by_stage = {name: _stage_rel(ctx.schema_name, name) for name in all_stage_names}
    precommit_drop_sql = drop_tables_sql([relation_by_stage[name] for name in _OFFICE_PRECOMMIT_ONLY_TABLES])
    await connection.execute(drop_tables_sql(list(relation_by_stage.values())))

    # Release any pinned address lock before staged-only visibility/site aggregation when phased
    # (skip when inline LOO will read layout.base directly).
    if can_commit_phase(connection) and (ctx.loo_scores_table is not None or ctx.loo_plan is None):
        await commit_phase(connection)
        if hasattr(connection, "is_in_transaction") and connection.is_in_transaction():
            await disable_coordinator_timeouts(connection)

    async with build_settings_scope(connection, extra_settings=_OFFICE_BUILD_SETTINGS):
        raw_sites_rel = await _materialize_office_visible_and_sites(connection, ctx, relation_by_stage)

    has_source_extract = False
    if raw_sites_rel is not None:
        await _materialize_office_source_stages(connection, ctx, relation_by_stage)
        has_source_extract = True
    await connection.execute(precommit_drop_sql)
    # Release AccessShareLock on the pinned address heap immediately after source extraction.
    await commit_phase(connection)
    if not has_source_extract:
        return None
    if hasattr(connection, "is_in_transaction") and connection.is_in_transaction():
        await disable_coordinator_timeouts(connection)
    overlap_hooks = _OFFICE_OVERLAP_HOOKS.get()
    if overlap_hooks is not None and overlap_hooks.on_post_extract is not None:
        overlap_hooks.on_post_extract()
    await _run_postcommit_office_planning(connection, ctx, relation_by_stage)
    return relation_by_stage[_OFFICE_UNMAPPED_TABLE]


async def _swap_and_validate_expanded_map(
    connection: Any,
    office_map: str,
    staged_table: str,
    expanded_ak_rel: str,
    expanded_rel: str,
) -> None:
    """Build bloat-free expanded office_map, swap it into place, and verify invariants against staged_table."""
    await connection.execute(
        f"""CREATE UNLOGGED TABLE {expanded_rel} WITH (autovacuum_enabled = false) AS
WITH cluster_keys AS (
    SELECT e.npi,
           e.office_key,
           array_agg(DISTINCT u.lk ORDER BY u.lk) AS all_location_keys
      FROM {expanded_ak_rel} AS e
     CROSS JOIN LATERAL unnest(e.ak_location_keys) AS u(lk)
     GROUP BY e.npi, e.office_key
)
SELECT om.npi::bigint AS npi,
       om.address_key::uuid AS address_key,
       om.office_key::uuid AS office_key,
       COALESCE(ck.all_location_keys, om.office_location_keys)::text[] AS office_location_keys
  FROM {office_map} AS om
  LEFT JOIN cluster_keys AS ck ON ck.npi = om.npi AND ck.office_key = om.office_key
 WHERE om.office_location_keys IS NOT NULL
    OR EXISTS (
        SELECT 1 FROM {expanded_ak_rel} AS e
         WHERE e.npi = om.npi AND e.address_key = om.address_key
    )"""
    )
    await connection.execute(f"DROP TABLE {office_map}")
    await connection.execute(f"ALTER TABLE {expanded_rel} RENAME TO {compact_identifier(OFFICE_MAP_TABLE)}")
    await connection.execute(
        f"ALTER TABLE {office_map} "
        "ALTER COLUMN npi SET NOT NULL, ALTER COLUMN address_key SET NOT NULL, ALTER COLUMN office_key SET NOT NULL"
    )
    await connection.execute(f"CREATE UNIQUE INDEX ON {office_map} (npi, address_key)")
    await connection.execute(f"ANALYZE {office_map}")
    await connection.execute(f"DROP TABLE IF EXISTS {expanded_ak_rel}")
    await _validate_office_map(connection, office_map, staged_table)


async def _resolve_verified_member_keys_source(
    connection: Any, office_map: str, staged_table: str, unmapped_rel: str, member_keys_rel: str
) -> str:
    """Return member_keys_rel when identity coverage and per-identity row counts match, else staged_table."""
    is_covered = await fetch_parallel_val(
        connection,
        f"""SELECT (
            NOT EXISTS (
                SELECT 1
                  FROM {office_map} AS om
                  LEFT JOIN {unmapped_rel} AS u
                    ON u.npi = om.npi AND u.address_key = om.address_key
                 WHERE u.npi IS NULL
            )
            AND NOT EXISTS (
                SELECT 1
                  FROM ONLY {unmapped_rel} AS u
                  LEFT JOIN (
                      SELECT npi, address_key, count(*)::bigint AS member_rows
                        FROM ONLY {member_keys_rel}
                       GROUP BY npi, address_key
                  ) AS mk
                    ON mk.npi = u.npi AND mk.address_key = u.address_key
                 WHERE COALESCE(mk.member_rows, 0) <> u.staged_rows
            )
            AND (SELECT count(*)::bigint FROM ONLY {member_keys_rel})
                = (SELECT COALESCE(sum(staged_rows), 0)::bigint FROM ONLY {unmapped_rel})
        )""",
    )
    if is_covered:
        return member_keys_rel
    logger.warning(
        "office_member_keys_fallback_to_staged unmapped=%s member_keys=%s",
        unmapped_rel,
        member_keys_rel,
    )
    return staged_table


async def _ensure_unmapped_and_member_keys(
    connection: Any,
    staged_table: str,
    unmapped_rel: str,
    member_keys_rel: str,
    *,
    has_staged_flags: bool,
) -> None:
    """Populate unmapped flags and narrow member_keys when candidate staging did not build them."""
    if has_staged_flags:
        return
    await connection.execute(f"DROP TABLE IF EXISTS {unmapped_rel}, {member_keys_rel}")
    flags_sql = fused_staged_flags_sql(staged_table, None, premise_column=OFFICE_STAGED_PREMISE_COLUMN)
    await connection.execute(f"CREATE UNLOGGED TABLE {unmapped_rel} WITH (autovacuum_enabled = false) AS {flags_sql}")
    await connection.execute(f"ANALYZE {unmapped_rel}")
    await _materialize_member_keys(connection, staged_table, unmapped_rel, member_keys_rel)


async def _finalize_and_validate_office_map(
    connection: Any,
    schema_name: str,
    office_map: str,
    staged_table: str,
    *,
    has_staged_flags: bool,
) -> None:
    """Merge unmapped multi-row identities, expand location keys bloat-free, and validate invariants."""
    started = time.monotonic()
    unmapped_rel = _stage_rel(schema_name, _OFFICE_UNMAPPED_TABLE)
    member_keys_rel = _stage_rel(schema_name, _OFFICE_MEMBER_KEYS_TABLE)
    expanded_ak_rel = _stage_rel(schema_name, _OFFICE_EXPANDED_AK_TABLE)
    expanded_rel = _stage_rel(schema_name, _OFFICE_EXPANDED_TABLE)

    await _ensure_unmapped_and_member_keys(
        connection, staged_table, unmapped_rel, member_keys_rel, has_staged_flags=has_staged_flags
    )

    await connection.execute(f"CREATE UNIQUE INDEX ON {office_map} (npi, address_key)")
    await connection.execute(
        f"""INSERT INTO {office_map} (npi, address_key, office_key, office_location_keys)
SELECT npi, address_key, address_key, NULL::text[]
  FROM {unmapped_rel}
 WHERE has_multi_rows
ON CONFLICT (npi, address_key) DO NOTHING"""
    )
    await connection.execute(f"ANALYZE {office_map}")
    keys_source = await _resolve_verified_member_keys_source(
        connection, office_map, staged_table, unmapped_rel, member_keys_rel
    )

    await connection.execute(f"DROP TABLE IF EXISTS {expanded_ak_rel}, {expanded_rel}")
    await connection.execute(
        f"""CREATE UNLOGGED TABLE {expanded_ak_rel} WITH (autovacuum_enabled = false) AS
SELECT d.npi,
       d.address_key,
       d.office_key,
       array_agg(d.location_key ORDER BY d.location_key) AS ak_location_keys
  FROM (
      SELECT DISTINCT om.npi,
                      om.address_key,
                      om.office_key,
                      (om.office_location_keys IS NOT NULL) AS has_cluster_keys,
                      g.location_key::text AS location_key
        FROM ONLY {keys_source} AS g
        JOIN {office_map} AS om ON om.npi = g.npi AND om.address_key = g.address_key
       WHERE g.location_key IS NOT NULL
  ) AS d
 GROUP BY d.npi, d.address_key, d.office_key, d.has_cluster_keys
HAVING d.has_cluster_keys OR count(*) >= 2"""
    )
    await connection.execute(f"ANALYZE {expanded_ak_rel}")
    await _swap_and_validate_expanded_map(connection, office_map, keys_source, expanded_ak_rel, expanded_rel)
    await connection.execute(f"DROP TABLE IF EXISTS {unmapped_rel}, {member_keys_rel}")
    log_substep_elapsed("office_expand_and_validate", time.monotonic() - started)


async def _drop_office_stage_tables_on_rollback(connection: Any, schema_name: str) -> None:
    """Drop committed office staging tables on the rolled-back coordinator while locked."""
    from contextlib import suppress

    is_closed = hasattr(connection, "is_closed") and connection.is_closed()
    in_tx = hasattr(connection, "is_in_transaction") and connection.is_in_transaction()
    if is_closed or in_tx:
        return
    drop_sql = drop_tables_sql([_stage_rel(schema_name, name) for name in OFFICE_STAGE_TABLES])
    with suppress(Exception):
        async with connection.transaction():
            await connection.execute("SET LOCAL lock_timeout = '5s'")
            await connection.execute(drop_sql)


async def _stage_office_candidates_if_eligible(
    connection: Any,
    schema_name: str,
    staged_table: str,
    candidates: str,
    layout: CompactNetworkLayout,
    *,
    loo_scores_table: str | None,
    loo_plan: Any,
    has_carried_loo: bool,
) -> str | None:
    """Stage and stream-plan office candidates when the base address heap exposes required columns."""
    col_probe_names = ("premise_key", "inferred_npi", "confidence_score", *(col for col, _ in _OPTIONAL_TEXT_COLUMNS))
    base_cols = await _relation_columns(connection, _qualified(layout.base), col_probe_names)
    if not ({"premise_key", "first_line", "second_line"} <= base_cols):
        return None
    custom_cols = (
        await _relation_columns(connection, _qualified(layout.custom), col_probe_names)
        if layout.custom is not None
        else frozenset()
    )
    staged_cols = await _relation_columns(connection, staged_table, ("confidence_score", "is_telehealth_only"))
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
        has_staged_confidence=("confidence_score" in staged_cols),
        has_staged_telehealth_only=("is_telehealth_only" in staged_cols),
    )
    return await _stage_and_plan_office_candidates(connection, plan_ctx)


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
    from process.network_phase_transactions import register_phase_rollback_cleanup

    async def _cleanup_after_rollback() -> None:
        await _drop_office_stage_tables_on_rollback(connection, schema_name)

    register_phase_rollback_cleanup(connection, _cleanup_after_rollback)

    office_map = _stage_rel(schema_name, OFFICE_MAP_TABLE)
    candidates = _stage_rel(schema_name, OFFICE_CANDIDATES_TABLE)
    await connection.execute(f"DROP TABLE IF EXISTS {office_map}, {candidates}")
    await connection.execute(create_office_map_table_sql(office_map))
    staged_flags_rel: str | None = None
    if has_staged_premise_key:
        staged_flags_rel = await _stage_office_candidates_if_eligible(
            connection,
            schema_name,
            staged_table,
            candidates,
            layout,
            loo_scores_table=loo_scores_table,
            loo_plan=loo_plan,
            has_carried_loo=has_carried_loo,
        )
    overlap_hooks = _OFFICE_OVERLAP_HOOKS.get()
    if overlap_hooks is not None and overlap_hooks.check_overlap_abort is not None:
        overlap_hooks.check_overlap_abort()
    async with build_settings_scope(connection, extra_settings=_OFFICE_BUILD_SETTINGS):
        await _finalize_and_validate_office_map(
            connection,
            schema_name,
            office_map,
            staged_table,
            has_staged_flags=(staged_flags_rel is not None),
        )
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
    not_null_by_col = {str(entry["attname"]): bool(entry["attnotnull"]) for entry in rows if "attname" in entry}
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

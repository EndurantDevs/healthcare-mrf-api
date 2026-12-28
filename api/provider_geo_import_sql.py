# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Pre-collapse filtering and bounded import-first prefilter SQL for imported geo reads."""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any

from api.custom_import_provider_sql import CompiledNpiEntityPrefilter, ProviderImportQuery
from api.provider_geo_scope_sql import (
    _NPI_INDEX_COVERED_COLUMNS,
    _SEARCH_ADDRESS_COLUMN,
    can_lookup_name_npis,
)
from api.ptg2_address_assurance_sql import geo_envelope_bounds
from process.provider_geo_search import DEFAULT_MIN_ADDRESS_SCORE

_IMPORT_PREFILTER_NPIS_PER_MILE = 2_500.0
_IMPORT_PREFILTER_MAX_NPIS = 35_000
_IMPORT_PREFILTER_ROW_MULTIPLIER = 4
_GEO_CENTER = "Geography(ST_MakePoint(CAST(:in_long AS double precision), CAST(:in_lat AS double precision)))"
_TYPE_ORDER_TEMPLATE = (
    "CASE {alias}._geo_row_type"
    " WHEN 'primary' THEN 0"
    " WHEN 'practice' THEN 1"
    " WHEN 'site' THEN 2"
    " WHEN 'secondary' THEN 3"
    " ELSE 9 END"
)
_BBOX_MIN_LAT_PARAM = "__custom_import_geo_bbox_min_lat"
_BBOX_MAX_LAT_PARAM = "__custom_import_geo_bbox_max_lat"
_BBOX_MIN_LONG_PARAM = "__custom_import_geo_bbox_min_long"
_BBOX_MAX_LONG_PARAM = "__custom_import_geo_bbox_max_long"
COLLAPSED_GEO_RELATION = "_collapsed_eligible_geo"


@dataclass(frozen=True, slots=True)
class ImportPrefilterPlan:
    """Resolved bounded import-first prefilter configuration and bounding-box parameters."""

    prefilter: CompiledNpiEntityPrefilter
    npi_cap: int
    row_cap: int
    bbox_parameters: Mapping[str, float]


@dataclass(frozen=True, slots=True)
class RawGeoCteSpec:
    """SQL fragments needed to render an uncollapsed projected eligible-geo CTE."""

    nearby: Any
    preceding_ctes: str
    relation_name: str
    npi_column: str
    geography: str
    from_sql: str
    where_sql: str
    row_keys: Sequence[str]
    score_expr: str | None
    calibrated_score_expr: str | None = None


@dataclass(frozen=True, slots=True)
class PrefilterSourceSpec:
    """Normalized source fragments checked before enabling bounded import-first prefiltering."""

    plan_member_sql: str | None
    deferred_provider_sql: str
    npi_column: str
    geo_source: str
    filters: str
    raw_projection: str


@dataclass(frozen=True, slots=True)
class FilteredCollapseSpec:
    """SQL fragments needed to filter raw geo rows by imported NPIs and deduplicate survivors."""

    nearby: Any
    source_relation: str
    import_relation: str
    target_relation: str
    row_keys: Sequence[str]
    score_expr: str | None
    calibrated_score_expr: str | None
    deferred_provider_sql: str
    tiebreaker_column: str


def should_defer_geo_collapse(import_context: ProviderImportQuery, nearby: Any) -> bool:
    """Defer projected office/address deduplication until after required-match import filtering."""
    return bool(
        import_context.require_match
        and not getattr(import_context, "exclude_match", False)
        and nearby.search_table_sql
        and nearby.combined_po_branch is None
    )


def raw_geo_output_columns(
    nearby: Any,
    *,
    row_keys: Sequence[str],
    score_expr: str | None,
    calibrated_score_expr: str | None,
) -> tuple[str, ...]:
    """Return the canonical column names emitted by a pre-collapse raw eligible-geo CTE."""
    columns = ["npi_code", "address_key", "_geo_point", *(f"_geo_address_{col}" for col in row_keys), "_geo_row_type"]
    if getattr(nearby, "use_office_identity", False):
        columns.extend(("_geo_office_key", "_geo_shares_office"))
        if calibrated_score_expr and calibrated_score_expr != score_expr:
            columns.append("_geo_calibrated_score")
    if score_expr:
        columns.append("_geo_effective_score")
    return tuple(columns)


def raw_geo_projection_sql(
    nearby: Any,
    *,
    npi_column: str,
    geography: str,
    row_keys: Sequence[str],
    score_expr: str | None,
    calibrated_score_expr: str | None,
) -> str:
    """Render the SELECT list for an uncollapsed projected eligible-geo CTE."""
    expressions = [
        f"{npi_column} AS npi_code",
        "a.address_key",
        f"{geography} AS _geo_point",
        *(f"a.{col} AS _geo_address_{col}" for col in row_keys),
        "a.type AS _geo_row_type",
    ]
    if getattr(nearby, "use_office_identity", False):
        expressions.extend(("a.office_key AS _geo_office_key", "a.shares_office AS _geo_shares_office"))
        if calibrated_score_expr and calibrated_score_expr != score_expr:
            expressions.append(f"{calibrated_score_expr} AS _geo_calibrated_score")
    if score_expr:
        expressions.append(f"{score_expr} AS _geo_effective_score")
    return ",\n           ".join(expressions)


def render_raw_geo_cte_sql(spec: RawGeoCteSpec) -> str:
    """Render one uncollapsed projected eligible-geo CTE preserving all inputs needed for later collapse."""
    projection = raw_geo_projection_sql(
        spec.nearby,
        npi_column=spec.npi_column,
        geography=spec.geography,
        row_keys=spec.row_keys,
        score_expr=spec.score_expr,
        calibrated_score_expr=spec.calibrated_score_expr,
    )
    return f"""{spec.preceding_ctes}{spec.relation_name} AS MATERIALIZED (
    SELECT {projection}
      FROM {spec.from_sql}
     WHERE {spec.where_sql}
)"""


def _finite_geo_coords(native_parameters: Mapping[str, object]) -> tuple[float, float, float] | None:
    try:
        in_lat = float(native_parameters["in_lat"])
        in_long = float(native_parameters["in_long"])
        radius = float(native_parameters["radius"])
    except KeyError, TypeError, ValueError:
        return None
    if not (math.isfinite(in_lat) and math.isfinite(in_long) and math.isfinite(radius)):
        return None
    if not (-90.0 <= in_lat <= 90.0 and -180.0 <= in_long <= 180.0 and radius > 0.0):
        return None
    return in_lat, in_long, radius


def _prefilter_referenced_columns(raw_projection: str, filters: str) -> set[str]:
    return {
        col.lower() for fragment in (raw_projection, filters) for col in _SEARCH_ADDRESS_COLUMN.findall(fragment)
    } | {"npi", "lat", "long", "geo", "address_score"}


def resolve_import_prefilter_plan(
    import_context: ProviderImportQuery,
    nearby: Any,
    native_parameters: Mapping[str, object],
    source_spec: PrefilterSourceSpec,
) -> ImportPrefilterPlan | None:
    """Return a bounded import-first prefilter plan when the covering NPI index can execute index-only."""
    prefilter = getattr(import_context, "prefilter_compiled", None)
    if (
        prefilter is None
        or not should_defer_geo_collapse(import_context, nearby)
        or source_spec.plan_member_sql is not None
        or nearby.plan_member_sql is not None
        or getattr(nearby, "claims_scope", None) is not None
        or source_spec.deferred_provider_sql
        or not nearby.search_provider_facts
        or not nearby.search_has_npi_index
        or bool(nearby.ilike_clause)
        or not nearby.has_inline_provider_facts
        or not can_lookup_name_npis(nearby)
        or source_spec.npi_column != "a.npi"
        or source_spec.geo_source != f"{nearby.search_table_sql} AS a"
    ):
        return None
    coords = _finite_geo_coords(native_parameters)
    if coords is None:
        return None
    in_lat, in_long, radius = coords
    npi_cap = min(max(int(radius * _IMPORT_PREFILTER_NPIS_PER_MILE), 0), _IMPORT_PREFILTER_MAX_NPIS)
    if (
        npi_cap < 1
        or not _prefilter_referenced_columns(source_spec.raw_projection, source_spec.filters)
        <= _NPI_INDEX_COVERED_COLUMNS
    ):
        return None
    bounds = geo_envelope_bounds(in_lat, in_long, radius)
    bbox_parameters = MappingProxyType(
        {
            _BBOX_MIN_LAT_PARAM: bounds["geo_min_lat"],
            _BBOX_MAX_LAT_PARAM: bounds["geo_max_lat"],
            _BBOX_MIN_LONG_PARAM: bounds["geo_min_long"],
            _BBOX_MAX_LONG_PARAM: bounds["geo_max_long"],
        }
    )
    return ImportPrefilterPlan(
        prefilter=prefilter,
        npi_cap=npi_cap,
        row_cap=npi_cap * _IMPORT_PREFILTER_ROW_MULTIPLIER,
        bbox_parameters=bbox_parameters,
    )


def _prefilter_bbox_predicate() -> str:
    return (
        f"(a.lat)::double precision BETWEEN CAST(:{_BBOX_MIN_LAT_PARAM} AS double precision)"
        f" AND CAST(:{_BBOX_MAX_LAT_PARAM} AS double precision)\n"
        f"       AND (a.long)::double precision BETWEEN CAST(:{_BBOX_MIN_LONG_PARAM} AS double precision)"
        f" AND CAST(:{_BBOX_MAX_LONG_PARAM} AS double precision)"
    )


def render_prefiltered_raw_geo_cte_sql(
    plan: ImportPrefilterPlan,
    *,
    relation_name: str,
    search_table_sql: str,
    raw_projection: str,
    filters: str,
    radius: str,
) -> str:
    """Render adaptive import-first index-only NPI lookup with automatic GiST fallback over cap."""
    over_cap_sql = (
        f"(EXISTS (SELECT 1 FROM _import_prefilter_rows OFFSET {plan.row_cap} LIMIT 1)"
        f" OR EXISTS (SELECT 1 FROM _import_prefilter_bindings OFFSET {plan.npi_cap} LIMIT 1))"
    )
    lateral_cols = ", ".join(f"a.{col}" for col in sorted(_prefilter_referenced_columns(raw_projection, filters)))
    return f"""_import_prefilter_rows AS MATERIALIZED (
    {plan.prefilter.binding_rows.sql}
    LIMIT {plan.row_cap + 1}
),
_import_prefilter_bindings AS MATERIALIZED (
    SELECT DISTINCT entity_binding_id
      FROM _import_prefilter_rows
     WHERE NOT EXISTS (SELECT 1 FROM _import_prefilter_rows OFFSET {plan.row_cap} LIMIT 1)
     LIMIT {plan.npi_cap + 1}
),
_import_prefilter_npis AS MATERIALIZED (
    SELECT DISTINCT _prefilter_npis.npi
      FROM ({plan.prefilter.entity_lookup.sql}) AS _prefilter_npis
     WHERE NOT {over_cap_sql}
     ORDER BY _prefilter_npis.npi
),
{relation_name} AS MATERIALIZED (
    SELECT {raw_projection}
      FROM _import_prefilter_npis AS _import_candidate
     CROSS JOIN LATERAL (
         SELECT {lateral_cols}
           FROM {search_table_sql} AS a
          WHERE a.npi = _import_candidate.npi
            AND a.address_score >= {DEFAULT_MIN_ADDRESS_SCORE}
         OFFSET 0
     ) AS a
     WHERE NOT {over_cap_sql}
       AND {_prefilter_bbox_predicate()}
       AND ST_DWithin(a.geo, {_GEO_CENTER}, {radius}){filters}
    UNION ALL
    SELECT {raw_projection}
      FROM {search_table_sql} AS a
     WHERE {over_cap_sql}
       AND ST_DWithin(a.geo, {_GEO_CENTER}, {radius}){filters}
)"""


def _render_office_filtered_collapse_sql(spec: FilteredCollapseSpec, membership_where: str) -> str:
    has_distinct_cal = bool(spec.calibrated_score_expr and spec.calibrated_score_expr != spec.score_expr)
    cal_select = "a._geo_calibrated_score,\n           " if has_distinct_cal else ""
    eff_select = "a._geo_effective_score,\n           " if spec.score_expr else ""
    cal_order = "_geo_calibrated_score DESC NULLS LAST,\n              " if has_distinct_cal else ""
    eff_order = "_geo_effective_score DESC NULLS LAST,\n              " if spec.score_expr else ""
    member_tiebreaker = ", ".join(f"a._geo_address_{col} ASC" for col in spec.row_keys)
    outer_tiebreaker = ", ".join(f"_geo_address_{col} ASC" for col in spec.row_keys)
    alias_keys = ",\n           ".join(f"a._geo_address_{col}" for col in spec.row_keys)
    outer_keys = ",\n           ".join(f"_geo_address_{col}" for col in spec.row_keys)
    return f"""{spec.target_relation}_members AS (
    SELECT a.npi_code,
           a.address_key,
           a._geo_point <-> {_GEO_CENTER} AS member_distance_meters,
           MIN(a._geo_point <-> {_GEO_CENTER}) OVER (PARTITION BY a.npi_code, a._geo_office_key) AS cursor_distance_meters,
           FIRST_VALUE(a._geo_point) OVER (
               PARTITION BY a.npi_code, a._geo_office_key
               ORDER BY a._geo_point <-> {_GEO_CENTER} ASC, {member_tiebreaker}
           ) AS _geo_nearest_geo,
           {alias_keys},
           a._geo_office_key,
           a._geo_shares_office,
           {cal_select}{eff_select}a._geo_row_type
      FROM {spec.source_relation} AS a
     WHERE {membership_where}
),
{spec.target_relation} AS MATERIALIZED (
    SELECT DISTINCT ON (npi_code, _geo_office_key)
           npi_code,
           address_key,
           cursor_distance_meters,
           ST_Distance(_geo_nearest_geo, {_GEO_CENTER}) AS _geo_public_distance_meters,
           {outer_keys},
           _geo_office_key,
           _geo_shares_office
      FROM {spec.target_relation}_members
     ORDER BY npi_code ASC,
              _geo_office_key ASC,
              {cal_order}{eff_order}(address_key <> _geo_office_key) ASC,
              member_distance_meters ASC,
              CASE _geo_row_type
                  WHEN 'primary' THEN 0
                  WHEN 'practice' THEN 1
                  WHEN 'site' THEN 2
                  WHEN 'secondary' THEN 3
                  ELSE 9
              END ASC,
              {outer_tiebreaker}
)"""


def _render_address_filtered_collapse_sql(spec: FilteredCollapseSpec, membership_where: str) -> str:
    alias_keys = ",\n           ".join(f"a._geo_address_{col}" for col in spec.row_keys)
    score_order = "a._geo_effective_score DESC NULLS LAST,\n              " if spec.score_expr else ""
    return f"""{spec.target_relation} AS MATERIALIZED (
    SELECT DISTINCT ON (a.npi_code, a.address_key)
           a.npi_code,
           a.address_key,
           a._geo_point <-> {_GEO_CENTER} AS cursor_distance_meters,
           {alias_keys}
      FROM {spec.source_relation} AS a
     WHERE {membership_where}
     ORDER BY a.npi_code ASC,
              a.address_key ASC,
              a._geo_point <-> {_GEO_CENTER} ASC,
              {score_order}{_TYPE_ORDER_TEMPLATE.format(alias="a")} ASC,
              a._geo_address_{spec.tiebreaker_column} ASC
)"""


def render_filtered_collapse_cte_sql(spec: FilteredCollapseSpec) -> str:
    """Filter raw geo rows by required imported NPIs, then deduplicate only surviving rows."""
    provider_guard = spec.deferred_provider_sql.format(alias="a") if spec.deferred_provider_sql else ""
    membership_where = (
        f"(a.npi_code::text IN (SELECT entity_value FROM {spec.import_relation})) IS TRUE{provider_guard}"
    )
    if getattr(spec.nearby, "use_office_identity", False):
        return _render_office_filtered_collapse_sql(spec, membership_where)
    return _render_address_filtered_collapse_sql(spec, membership_where)


__all__ = (
    "COLLAPSED_GEO_RELATION",
    "FilteredCollapseSpec",
    "ImportPrefilterPlan",
    "PrefilterSourceSpec",
    "RawGeoCteSpec",
    "raw_geo_output_columns",
    "raw_geo_projection_sql",
    "render_filtered_collapse_cte_sql",
    "render_prefiltered_raw_geo_cte_sql",
    "render_raw_geo_cte_sql",
    "resolve_import_prefilter_plan",
    "should_defer_geo_collapse",
)

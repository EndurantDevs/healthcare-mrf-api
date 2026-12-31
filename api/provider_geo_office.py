# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Nearby geo-search logical office-identity helpers (office.v1 contract)."""

from __future__ import annotations

import os
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from typing import Any
from uuid import UUID

from sqlalchemy import text

from api.network_address_scope import current_network_address_scope
from api.network_canonical_office_promotion import (
    bind_promoted_office_members,
    is_eligible_promotion_scope,
    record_promoted_office_members,
)
from api.network_geo_canonical_promotion import (
    has_geo_site_promotion_candidates,
    promote_geo_page_canonical_offices,
)
from api.npi_address_alias_hydration import (
    _FAX_TUPLE_FIELDS,
    _PHONE_TUPLE_FIELDS,
    MERGED_ADDRESS_KEYS_FIELD,
    PROMOTED_INTERNAL_FIELDS,
    PUBLIC_MERGED_ADDRESS_KEYS_FIELD,
    _merge_collapsed_source_counts,
    _merge_contact_tuple,
    _merge_unique_list_values,
    bind_merged_office_location_keys,
    record_merged_office_location_keys,
)
from api.npi_address_site_collapse import (
    bind_merged_office_address_keys,
    record_merged_office_address_keys,
)
from api.npi_address_site_collapse_native import fast_canonical_uuid

GEO_OFFICE_COLLAPSE_ENV = "HLTHPRT_GEO_OFFICE_COLLAPSE"
OFFICE_IDENTITY_MODE = "office.v1"
ADDRESS_IDENTITY_MODE = "address.v1"
OFFICE_MIN_ADDRESS_SCORE = 45
_TRUTHY_ENV_VALUES = frozenset({"1", "true", "yes", "on"})
_TYPE_ORDER = {"primary": 0, "practice": 1, "site": 2, "secondary": 3}
_UNMANAGED_ASSOCIATION_ARRAY_FIELDS: tuple[str, ...] = (
    "address_sources",
    "provider_directory_sources",
    "taxonomy_array",
    "procedures_array",
    "medications_array",
    "aca_plan_array",
    "aca_network_array",
    "ptg_plan_array",
    "ptg_source_array",
    "group_plan_array",
    "plans_network_array",
)
_GEO_CENTER = "Geography(ST_MakePoint(CAST(:in_long AS double precision), CAST(:in_lat AS double precision)))"


@dataclass(frozen=True, slots=True)
class EligibleOfficeSibling:
    """One request-eligible physical row belonging to a collapsed nearby office."""

    npi: int
    office_key: str
    address_key: str
    location_key: str
    row_type: str
    distance_meters: float
    effective_score: int | None
    calibrated_score: int | None = None


@dataclass(frozen=True, slots=True)
class OfficeSiblingResolution:
    """Resolved request-eligible siblings, preferred display winners, and location bounds for a page."""

    best_by_office: dict[tuple[int, str], EligibleOfficeSibling]
    eligible_aks_by_office: dict[tuple[int, str], tuple[str, ...]]
    eligible_lks_by_office: dict[tuple[int, str], tuple[str, ...]]
    eligible_lks_by_office_ak: dict[tuple[int, str], tuple[str, ...]]


@dataclass(frozen=True, slots=True)
class PageOfficeHydrationPlan:
    """Request-scoped merged address-key, promoted-member, and physical location-key bindings."""

    merged_keys_by_office: dict[tuple[int, str], tuple[str, ...]]
    allowed_location_keys_by_office: dict[tuple[int, str], tuple[str, ...]]
    promoted_members_by_office: dict[tuple[int, str], tuple[str, ...]] = field(default_factory=dict)


def is_geo_office_collapse_enabled() -> bool:
    """Return True when nearby office.v1 deduplication is enabled for this reader."""
    return os.getenv(GEO_OFFICE_COLLAPSE_ENV, "").strip().lower() in _TRUTHY_ENV_VALUES


def should_defer_office_cursor(min_score: int) -> bool:
    """Defer nearby cursor decoding until projection capabilities resolve when office.v1 may activate."""
    return is_geo_office_collapse_enabled() and int(min_score) >= OFFICE_MIN_ADDRESS_SCORE


def should_use_geo_office_identity(
    *,
    min_score: int,
    has_office_key: bool,
    has_search_projection: bool,
    is_combined_po: bool,
    has_enforced_score_floor: bool = True,
) -> bool:
    """Enable office.v1 only on >=45 projected searches with an enforced score floor and safe mode."""
    return (
        is_geo_office_collapse_enabled()
        and int(min_score) >= OFFICE_MIN_ADDRESS_SCORE
        and bool(has_office_key)
        and bool(has_search_projection)
        and bool(has_enforced_score_floor)
        and not bool(is_combined_po)
    )


def nearby_identity_column(nearby: Any) -> str:
    """Return the active nearby grouping column (office_key in office.v1, address_key in address.v1)."""
    return "office_key" if getattr(nearby, "use_office_identity", False) else "address_key"


def nearby_shares_column(nearby: Any) -> str:
    """Return the active nearby shared-row flag column."""
    return "shares_office" if getattr(nearby, "use_office_identity", False) else "shares_identity"


def nearby_projected_total_sql(nearby: Any, *, alias: str = "a") -> str:
    """Return the exact projected count expression matching the active identity mode."""
    key_col = nearby_identity_column(nearby)
    shares_col = nearby_shares_column(nearby)
    return (
        f"COUNT(*) FILTER (WHERE NOT {alias}.{shares_col}) "
        f"+ COUNT(DISTINCT ({alias}.npi, {alias}.{key_col})) FILTER (WHERE {alias}.{shares_col})"
    )


def nearby_office_member_tie_order(nearby: Any, *, alias: str = "a") -> str:
    """Prefer the canonical office winner when members of one office tie on distance."""
    if not getattr(nearby, "use_office_identity", False):
        return ""
    return f"({alias}.address_key <> {alias}.office_key) ASC,\n              "


def nearby_office_page_columns(nearby: Any, *, alias: str = "a") -> str:
    """Project covered office identity and sharing flag through page_geo/hydrated_geo without heap fetches."""
    if not getattr(nearby, "use_office_identity", False):
        return ""
    return (
        f",\n           {alias}.office_key AS _geo_office_key,\n           {alias}.shares_office AS _geo_shares_office"
    )


def nearby_hydrated_office_columns(nearby: Any) -> str:
    """Carry office identity columns from page_geo into hydrated_geo (absent on entity_address_unified)."""
    if not getattr(nearby, "use_office_identity", False):
        return ""
    return ",\n           page_geo._geo_office_key,\n           page_geo._geo_shares_office"


@dataclass(frozen=True, slots=True)
class OfficeEligibleCteSpec:
    """SQL fragments for rendering an office.v1 eligible-members CTE."""

    preceding_ctes: str
    relation_name: str
    npi_column: str
    geography: str
    geo_center: str
    from_sql: str
    where_sql: str
    row_keys: Sequence[str]
    office_page_cols: str
    score_expr: str | None
    calibrated_score_expr: str | None = None


def render_office_eligible_cte_sql(spec: OfficeEligibleCteSpec) -> str:
    """Render office.v1 eligible CTE with nearest-member spheroidal distance and calibrated-first display ranking."""
    address_key_columns = ",\n           ".join(f"a.{column} AS _geo_address_{column}" for column in spec.row_keys)
    outer_key_columns = ",\n           ".join(f"_geo_address_{column}" for column in spec.row_keys)
    member_tiebreaker = ", ".join(f"a.{column} ASC" for column in spec.row_keys)
    outer_tiebreaker = ", ".join(f"_geo_address_{column} ASC" for column in spec.row_keys)
    cal_expr = spec.calibrated_score_expr
    has_distinct_cal = bool(cal_expr and cal_expr != spec.score_expr)
    cal_select = f"{cal_expr} AS _geo_calibrated_score,\n           " if has_distinct_cal else ""
    eff_select = f"{spec.score_expr} AS _geo_effective_score,\n           " if spec.score_expr else ""
    cal_order = "_geo_calibrated_score DESC NULLS LAST,\n              " if has_distinct_cal else ""
    eff_order = "_geo_effective_score DESC NULLS LAST,\n              " if spec.score_expr else ""
    return f"""{spec.preceding_ctes}{spec.relation_name}_members AS (
    SELECT {spec.npi_column} AS npi_code,
           a.address_key,
           {spec.geography} <-> {spec.geo_center} AS member_distance_meters,
           MIN({spec.geography} <-> {spec.geo_center}) OVER (PARTITION BY {spec.npi_column}, a.office_key) AS cursor_distance_meters,
           FIRST_VALUE({spec.geography}) OVER (
               PARTITION BY {spec.npi_column}, a.office_key
               ORDER BY {spec.geography} <-> {spec.geo_center} ASC, {member_tiebreaker}
           ) AS _geo_nearest_geo,
           {address_key_columns}{spec.office_page_cols},
           {cal_select}{eff_select}a.type AS _geo_row_type
      FROM {spec.from_sql}
     WHERE {spec.where_sql}
),
{spec.relation_name} AS MATERIALIZED (
    SELECT DISTINCT ON (npi_code, _geo_office_key)
           npi_code,
           address_key,
           cursor_distance_meters,
           ST_Distance(_geo_nearest_geo, {spec.geo_center}) AS _geo_public_distance_meters,
           {outer_key_columns},
           _geo_office_key,
           _geo_shares_office
      FROM {spec.relation_name}_members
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


def nearby_cursor_key_column(use_office_identity: bool) -> str:
    """Return the keyset third-column name inside native_eligible_geo for nearby cursor filters."""
    return "_geo_office_key" if use_office_identity else "address_key"


def append_office_cursor_scope(
    values: list[tuple[str, Any]],
    *,
    use_office_identity: bool,
    geo_source: str | None,
) -> None:
    """Pin office.v1 mode and active projection table into the cursor scope hash."""
    if not use_office_identity:
        return
    values.append(("nearby_identity_mode", OFFICE_IDENTITY_MODE))
    if geo_source:
        values.append(("nearby_office_source", str(geo_source)))


def office_counted_with_suffix(use_office_identity: bool, geo_source: str | None) -> tuple[Any, ...]:
    """Return extra counted_with tuple entries isolating office.v1 totals from address.v1 totals."""
    if not use_office_identity:
        return ()
    return (OFFICE_IDENTITY_MODE, str(geo_source or ""))


def resolve_near_row_identity(
    npi_value: int,
    address_key_value: Any,
    row_dict: Mapping[str, Any],
    *,
    use_office_identity: bool,
) -> tuple[int, str]:
    """Return the page deduplication key for one hydrated nearby row."""
    if use_office_identity and row_dict.get("_geo_office_key") is not None:
        return (npi_value, str(row_dict["_geo_office_key"]).lower())
    return (npi_value, str(address_key_value).lower())


def attach_near_office_metadata(
    provider_by_field: dict[str, Any],
    row_dict: Mapping[str, Any],
    *,
    use_office_identity: bool,
) -> None:
    """Carry internal office.v1 cursor and sibling metadata on one hydrated nearby provider dict."""
    if not use_office_identity:
        return
    if row_dict.get("_geo_office_key") is not None:
        provider_by_field["_geo_office_key"] = row_dict["_geo_office_key"]
        provider_by_field["_cursor_office_key"] = row_dict["_geo_office_key"]
    if row_dict.get("_geo_shares_office") is not None:
        provider_by_field["_geo_shares_office"] = bool(row_dict["_geo_shares_office"])
    raw_loc = row_dict.get("location_key") or row_dict.get("_geo_address_location_key")
    if raw_loc not in (None, ""):
        provider_by_field["_geo_location_key"] = str(raw_loc).strip()


def near_cursor_identity_key(final_result: Mapping[str, Any], *, use_office_identity: bool) -> Any:
    """Return the native cursor UUID key (office_key in office.v1, address_key in address.v1) for next_cursor."""
    if use_office_identity and final_result.get("_cursor_office_key") is not None:
        return final_result["_cursor_office_key"]
    return final_result.get("_cursor_address_key")


def _extract_shared_page_office_targets(
    provider_results: Sequence[Mapping[str, Any]],
) -> tuple[list[int], list[str], list[str], dict[tuple[int, str], str]]:
    """Collect NPIs, office_keys, and page location_keys for page rows needing sibling resolution."""
    sibling_npis: list[int] = []
    seen_npis: set[int] = set()
    sibling_office_keys: list[str] = []
    seen_office_keys: set[str] = set()
    page_location_keys: list[str] = []
    seen_locations: set[str] = set()
    shown_ak_by_office: dict[tuple[int, str], str] = {}

    for provider_row in provider_results:
        if not isinstance(provider_row, Mapping):
            continue
        is_shared = bool(provider_row.get("_geo_shares_office")) or bool(provider_row.get("_geo_office_location_keys"))
        if not is_shared:
            continue
        raw_npi = provider_row.get("npi")
        shown_ak = fast_canonical_uuid(provider_row.get("address_key"))
        office_key = fast_canonical_uuid(provider_row.get("_geo_office_key")) or shown_ak
        if raw_npi is None or not shown_ak or not office_key:
            continue
        npi_int = int(raw_npi)
        shown_ak_by_office[(npi_int, office_key)] = shown_ak
        if npi_int not in seen_npis:
            seen_npis.add(npi_int)
            sibling_npis.append(npi_int)
        if office_key not in seen_office_keys:
            seen_office_keys.add(office_key)
            sibling_office_keys.append(office_key)
        raw_loc = provider_row.get("_geo_location_key") or provider_row.get("location_key")
        loc_str = str(raw_loc or "").strip()
        if loc_str and loc_str not in seen_locations:
            seen_locations.add(loc_str)
            page_location_keys.append(loc_str)
    return sibling_npis, sibling_office_keys, page_location_keys, shown_ak_by_office


def _sibling_rank_key(sibling: EligibleOfficeSibling) -> tuple[int, int, int, float, int, str]:
    """Order request-eligible physical siblings by calibrated score (NULLS LAST), effective score, canonical, nearest."""
    cal_rank = -sibling.calibrated_score if sibling.calibrated_score is not None else 1
    eff_rank = -sibling.effective_score if sibling.effective_score is not None else 1
    non_canonical = 0 if sibling.address_key == sibling.office_key else 1
    type_rank = _TYPE_ORDER.get(sibling.row_type.strip().lower(), 9)
    return (cal_rank, eff_rank, non_canonical, sibling.distance_meters, type_rank, sibling.location_key)


def _strip_page_verified_predicates(nearby: Any) -> Any:
    """Remove already-verified NPI-level plan membership and ILIKE filters before sibling re-filtering."""
    from api.provider_geo_scope_sql import strip_plan_membership_clause

    local_extra = nearby.extra_clause
    if getattr(nearby, "plan_member_sql", None):
        stripped, _removed = strip_plan_membership_clause(local_extra, nearby.plan_member_sql)
        if stripped is not None:
            local_extra = stripped
    return replace(nearby, extra_clause=local_extra, ilike_clause="", plan_member_sql=None)


def _build_sibling_query_sql(nearby: Any) -> str:
    """Build the index-backed SQL query fetching all request-eligible physical siblings of page offices."""
    from api.provider_geo_sql import (
        _search_geo_predicates,
        _search_npi_source,
        _taxonomy_filter_where,
        nearby_calibrated_score_expr_sql,
        nearby_effective_score_expr_sql,
    )

    stripped_nearby = _strip_page_verified_predicates(nearby)
    taxonomy_where = _taxonomy_filter_where(stripped_nearby, on_search=True)
    _npi_col, npi_join = _search_npi_source(stripped_nearby)
    predicates = _search_geo_predicates(stripped_nearby, taxonomy_where)
    score_expr = nearby_effective_score_expr_sql(stripped_nearby, alias="a") or "NULL::integer"
    cal_expr = nearby_calibrated_score_expr_sql(stripped_nearby, alias="a") or score_expr
    select_cols = (
        f"a.npi, a.office_key, a.address_key, a.location_key, a.type, "
        f"a.geo <-> {_GEO_CENTER} AS member_distance_meters, "
        f"{cal_expr} AS _calibrated_score, "
        f"{score_expr} AS _effective_score"
    )
    if getattr(stripped_nearby, "search_provider_facts", False):
        score_index_guard = (
            f"\n   AND a.address_score >= {OFFICE_MIN_ADDRESS_SCORE}"
            if getattr(stripped_nearby, "search_has_address_score", False)
            else ""
        )
        return (
            f"SELECT {select_cols}\n"
            f"  FROM {stripped_nearby.search_table_sql} AS a{npi_join}\n"
            " WHERE a.npi = ANY(CAST(:_office_sibling_npis AS bigint[]))\n"
            f"   AND a.office_key = ANY(CAST(:_office_sibling_office_keys AS uuid[])){score_index_guard}\n"
            f"   AND {predicates}"
        )
    return (
        "WITH page_siblings AS (\n"
        "    SELECT DISTINCT unnest(p.office_location_keys) AS location_key\n"
        f"      FROM {stripped_nearby.search_table_sql} AS p\n"
        "     WHERE p.location_key = ANY(CAST(:_office_page_location_keys AS text[]))\n"
        "       AND p.office_location_keys IS NOT NULL\n"
        "    UNION\n"
        "    SELECT unnest(CAST(:_office_page_location_keys AS text[])) AS location_key\n"
        ")\n"
        f"SELECT {select_cols}\n"
        "  FROM page_siblings AS ps\n"
        f"  JOIN {stripped_nearby.search_table_sql} AS a ON a.location_key = ps.location_key{npi_join}\n"
        " WHERE a.npi = ANY(CAST(:_office_sibling_npis AS bigint[]))\n"
        "   AND a.office_key = ANY(CAST(:_office_sibling_office_keys AS uuid[]))\n"
        f"   AND {predicates}"
    )


def _parse_sibling_record(record: Any) -> EligibleOfficeSibling | None:
    mapping = getattr(record, "_mapping", None)
    if mapping is None:
        return None
    npi_val = mapping.get("npi")
    office_key = fast_canonical_uuid(mapping.get("office_key"))
    address_key = fast_canonical_uuid(mapping.get("address_key"))
    location_key = str(mapping.get("location_key") or "").strip()
    if npi_val is None or not office_key or not address_key or not location_key:
        return None
    raw_score = mapping.get("_effective_score")
    score_int = int(round(float(raw_score))) if raw_score is not None else None
    raw_cal = mapping.get("_calibrated_score")
    cal_int = int(round(float(raw_cal))) if raw_cal is not None else None
    raw_dist = mapping.get("member_distance_meters")
    dist_val = float(raw_dist) if raw_dist is not None else 0.0
    return EligibleOfficeSibling(
        npi=int(npi_val),
        office_key=office_key,
        address_key=address_key,
        location_key=location_key,
        row_type=str(mapping.get("type") or ""),
        distance_meters=dist_val,
        effective_score=score_int,
        calibrated_score=cal_int,
    )


async def resolve_page_office_siblings(
    connection: Any,
    provider_results: Sequence[Mapping[str, Any]],
    *,
    nearby: Any,
    query_parameters_by_name: Mapping[str, Any],
) -> OfficeSiblingResolution:
    """Re-filter all physical siblings of shared page offices under exact request predicates."""
    empty = OfficeSiblingResolution({}, {}, {}, {})
    if not getattr(nearby, "use_office_identity", False) or not getattr(nearby, "search_table_sql", None):
        return empty
    sibling_npis, sibling_office_keys, page_location_keys, shown_ak_by_office = _extract_shared_page_office_targets(
        provider_results
    )
    if not sibling_npis or not sibling_office_keys:
        return empty

    params_by_name = {
        **dict(query_parameters_by_name),
        "_office_sibling_npis": sibling_npis,
        "_office_sibling_office_keys": sibling_office_keys,
        "_office_page_location_keys": page_location_keys,
    }
    eligible_records = await connection.all(text(_build_sibling_query_sql(nearby)), **params_by_name)
    siblings_by_office: dict[tuple[int, str], list[EligibleOfficeSibling]] = {}
    for eligible_row in eligible_records:
        sibling = _parse_sibling_record(eligible_row)
        if sibling is None:
            continue
        office_id = (sibling.npi, sibling.office_key)
        if office_id in shown_ak_by_office:
            siblings_by_office.setdefault(office_id, []).append(sibling)

    best_by_office: dict[tuple[int, str], EligibleOfficeSibling] = {}
    eligible_aks_by_office: dict[tuple[int, str], tuple[str, ...]] = {}
    eligible_lks_by_office: dict[tuple[int, str], tuple[str, ...]] = {}
    eligible_lks_by_office_ak: dict[tuple[int, str], tuple[str, ...]] = {}
    for office_id, members in siblings_by_office.items():
        members.sort(key=_sibling_rank_key)
        best_by_office[office_id] = members[0]
        eligible_aks_by_office[office_id] = tuple(sorted({member.address_key for member in members}))
        eligible_lks_by_office[office_id] = tuple(sorted({member.location_key for member in members}))
        lks_by_ak: dict[str, set[str]] = {}
        for member in members:
            lks_by_ak.setdefault(member.address_key, set()).add(member.location_key)
        for member_ak, lks in lks_by_ak.items():
            eligible_lks_by_office_ak[(office_id[0], member_ak)] = tuple(sorted(lks))
    return OfficeSiblingResolution(
        best_by_office=best_by_office,
        eligible_aks_by_office=eligible_aks_by_office,
        eligible_lks_by_office=eligible_lks_by_office,
        eligible_lks_by_office_ak=eligible_lks_by_office_ak,
    )


async def resolve_eligible_merged_office_keys(
    connection: Any,
    provider_results: Sequence[Mapping[str, Any]],
    *,
    nearby: Any,
    query_parameters_by_name: Mapping[str, Any],
) -> dict[tuple[int, str], tuple[str, ...]]:
    """Return request-eligible merged address_key tuples keyed by displayed (npi, address_key)."""
    resolution = await resolve_page_office_siblings(
        connection,
        provider_results,
        nearby=nearby,
        query_parameters_by_name=query_parameters_by_name,
    )
    merged_by_office: dict[tuple[int, str], tuple[str, ...]] = {}
    for provider_row in provider_results:
        if not isinstance(provider_row, Mapping):
            continue
        raw_npi = provider_row.get("npi")
        shown_ak = fast_canonical_uuid(provider_row.get("address_key"))
        office_key = fast_canonical_uuid(provider_row.get("_geo_office_key")) or shown_ak
        if raw_npi is None or not shown_ak or not office_key:
            continue
        office_id = (int(raw_npi), office_key)
        eligible_aks = resolution.eligible_aks_by_office.get(office_id, ())
        other_aks = [ak for ak in eligible_aks if ak != shown_ak]
        if other_aks:
            merged_by_office[(office_id[0], shown_ak)] = (shown_ak, *other_aks)
    return merged_by_office


def _merge_unmanaged_sibling_associations(target_by_field: dict[str, Any], sibling_row: Mapping[str, Any]) -> None:
    """Union permitted public association arrays and compatible contacts while preserving winner identity/scores."""
    for field_name in _UNMANAGED_ASSOCIATION_ARRAY_FIELDS:
        if sibling_row.get(field_name):
            union_values = _merge_unique_list_values(target_by_field.get(field_name), sibling_row.get(field_name))
            if union_values:
                target_by_field[field_name] = union_values
    _merge_contact_tuple(target_by_field, sibling_row, _PHONE_TUPLE_FIELDS)
    _merge_contact_tuple(target_by_field, sibling_row, _FAX_TUPLE_FIELDS)
    _merge_collapsed_source_counts(target_by_field, sibling_row)


async def _fetch_hydrated_address_rows(
    connection: Any,
    nearby: Any,
    npis: Sequence[int],
    location_keys: Sequence[str],
    query_parameters_by_name: Mapping[str, Any],
) -> dict[tuple[int, str], dict[str, Any]]:
    """Fetch full unified address rows for specific (npi, location_key) upgrades or unmanaged sibling unions."""
    if not npis or not location_keys:
        return {}
    statement = text(
        f"""SELECT a.*
  FROM {nearby.address_table_sql} AS a
 WHERE a.npi = ANY(CAST(:_office_hydrate_npis AS bigint[]))
   AND a.location_key = ANY(CAST(:_office_hydrate_location_keys AS text[]))"""
    )
    hydrated_rows = await connection.all(
        statement,
        **{
            **dict(query_parameters_by_name),
            "_office_hydrate_npis": list(npis),
            "_office_hydrate_location_keys": list(location_keys),
        },
    )
    hydrated_by_key: dict[tuple[int, str], dict[str, Any]] = {}
    for hydrated_row in hydrated_rows:
        mapping = getattr(hydrated_row, "_mapping", None)
        if mapping is None:
            continue
        row_dict = dict(mapping)
        npi_raw = row_dict.get("npi")
        loc_key = str(row_dict.get("location_key") or "").strip()
        if npi_raw is not None and loc_key:
            hydrated_by_key[(int(npi_raw), loc_key)] = row_dict
    return hydrated_by_key


def _apply_display_upgrade(
    provider_row: dict[str, Any],
    hydrated_row: Mapping[str, Any],
    *,
    npi_int: int,
    best_sibling: EligibleOfficeSibling,
    address_table_sql: str,
    populate_row: Callable[[dict[str, Any], Mapping[str, Any], int, Any, str], None],
) -> None:
    """Replace displayed address fields with a higher-ranked eligible sibling while preserving KNN distance/NPI."""
    preserved_distance = provider_row.get("distance")
    preserved_cursor_distance = provider_row.get("_cursor_distance_meters")
    preserved_office_key = provider_row.get("_geo_office_key")
    preserved_cursor_office_key = provider_row.get("_cursor_office_key")
    preserved_shares_office = provider_row.get("_geo_shares_office")
    upgrade_mapping = {
        **hydrated_row,
        "cursor_distance_meters": preserved_cursor_distance,
    }
    upgrade_mapping.pop("distance", None)
    populate_row(provider_row, upgrade_mapping, npi_int, best_sibling.address_key, address_table_sql)
    if preserved_distance is not None:
        provider_row["distance"] = preserved_distance
    provider_row["_cursor_distance_meters"] = preserved_cursor_distance
    provider_row["_cursor_address_key"] = best_sibling.address_key
    provider_row["_geo_location_key"] = best_sibling.location_key
    if preserved_office_key is not None:
        provider_row["_geo_office_key"] = preserved_office_key
    if preserved_cursor_office_key is not None:
        provider_row["_cursor_office_key"] = preserved_cursor_office_key
    if preserved_shares_office is not None:
        provider_row["_geo_shares_office"] = preserved_shares_office


def _collect_hydration_targets(
    provider_results: Sequence[dict[str, Any]],
    resolution: OfficeSiblingResolution,
    *,
    is_unmanaged_full: bool,
) -> tuple[list[tuple[dict[str, Any], tuple[int, str], EligibleOfficeSibling, str]], list[int], list[str]]:
    """Identify which page rows need a display upgrade or unmanaged sibling association fetch."""
    hydrate_npis: set[int] = set()
    hydrate_lks: set[str] = set()
    row_targets: list[tuple[dict[str, Any], tuple[int, str], EligibleOfficeSibling, str]] = []
    for provider_row in provider_results:
        if not isinstance(provider_row, dict):
            continue
        raw_npi = provider_row.get("npi")
        shown_ak = fast_canonical_uuid(provider_row.get("address_key"))
        office_key = fast_canonical_uuid(provider_row.get("_geo_office_key")) or shown_ak
        if raw_npi is None or not office_key:
            continue
        office_id = (int(raw_npi), office_key)
        best = resolution.best_by_office.get(office_id)
        if best is None:
            continue
        current_lk = str(provider_row.get("_geo_location_key") or provider_row.get("location_key") or "").strip()
        row_targets.append((provider_row, office_id, best, current_lk))
        if best.location_key != current_lk:
            hydrate_npis.add(office_id[0])
            hydrate_lks.add(best.location_key)
        if is_unmanaged_full:
            for sib_lk in resolution.eligible_lks_by_office.get(office_id, ()):
                if sib_lk != best.location_key:
                    hydrate_npis.add(office_id[0])
                    hydrate_lks.add(sib_lk)
    return row_targets, sorted(hydrate_npis), sorted(hydrate_lks)


def _seed_managed_singleton_location_bounds(
    provider_results: Sequence[Mapping[str, Any]],
) -> dict[tuple[int, str], tuple[str, ...]]:
    """Bind every displayed singleton row in managed office.v1 mode to its exact physical location_key."""
    seeded_by_office: dict[tuple[int, str], tuple[str, ...]] = {}
    for entry in provider_results:
        if not isinstance(entry, Mapping):
            continue
        if entry.get("_geo_shares_office") or entry.get("_geo_office_location_keys"):
            continue
        raw_npi = entry.get("npi")
        shown_ak = fast_canonical_uuid(entry.get("address_key"))
        raw_loc = entry.get("_geo_location_key") or entry.get("location_key")
        loc_str = str(raw_loc or "").strip()
        if raw_npi is None or not shown_ak or not loc_str:
            continue
        key = (int(raw_npi), shown_ak)
        existing = seeded_by_office.get(key, ())
        if loc_str not in existing:
            seeded_by_office[key] = tuple(sorted((*existing, loc_str)))
    return seeded_by_office


def _verify_managed_shared_offices_resolved(
    provider_results: Sequence[Mapping[str, Any]],
    resolution: OfficeSiblingResolution,
) -> None:
    """Fail closed with HTTP 503 if any shared page office under managed scope could not resolve its siblings."""
    from sanic.exceptions import ServiceUnavailable

    from process.registry_network_catalog_read import RegistryNetworkCatalogError

    for entry in provider_results:
        if not isinstance(entry, Mapping):
            continue
        if not (entry.get("_geo_shares_office") or entry.get("_geo_office_location_keys")):
            continue
        raw_npi = entry.get("npi")
        shown_ak = fast_canonical_uuid(entry.get("address_key"))
        office_key = fast_canonical_uuid(entry.get("_geo_office_key")) or shown_ak
        if raw_npi is None or not office_key or (int(raw_npi), office_key) not in resolution.best_by_office:
            raise ServiceUnavailable(
                "Canonical network data is unavailable.", headers={"Cache-Control": "private, no-store"}
            ) from RegistryNetworkCatalogError("registry_network_catalog_source_unavailable")


def _apply_page_office_hydration(
    row_targets: Sequence[tuple[dict[str, Any], tuple[int, str], EligibleOfficeSibling, str]],
    resolution: OfficeSiblingResolution,
    hydrated_by_key: Mapping[tuple[int, str], Mapping[str, Any]],
    *,
    address_table_sql: str,
    populate_row: Callable[[dict[str, Any], Mapping[str, Any], int, Any, str], None],
    is_managed_scope: bool,
    is_unmanaged_full: bool,
    singleton_lks_by_office: Mapping[tuple[int, str], tuple[str, ...]] | None = None,
) -> PageOfficeHydrationPlan:
    """Apply display upgrades, union unmanaged sibling arrays, and assemble managed hydration bounds."""
    merged_keys_by_office: dict[tuple[int, str], tuple[str, ...]] = {}
    allowed_lks_by_office: dict[tuple[int, str], tuple[str, ...]] = dict(singleton_lks_by_office or {})
    for provider_row, office_id, best, current_lk in row_targets:
        displayed_lk = current_lk
        if best.location_key != current_lk and (office_id[0], best.location_key) in hydrated_by_key:
            _apply_display_upgrade(
                provider_row,
                hydrated_by_key[(office_id[0], best.location_key)],
                npi_int=office_id[0],
                best_sibling=best,
                address_table_sql=address_table_sql,
                populate_row=populate_row,
            )
            displayed_lk = best.location_key
        if is_unmanaged_full:
            for sib_lk in resolution.eligible_lks_by_office.get(office_id, ()):
                if sib_lk != displayed_lk and (sib_row := hydrated_by_key.get((office_id[0], sib_lk))):
                    _merge_unmanaged_sibling_associations(provider_row, sib_row)
        final_shown_ak = fast_canonical_uuid(provider_row.get("address_key")) or best.address_key
        eligible_aks = resolution.eligible_aks_by_office.get(office_id, ())
        other_aks = [ak for ak in eligible_aks if ak != final_shown_ak]
        if final_shown_ak and other_aks:
            provider_row[PUBLIC_MERGED_ADDRESS_KEYS_FIELD] = [final_shown_ak, *other_aks]
        else:
            provider_row.pop(PUBLIC_MERGED_ADDRESS_KEYS_FIELD, None)
        if is_managed_scope:
            if final_shown_ak and other_aks:
                merged_keys_by_office[(office_id[0], final_shown_ak)] = (final_shown_ak, *other_aks)
            for member_ak in (final_shown_ak, *other_aks):
                if allowed := resolution.eligible_lks_by_office_ak.get((office_id[0], member_ak)):
                    allowed_lks_by_office[(office_id[0], member_ak)] = allowed
    return PageOfficeHydrationPlan(
        merged_keys_by_office=merged_keys_by_office,
        allowed_location_keys_by_office=allowed_lks_by_office,
    )


def _has_office_hydration_candidates(provider_results: Sequence[dict[str, Any]]) -> bool:
    return any(
        isinstance(entry, Mapping)
        and (
            entry.get("_geo_shares_office")
            or entry.get("_geo_office_location_keys")
            or (
                entry.get("_geo_office_key") is not None
                and fast_canonical_uuid(entry.get("address_key")) != fast_canonical_uuid(entry.get("_geo_office_key"))
            )
        )
        for entry in provider_results
    )


async def _hydrate_page_office_plan(
    conn: Any,
    provider_results: Sequence[dict[str, Any]],
    *,
    nearby: Any,
    query_parameters_by_name: Mapping[str, Any],
    populate_row: Callable[[dict[str, Any], Mapping[str, Any], int, Any, str], None],
    scope_flags: tuple[Any, bool, bool, int, bool],
    singleton_lks: dict[tuple[int, str], tuple[str, ...]],
    apply_statuses: Callable[[list[dict[str, Any]]], Awaitable[Any]] | None = None,
) -> PageOfficeHydrationPlan:
    scope, is_managed_scope, is_unmanaged_full, min_score, include_site_fallback = scope_flags
    resolution = await resolve_page_office_siblings(
        conn, provider_results, nearby=nearby, query_parameters_by_name=query_parameters_by_name
    )
    if is_managed_scope:
        _verify_managed_shared_offices_resolved(provider_results, resolution)
    if resolution.best_by_office:
        row_targets, hydrate_npis, hydrate_lks = _collect_hydration_targets(
            provider_results, resolution, is_unmanaged_full=is_unmanaged_full
        )
        hydrated_by_key = (
            await _fetch_hydrated_address_rows(conn, nearby, hydrate_npis, hydrate_lks, query_parameters_by_name)
            if hydrate_lks
            else {}
        )
        plan = _apply_page_office_hydration(
            row_targets,
            resolution,
            hydrated_by_key,
            address_table_sql=nearby.address_table_sql,
            populate_row=populate_row,
            is_managed_scope=is_managed_scope,
            is_unmanaged_full=is_unmanaged_full,
            singleton_lks_by_office=singleton_lks,
        )
    else:
        plan = PageOfficeHydrationPlan({}, singleton_lks)
    if not is_eligible_promotion_scope(scope):
        return plan
    promoted_by_office = await promote_geo_page_canonical_offices(
        conn,
        provider_results,
        scope=scope,
        merged_keys_by_office=plan.merged_keys_by_office,
        allowed_lks_by_office=plan.allowed_location_keys_by_office,
        min_score=min_score,
        apply_statuses=apply_statuses,
        include_site_fallback=include_site_fallback,
    )
    if not promoted_by_office:
        return plan
    return PageOfficeHydrationPlan(
        merged_keys_by_office=plan.merged_keys_by_office,
        allowed_location_keys_by_office=plan.allowed_location_keys_by_office,
        promoted_members_by_office=promoted_by_office,
    )


async def prepare_near_office_page_hydration(
    provider_results: Sequence[dict[str, Any]],
    *,
    nearby: Any,
    query_parameters_by_name: Mapping[str, Any],
    connection_factory: Callable[[], Any],
    populate_row: Callable[[dict[str, Any], Mapping[str, Any], int, Any, str], None],
    view_mode: str,
    min_score: int = OFFICE_MIN_ADDRESS_SCORE,
    apply_statuses: Callable[[list[dict[str, Any]]], Awaitable[Any]] | None = None,
) -> PageOfficeHydrationPlan:
    """Upgrade displayed office winners, union unmanaged sibling arrays, and collect managed hydration bounds."""
    if not getattr(nearby, "use_office_identity", False):
        return PageOfficeHydrationPlan({}, {})
    scope = current_network_address_scope()
    is_managed_scope = scope is not None and scope.access_scope_sha256 is not None
    is_unmanaged_full = view_mode != "card" and not is_managed_scope
    singleton_lks = _seed_managed_singleton_location_bounds(provider_results) if is_managed_scope else {}
    include_site_fallback = view_mode != "card"
    has_site_promo = (
        include_site_fallback
        and is_eligible_promotion_scope(scope)
        and has_geo_site_promotion_candidates(provider_results)
    )
    if not _has_office_hydration_candidates(provider_results) and not has_site_promo:
        return PageOfficeHydrationPlan({}, singleton_lks)
    async with connection_factory() as conn:
        return await _hydrate_page_office_plan(
            conn,
            provider_results,
            nearby=nearby,
            query_parameters_by_name=query_parameters_by_name,
            populate_row=populate_row,
            scope_flags=(
                scope,
                is_managed_scope,
                is_unmanaged_full,
                int(min_score or OFFICE_MIN_ADDRESS_SCORE),
                include_site_fallback,
            ),
            singleton_lks=singleton_lks,
            apply_statuses=apply_statuses,
        )


async def project_near_provider_network_metadata(
    provider_results: list[dict[str, Any]],
    *,
    hydration_plan: PageOfficeHydrationPlan | None = None,
    project_metadata: Callable[..., Awaitable[list[dict[str, Any]]]],
    session: Any,
) -> list[dict[str, Any]]:
    """Bind strictly request-eligible merged office keys and location bounds before managed metadata projection."""
    strip_internal_geo_office_fields(provider_results)
    merged_keys = hydration_plan.merged_keys_by_office if hydration_plan is not None else {}
    allowed_lks = hydration_plan.allowed_location_keys_by_office if hydration_plan is not None else {}
    promoted_members = hydration_plan.promoted_members_by_office if hydration_plan is not None else {}
    if not merged_keys and not allowed_lks and not promoted_members:
        return await project_metadata(provider_results, session=session, include_sources=False, include_evidence=False)
    with bind_merged_office_address_keys(), bind_merged_office_location_keys(), bind_promoted_office_members():
        if merged_keys:
            record_merged_office_address_keys(merged_keys)
        if allowed_lks:
            record_merged_office_location_keys(allowed_lks)
        if promoted_members:
            record_promoted_office_members(promoted_members)
        return await project_metadata(provider_results, session=session, include_sources=False, include_evidence=False)


def strip_internal_geo_office_fields(provider_results: Sequence[Any]) -> None:
    """Remove internal office.v1 hydration metadata before response serialization."""
    for provider_result in provider_results:
        if isinstance(provider_result, dict):
            provider_result.pop("_geo_office_key", None)
            provider_result.pop("_geo_shares_office", None)
            provider_result.pop("_geo_office_location_keys", None)
            provider_result.pop("_geo_location_key", None)
            provider_result.pop("_cursor_office_key", None)
            provider_result.pop(MERGED_ADDRESS_KEYS_FIELD, None)
            for field_name in PROMOTED_INTERNAL_FIELDS:
                provider_result.pop(field_name, None)


def apply_geo_office_identity(nearby_query: Any, *, min_score: int) -> Any:
    """Enable office.v1 on NearbySqlQuery when flag, score floor, enforced scores, projection, and non-PO all hold."""
    has_extra_branches = bool(
        getattr(nearby_query, "extra_geo_branches", ()) or getattr(nearby_query, "skip_primary_branch", False)
    )
    has_enforced_scores = bool(
        getattr(nearby_query, "search_has_address_score", False)
        or getattr(nearby_query, "search_has_network_scores", False)
    )
    use_office = should_use_geo_office_identity(
        min_score=min_score,
        has_office_key=bool(getattr(nearby_query, "search_has_office_key", False)),
        has_search_projection=bool(getattr(nearby_query, "search_table_sql", None)),
        is_combined_po=(getattr(nearby_query, "combined_po_branch", None) is not None or has_extra_branches),
        has_enforced_score_floor=has_enforced_scores,
    )
    return replace(nearby_query, use_office_identity=use_office) if use_office else nearby_query


def resolve_deferred_nearby_cursor(
    args: Mapping[str, Any],
    cursor_raw: str,
    *,
    po_scope: Any,
    provider_search: Any,
    nearby_query: Any,
    build_scope: Callable[..., str],
    decode_cursor: Callable[[str, str], Any],
) -> tuple[str, Any]:
    """Compute final cursor scope and decode cursor after PO and office.v1 projection sources resolve."""
    po_source = (
        (provider_search.table_sql if provider_search is not None else po_scope.base_relation_sql)
        if po_scope is not None
        else None
    )
    cursor_scope = build_scope(
        args,
        po_geo_source=po_source,
        use_office_identity=bool(nearby_query.use_office_identity),
        office_geo_source=nearby_query.search_table_sql if nearby_query.use_office_identity else None,
    )
    return cursor_scope, decode_cursor(cursor_raw, cursor_scope) if cursor_raw else None


def build_near_next_cursor(
    provider_results: Sequence[Mapping[str, Any]],
    *,
    has_more: bool,
    use_office_identity: bool,
    is_imported: bool,
    cursor_state: tuple[str | None, bool, int | None, tuple[Any, ...]],
    encode_cursor: Callable[..., str],
) -> tuple[str | None, list[str] | None]:
    """Encode native next_cursor or custom-import displayed-member anchor from the last returned nearby office."""
    if not (has_more and provider_results):
        return None, None
    cursor_scope, include_total, total_count, counted_with = cursor_state
    final_result = provider_results[-1]
    distance_value = final_result.get("_cursor_distance_meters")
    npi_value = final_result.get("_cursor_npi")
    if is_imported:
        displayed_ak = final_result.get("_cursor_address_key") or final_result.get("address_key")
        if npi_value is None:
            raise RuntimeError("custom-import geo page identity is unavailable")
        try:
            return None, [str(int(npi_value)), str(UUID(str(displayed_ak)))]
        except (TypeError, ValueError) as exc:
            raise RuntimeError("custom-import geo page identity is unavailable") from exc
    identity_key = near_cursor_identity_key(final_result, use_office_identity=use_office_identity)
    if distance_value is not None and npi_value is not None and identity_key:
        counted = (int(total_count), counted_with) if include_total and total_count is not None else None
        return (
            encode_cursor(cursor_scope, float(distance_value), int(npi_value), str(identity_key), counted),
            None,
        )
    return None, None


def strip_near_cursor_and_office_fields(
    provider_results: Sequence[Any],
    add_contact_fields: Callable[[dict[str, Any]], Any],
) -> None:
    """Drop internal cursor fields and normalize contact fields on each returned nearby row."""
    for provider_result in provider_results:
        if isinstance(provider_result, dict):
            provider_result.pop("_cursor_distance_meters", None)
            provider_result.pop("_cursor_npi", None)
            provider_result.pop("_cursor_address_key", None)
            add_contact_fields(provider_result)


def imported_office_cursor_args(nearby_query: Any) -> dict[str, Any]:
    """Return extra effective-query entries pinning office.v1 mode into custom-import geo cursors."""
    if not getattr(nearby_query, "use_office_identity", False):
        return {}
    return {
        "nearby_identity_mode": OFFICE_IDENTITY_MODE,
        "nearby_office_source": nearby_query.search_table_sql,
    }


def accumulate_near_mapping_row(
    providers_by_identity: dict[tuple[int, str], dict[str, Any]],
    row_dict: Mapping[str, Any],
    *,
    nearby_query: Any,
    populate_row: Callable[[dict[str, Any], Mapping[str, Any], int, Any, str], None],
    taxonomy_columns: Sequence[Any],
) -> None:
    """Merge one SQLAlchemy mapping row into the ordered nearby provider result map."""
    npi_value = row_dict.get("npi_code") or row_dict.get("npi") or row_dict.get("npi_1") or row_dict.get("npi_2")
    address_key_value = row_dict.get("address_key")
    if npi_value is None or address_key_value is None:
        return
    npi_int = int(npi_value)
    use_office = bool(getattr(nearby_query, "use_office_identity", False))
    identity = resolve_near_row_identity(npi_int, address_key_value, row_dict, use_office_identity=use_office)
    is_new_identity = identity not in providers_by_identity
    provider_by_field = providers_by_identity.get(identity, {"taxonomy_list": []})
    if is_new_identity:
        populate_row(provider_by_field, row_dict, npi_int, address_key_value, nearby_query.address_table_sql)
        attach_near_office_metadata(provider_by_field, row_dict, use_office_identity=use_office)
    taxonomy_by_field = {
        col.key: row_dict[col.key]
        for col in taxonomy_columns
        if col.key not in ("npi", "checksum") and col.key in row_dict
    }
    if taxonomy_by_field and row_dict.get("taxonomy_display") is not None:
        taxonomy_by_field["display"] = row_dict.get("taxonomy_display")
    if taxonomy_by_field and taxonomy_by_field not in provider_by_field["taxonomy_list"]:
        provider_by_field["taxonomy_list"].append(taxonomy_by_field)
    providers_by_identity[identity] = provider_by_field

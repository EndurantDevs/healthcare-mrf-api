# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Bounded plan-scoped provider identities and offices for immutable plan releases."""

from __future__ import annotations

import json
import math
import re
import time
from collections import OrderedDict
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from typing import Any
from urllib.parse import parse_qs

import sanic.exceptions
from sanic import response
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

from api.network_provider_read import (
    MAX_LOCATIONS,
    MAX_RESPONSE_BYTES,
    office_selection,
)
from api.network_provider_read import (
    _selector as validate_provider_identity,
)
from api.plan_scope_selection import (
    ALL_PLAN_SCOPE_PARAM_NAMES,
    MAX_MEMBER_PLAN_IDS,
    PlanScopeNotFoundError,
    canonical_plan_scope_arg,
    extract_args_plan_selectors,
    resolve_current_plan_release_ids,
)
from api.provider_geo_search import request_geo_search
from api.provider_profile_snapshot import provider_directory_read_snapshot, provider_geo_read_snapshot
from api.provider_search_sql import plan_release_npi_scope, session_bind_cache_id
from api.telehealth_filter import parse_include_telehealth_with_flag, telehealth_modality_sql
from db.connection import has_reader_session

_HEADERS = {"Cache-Control": "private, no-store"}
_ZERO_UUID = "00000000-0000-0000-0000-000000000000"
_SERVICE_TYPES_SQL = "('primary', 'secondary', 'practice', 'site')"
_GEO_CENTER = "Geography(ST_MakePoint(CAST(:long AS double precision), CAST(:lat AS double precision)))"
_GEO_RADIUS = "CAST(:radius_miles AS double precision) * 1609.34"
_HEX64_PATTERN = re.compile(r"^[0-9a-f]{64}$")
_SINGLE_SCOPE_PATTERN = re.compile(
    r'^SELECT npi FROM ((?:"[A-Za-z_][A-Za-z0-9_]*"|[A-Za-z_][A-Za-z0-9_]*)'
    r'\.(?:"ptg2_v[34]_npi_scope"|ptg2_v[34]_npi_scope)) '
    r"WHERE snapshot_key = ANY\(:plan_scope_snapshot_keys_0\)$"
)
_PLAN_MEMBER_COUNT_CACHE_TTL_SECONDS = 300.0
_PLAN_MEMBER_COUNT_CACHE_MAX_ENTRIES = 512
_PLAN_MEMBER_COUNT_CACHE: OrderedDict[tuple[int, str, int], tuple[float, int]] = OrderedDict()


def clear_plan_member_count_cache() -> None:
    """Clear the bounded in-process cache of immutable snapshot member counts."""
    _PLAN_MEMBER_COUNT_CACHE.clear()


def _single_snapshot_scope(plan_member_sql: str, plan_params: dict[str, Any]) -> tuple[str, int] | None:
    """Return (table_sql, snapshot_key) when a release maps to one unique-indexed snapshot partition."""
    match = _SINGLE_SCOPE_PATTERN.fullmatch(plan_member_sql.strip())
    if match is None or set(plan_params) != {"plan_scope_snapshot_keys_0"}:
        return None
    keys = plan_params["plan_scope_snapshot_keys_0"]
    if not isinstance(keys, (list, tuple)) or len(keys) != 1 or type(keys[0]) is not int:
        return None
    return match.group(1), keys[0]


def _member_count_cache_get(bind_id: int | None, scope_table: str, snapshot_key: int) -> int | None:
    if bind_id is None:
        return None
    key = (bind_id, scope_table, snapshot_key)
    entry = _PLAN_MEMBER_COUNT_CACHE.get(key)
    if entry is None:
        return None
    cached_at, count = entry
    if (time.monotonic() - cached_at) > _PLAN_MEMBER_COUNT_CACHE_TTL_SECONDS:
        _PLAN_MEMBER_COUNT_CACHE.pop(key, None)
        return None
    _PLAN_MEMBER_COUNT_CACHE.move_to_end(key)
    return count


def _member_count_cache_set(bind_id: int | None, scope_table: str, snapshot_key: int, count: int) -> None:
    if bind_id is None:
        return
    key = (bind_id, scope_table, snapshot_key)
    _PLAN_MEMBER_COUNT_CACHE[key] = (time.monotonic(), count)
    _PLAN_MEMBER_COUNT_CACHE.move_to_end(key)
    while len(_PLAN_MEMBER_COUNT_CACHE) > _PLAN_MEMBER_COUNT_CACHE_MAX_ENTRIES:
        _PLAN_MEMBER_COUNT_CACHE.popitem(last=False)


def detail_cache_hit_response(
    cached_body: bytes,
    plan_release_id: str | None,
    *,
    is_fallback_applied: bool | None = None,
):
    """Return a provider detail JSON response preserving no-store and score-fallback headers."""
    from api.address_score_filter import has_score_fallback_flag, with_score_fallback_header

    has_fallback = has_score_fallback_flag(cached_body) if is_fallback_applied is None else is_fallback_applied
    headers_by_name = with_score_fallback_header(
        dict(_HEADERS) if plan_release_id is not None else None,
        is_fallback_applied=has_fallback,
    )
    return response.raw(cached_body, content_type="application/json", headers=headers_by_name)


def _is_unfiltered_plan_page(query: PlanMemberQuery) -> bool:
    """Return whether a member page needs no office-level eligibility predicates."""
    return query.membership_level == "provider"


_TEXT_LIMITS = {
    "display_name": 512,
    "first_line": 512,
    "second_line": 512,
    "city_name": 128,
    "state_name": 64,
    "postal_code": 32,
    "country_code": 64,
}


class PlanMemberRequestError(ValueError):
    """The plan member query or provider selector is invalid."""


class PlanMemberNotFound(LookupError):
    """The requested provider identity is not present in the plan scope."""


class PlanMemberUnavailable(RuntimeError):
    """The bounded plan member response could not be produced."""


@dataclass(frozen=True, slots=True)
class PlanMemberQuery:
    """Validated query parameters for plan-scoped provider membership reads."""

    plan_release_id: str
    membership_level: str
    limit: int
    offset: int
    location_id: str | None = None
    lat: float | None = None
    long: float | None = None
    radius_miles: float | None = None
    min_address_sources: int = 0
    min_address_score: int = 0
    include_telehealth: bool = False
    healthporta_plan_ids: tuple[str, ...] = ()

    @property
    def is_spatial(self) -> bool:
        """Return whether a coordinate radius filter is active."""
        return self.lat is not None


def _release_metadata_fields(plan_release_id: str) -> dict[str, Any]:
    release_tokens = [token for token in plan_release_id.split(",") if token]
    if len(release_tokens) > 1:
        return {"plan_release_id": plan_release_id, "plan_release_ids": release_tokens}
    return {"plan_release_id": plan_release_id}


def parse_detail_plan_release_id(
    args: Any,
    network_scope: Any,
    *,
    should_force_address_update: bool = False,
    should_sync_geocode: bool = False,
) -> str | None:
    """Validate optional plan scope on provider detail and reject network or write conflicts."""
    plan_release_id = canonical_plan_scope_arg(args, max_items=MAX_MEMBER_PLAN_IDS)
    if plan_release_id is not None and network_scope is not None:
        raise sanic.exceptions.InvalidUsage("plan_release_id cannot be combined with network_ids")
    if network_scope is not None and (should_force_address_update or should_sync_geocode):
        raise sanic.exceptions.InvalidUsage("Canonical network reads cannot update address data.")
    if plan_release_id is not None and (should_force_address_update or should_sync_geocode):
        raise sanic.exceptions.InvalidUsage("Plan-scoped reads cannot update address data.")
    return plan_release_id


async def require_plan_release_member(session: Any, npi_value: int, plan_release_id: str | None) -> None:
    """Reject out-of-network providers on plan-scoped detail reads."""
    if plan_release_id is None:
        return
    from api.endpoint import npi as provider

    plan_member_sql, plan_scope_params = await provider._plan_release_npi_scope(session, plan_release_id)
    if plan_member_sql is None:
        return
    membership = await provider._execute_stmt(
        text(f"SELECT EXISTS (SELECT 1 FROM ({plan_member_sql}) AS _plan_scope WHERE _plan_scope.npi = :plan_npi)"),
        session=session,
        params={**plan_scope_params, "plan_npi": npi_value},
    )
    if not bool(membership.scalar()):
        raise sanic.exceptions.NotFound


def register_plan_member_routes(blueprint: Any) -> None:
    """Attach plan-scoped member list and detail routes to the NPI blueprint."""
    blueprint.add_route(serve_plan_member_page, "/plan-members", methods=["GET"])
    blueprint.add_route(
        serve_plan_member_detail,
        "/plan-members/<provider_system>/<provider_id>",
        methods=["GET"],
    )


def _decimal(value: object, minimum: int, maximum: int) -> int:
    if type(value) is not str or re.fullmatch(r"0|[1-9][0-9]{0,18}", value) is None:
        raise PlanMemberRequestError("plan_member_request_invalid")
    number = int(value)
    if not minimum <= number <= maximum:
        raise PlanMemberRequestError("plan_member_request_invalid")
    return number


def _parse_office_filters(raw_by_name: dict[str, list[str]], min_sources: int, min_score: int):
    office_options_by_name: dict[str, Any] = {}
    for field in ("lat", "long", "radius_miles"):
        if field in raw_by_name:
            try:
                office_options_by_name[field] = float(raw_by_name[field][0])
            except ValueError as error:
                raise PlanMemberRequestError("plan_member_request_invalid") from error
    if "location_id" in raw_by_name:
        office_options_by_name["location_id"] = raw_by_name["location_id"][0]
    if min_sources:
        office_options_by_name["min_address_sources"] = min_sources
    if min_score:
        office_options_by_name["min_address_score"] = min_score
    try:
        location_uuid, lat, long, radius_miles = office_selection(**office_options_by_name)
    except ValueError as error:
        raise PlanMemberRequestError("plan_member_request_invalid") from error
    return (str(location_uuid) if location_uuid is not None else None), lat, long, radius_miles


def _extract_member_plan_selectors(raw_by_name: dict[str, list[str]]) -> tuple[str, tuple[str, ...]]:
    for key, param_values in raw_by_name.items():
        if key in ALL_PLAN_SCOPE_PARAM_NAMES and any(not token.strip() for token in param_values):
            raise PlanMemberRequestError("plan_member_request_invalid")
    try:
        release_ids, plan_ids = extract_args_plan_selectors(raw_by_name, max_items=MAX_MEMBER_PLAN_IDS)
    except sanic.exceptions.InvalidUsage as error:
        raise PlanMemberRequestError("plan_member_request_invalid") from error
    if not release_ids and not plan_ids:
        raise PlanMemberRequestError("plan_member_request_invalid")
    return ",".join(release_ids), plan_ids


def _is_plan_telehealth_included(raw_by_name: dict[str, list[str]]) -> bool:
    if "include_telehealth" not in raw_by_name:
        return False
    try:
        return parse_include_telehealth_with_flag({"include_telehealth": raw_by_name["include_telehealth"][0]})[0]
    except sanic.exceptions.InvalidUsage as error:
        raise PlanMemberRequestError("plan_member_request_invalid") from error


def _validate_plan_membership_filters(
    raw_by_name: dict[str, list[str]],
    *,
    is_detail: bool,
    membership_level: str,
    min_sources: int,
    min_score: int,
    include_telehealth: bool,
) -> None:
    has_spatial = bool(set(raw_by_name) & {"lat", "long", "radius_miles"})
    has_office_only = bool(
        is_detail
        or min_sources
        or min_score
        or include_telehealth
        or set(raw_by_name) & {"location_id", "lat", "long", "radius_miles"}
    )
    if (
        membership_level not in {"office", "provider"}
        or (membership_level == "provider" and has_office_only)
        or (include_telehealth and has_spatial)
    ):
        raise PlanMemberRequestError("plan_member_request_invalid")


def _parse_query(request: Any, *, is_detail: bool) -> PlanMemberQuery:
    """Validate strict query boundaries before opening a database snapshot."""
    query_string = getattr(request, "query_string", "") or ""
    if getattr(request, "body", b"") or len(query_string.encode("utf-8")) > 4096:
        raise PlanMemberRequestError("plan_member_request_invalid")
    scalar_param_names = {
        "membership_level",
        "location_id",
        "lat",
        "long",
        "radius_miles",
        "min_address_sources",
        "min_address_score",
        "include_telehealth",
    }
    if not is_detail:
        scalar_param_names.update(("limit", "offset"))
    allowed_param_names = set(ALL_PLAN_SCOPE_PARAM_NAMES) | scalar_param_names
    try:
        raw_by_name = parse_qs(
            query_string,
            keep_blank_values=True,
            strict_parsing=True,
            max_num_fields=MAX_MEMBER_PLAN_IDS + len(allowed_param_names),
        )
    except ValueError as error:
        raise PlanMemberRequestError("plan_member_request_invalid") from error
    if set(raw_by_name) - allowed_param_names or any(
        len(raw_by_name[name]) != 1 for name in (set(raw_by_name) & scalar_param_names)
    ):
        raise PlanMemberRequestError("plan_member_request_invalid")
    plan_release_id, healthporta_plan_ids = _extract_member_plan_selectors(raw_by_name)
    membership_level = raw_by_name.get("membership_level", ["office"])[0]
    min_sources = _decimal(raw_by_name.get("min_address_sources", ["0"])[0], 0, 2147483647)
    min_score = _decimal(raw_by_name.get("min_address_score", ["0"])[0], 0, 100)
    include_telehealth = _is_plan_telehealth_included(raw_by_name)
    _validate_plan_membership_filters(
        raw_by_name,
        is_detail=is_detail,
        membership_level=membership_level,
        min_sources=min_sources,
        min_score=min_score,
        include_telehealth=include_telehealth,
    )
    location_id, lat, long, radius_miles = _parse_office_filters(raw_by_name, min_sources, min_score)
    return PlanMemberQuery(
        plan_release_id=plan_release_id,
        membership_level=membership_level,
        limit=_decimal(raw_by_name.get("limit", ["50"])[0], 1, 100),
        offset=_decimal(raw_by_name.get("offset", ["0"])[0], 0, 1_000_000),
        location_id=location_id,
        lat=lat,
        long=long,
        radius_miles=radius_miles,
        min_address_sources=min_sources,
        min_address_score=min_score,
        include_telehealth=include_telehealth,
        healthporta_plan_ids=healthporta_plan_ids,
    )


def _error_response(status: int, plan_release_id: str | None = None):
    code_by_status = {
        400: "plan_member_request_invalid",
        404: "plan_member_not_found",
        503: "plan_member_unavailable",
    }
    headers = _HEADERS if plan_release_id is None else _HEADERS | {"X-Plan-Release-Id": plan_release_id}
    return response.json({"error": {"code": code_by_status[status]}}, status=status, headers=headers)


def _clean_text(value: Any, field: str) -> str | None:
    if value is None:
        return None
    text_value = str(value).replace("\x00", "").strip()
    if not text_value:
        return None
    return text_value[: _TEXT_LIMITS[field]]


def _clean_coordinates(lat_value: Any, long_value: Any) -> tuple[float | None, float | None]:
    if lat_value is None or long_value is None:
        return None, None
    try:
        lat_float = float(lat_value)
        long_float = float(long_value)
    except TypeError, ValueError:
        return None, None
    if (
        not math.isfinite(lat_float)
        or not math.isfinite(long_float)
        or abs(lat_float) > 90.0
        or abs(long_float) > 180.0
    ):
        return None, None
    return lat_float, long_float


def _hex64_location_key_sql(alias: str) -> str:
    """Match exact 64-character lowercase hex location keys without per-row POSIX regex overhead."""
    return (
        f"{alias}.location_key IS NOT NULL "
        f"AND char_length({alias}.location_key) = 64 "
        f"AND translate({alias}.location_key, '0123456789abcdef', '') = ''"
    )


def _office_where_sql(
    query: PlanMemberQuery,
    *,
    alias: str = "c",
    include_spatial: bool = True,
    has_telehealth_only: bool = True,
) -> str:
    clauses = [
        f"{alias}.type IN {_SERVICE_TYPES_SQL}",
        f"{alias}.address_key IS NOT NULL",
        f"{alias}.address_key <> '{_ZERO_UUID}'::uuid",
        _hex64_location_key_sql(alias),
    ]
    if query.location_id is not None:
        clauses.append(f"{alias}.address_key = CAST(:location_id AS uuid)")
    if include_spatial and query.is_spatial:
        clauses.append(
            f"{alias}.lat BETWEEN -90 AND 90 AND {alias}.long BETWEEN -180 AND 180 "
            f"AND ST_DWithin(Geography(ST_MakePoint({alias}.long::double precision, {alias}.lat::double precision)), "
            f"{_GEO_CENTER}, {_GEO_RADIUS})"
        )
    if query.min_address_sources > 0:
        clauses.append(f"{alias}.source_count >= :min_address_sources")
    physical_score_sql = f"{alias}.confidence_score >= :min_address_score" if query.min_address_score > 0 else "TRUE"
    modality_sql = telehealth_modality_sql(
        alias,
        include_telehealth=not query.is_spatial and query.include_telehealth,
        physical_score_sql=physical_score_sql,
        has_telehealth_column=has_telehealth_only,
    )
    if modality_sql != "TRUE":
        clauses.append(modality_sql)
    return " AND ".join(clauses)


def _office_query_params(query: PlanMemberQuery, plan_params: dict[str, Any]) -> dict[str, Any]:
    params_by_name: dict[str, Any] = {
        **plan_params,
        "limit": query.limit,
        "offset": query.offset,
    }
    if query.location_id is not None:
        params_by_name["location_id"] = query.location_id
    if query.is_spatial:
        params_by_name["lat"] = query.lat
        params_by_name["long"] = query.long
        params_by_name["radius_miles"] = query.radius_miles
    if query.min_address_sources > 0:
        params_by_name["min_address_sources"] = query.min_address_sources
    if query.min_address_score > 0:
        params_by_name["min_address_score"] = query.min_address_score
    return params_by_name


def _spatial_page_npis_sql(
    query: PlanMemberQuery,
    plan_cte: str,
    address_table: str,
    geo_search: Any | None,
    *,
    has_address_telehealth_only: bool = True,
) -> str:
    """Build hash-forced spatial intersection against plan members."""
    geo_has_telehealth = bool(getattr(geo_search, "has_telehealth_only", False))
    if (
        geo_search is not None
        and query.min_address_sources == 0
        and (query.min_address_score == 0 or geo_search.has_address_score)
        and (not has_address_telehealth_only or geo_has_telehealth)
    ):
        score_clause = "AND a.address_score >= :min_address_score" if query.min_address_score > 0 else ""
        telehealth_clause = "AND NOT COALESCE(a.is_telehealth_only, false)" if geo_has_telehealth else ""
        spatial_hits = f"""SELECT DISTINCT a.npi
              FROM {geo_search.table_sql} AS a
             WHERE ST_DWithin(a.geo, {_GEO_CENTER}, {_GEO_RADIUS})
               AND a.address_key IS NOT NULL
               AND a.address_key <> '{_ZERO_UUID}'::uuid
               AND {_hex64_location_key_sql("a")}
               {score_clause}
               {telehealth_clause}
               AND EXISTS (SELECT 1 FROM plan_members)"""
    else:
        office_where = _office_where_sql(query, alias="c", has_telehealth_only=has_address_telehealth_only)
        spatial_hits = f"""SELECT DISTINCT COALESCE(c.npi, c.inferred_npi) AS npi
              FROM {address_table} AS c
             WHERE {office_where}
               AND EXISTS (SELECT 1 FROM plan_members)"""
    return f"""
    WITH {plan_cte},
    spatial_hits AS MATERIALIZED ({spatial_hits}),
    matched_npis AS MATERIALIZED (
        SELECT DISTINCT joined.npi
          FROM (
              SELECT s.npi, pm.npi AS plan_npi
                FROM spatial_hits AS s
           FULL JOIN plan_members AS pm ON pm.npi = s.npi
              OFFSET 0
          ) AS joined
         WHERE joined.npi IS NOT NULL
           AND joined.plan_npi IS NOT NULL
    )
    SELECT (SELECT COUNT(*) FROM matched_npis) AS total_count,
           ARRAY(SELECT npi FROM matched_npis ORDER BY npi LIMIT :limit OFFSET :offset) AS page_npis
    """


def _page_summary_select_sql(cte_name: str) -> str:
    return (
        f"SELECT (SELECT COUNT(*) FROM {cte_name}) AS total_count, "
        f"ARRAY(SELECT npi FROM {cte_name} ORDER BY npi LIMIT :limit OFFSET :offset) AS page_npis"
    )


def _page_npis_sql(
    query: PlanMemberQuery,
    plan_member_sql: str,
    address_table: str,
    geo_search: Any | None,
    *,
    has_address_telehealth_only: bool = True,
) -> str:
    """Choose the fastest exact count + page-NPI statement for the requested filters."""
    is_unfiltered = _is_unfiltered_plan_page(query)
    order_clause = "\n         ORDER BY npi" if is_unfiltered else ""
    plan_cte = (
        f"plan_members AS MATERIALIZED (\n"
        f"        SELECT DISTINCT npi FROM ({plan_member_sql}) AS _plan_scope WHERE npi IS NOT NULL{order_clause}\n    )"
    )
    if is_unfiltered:
        return f"WITH {plan_cte}\n        {_page_summary_select_sql('plan_members')}"
    if query.is_spatial:
        return _spatial_page_npis_sql(
            query, plan_cte, address_table, geo_search, has_address_telehealth_only=has_address_telehealth_only
        )
    provider_npi = "COALESCE(c.npi, c.inferred_npi)"
    if query.location_id is not None:
        office_where = _office_where_sql(query, alias="c", has_telehealth_only=has_address_telehealth_only)
        matched_body = (
            f"SELECT DISTINCT {provider_npi} AS npi FROM {address_table} AS c "
            f"WHERE {office_where} AND {provider_npi} IN (SELECT npi FROM plan_members)"
        )
    else:
        office_where = _office_where_sql(
            query, alias="c", include_spatial=False, has_telehealth_only=has_address_telehealth_only
        )
        matched_body = (
            f"SELECT pm.npi FROM plan_members AS pm WHERE EXISTS ("
            f"SELECT 1 FROM {address_table} AS c WHERE {provider_npi} = pm.npi AND {office_where})"
        )
    return (
        f"WITH {plan_cte}, matched_npis AS MATERIALIZED ({matched_body})\n"
        f"        {_page_summary_select_sql('matched_npis')}"
    )


def _build_office_entry(office_record: Any, location_id: str, location_key: str) -> dict[str, Any]:
    lat_val, long_val = _clean_coordinates(office_record.get("lat"), office_record.get("long"))
    return {
        "location_id": location_id,
        "location_key": location_key,
        "first_line": _clean_text(office_record.get("first_line"), "first_line"),
        "second_line": _clean_text(office_record.get("second_line"), "second_line"),
        "city_name": _clean_text(office_record.get("city_name"), "city_name"),
        "state_name": _clean_text(office_record.get("state_name"), "state_name"),
        "postal_code": _clean_text(office_record.get("postal_code"), "postal_code"),
        "country_code": _clean_text(office_record.get("country_code"), "country_code"),
        "lat": lat_val,
        "long": long_val,
    }


def _hydrate_offices_sql(address_table: str, office_where: str) -> str:
    """Build office hydration SQL using the serving coalesced-NPI index."""
    projection = """
           c.address_key::text AS location_id,
           c.location_key, c.entity_name, c.first_line, c.second_line,
           c.city_name, c.state_name, c.postal_code, c.country_code, c.lat, c.long,
           CASE c.type WHEN 'primary' THEN 0 WHEN 'practice' THEN 1
                       WHEN 'site' THEN 2 WHEN 'secondary' THEN 3 ELSE 9 END AS type_rank"""
    return f"""
    SELECT COALESCE(c.npi, c.inferred_npi) AS npi,{projection}
      FROM {address_table} AS c
     WHERE COALESCE(c.npi, c.inferred_npi) = ANY(:page_npis) AND {office_where}
     ORDER BY COALESCE(c.npi, c.inferred_npi) ASC, type_rank ASC, c.address_key::text ASC, c.location_key ASC
    """


async def _hydrate_offices_by_npi(
    session: Any,
    address_table: str,
    npis: list[int],
    query: PlanMemberQuery,
    params_by_name: dict[str, Any],
    *,
    has_address_telehealth_only: bool = True,
) -> tuple[dict[int, list[dict[str, Any]]], dict[int, str | None]]:
    """Fetch bounded, deduplicated offices for one page of plan-member NPIs."""
    if not npis:
        return {}, {}
    office_where = _office_where_sql(query, alias="c", has_telehealth_only=has_address_telehealth_only)
    sql = _hydrate_offices_sql(address_table, office_where)
    office_records = (await session.execute(text(sql), {**params_by_name, "page_npis": npis})).mappings().all()
    offices_by_npi: dict[int, list[dict[str, Any]]] = {npi: [] for npi in npis}
    names_by_npi: dict[int, str | None] = {npi: None for npi in npis}
    seen_ids_by_npi: dict[int, set[str]] = {npi: set() for npi in npis}
    seen_keys_by_npi: dict[int, set[str]] = {npi: set() for npi in npis}
    for office_record in office_records:
        npi_value = int(office_record["npi"])
        display_name = _clean_text(office_record.get("entity_name"), "display_name")
        current_name = names_by_npi[npi_value]
        if display_name is not None and (current_name is None or display_name < current_name):
            names_by_npi[npi_value] = display_name
        location_id = str(office_record["location_id"]).lower()
        location_key = str(office_record["location_key"]).lower()
        if (
            location_id == _ZERO_UUID
            or not _HEX64_PATTERN.fullmatch(location_key)
            or location_id in seen_ids_by_npi[npi_value]
            or location_key in seen_keys_by_npi[npi_value]
            or len(offices_by_npi[npi_value]) >= MAX_LOCATIONS
        ):
            continue
        seen_ids_by_npi[npi_value].add(location_id)
        seen_keys_by_npi[npi_value].add(location_key)
        offices_by_npi[npi_value].append(_build_office_entry(office_record, location_id, location_key))
    for npi_value in offices_by_npi:
        offices_by_npi[npi_value].sort(key=lambda office: office["location_id"])
    return offices_by_npi, names_by_npi


def _encode_bounded_json(document: dict[str, Any], plan_release_id: str):
    body = json.dumps(document, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode("utf-8")
    if len(body) > MAX_RESPONSE_BYTES:
        raise PlanMemberUnavailable("plan member response exceeded size bound")
    return response.raw(
        body,
        status=200,
        content_type="application/json",
        headers=_HEADERS | {"X-Plan-Release-Id": plan_release_id},
    )


@asynccontextmanager
async def _plan_member_snapshot(request: Any, *, is_spatial: bool):
    from api.endpoint import npi as provider

    schema = provider._runtime_db_schema()
    if is_spatial:
        async with provider_geo_read_snapshot(provider.db, schema) as session:
            geo_search = await request_geo_search(
                provider._provider_list_connection(provider.db, None, session),
                f"{schema}.entity_address_unified",
                schema=schema,
                include_service_locations=provider._should_include_geo_service_locations(),
            )
            yield session, geo_search
        return
    request_session = provider._request_session(request)
    should_reuse = request_session is not None and has_reader_session(provider.db)
    async with provider_directory_read_snapshot(provider.db, request_session, reuse=should_reuse) as session:
        yield session, None


async def _read_single_snapshot_page_summary(
    session: Any,
    query: PlanMemberQuery,
    scope_table: str,
    snapshot_key: int,
) -> tuple[int, list[int]]:
    """Use the unique (snapshot_key, npi) index for unfiltered single-snapshot paging."""
    bind_id = session_bind_cache_id(session)
    cached_count = _member_count_cache_get(bind_id, scope_table, snapshot_key)
    params_by_name = {"single_snapshot_key": snapshot_key, "limit": query.limit, "offset": query.offset}
    if cached_count is not None:
        page_sql = (
            f"SELECT ARRAY(SELECT npi FROM {scope_table} WHERE snapshot_key = :single_snapshot_key "
            "ORDER BY npi LIMIT :limit OFFSET :offset) AS page_npis"
        )
        summary = (await session.execute(text(page_sql), params_by_name)).mappings().one()
        return cached_count, [int(npi_value) for npi_value in (summary["page_npis"] or ())]
    page_sql = (
        f"SELECT (SELECT COUNT(*) FROM {scope_table} WHERE snapshot_key = :single_snapshot_key) AS total_count, "
        f"ARRAY(SELECT npi FROM {scope_table} WHERE snapshot_key = :single_snapshot_key "
        "ORDER BY npi LIMIT :limit OFFSET :offset) AS page_npis"
    )
    summary = (await session.execute(text(page_sql), params_by_name)).mappings().one()
    total_count = int(summary["total_count"] or 0)
    _member_count_cache_set(bind_id, scope_table, snapshot_key, total_count)
    return total_count, [int(npi_value) for npi_value in (summary["page_npis"] or ())]


def _provider_level_page_document(query: PlanMemberQuery, total_count: int, page_npis: list[int]) -> dict[str, Any]:
    return {
        "membership_level": "provider",
        **_release_metadata_fields(query.plan_release_id),
        "total_count": total_count,
        "limit": query.limit,
        "offset": query.offset,
        "has_more": total_count > query.offset + query.limit,
        "providers": [
            {
                "provider_system": "npi",
                "provider_id": f"{npi_value:010d}",
                "display_name": None,
                "npi": npi_value,
            }
            for npi_value in page_npis
        ],
    }


async def read_plan_member_page(
    session: Any,
    query: PlanMemberQuery,
    *,
    address_table: str = "mrf.entity_address_unified",
    geo_search: Any | None = None,
    has_address_telehealth_only: bool = True,
) -> dict[str, Any]:
    """Read one bounded page of plan-scoped provider identities and optional offices."""
    plan_member_sql, plan_params = await plan_release_npi_scope(session, query.plan_release_id)
    if plan_member_sql is None:
        raise PlanMemberUnavailable("plan release scope is unavailable")
    params_by_name = _office_query_params(query, plan_params)
    single_scope = _single_snapshot_scope(plan_member_sql, plan_params) if _is_unfiltered_plan_page(query) else None
    if single_scope is not None:
        total_count, page_npis = await _read_single_snapshot_page_summary(
            session, query, single_scope[0], single_scope[1]
        )
    else:
        page_sql = _page_npis_sql(
            query, plan_member_sql, address_table, geo_search, has_address_telehealth_only=has_address_telehealth_only
        )
        summary = (await session.execute(text(page_sql), params_by_name)).mappings().one()
        total_count = int(summary["total_count"] or 0)
        page_npis = [int(npi_value) for npi_value in (summary["page_npis"] or ())]
    if query.membership_level == "provider":
        return _provider_level_page_document(query, total_count, page_npis)
    offices_by_npi, names_by_npi = await _hydrate_offices_by_npi(
        session,
        address_table,
        page_npis,
        query,
        params_by_name,
        has_address_telehealth_only=has_address_telehealth_only,
    )
    return {
        **_release_metadata_fields(query.plan_release_id),
        "total_count": total_count,
        "limit": query.limit,
        "offset": query.offset,
        "has_more": total_count > query.offset + query.limit,
        "providers": [
            {
                "provider_system": "npi",
                "provider_id": f"{npi_value:010d}",
                "display_name": names_by_npi.get(npi_value),
                "npi": npi_value,
                "locations": offices_by_npi.get(npi_value, []),
            }
            for npi_value in page_npis
        ],
    }


async def read_plan_member_detail(
    session: Any,
    query: PlanMemberQuery,
    *,
    provider_system: str,
    provider_id: str,
    address_table: str = "mrf.entity_address_unified",
    has_address_telehealth_only: bool = True,
) -> dict[str, Any]:
    """Read one plan-scoped provider identity and its bounded offices."""
    if provider_system != "npi":
        raise PlanMemberNotFound("plan_member_not_found")
    npi_value = int(provider_id)
    plan_member_sql, plan_params = await plan_release_npi_scope(session, query.plan_release_id)
    if plan_member_sql is None:
        raise PlanMemberUnavailable("plan release scope is unavailable")
    single_scope = _single_snapshot_scope(plan_member_sql, plan_params)
    if single_scope is not None:
        exists_sql = (
            f"SELECT EXISTS (SELECT 1 FROM {single_scope[0]} WHERE snapshot_key = :single_snapshot_key AND npi = :npi)"
        )
        exists_params_by_name: dict[str, Any] = {"single_snapshot_key": single_scope[1], "npi": npi_value}
    else:
        exists_sql = f"SELECT EXISTS (SELECT 1 FROM ({plan_member_sql}) AS _plan_scope WHERE _plan_scope.npi = :npi)"
        exists_params_by_name = {**plan_params, "npi": npi_value}
    is_member = (await session.execute(text(exists_sql), exists_params_by_name)).scalar()
    if not bool(is_member):
        raise PlanMemberNotFound("plan_member_not_found")
    params_by_name = _office_query_params(query, plan_params)
    offices_by_npi, names_by_npi = await _hydrate_offices_by_npi(
        session,
        address_table,
        [npi_value],
        query,
        params_by_name,
        has_address_telehealth_only=has_address_telehealth_only,
    )
    locations = offices_by_npi.get(npi_value, [])
    if not locations and (query.location_id is not None or query.is_spatial):
        raise PlanMemberNotFound("plan_member_not_found")
    return {
        **_release_metadata_fields(query.plan_release_id),
        "provider": {
            "provider_system": "npi",
            "provider_id": f"{npi_value:010d}",
            "display_name": names_by_npi.get(npi_value),
            "npi": npi_value,
            "locations": locations,
        },
    }


async def _resolve_query_release_scope(session: Any, query: PlanMemberQuery) -> PlanMemberQuery:
    if not query.healthporta_plan_ids:
        return query
    try:
        release_ids = await resolve_current_plan_release_ids(
            session,
            query.healthporta_plan_ids,
            strict_not_found=True,
        )
    except PlanScopeNotFoundError as exc:
        raise PlanMemberNotFound("plan_member_not_found") from exc
    return replace(query, plan_release_id=",".join(release_ids))


async def _serve_plan_member(request: Any, *, provider_system: str | None = None, provider_id: str | None = None):
    is_detail = provider_system is not None
    try:
        query = _parse_query(request, is_detail=is_detail)
        if is_detail:
            validate_provider_identity(provider_system, provider_id)
    except ValueError:
        return _error_response(400)
    resolved_header_release_id: str | None = query.plan_release_id or None
    try:
        from api.endpoint import npi as provider

        async with _plan_member_snapshot(request, is_spatial=query.is_spatial and not is_detail) as (
            session,
            geo_search,
        ):
            query = await _resolve_query_release_scope(session, query)
            resolved_header_release_id = query.plan_release_id or None
            address_table = f"{provider._runtime_db_schema()}.entity_address_unified"
            unified_columns = await provider._warm_unified_table_columns(True, session)
            has_address_telehealth_only = not unified_columns or "is_telehealth_only" in unified_columns
            if provider_system is not None and provider_id is not None:
                member_document = await read_plan_member_detail(
                    session,
                    query,
                    provider_system=provider_system,
                    provider_id=provider_id,
                    address_table=address_table,
                    has_address_telehealth_only=has_address_telehealth_only,
                )
            else:
                member_document = await read_plan_member_page(
                    session,
                    query,
                    address_table=address_table,
                    geo_search=geo_search,
                    has_address_telehealth_only=has_address_telehealth_only,
                )
        return _encode_bounded_json(member_document, query.plan_release_id)
    except PlanMemberNotFound:
        return _error_response(404, resolved_header_release_id)
    except PlanMemberUnavailable, SQLAlchemyError, RuntimeError:
        return _error_response(503, resolved_header_release_id)


async def serve_plan_member_page(request: Any):
    """Serve GET /api/v1/npi/plan-members."""
    return await _serve_plan_member(request)


async def serve_plan_member_detail(request: Any, provider_system: str, provider_id: str):
    """Serve GET /api/v1/npi/plan-members/<provider_system>/<provider_id>."""
    return await _serve_plan_member(request, provider_system=provider_system, provider_id=provider_id)

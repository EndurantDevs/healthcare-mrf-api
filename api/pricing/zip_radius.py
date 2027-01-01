# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""ZIP radius lookup, anchor caching, specialty resolution, and dynamic peer statistics."""

from __future__ import annotations

import time
from collections import OrderedDict
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from typing import Any

from sanic.exceptions import InvalidUsage
from sqlalchemy import and_, func, select

from api.pricing.parsing import (
    as_float,
    dynamic_zip_peer_statistics,
    normalize_zip5,
    raise_unresolved_specialty,
    row_to_dict,
    trim_charge_rows_log_iqr,
)
from api.provider_detail_sql import any_string_filter
from api.provider_specialty_filters import DynamicSpecialtyResolutionError


@dataclass(frozen=True)
class ZipRadiusDeps:
    """Runtime dependencies and cache bindings injected from ``api.endpoint.pricing``."""

    geo_zip_table: Any
    provider_procedure_cost_profile_table: Any
    radius_cache: OrderedDict[tuple[str, float, str, int], tuple[float, tuple[dict[str, Any], ...]]]
    context_cache: OrderedDict[tuple[str, str], tuple[float, dict[str, Any]]]
    cache_ttl_seconds: float
    cache_max_keys: int
    min_peer_claims: int
    min_peer_providers: int
    iqr_factor: float
    distance_miles_expression: Callable[[float, float], Any]
    zip_radius_cache_key: Callable[..., tuple[str, float, str, int]]
    zip_radius_rows_cache_get: Callable[[tuple[str, float, str, int]], list[dict[str, Any]] | None]
    zip_radius_rows_cache_put: Callable[[tuple[str, float, str, int], list[dict[str, Any]]], None]
    zip_context_cache_key: Callable[[Any, str], tuple[str, str] | None]
    zip_context_cache_get: Callable[[tuple[str, str]], dict[str, Any] | None]
    zip_context_cache_put: Callable[[tuple[str, str], dict[str, Any]], None]
    lookup_zip_context: Callable[..., Awaitable[dict[str, Any] | None]]
    zip_radius_entries: Callable[..., list[dict[str, Any]]]
    query_zip_radius_rows: Callable[..., Awaitable[list[dict[str, Any]]]]
    uncached_zip_radius_rows: Callable[..., Awaitable[list[dict[str, Any]]]]
    normalize_zip5: Callable[[Any], str | None] = normalize_zip5
    trim_charge_rows_log_iqr: Callable[..., list[dict[str, Any]]] = trim_charge_rows_log_iqr
    dynamic_zip_peer_statistics: Callable[..., dict[str, Any] | None] = dynamic_zip_peer_statistics


def distance_miles_expression(anchor_lat: float, anchor_long: float, *, geo_zip_table: Any) -> Any:
    """Return a SQLAlchemy approximate distance-in-miles expression from the anchor coordinates."""
    return 69.0 * func.sqrt(
        func.pow(geo_zip_table.c.latitude - anchor_lat, 2)
        + func.pow(
            (geo_zip_table.c.longitude - anchor_long)
            * func.cos(func.radians((geo_zip_table.c.latitude + anchor_lat) / 2.0)),
            2,
        )
    )


def zip_radius_cache_key(
    *,
    zip5: str,
    radius_miles: float,
    state_filter: str | None,
    limit: int,
) -> tuple[str, float, str, int]:
    """Normalize ZIP radius query parameters into a stable cache key."""
    return (
        zip5,
        round(max(float(radius_miles), 0.0), 3),
        str(state_filter or "").strip().upper(),
        max(int(limit), 1),
    )


def zip_radius_rows_cache_get(
    key: tuple[str, float, str, int],
    *,
    deps: ZipRadiusDeps,
) -> list[dict[str, Any]] | None:
    """Fetch a cloned ZIP radius entry list when the cache entry is still fresh."""
    if deps.cache_ttl_seconds <= 0 or deps.cache_max_keys <= 0:
        return None
    cached = deps.radius_cache.get(key)
    if cached is None:
        return None
    cached_at, cached_rows = cached
    if (time.monotonic() - cached_at) > deps.cache_ttl_seconds:
        deps.radius_cache.pop(key, None)
        return None
    deps.radius_cache.move_to_end(key)
    return [dict(entry) for entry in cached_rows]


def zip_radius_rows_cache_put(
    key: tuple[str, float, str, int],
    rows: list[dict[str, Any]],
    *,
    deps: ZipRadiusDeps,
) -> None:
    """Store a bounded LRU snapshot of ZIP radius rows."""
    if deps.cache_ttl_seconds <= 0 or deps.cache_max_keys <= 0:
        return
    deps.radius_cache[key] = (time.monotonic(), tuple(dict(entry) for entry in rows))
    deps.radius_cache.move_to_end(key)
    while len(deps.radius_cache) > deps.cache_max_keys:
        deps.radius_cache.popitem(last=False)


def zip_context_cache_key(session: Any, normalized_zip: str) -> tuple[str, str] | None:
    """Build a session-bind-scoped cache key for a ZIP anchor lookup."""
    from process.ptg_parts.ptg2_candidate_audit_cache import _session_bind_identity

    bind_token = _session_bind_identity(session)
    if bind_token is None:
        return None
    return (bind_token, normalized_zip)


def zip_context_cache_get(key: tuple[str, str], *, deps: ZipRadiusDeps) -> dict[str, Any] | None:
    """Fetch a cloned ZIP context dictionary when the cache entry is fresh."""
    if deps.cache_ttl_seconds <= 0 or deps.cache_max_keys <= 0:
        return None
    cached = deps.context_cache.get(key)
    if cached is None:
        return None
    cached_at, cached_payload = cached
    if (time.monotonic() - cached_at) > deps.cache_ttl_seconds:
        deps.context_cache.pop(key, None)
        return None
    deps.context_cache.move_to_end(key)
    return dict(cached_payload)


def zip_context_cache_put(key: tuple[str, str], payload: dict[str, Any], *, deps: ZipRadiusDeps) -> None:
    """Store a bounded LRU snapshot of one ZIP context lookup."""
    if deps.cache_ttl_seconds <= 0 or deps.cache_max_keys <= 0:
        return
    deps.context_cache[key] = (time.monotonic(), dict(payload))
    deps.context_cache.move_to_end(key)
    while len(deps.context_cache) > deps.cache_max_keys:
        deps.context_cache.popitem(last=False)


async def lookup_zip_context(session: Any, zip5: str | None, *, deps: ZipRadiusDeps) -> dict[str, Any] | None:
    """Look up normalized state, city, and coordinates for one 5-digit ZIP code."""
    normalized_zip = deps.normalize_zip5(zip5)
    if not normalized_zip:
        return None
    cache_key = deps.zip_context_cache_key(session, normalized_zip)
    if cache_key is not None:
        cached_payload = deps.zip_context_cache_get(cache_key)
        if cached_payload is not None:
            return cached_payload
    zip_table = deps.geo_zip_table
    lookup_result = await session.execute(
        select(
            zip_table.c.zip_code.label("zip5"),
            zip_table.c.state.label("state"),
            zip_table.c.city_lower.label("city_lower"),
            zip_table.c.latitude.label("latitude"),
            zip_table.c.longitude.label("longitude"),
        )
        .where(zip_table.c.zip_code == normalized_zip)
        .limit(1),
    )
    zip_row = lookup_result.first()
    if zip_row is None:
        return None
    zip_context = row_to_dict(zip_row)
    zip_context["zip5"] = deps.normalize_zip5(zip_context.get("zip5")) or normalized_zip
    zip_context["state"] = str(zip_context.get("state") or "").strip().upper() or None
    zip_context["city_lower"] = str(zip_context.get("city_lower") or "").strip().lower() or None
    zip_context["latitude"] = as_float(zip_context.get("latitude"))
    zip_context["longitude"] = as_float(zip_context.get("longitude"))
    if cache_key is not None:
        deps.zip_context_cache_put(cache_key, zip_context)
    return zip_context


def zip_radius_entries(
    query_result: Any,
    normalized_zip: str,
    state_filter: str | None,
    anchor: Mapping[str, Any],
) -> list[dict[str, Any]]:
    """Shape ordered ZIP rows, retaining the requested anchor when it is absent."""
    radius_zip_entries: list[dict[str, Any]] = []
    seen_zip_codes: set[str] = set()
    for zip_query_row in query_result:
        zip_record = row_to_dict(zip_query_row)
        candidate_zip = normalize_zip5(zip_record.get("zip5"))
        if candidate_zip is None or candidate_zip in seen_zip_codes:
            continue
        seen_zip_codes.add(candidate_zip)
        radius_zip_entries.append(
            {
                "zip5": candidate_zip,
                "state": str(zip_record.get("state") or "").strip().upper() or None,
                "city_lower": str(zip_record.get("city_lower") or "").strip().lower() or None,
                "distance_miles": as_float(zip_record.get("distance_miles")),
                "is_anchor": candidate_zip == normalized_zip,
            }
        )
    if normalized_zip not in seen_zip_codes:
        radius_zip_entries.insert(
            0,
            {
                "zip5": normalized_zip,
                "state": state_filter,
                "city_lower": anchor.get("city_lower"),
                "distance_miles": 0.0,
                "is_anchor": True,
            },
        )
    return radius_zip_entries


async def query_zip_radius_rows(
    session: Any,
    *,
    normalized_zip: str,
    radius_miles: float,
    state_filter: str | None,
    anchor: dict[str, Any],
    limit: int,
    deps: ZipRadiusDeps,
) -> list[dict[str, Any]]:
    """Read distance-ordered ZIPs without dropping the requested anchor."""
    anchor_lat = as_float(anchor.get("latitude"))
    anchor_long = as_float(anchor.get("longitude"))
    if anchor_lat is None or anchor_long is None:
        return [
            {
                "zip5": normalized_zip,
                "state": state_filter,
                "city_lower": anchor.get("city_lower"),
                "distance_miles": 0.0,
                "is_anchor": True,
            }
        ]
    zip_table = deps.geo_zip_table
    distance_expr = deps.distance_miles_expression(anchor_lat, anchor_long).label("distance_miles")
    filters = [
        zip_table.c.latitude.isnot(None),
        zip_table.c.longitude.isnot(None),
        distance_expr <= max(radius_miles, 0.0),
    ]
    if state_filter:
        filters.append(zip_table.c.state == state_filter)
    query_result = await session.execute(
        select(
            zip_table.c.zip_code.label("zip5"),
            zip_table.c.state.label("state"),
            zip_table.c.city_lower.label("city_lower"),
            distance_expr,
        )
        .where(and_(*filters))
        .order_by(distance_expr.asc(), zip_table.c.zip_code.asc())
        .limit(limit),
    )
    return deps.zip_radius_entries(query_result, normalized_zip, state_filter, anchor)


async def uncached_zip_radius_rows(
    session: Any,
    *,
    normalized_zip: str,
    radius_miles: float,
    state_hint_normalized: str | None,
    anchor_context: dict[str, Any] | None,
    limit: int,
    deps: ZipRadiusDeps,
) -> list[dict[str, Any]]:
    """Resolve ZIP radius entries directly from anchor lookup and spatial table query."""
    anchor = (
        anchor_context
        if anchor_context is not None and deps.normalize_zip5(anchor_context.get("zip5")) == normalized_zip
        else None
    )
    if anchor is None:
        anchor = await deps.lookup_zip_context(session, normalized_zip)
    if anchor is None:
        return [
            {
                "zip5": normalized_zip,
                "state": state_hint_normalized,
                "city_lower": None,
                "distance_miles": 0.0,
                "is_anchor": True,
            }
        ]
    anchor_lat = as_float(anchor.get("latitude"))
    anchor_long = as_float(anchor.get("longitude"))
    anchor_state = str(anchor.get("state") or "").strip().upper() or None
    state_filter = state_hint_normalized or anchor_state
    if anchor_lat is None or anchor_long is None:
        return [
            {
                "zip5": normalized_zip,
                "state": state_filter,
                "city_lower": anchor.get("city_lower"),
                "distance_miles": 0.0,
                "is_anchor": True,
            }
        ]
    return await deps.query_zip_radius_rows(
        session,
        normalized_zip=normalized_zip,
        radius_miles=radius_miles,
        state_filter=state_filter,
        anchor=anchor,
        limit=limit,
    )


async def zip_radius_rows(
    session: Any,
    *,
    zip5: str | None,
    radius_miles: float,
    state_hint: str | None = None,
    anchor_context: dict[str, Any] | None = None,
    limit: int = 512,
    deps: ZipRadiusDeps,
) -> list[dict[str, Any]]:
    """Return ZIP codes within the requested radius, using cached anchor data when available."""
    normalized_zip = deps.normalize_zip5(zip5)
    if not normalized_zip:
        return []
    state_hint_normalized = str(state_hint or "").strip().upper() or None
    cache_key = None
    cached_radius_entries = None
    if anchor_context is None:
        cache_key = deps.zip_radius_cache_key(
            zip5=normalized_zip,
            radius_miles=radius_miles,
            state_filter=state_hint_normalized,
            limit=limit,
        )
        cached_radius_entries = deps.zip_radius_rows_cache_get(cache_key)
    if cached_radius_entries is not None:
        return cached_radius_entries
    radius_zip_entries = await deps.uncached_zip_radius_rows(
        session,
        normalized_zip=normalized_zip,
        radius_miles=radius_miles,
        state_hint_normalized=state_hint_normalized,
        anchor_context=anchor_context,
        limit=limit,
    )
    if cache_key is not None:
        deps.zip_radius_rows_cache_put(cache_key, radius_zip_entries)
    return radius_zip_entries


async def resolve_ptg_specialty_or_raise(
    session: Any,
    args: Mapping[str, Any],
    *,
    resolve_specialty_filter: Callable[..., Awaitable[Any]],
    raise_unresolved: Callable[[Any], None] = raise_unresolved_specialty,
) -> Any:
    """Resolve the requested PTG specialty filter or raise an InvalidUsage response."""
    try:
        specialty_filter = await resolve_specialty_filter(session, args)
    except DynamicSpecialtyResolutionError as exc:
        raise InvalidUsage(str(exc)) from exc
    if specialty_filter.unresolved_specialty:
        raise_unresolved(specialty_filter)
    return specialty_filter


async def build_dynamic_zip_peer_stats(
    session: Any,
    *,
    year: int,
    procedure_code: int,
    setting_key: str,
    specialty_candidates: list[str],
    zip_candidates: list[str],
    deps: ZipRadiusDeps,
) -> tuple[dict[str, Any], str] | None:
    """Build trimmed ZIP-based peer charge statistics for a procedure cohort."""
    if not zip_candidates:
        return None
    profile_table = deps.provider_procedure_cost_profile_table

    for specialty_candidate in specialty_candidates:
        filters = [
            profile_table.c.year == year,
            profile_table.c.procedure_code == procedure_code,
            profile_table.c.setting_key == setting_key,
            profile_table.c.geography_scope == "zip5",
            any_string_filter(profile_table.c.geography_value, zip_candidates, "geography_value"),
            profile_table.c.claim_count >= deps.min_peer_claims,
            profile_table.c.avg_submitted_charge > 0,
        ]
        if specialty_candidate != "__all__":
            filters.append(profile_table.c.specialty_key == specialty_candidate)

        candidate_result = await session.execute(
            select(
                profile_table.c.npi,
                profile_table.c.claim_count,
                profile_table.c.avg_submitted_charge,
                profile_table.c.geography_value,
            ).where(and_(*filters)),
        )
        candidate_rows = [row_to_dict(cost_profile_row) for cost_profile_row in candidate_result]
        if len(candidate_rows) < deps.min_peer_providers:
            continue

        trimmed_rows = deps.trim_charge_rows_log_iqr(candidate_rows, iqr_factor=deps.iqr_factor)
        if len(trimmed_rows) < deps.min_peer_providers:
            continue

        peer_statistics_by_metric = deps.dynamic_zip_peer_statistics(
            trimmed_rows,
            specialty_candidate,
            deps.min_peer_providers,
        )
        if peer_statistics_by_metric is None:
            continue
        return peer_statistics_by_metric, specialty_candidate
    return None

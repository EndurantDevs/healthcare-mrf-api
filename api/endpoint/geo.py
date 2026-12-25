# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

import copy
import json
import logging
import os
import re
import time
from collections import OrderedDict
from datetime import datetime

from asyncpg import UndefinedColumnError, UndefinedTableError
from sanic import Blueprint, response
from sanic.exceptions import InvalidUsage
from sqlalchemy import func, select, text, union
from sqlalchemy.dialects import postgresql
from sqlalchemy.exc import ProgrammingError
from sqlalchemy.ext.asyncio import AsyncSession

from api.endpoint.pagination import parse_pagination
from api.serving_epochs import get_domain_serving_epoch
from db.models import (
    EntityAddressUnified,
    GeoZipCensusProfile,
    GeoZipLookup,
    NPIAddress,
    PricingPlacesZcta,
    PricingSviZcta,
)
from db.tiger_models import Zip_zcta5, ZipState


class TigerUnavailableError(RuntimeError):
    """Raised when the TIGER schema is unavailable."""


geo_zip_table = GeoZipLookup.__table__
geo_census_table = GeoZipCensusProfile.__table__
npi_address_table = NPIAddress.__table__
entity_address_table = EntityAddressUnified.__table__
pricing_places_zcta_table = PricingPlacesZcta.__table__
svi_zcta_table = PricingSviZcta.__table__
zip_state_table = ZipState.__table__
zip_zcta5_table = Zip_zcta5.__table__
blueprint = Blueprint("geo", url_prefix="/geo", version=1)
logger = logging.getLogger(__name__)

ADDRESS_SERVING_SOURCE_ENV = "HLTHPRT_ADDRESS_SERVING_SOURCE"
ADDRESS_SERVING_SOURCE_UNIFIED = "entity_address_unified"

_GEO_STATES_CACHE: OrderedDict[tuple, tuple[float, tuple[int, list[dict]]]] = OrderedDict()
_GEO_ZIP_CACHE: OrderedDict[tuple, tuple[float, dict]] = OrderedDict()
_GEO_STATE_CITIES_CACHE: OrderedDict[tuple, tuple[float, tuple[int, list[dict]]]] = OrderedDict()
_GEO_STATES_CACHE_MAX_KEYS = 128
_GEO_ZIP_CACHE_MAX_KEYS = 4096
_GEO_STATE_CITIES_CACHE_MAX_KEYS = 256
_DEFAULT_GEO_CACHE_TTL_SECONDS = 3600.0


def _is_geo_cache_session_eligible(session) -> bool:
    return isinstance(session, AsyncSession)


def _geo_session_bind_id(session) -> int | None:
    if not _is_geo_cache_session_eligible(session):
        return None
    try:
        bind = session.get_bind()
    except Exception:
        return None
    if bind is None:
        return None
    engine = getattr(bind, "sync_engine", None) or getattr(bind, "engine", None) or bind
    resolved_bind = getattr(engine, "sync_engine", None) or engine
    return id(resolved_bind)


async def _geo_cache_prefix(session, ttl_seconds: float) -> tuple[int, str] | None:
    if ttl_seconds <= 0:
        return None
    bind_id = _geo_session_bind_id(session)
    if bind_id is None:
        return None
    geo_epoch = await get_domain_serving_epoch(session, "geo")
    return (bind_id, geo_epoch)


def _geo_cache_ttl(env_name: str, default_seconds: float = _DEFAULT_GEO_CACHE_TTL_SECONDS) -> float:
    raw = os.getenv(env_name)
    if raw is None:
        return default_seconds
    try:
        return max(0.0, float(raw))
    except ValueError:
        return default_seconds


def _geo_cache_get(cache: OrderedDict, key):
    entry = cache.get(key)
    if entry is None:
        return None
    expires_at, cached_value = entry
    if time.monotonic() >= expires_at:
        cache.pop(key, None)
        return None
    cache.move_to_end(key)
    return copy.deepcopy(cached_value)


def _geo_cache_set(cache: OrderedDict, key, value, *, max_keys: int, ttl_seconds: float):
    if ttl_seconds <= 0 or max_keys <= 0:
        return value
    cache[key] = (time.monotonic() + ttl_seconds, copy.deepcopy(value))
    cache.move_to_end(key)
    while len(cache) > max_keys:
        cache.popitem(last=False)
    return value


CENSUS_PROFILE_FIELDS = (
    "total_population",
    "median_household_income",
    "bachelors_degree_or_higher_pct",
    "employment_rate_pct",
    "total_housing_units",
    "without_health_insurance_pct",
    "total_employer_establishments",
    "business_employment",
    "business_payroll_annual_k",
    "total_households",
    "hispanic_or_latino",
    "hispanic_or_latino_pct",
    "poverty_rate_pct",
    "median_age",
    "unemployment_rate_pct",
    "labor_force_participation_pct",
    "vacancy_rate_pct",
    "median_home_value",
    "median_gross_rent",
    "commute_mean_minutes",
    "commute_mode_drove_alone_pct",
    "commute_mode_carpool_pct",
    "commute_mode_public_transit_pct",
    "commute_mode_walked_pct",
    "commute_mode_worked_from_home_pct",
    "broadband_access_pct",
    "race_white_alone",
    "race_black_or_african_american_alone",
    "race_american_indian_and_alaska_native_alone",
    "race_asian_alone",
    "race_native_hawaiian_and_other_pacific_islander_alone",
    "race_some_other_race_alone",
    "race_two_or_more_races",
    "race_white_alone_pct",
    "race_black_or_african_american_alone_pct",
    "race_american_indian_and_alaska_native_alone_pct",
    "race_asian_alone_pct",
    "race_native_hawaiian_and_other_pacific_islander_alone_pct",
    "race_some_other_race_alone_pct",
    "race_two_or_more_races_pct",
    "acs_white_alone_pct",
    "acs_black_or_african_american_alone_pct",
    "acs_american_indian_and_alaska_native_alone_pct",
    "acs_asian_alone_pct",
    "acs_native_hawaiian_and_other_pacific_islander_alone_pct",
    "acs_some_other_race_alone_pct",
    "acs_two_or_more_races_pct",
    "acs_hispanic_or_latino_pct",
    "svi_overall",
    "svi_socioeconomic",
    "svi_household",
    "svi_minority",
    "svi_housing",
    "provider_count",
    "provider_density_per_1000",
)

CENSUS_PROFILE_COLUMNS = (
    geo_census_table.c.total_population,
    geo_census_table.c.median_household_income,
    geo_census_table.c.bachelors_degree_or_higher_pct,
    geo_census_table.c.employment_rate_pct,
    geo_census_table.c.total_housing_units,
    geo_census_table.c.without_health_insurance_pct,
    geo_census_table.c.total_employer_establishments,
    geo_census_table.c.business_employment,
    geo_census_table.c.business_payroll_annual_k,
    geo_census_table.c.total_households,
    geo_census_table.c.hispanic_or_latino,
    geo_census_table.c.hispanic_or_latino_pct,
    geo_census_table.c.poverty_rate_pct,
    geo_census_table.c.median_age,
    geo_census_table.c.unemployment_rate_pct,
    geo_census_table.c.labor_force_participation_pct,
    geo_census_table.c.vacancy_rate_pct,
    geo_census_table.c.median_home_value,
    geo_census_table.c.median_gross_rent,
    geo_census_table.c.commute_mean_minutes,
    geo_census_table.c.commute_mode_drove_alone_pct,
    geo_census_table.c.commute_mode_carpool_pct,
    geo_census_table.c.commute_mode_public_transit_pct,
    geo_census_table.c.commute_mode_walked_pct,
    geo_census_table.c.commute_mode_worked_from_home_pct,
    geo_census_table.c.broadband_access_pct,
    geo_census_table.c.race_white_alone,
    geo_census_table.c.race_black_or_african_american_alone,
    geo_census_table.c.race_american_indian_and_alaska_native_alone,
    geo_census_table.c.race_asian_alone,
    geo_census_table.c.race_native_hawaiian_and_other_pacific_islander_alone,
    geo_census_table.c.race_some_other_race_alone,
    geo_census_table.c.race_two_or_more_races,
    geo_census_table.c.race_white_alone_pct,
    geo_census_table.c.race_black_or_african_american_alone_pct,
    geo_census_table.c.race_american_indian_and_alaska_native_alone_pct,
    geo_census_table.c.race_asian_alone_pct,
    geo_census_table.c.race_native_hawaiian_and_other_pacific_islander_alone_pct,
    geo_census_table.c.race_some_other_race_alone_pct,
    geo_census_table.c.race_two_or_more_races_pct,
    geo_census_table.c.acs_white_alone_pct,
    geo_census_table.c.acs_black_or_african_american_alone_pct,
    geo_census_table.c.acs_american_indian_and_alaska_native_alone_pct,
    geo_census_table.c.acs_asian_alone_pct,
    geo_census_table.c.acs_native_hawaiian_and_other_pacific_islander_alone_pct,
    geo_census_table.c.acs_some_other_race_alone_pct,
    geo_census_table.c.acs_two_or_more_races_pct,
    geo_census_table.c.acs_hispanic_or_latino_pct,
)


def _get_session(request):
    session = getattr(request.ctx, "sa_session", None)
    if session is None:
        raise RuntimeError("SQLAlchemy session not available on request context")
    return session


def _is_optional_schema_error(exc):
    return isinstance(getattr(exc, "orig", None), (UndefinedTableError, UndefinedColumnError))


def _row_mapping(row):
    if row is None:
        return None
    mapping = getattr(row, "_mapping", None)
    if mapping is not None:
        return mapping
    if isinstance(row, dict):
        return row
    try:
        return dict(row)
    except Exception:  # pragma: no cover - defensive
        return None


def _serialize_geo_row(row_mapping):
    if row_mapping is None:
        return None
    return {
        "zip_code": row_mapping.get("zip_code"),
        "lat": row_mapping.get("latitude"),
        "long": row_mapping.get("longitude"),
        "state": row_mapping.get("state"),
        "city": row_mapping.get("city"),
        "state_name": row_mapping.get("state_name"),
        "county_name": row_mapping.get("county_name"),
        "timezone": row_mapping.get("timezone"),
    }


def _serialize_census_row(row_mapping):
    if row_mapping is None:
        return None
    return {field: row_mapping.get(field) for field in CENSUS_PROFILE_FIELDS}


def _address_serving_source() -> str:
    return str(os.getenv(ADDRESS_SERVING_SOURCE_ENV, ADDRESS_SERVING_SOURCE_UNIFIED) or "").strip().lower()


def _serialize_places_row(row_mapping):
    if row_mapping is None:
        return None
    updated_at = row_mapping.get("updated_at")
    if isinstance(updated_at, datetime):
        updated_at = updated_at.isoformat()
    return {
        "measure_id": row_mapping.get("measure_id"),
        "measure_name": row_mapping.get("measure_name"),
        "data_value": row_mapping.get("data_value"),
        "low_ci": row_mapping.get("low_ci"),
        "high_ci": row_mapping.get("high_ci"),
        "data_value_type": row_mapping.get("data_value_type"),
        "source": row_mapping.get("source"),
        "updated_at": updated_at,
    }


def _density_per_1000(count_value, population):
    if count_value is None:
        return None
    if population in (None, 0):
        return None
    try:
        return (float(count_value) / float(population)) * 1000.0
    except TypeError, ValueError, ZeroDivisionError:
        return None


def _log_geo_warning(request, message, *args):
    logger = getattr(getattr(request, "app", None), "logger", None)
    if logger is not None and hasattr(logger, "warning"):
        logger.warning(message, *args)


async def _rollback_session(session):
    try:
        await session.rollback()
    except Exception as exc:  # pragma: no cover - defensive
        logger.debug("failed to rollback geo session after optional schema error: %s", exc)


async def _lookup_svi_profile(session, zip_code):
    stmt = (
        select(
            svi_zcta_table.c.svi_overall,
            svi_zcta_table.c.svi_socioeconomic,
            svi_zcta_table.c.svi_household,
            svi_zcta_table.c.svi_minority,
            svi_zcta_table.c.svi_housing,
        )
        .where(svi_zcta_table.c.zcta == zip_code)
        .order_by(svi_zcta_table.c.year.desc())
        .limit(1)
    )
    try:
        svi_result = await session.execute(stmt)
    except ProgrammingError as exc:
        if _is_optional_schema_error(exc):
            return None
        raise
    svi_row = _row_mapping(svi_result.first())
    if svi_row is None:
        return None
    from process.provider_quality_parts.scoring_math import sanitize_svi_score

    return {
        "svi_overall": sanitize_svi_score(svi_row.get("svi_overall")),
        "svi_socioeconomic": sanitize_svi_score(svi_row.get("svi_socioeconomic")),
        "svi_household": sanitize_svi_score(svi_row.get("svi_household")),
        "svi_minority": sanitize_svi_score(svi_row.get("svi_minority")),
        "svi_housing": sanitize_svi_score(svi_row.get("svi_housing")),
    }


async def _execute_provider_count_stmt(session, stmt):
    try:
        count_result = await session.execute(stmt)
    except ProgrammingError as exc:
        if _is_optional_schema_error(exc):
            await _rollback_session(session)
            return None
        raise
    return count_result.scalar()


async def _lookup_provider_count_legacy(session, zip_code):
    stmt = select(func.count(func.distinct(npi_address_table.c.npi))).where(
        npi_address_table.c.type == "primary",
        func.left(npi_address_table.c.postal_code, 5) == zip_code,
    )
    return await _execute_provider_count_stmt(session, stmt)


async def _lookup_provider_count_unified(session, zip_code):
    direct_npis = select(entity_address_table.c.npi.label("provider_npi")).where(
        entity_address_table.c.type == "primary",
        entity_address_table.c.zip5 == zip_code,
        entity_address_table.c.npi.is_not(None),
    )
    inferred_npis = select(entity_address_table.c.inferred_npi.label("provider_npi")).where(
        entity_address_table.c.type == "primary",
        entity_address_table.c.zip5 == zip_code,
        entity_address_table.c.npi.is_(None),
        entity_address_table.c.inferred_npi.is_not(None),
    )
    distinct_npis = union(direct_npis, inferred_npis).subquery("distinct_provider_npis")
    stmt = select(func.count()).select_from(distinct_npis)
    return await _execute_provider_count_stmt(session, stmt)


async def _lookup_provider_count(session, zip_code):
    if _address_serving_source() == ADDRESS_SERVING_SOURCE_UNIFIED:
        unified_count = await _lookup_provider_count_unified(session, zip_code)
        if unified_count is not None:
            return unified_count
    return await _lookup_provider_count_legacy(session, zip_code)


async def _lookup_census_profile(session, zip_code):
    """Return census, SVI, and provider-density data for a ZIP when available."""

    stmt = select(*CENSUS_PROFILE_COLUMNS).where(geo_census_table.c.zip_code == zip_code)
    try:
        census_result = await session.execute(stmt)
    except ProgrammingError as exc:
        if _is_optional_schema_error(exc):
            return None
        raise
    profile = _serialize_census_row(_row_mapping(census_result.first()))
    if profile is None:
        return None

    svi_profile = await _lookup_svi_profile(session, zip_code)
    if svi_profile:
        profile.update(svi_profile)

    total_population = profile.get("total_population")
    provider_count = await _lookup_provider_count(session, zip_code)
    profile.update(
        {
            "provider_count": provider_count,
            "provider_density_per_1000": _density_per_1000(provider_count, total_population),
        }
    )
    return profile


async def _resolve_places_year(session, zip_code, requested_year):
    if requested_year is not None:
        return requested_year

    stmt = select(func.max(pricing_places_zcta_table.c.year)).where(pricing_places_zcta_table.c.zcta == zip_code)
    try:
        year_result = await session.execute(stmt)
    except ProgrammingError as exc:
        if _is_optional_schema_error(exc):
            return None
        raise
    return year_result.scalar()


async def _lookup_zip_from_tiger(session, zip_code):
    stmt = (
        select(
            zip_zcta5_table.c.zcta5ce,
            zip_zcta5_table.c.intptlat,
            zip_zcta5_table.c.intptlon,
            zip_state_table.c.stusps,
        )
        .select_from(
            zip_zcta5_table.join(
                zip_state_table,
                zip_zcta5_table.c.statefp == zip_state_table.c.statefp,
            )
        )
        .where(zip_zcta5_table.c.zcta5ce == zip_code)
    )

    try:
        tiger_result = await session.execute(stmt)
    except ProgrammingError as exc:
        if _is_optional_schema_error(exc):
            raise TigerUnavailableError() from exc
        raise

    tiger_row = tiger_result.first()
    if not tiger_row:
        return None

    try:
        return {
            "zip_code": tiger_row[0],
            "lat": float(tiger_row[1]),
            "long": float(tiger_row[2]),
            "state": tiger_row[3],
        }
    except IndexError, ValueError, TypeError:
        return None


@blueprint.get("/get")
async def get_geo_status(request):
    """Return timestamp, release, and environment metadata for the geo service."""

    request.args.get("zip_code")
    request.args.get("lat")
    data = {
        "date": datetime.utcnow().isoformat(),
        "release": request.app.config.get("RELEASE"),
        "environment": request.app.config.get("ENVIRONMENT"),
        # 'database': await _check_db()
    }

    return response.json(data)


def _store_geo_zip_cache(
    cache_key: tuple | None,
    geo_payload: dict,
    *,
    ttl_seconds: float,
    is_census_degraded: bool,
) -> None:
    census_profile = geo_payload.get("census_profile")
    has_degraded_provider_count = isinstance(census_profile, dict) and census_profile.get("provider_count") is None
    if cache_key is not None and not is_census_degraded and not has_degraded_provider_count:
        _geo_cache_set(
            _GEO_ZIP_CACHE,
            cache_key,
            geo_payload,
            max_keys=_GEO_ZIP_CACHE_MAX_KEYS,
            ttl_seconds=ttl_seconds,
        )


@blueprint.get("/zip/<zip_code>", name="get_geo_by_zip")
async def get_geo(request, zip_code):
    """Return ZIP geography with optional census enrichment and TIGER fallback."""

    zip_code = zip_code.strip().rjust(5, "0")
    session = _get_session(request)
    ttl_seconds = _geo_cache_ttl("HLTHPRT_GEO_ZIP_CACHE_TTL_SECONDS")
    cache_prefix = await _geo_cache_prefix(session, ttl_seconds)
    cache_key = (*cache_prefix, zip_code) if cache_prefix is not None else None
    cached_zip = _geo_cache_get(_GEO_ZIP_CACHE, cache_key) if cache_key is not None else None
    if cached_zip is not None:
        return response.json(cached_zip)
    is_census_degraded = False
    try:
        census_profile = await _lookup_census_profile(session, zip_code)
    except Exception as exc:  # pragma: no cover - defensive production guardrail
        _log_geo_warning(request, "geo census enrichment failed for zip %s: %s", zip_code, exc)
        await _rollback_session(session)
        census_profile = None
        is_census_degraded = True

    local_stmt = select(
        geo_zip_table.c.zip_code.label("zip_code"),
        geo_zip_table.c.city.label("city"),
        geo_zip_table.c.state.label("state"),
        geo_zip_table.c.state_name.label("state_name"),
        geo_zip_table.c.county_name.label("county_name"),
        geo_zip_table.c.latitude.label("latitude"),
        geo_zip_table.c.longitude.label("longitude"),
        geo_zip_table.c.timezone.label("timezone"),
    ).where(geo_zip_table.c.zip_code == zip_code)
    try:
        local_result = await session.execute(local_stmt)
        local_row = _row_mapping(local_result.first())
    except ProgrammingError as exc:
        if not _is_optional_schema_error(exc):
            raise
        local_row = None
    if local_row:
        geo_payload = _serialize_geo_row(local_row)
        geo_payload["lat"] = local_row.get("latitude") if geo_payload.get("lat") is None else geo_payload["lat"]
        geo_payload["long"] = local_row.get("longitude") if geo_payload.get("long") is None else geo_payload["long"]
        geo_payload["census_profile"] = census_profile
        _store_geo_zip_cache(cache_key, geo_payload, ttl_seconds=ttl_seconds, is_census_degraded=is_census_degraded)
        return response.json(geo_payload)

    try:
        geo_payload = await _lookup_zip_from_tiger(session, zip_code)
    except TigerUnavailableError:
        return response.json({"error": "tiger schema not available"}, status=503)
    if geo_payload is None:
        return response.json({"error": "Not found"}, status=404)
    geo_payload["census_profile"] = census_profile
    _store_geo_zip_cache(cache_key, geo_payload, ttl_seconds=ttl_seconds, is_census_degraded=is_census_degraded)
    return response.json(geo_payload)


def _build_geo_city_stmt(city_predicate, state: str):
    stmt = (
        select(
            geo_zip_table.c.zip_code.label("zip_code"),
            geo_zip_table.c.city.label("city"),
            geo_zip_table.c.state.label("state"),
            geo_zip_table.c.state_name.label("state_name"),
            geo_zip_table.c.county_name.label("county_name"),
            geo_zip_table.c.latitude.label("latitude"),
            geo_zip_table.c.longitude.label("longitude"),
            geo_zip_table.c.timezone.label("timezone"),
            geo_zip_table.c.population.label("population"),
        )
        .where(city_predicate)
        .order_by(
            geo_zip_table.c.state.asc(),
            geo_zip_table.c.population.desc().nullslast(),
            geo_zip_table.c.zip_code.asc(),
        )
        .limit(500)
    )
    if state:
        stmt = stmt.where(geo_zip_table.c.state == state)
    return stmt


@blueprint.get("/city", name="get_geo_by_city")
async def get_geo_by_city(request):
    """Return ZIP records matching a required city and optional state."""

    city = request.args.get("city")
    if not city:
        raise InvalidUsage("city query parameter is required")
    normalized_city = city.strip().lower()
    state = (request.args.get("state") or "").strip().upper()
    session = _get_session(request)

    exact_stmt = _build_geo_city_stmt(geo_zip_table.c.city_lower == normalized_city, state)
    city_result = await session.execute(exact_stmt)
    city_rows = [_row_mapping(city_row) for city_row in city_result.all() if _row_mapping(city_row)]
    if not city_rows:
        compact_city = re.sub(r"[^a-z0-9]+", "", normalized_city)
        if compact_city:
            fallback_stmt = _build_geo_city_stmt(
                func.regexp_replace(geo_zip_table.c.city_lower, "[^a-z0-9]+", "", "g") == compact_city,
                state,
            )
            fallback_result = await session.execute(fallback_stmt)
            city_rows = [_row_mapping(city_row) for city_row in fallback_result.all() if _row_mapping(city_row)]
    if not city_rows:
        return response.json({"items": []}, status=404)

    city_items = []
    for city_row in city_rows:
        city_items.append(
            {
                "zip_code": city_row.get("zip_code"),
                "state": city_row.get("state"),
                "state_name": city_row.get("state_name"),
                "city": city_row.get("city"),
                "county_name": city_row.get("county_name"),
                "population": city_row.get("population"),
                "lat": city_row.get("latitude"),
                "long": city_row.get("longitude"),
                "timezone": city_row.get("timezone"),
            }
        )

    return response.json(
        {
            "normalized_city": city_rows[0].get("city"),
            "state": state or None,
            "items": city_items,
        }
    )


@blueprint.get("/zip/<zip_code>/places", name="get_places_by_zip")
async def get_places_by_zip(request, zip_code):
    """Return PLACES measures for a ZIP and requested or latest available year."""
    zip_code = zip_code.strip().rjust(5, "0")
    args = request.args
    year = args.get("year")
    measure_id = (args.get("measure_id") or "").strip() or None
    session = _get_session(request)
    if year is not None:
        try:
            year = int(year)
        except (TypeError, ValueError) as exc:
            raise InvalidUsage("year must be an integer") from exc

    target_year = await _resolve_places_year(session, zip_code, year)
    if target_year is None:
        return response.json({"error": "Not found"}, status=404)

    stmt = (
        select(
            pricing_places_zcta_table.c.measure_id,
            pricing_places_zcta_table.c.measure_name,
            pricing_places_zcta_table.c.data_value,
            pricing_places_zcta_table.c.low_ci,
            pricing_places_zcta_table.c.high_ci,
            pricing_places_zcta_table.c.data_value_type,
            pricing_places_zcta_table.c.source,
            pricing_places_zcta_table.c.updated_at,
        )
        .where(
            pricing_places_zcta_table.c.zcta == zip_code,
            pricing_places_zcta_table.c.year == target_year,
        )
        .order_by(pricing_places_zcta_table.c.measure_id.asc())
    )
    if measure_id:
        stmt = stmt.where(pricing_places_zcta_table.c.measure_id == measure_id)

    try:
        places_result = await session.execute(stmt)
    except ProgrammingError as exc:
        if isinstance(getattr(exc, "orig", None), UndefinedTableError):
            return response.json({"error": "Not found"}, status=404)
        raise

    metrics = []
    for place_row in places_result.all():
        payload_row = _serialize_places_row(_row_mapping(place_row))
        if payload_row:
            metrics.append(payload_row)
    if not metrics:
        return response.json({"error": "Not found"}, status=404)

    return response.json(
        {
            "zip_code": zip_code,
            "zcta": zip_code,
            "year": int(target_year),
            "measures": metrics,
        }
    )


def _state_order_expression(columns, sort: str, order: str):
    order_column_map = {
        "population": columns.population,
        "zip_count": columns.zip_count,
        "state": columns.state,
    }
    order_column = order_column_map[sort]
    return order_column.desc() if order == "desc" else order_column.asc()


def _top_zips_by_state_cte(geo_rows, paged_states, top_zip_limit: int):
    rank_expr = func.row_number().over(
        partition_by=geo_rows.c.state,
        order_by=geo_rows.c.population.desc(),
    )
    ranked_zips = (
        select(
            geo_rows.c.state.label("state"),
            geo_rows.c.zip_code.label("zip_code"),
            geo_rows.c.city.label("city"),
            geo_rows.c.population.label("population"),
            geo_rows.c.latitude.label("lat"),
            geo_rows.c.longitude.label("long"),
            rank_expr.label("zip_rank"),
        )
        .select_from(geo_rows.join(paged_states, paged_states.c.state == geo_rows.c.state))
        .cte("ranked_zips")
    )
    top_zips_agg = func.coalesce(
        func.json_agg(
            postgresql.aggregate_order_by(
                func.json_build_object(
                    "zip_code",
                    ranked_zips.c.zip_code,
                    "city",
                    ranked_zips.c.city,
                    "population",
                    ranked_zips.c.population,
                    "lat",
                    ranked_zips.c.lat,
                    "long",
                    ranked_zips.c.long,
                ),
                ranked_zips.c.population.desc(),
            )
        ),
        text("'[]'::json"),
    )
    return (
        select(ranked_zips.c.state.label("state"), top_zips_agg.label("top_zips"))
        .where(ranked_zips.c.zip_rank <= top_zip_limit)
        .group_by(ranked_zips.c.state)
        .cte("top_zips_by_state")
    )


def _state_page_statement(sort: str, order: str, offset: int, limit: int, top_zip_limit: int):
    """Build a single-scan CTE query for paginated state aggregates and page top ZIPs."""

    geo_rows = select(
        geo_zip_table.c.state.label("state"),
        geo_zip_table.c.state_name.label("state_name"),
        geo_zip_table.c.zip_code.label("zip_code"),
        geo_zip_table.c.city.label("city"),
        geo_zip_table.c.city_lower.label("city_lower"),
        func.coalesce(geo_zip_table.c.population, 0).label("population"),
        geo_zip_table.c.latitude.label("latitude"),
        geo_zip_table.c.longitude.label("longitude"),
    ).cte("geo_rows")
    state_agg = (
        select(
            geo_rows.c.state.label("state"),
            func.max(geo_rows.c.state_name).label("state_name"),
            func.count(func.distinct(geo_rows.c.zip_code)).label("zip_count"),
            func.count(func.distinct(geo_rows.c.city_lower)).label("city_count"),
            func.coalesce(func.sum(geo_rows.c.population), 0).label("population"),
            func.avg(geo_rows.c.latitude).label("avg_lat"),
            func.avg(geo_rows.c.longitude).label("avg_long"),
            func.count().over().label("total_states"),
        )
        .group_by(geo_rows.c.state)
        .cte("state_agg")
    )
    paged_states = (
        select(state_agg)
        .order_by(_state_order_expression(state_agg.c, sort, order))
        .offset(offset)
        .limit(limit)
        .cte("paged_states")
    )
    top_zips_by_state = _top_zips_by_state_cte(geo_rows, paged_states, top_zip_limit)
    return (
        select(
            paged_states.c.state,
            paged_states.c.state_name,
            paged_states.c.zip_count,
            paged_states.c.city_count,
            paged_states.c.population,
            paged_states.c.avg_lat,
            paged_states.c.avg_long,
            paged_states.c.total_states,
            top_zips_by_state.c.top_zips,
        )
        .select_from(paged_states.outerjoin(top_zips_by_state, top_zips_by_state.c.state == paged_states.c.state))
        .order_by(_state_order_expression(paged_states.c, sort, order))
    )


def _normalize_top_zips(raw_top_zips) -> list[dict]:
    if raw_top_zips is None:
        return []
    entries = json.loads(raw_top_zips) if isinstance(raw_top_zips, str) else raw_top_zips
    return [
        {
            "zip_code": entry.get("zip_code"),
            "city": entry.get("city"),
            "population": int(entry.get("population") or 0),
            "lat": entry.get("lat"),
            "long": entry.get("long"),
        }
        for entry in entries or ()
        if isinstance(entry, dict)
    ]


def _serialize_state_page_rows(page_rows) -> tuple[int, list[dict]]:
    """Serialize consolidated state-page rows into (total_states, state_items)."""

    total_states = 0
    state_items = []
    for page_row in page_rows:
        mapping = _row_mapping(page_row)
        if not mapping:
            continue
        if total_states == 0 and mapping.get("total_states") is not None:
            total_states = int(mapping["total_states"])
        state_items.append(
            {
                "state": mapping.get("state"),
                "state_name": mapping.get("state_name"),
                "zip_count": int(mapping.get("zip_count") or 0),
                "city_count": int(mapping.get("city_count") or 0),
                "population": int(mapping.get("population") or 0),
                "avg_lat": mapping.get("avg_lat"),
                "avg_long": mapping.get("avg_long"),
                "top_zips": _normalize_top_zips(mapping.get("top_zips")),
            }
        )
    return total_states, state_items


async def _load_geo_states(session, sort: str, order: str, pagination, top_zip_limit: int):
    ttl_seconds = _geo_cache_ttl("HLTHPRT_GEO_STATES_CACHE_TTL_SECONDS")
    cache_prefix = await _geo_cache_prefix(session, ttl_seconds)
    states_cache_key = (
        (*cache_prefix, sort, order, pagination.offset, pagination.limit, top_zip_limit)
        if cache_prefix is not None
        else None
    )
    cached_states = _geo_cache_get(_GEO_STATES_CACHE, states_cache_key) if states_cache_key is not None else None
    if cached_states is not None:
        return cached_states
    page_stmt = _state_page_statement(sort, order, pagination.offset, pagination.limit, top_zip_limit)
    page_rows = (await session.execute(page_stmt)).all()
    total_states, state_items = _serialize_state_page_rows(page_rows)
    if not state_items and pagination.offset > 0:
        grouped_states = select(geo_zip_table.c.state).group_by(geo_zip_table.c.state).subquery()
        total_stmt = select(func.count()).select_from(grouped_states)
        total_states = int((await session.execute(total_stmt)).scalar() or 0)
    if states_cache_key is not None:
        _geo_cache_set(
            _GEO_STATES_CACHE,
            states_cache_key,
            (total_states, state_items),
            max_keys=_GEO_STATES_CACHE_MAX_KEYS,
            ttl_seconds=ttl_seconds,
        )
    return total_states, state_items


@blueprint.get("/states", name="list_geo_states")
async def list_geo_states(request):
    """List paginated state aggregates with each state's most populous ZIPs."""

    session = _get_session(request)
    args = request.args
    sort = (args.get("sort") or "population").lower()
    if sort not in {"population", "zip_count", "state"}:
        raise InvalidUsage("sort must be one of: population, zip_count, state")
    order = (args.get("order") or "desc").lower()
    if order not in {"asc", "desc"}:
        raise InvalidUsage("order must be 'asc' or 'desc'")
    # Explicit access keeps route/query introspection in sync with OpenAPI.
    args.get("limit")
    pagination = parse_pagination(
        args,
        default_limit=50,
        max_limit=100,
        default_page=1,
        allow_offset=True,
        allow_start=True,
        allow_page_size=True,
    )
    top_zip_param = args.get("top_zip_limit")
    try:
        top_zip_limit = max(1, min(int(top_zip_param), 10)) if top_zip_param else 5
    except (TypeError, ValueError) as exc:
        raise InvalidUsage("top_zip_limit must be an integer") from exc

    total_states, state_items = await _load_geo_states(session, sort, order, pagination, top_zip_limit)

    return response.json(
        {
            "generated": datetime.utcnow().isoformat(),
            "total_states": total_states,
            "page": pagination.page,
            "limit": pagination.limit,
            "offset": pagination.offset,
            "states": state_items,
        }
    )


async def _query_state_city_items(session, state, offset, limit):
    city_statement = (
        select(
            geo_zip_table.c.city.label("city"),
            geo_zip_table.c.state.label("state"),
            func.count(geo_zip_table.c.zip_code).label("zip_count"),
            func.sum(func.coalesce(geo_zip_table.c.population, 0)).label("population"),
            func.avg(geo_zip_table.c.latitude).label("avg_lat"),
            func.avg(geo_zip_table.c.longitude).label("avg_long"),
        )
        .where(geo_zip_table.c.state == state)
        .group_by(geo_zip_table.c.city, geo_zip_table.c.state)
        .order_by(
            func.sum(func.coalesce(geo_zip_table.c.population, 0)).desc(),
            geo_zip_table.c.city.asc(),
        )
        .offset(offset)
        .limit(limit)
    )
    city_result = await session.execute(city_statement)
    city_rows = [_row_mapping(city_row) for city_row in city_result.all() if _row_mapping(city_row)]
    city_items = []
    for city_row in city_rows:
        city_items.append(
            {
                "city": city_row.get("city"),
                "state": city_row.get("state"),
                "zip_count": int(city_row.get("zip_count") or 0),
                "population": int(city_row.get("population") or 0),
                "avg_lat": city_row.get("avg_lat"),
                "avg_long": city_row.get("avg_long"),
            }
        )
    return city_items


@blueprint.get("/state/<state>/cities", name="get_top_cities_by_state")
async def get_top_cities_by_state(request, state):
    """List paginated city aggregates for a two-letter state code."""

    state = state.strip().upper()
    if len(state) != 2:
        raise InvalidUsage("state must be 2-letter abbreviation")
    # Explicit access keeps route/query introspection in sync with OpenAPI.
    request.args.get("limit")
    pagination = parse_pagination(
        request.args,
        default_limit=20,
        max_limit=200,
        default_page=1,
        allow_offset=True,
        allow_start=True,
        allow_page_size=True,
    )
    limit = pagination.limit
    offset = pagination.offset

    session = _get_session(request)
    ttl_seconds = _geo_cache_ttl("HLTHPRT_GEO_STATE_CITIES_CACHE_TTL_SECONDS")
    cache_prefix = await _geo_cache_prefix(session, ttl_seconds)
    cities_cache_key = (*cache_prefix, state, offset, limit) if cache_prefix is not None else None
    cached_cities = _geo_cache_get(_GEO_STATE_CITIES_CACHE, cities_cache_key) if cities_cache_key is not None else None
    if cached_cities is not None:
        total, city_items = cached_cities
    else:
        total_stmt = select(func.count()).select_from(
            select(geo_zip_table.c.city)
            .where(geo_zip_table.c.state == state)
            .group_by(geo_zip_table.c.city, geo_zip_table.c.state)
            .subquery()
        )
        total_result = await session.execute(total_stmt)
        total = int(total_result.scalar() or 0)

        city_items = await _query_state_city_items(session, state, offset, limit)
        if cities_cache_key is not None and city_items:
            _geo_cache_set(
                _GEO_STATE_CITIES_CACHE,
                cities_cache_key,
                (total, city_items),
                max_keys=_GEO_STATE_CITIES_CACHE_MAX_KEYS,
                ttl_seconds=ttl_seconds,
            )
    if not city_items:
        return response.json({"error": "Not found"}, status=404)

    return response.json(
        {
            "state": state,
            "total": total,
            "page": pagination.page,
            "limit": limit,
            "offset": offset,
            "items": city_items,
        }
    )

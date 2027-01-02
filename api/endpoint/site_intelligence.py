# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

from __future__ import annotations

import logging
import math
import os
import time
from decimal import Decimal
from types import SimpleNamespace

from sanic import Blueprint, response
from sanic.exceptions import InvalidUsage
from sqlalchemy import (
    Double,
    Numeric,
    and_,
    func,
    literal,
    literal_column,
    or_,
    select,
    text,
    true,
)

from api.site_intelligence import compute_site_score_payload
from api.site_intelligence_queries import (
    fetch_site_trade_area_datasets as fetch_site_trade_area_datasets,
)
from api.site_intelligence_queries import load_state_economics
from db.models import (
    DoctorClinicianAddress,
    EntityAddressUnified,
    FacilityAnchor,
    GeoZipLookup,
    LODESWorkplaceAggregate,
    MedicareEnrollmentStats,
    NPIAddress,
    NPIDataTaxonomy,
    NUCCTaxonomy,
    PartDPharmacyActivity,
    PharmacyEconomicsSummary,
    PricingPlacesZcta,
)
from db.models.entity_address_unified import ENTITY_ADDRESS_PRIMARY_GEO_BBOX_INDEX

blueprint = Blueprint("site_intelligence", url_prefix="/site-intelligence", version=1)
logger = logging.getLogger(__name__)

EARTH_RADIUS_MILES = 3958.8
MILES_TO_METERS = 1609.344
ZIP_MILES_PER_DEGREE = 69.0
DEFAULT_DRIVE_SPEED_MPH = 25.0
DEFAULT_DRIVE_CIRCUITY_FACTOR = 1.35
TRADE_AREA_MINUTES = (5, 10, 15)
CHRONIC_MEASURE_IDS = {
    "CASTHMA",
    "CHD",
    "COPD",
    "DIABETES",
    "STROKE",
    "BPHIGH",
    "KIDNEY",
}
CHRONIC_MEASURE_NAME_HINTS = (
    "asthma",
    "heart disease",
    "copd",
    "diabetes",
    "stroke",
    "high blood pressure",
    "kidney disease",
)
NP_PA_TYPE_HINTS = ("nurse practitioner", "physician assistant", "physician asst")
ANCHOR_COUNT_RADIUS_MILES = 3.0
MAX_ANCHOR_LIST_ITEMS = 25
TABLE_EXISTS_CACHE_TTL_SECONDS = 300.0
_TABLE_EXISTS_CACHE: dict[str, tuple[float, bool]] = {}
_ECONOMICS_STATE_CACHE: dict[str, tuple[float, list[SimpleNamespace]]] = {}
ADDRESS_SERVING_SOURCE_UNIFIED = "entity_address_unified"
_ZCTA_OVERLAP_CACHE_KEY = "tiger.zcta5:overlap_available"
_TABLE_AVAILABILITY_MODELS = (
    ("geo_zip", GeoZipLookup),
    ("medicare", MedicareEnrollmentStats),
    ("lodes", LODESWorkplaceAggregate),
    ("places", PricingPlacesZcta),
    ("doctors", DoctorClinicianAddress),
    ("entity_address", EntityAddressUnified),
    ("npi_address", NPIAddress),
    ("npi_taxonomy", NPIDataTaxonomy),
    ("partd_pharmacy", PartDPharmacyActivity),
    ("facility_anchor", FacilityAnchor),
    ("economics", PharmacyEconomicsSummary),
)


def _get_session(request):
    session = getattr(request.ctx, "sa_session", None)
    if session is None:
        raise RuntimeError("SQLAlchemy session not available on request context")
    return session


async def _is_table_available(session, model) -> bool:
    table = model.__table__
    schema = table.schema or "mrf"
    qualified = f"{schema}.{table.name}"
    result = await session.execute(select(func.to_regclass(qualified)))
    return bool(result.scalar())


async def _is_table_cached(session, model) -> bool:
    table = model.__table__
    schema = table.schema or "mrf"
    cache_key = f"{schema}.{table.name}"
    now = time.monotonic()
    cached = _TABLE_EXISTS_CACHE.get(cache_key)
    if cached and (now - cached[0]) < TABLE_EXISTS_CACHE_TTL_SECONDS:
        return cached[1]
    exists = await _is_table_available(session, model)
    _TABLE_EXISTS_CACHE[cache_key] = (now, exists)
    return exists


async def _should_use_pharmacy_geo_index(session) -> bool:
    """Use GiST only when the covering primary bounding-box index is unavailable."""
    if not hasattr(session, "get_bind"):
        return False
    table = EntityAddressUnified.__table__
    table_name = f"{table.schema or 'mrf'}.{table.name}"
    index_prefix = f"{table_name}_idx_"
    index_name = f"{index_prefix}geo_idx"
    now = time.monotonic()
    cached = _TABLE_EXISTS_CACHE.get(index_name)
    if cached and (now - cached[0]) < TABLE_EXISTS_CACHE_TTL_SECONDS:
        return cached[1]
    catalog_result = await session.execute(
        text(
            """
            SELECT NOT EXISTS (
                       SELECT 1 FROM pg_catalog.pg_index AS idx
                       WHERE idx.indrelid = to_regclass(:table_name)
                         AND idx.indexrelid = to_regclass(:covering_index)
                         AND idx.indisvalid
                   )
                   AND EXISTS (
                       SELECT 1 FROM pg_catalog.pg_index AS idx
                       WHERE idx.indrelid = to_regclass(:table_name)
                         AND idx.indexrelid = to_regclass(:index_name)
                         AND idx.indisvalid
                   )
                   AND CASE WHEN to_regtype('public.geography') IS NOT NULL THEN
                       COALESCE(has_function_privilege(
                           to_regprocedure('public._st_expand(public.geography,double precision)'), 'EXECUTE'
                       ), FALSE)
                   ELSE FALSE END
            """
        ),
        {
            "table_name": table_name,
            "index_name": index_name,
            "covering_index": index_prefix + ENTITY_ADDRESS_PRIMARY_GEO_BBOX_INDEX,
        },
    )
    use_geo_index = bool(catalog_result.scalar())
    _TABLE_EXISTS_CACHE[index_name] = (now, use_geo_index)
    return use_geo_index


async def _is_zcta_overlap_available(session) -> bool:
    now = time.monotonic()
    availability_cache_entry = _TABLE_EXISTS_CACHE.get(_ZCTA_OVERLAP_CACHE_KEY)
    if availability_cache_entry and (now - availability_cache_entry[0]) < TABLE_EXISTS_CACHE_TTL_SECONDS:
        return availability_cache_entry[1]
    # Test/session doubles don't support this optional path; keep deterministic behavior.
    if not hasattr(session, "get_bind"):
        _TABLE_EXISTS_CACHE[_ZCTA_OVERLAP_CACHE_KEY] = (now, False)
        return False
    try:
        probe = await session.execute(
            text(
                """
                SELECT
                    to_regclass('tiger.zcta5') IS NOT NULL AS has_zcta5,
                    to_regclass('tiger.zcta5') IS NOT NULL
                    AND EXISTS (
                        SELECT 1
                        FROM information_schema.columns
                        WHERE table_schema='tiger'
                          AND table_name='zcta5'
                          AND column_name='the_geom'
                    ) AS has_geom,
                    to_regclass('public.spatial_ref_sys') IS NOT NULL AS has_postgis
                """
            )
        )
        availability_row = probe.first()
        is_available = bool(
            availability_row
            and bool(availability_row.has_zcta5)
            and bool(availability_row.has_geom)
            and bool(availability_row.has_postgis)
        )
    except Exception:
        if hasattr(session, "rollback"):
            try:
                await session.rollback()
            except Exception as rollback_exc:
                logger.debug("failed to rollback ZCTA availability probe: %s", rollback_exc)
        is_available = False
    _TABLE_EXISTS_CACHE[_ZCTA_OVERLAP_CACHE_KEY] = (now, is_available)
    return is_available


def _radius_zip_overlap_sql():
    # Geodesic edges bow outside their planar envelope: 2.0 degrees safely covers long high-latitude
    # polygon edges (up to ~1.74 degrees at 70N) while still letting GiST prune distant ZCTAs.
    return text(
        """
        WITH circle AS (
          SELECT ST_Buffer(
            ST_SetSRID(ST_Point(:lng, :lat), 4326)::geography,
            :radius_meters
          ) AS geom
        ),
        matched AS (
          SELECT
            z.zcta5ce::text AS zip_code,
            ST_Transform(z.the_geom, 4326)::geography AS zcta_geog,
            c.geom AS circle_geog
          FROM tiger.zcta5 AS z
          CROSS JOIN circle AS c
          WHERE z.the_geom && ST_Expand(ST_Transform(c.geom::geometry, 4269), 2.0)
            AND ST_Intersects(ST_Transform(z.the_geom, 4326)::geography, c.geom)
        )
        SELECT
          zip_code,
          GREATEST(
            0.0,
            LEAST(
              1.0,
              ST_Area(ST_Intersection(zcta_geog, circle_geog))
              / NULLIF(ST_Area(zcta_geog), 0)
            )
          ) AS overlap_weight
        FROM matched
        """
    )


async def _radius_zip_weights(
    session,
    lat: float,
    lng: float,
    radius_miles: float,
) -> tuple[dict[str, float], str]:
    """Weight ZIP overlaps for a geographic radius using the best available tier."""

    if radius_miles <= 0:
        return {}, "none"
    if not await _is_zcta_overlap_available(session):
        return {}, "zip_centroid"

    radius_meters = radius_miles * MILES_TO_METERS
    try:
        zip_overlap_rows = (
            await session.execute(
                _radius_zip_overlap_sql(),
                {"lat": lat, "lng": lng, "radius_meters": radius_meters},
            )
        ).all()
    except Exception:
        if hasattr(session, "rollback"):
            try:
                await session.rollback()
            except Exception as rollback_exc:
                logger.debug("failed to rollback radius ZIP overlap query: %s", rollback_exc)
        return {}, "zip_centroid"

    weights_by_zip = _zip_overlap_weights(zip_overlap_rows)
    return weights_by_zip, ("zcta_polygon_overlap" if weights_by_zip else "zip_centroid")


def _zip_overlap_weights(zip_overlap_rows) -> dict[str, float]:
    weights_by_zip: dict[str, float] = {}
    for zip_overlap_row in zip_overlap_rows:
        zip_code = str(zip_overlap_row.zip_code or "").strip()
        weight = _safe_float(zip_overlap_row.overlap_weight, default=0.0) or 0.0
        if not zip_code or weight <= 0:
            continue
        # Keep only 5-digit ZIP for consistent joins.
        zip_code = zip_code[:5]
        if len(zip_code) != 5:
            continue
        weights_by_zip[zip_code] = max(weights_by_zip.get(zip_code, 0.0), min(weight, 1.0))
    return weights_by_zip


def _haversine_miles(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    dlat = math.radians(lat2 - lat1)
    dlng = math.radians(lng2 - lng1)
    a = math.sin(dlat / 2) ** 2 + math.cos(math.radians(lat1)) * math.cos(math.radians(lat2)) * math.sin(dlng / 2) ** 2
    return EARTH_RADIUS_MILES * 2 * math.atan2(math.sqrt(a), math.sqrt(1 - a))


def _drive_minutes_to_radius_miles(
    minutes: int,
    *,
    speed_mph: float = DEFAULT_DRIVE_SPEED_MPH,
    circuity_factor: float = DEFAULT_DRIVE_CIRCUITY_FACTOR,
) -> float:
    circuity = circuity_factor if circuity_factor > 0 else DEFAULT_DRIVE_CIRCUITY_FACTOR
    return (speed_mph * (minutes / 60.0)) / circuity


def _safe_int(value, default: int = 0) -> int:
    if value is None:
        return default
    try:
        return int(value)
    except TypeError, ValueError:
        return default


def _safe_float(value, default: float | None = None) -> float | None:
    if value is None:
        return default
    try:
        return float(value)
    except TypeError, ValueError:
        return default


def _address_serving_source() -> str:
    return str(os.getenv("HLTHPRT_ADDRESS_SERVING_SOURCE") or ADDRESS_SERVING_SOURCE_UNIFIED).strip().lower()


def _parse_radius_miles(value: str | None) -> float | None:
    if value in (None, "", "null"):
        return None
    try:
        parsed = float(str(value).strip())
    except ValueError as exc:
        raise InvalidUsage("radius_miles must be numeric") from exc
    if parsed <= 0:
        raise InvalidUsage("radius_miles must be greater than 0")
    if parsed > 50:
        raise InvalidUsage("radius_miles must be <= 50")
    return parsed


def _confidence_percent(
    has_trade_area: bool,
    has_demand: bool,
    has_chronic: bool,
    has_supply: bool,
    has_economics: bool,
    has_anchors: bool,
) -> int:
    confidence = 0.55
    confidence += 0.10 if has_trade_area else 0.0
    confidence += 0.10 if has_demand else 0.0
    confidence += 0.07 if has_chronic else 0.0
    confidence += 0.08 if has_supply else 0.0
    confidence += 0.06 if has_economics else 0.0
    confidence += 0.04 if has_anchors else 0.0
    confidence = max(0.45, min(0.95, confidence))
    return int(round(confidence * 100))


def _score_band(score: float) -> str:
    if score >= 70:
        return "Strong: High Viability"
    if score >= 50:
        return "Possible: Viable depending on competition and payer mix"
    return "Weak: High Risk"


def _effective_score_band(final_decision: str, target_adjusted: bool) -> str:
    if final_decision == "Recommend":
        return "Strong: High Viability"
    if final_decision == "Conditional":
        if target_adjusted:
            return "Possible: Target gap to configured scripts/day"
        return "Possible: Viable depending on competition and payer mix"
    return "Weak: High Risk"


def _parse_target_scripts_per_day(value: str | None) -> int:
    if value in (None, "", "null"):
        return 100
    try:
        parsed = int(float(str(value).strip()))
    except ValueError as exc:
        raise InvalidUsage("target_scripts_per_day must be numeric") from exc
    if parsed < 10 or parsed > 300:
        raise InvalidUsage("target_scripts_per_day must be between 10 and 300")
    return parsed


def _base_recommendation_for_score(score: float) -> tuple[str, str]:
    if score >= 70:
        return (
            "Recommend",
            "Strong pharmacy viability signal based on current demand/supply/economics profile.",
        )
    if score >= 50:
        return (
            "Conditional",
            "Viability is moderate; proceed with caution and confirm local competition, lease, and payer assumptions.",
        )
    return (
        "Not Recommended",
        "Current signals indicate elevated commercial risk for this location.",
    )


def _estimate_expected_volume(
    seniors: int,
    workers: int,
    np_pa_count: int,
    active_pharmacy_count: int,
    avg_margin: float,
    nearest_hospital_miles: float | None,
    nearest_fqhc_miles: float | None,
) -> dict[str, int]:
    daily = (
        seniors * 0.00028 + workers * 0.00003 + np_pa_count * 0.01 - active_pharmacy_count * 0.35 + avg_margin * 0.85
    )
    if nearest_hospital_miles is not None and nearest_hospital_miles > 0:
        if nearest_hospital_miles <= 2:
            daily += 4
        elif nearest_hospital_miles <= 5:
            daily += 2
    if nearest_fqhc_miles is not None and nearest_fqhc_miles > 0:
        if nearest_fqhc_miles <= 2:
            daily += 2
        elif nearest_fqhc_miles <= 5:
            daily += 1
    daily = max(10, min(300, daily))
    daily_rounded = int(round(daily))
    return {
        "daily": daily_rounded,
        "weekly": daily_rounded * 7,
        "monthly": int(round(daily_rounded * 30.4)),
        "annual": daily_rounded * 365,
    }


def _is_chronic_measure(measure_id: str | None, measure_name: str | None) -> bool:
    if measure_id and measure_id.upper() in CHRONIC_MEASURE_IDS:
        return True
    text = (measure_name or "").strip().lower()
    return any(hint in text for hint in CHRONIC_MEASURE_NAME_HINTS)


async def _nearest_anchor(
    session,
    lat: float,
    lng: float,
    facility_type: str,
    search_miles: float,
    *,
    facility_table_available: bool,
) -> dict | None:
    if not facility_table_available:
        return None
    lat_delta = search_miles / ZIP_MILES_PER_DEGREE
    cos_lat = max(0.15, abs(math.cos(math.radians(lat))))
    lng_delta = search_miles / (ZIP_MILES_PER_DEGREE * cos_lat)

    stmt = select(FacilityAnchor.name, FacilityAnchor.latitude, FacilityAnchor.longitude).where(
        and_(
            FacilityAnchor.facility_type == facility_type,
            FacilityAnchor.latitude.isnot(None),
            FacilityAnchor.longitude.isnot(None),
            FacilityAnchor.latitude.between(lat - lat_delta, lat + lat_delta),
            FacilityAnchor.longitude.between(lng - lng_delta, lng + lng_delta),
        )
    )
    anchor_rows = (await session.execute(stmt)).all()
    if not anchor_rows:
        return None

    nearest_anchor_by_field = None
    for anchor_row in anchor_rows:
        row_lat = _safe_float(anchor_row.latitude)
        row_lng = _safe_float(anchor_row.longitude)
        if row_lat is None or row_lng is None:
            continue
        miles = _haversine_miles(lat, lng, row_lat, row_lng)
        if nearest_anchor_by_field is None or miles < nearest_anchor_by_field["miles"]:
            nearest_anchor_by_field = {
                "name": str(anchor_row.name or facility_type),
                "lat": row_lat,
                "lng": row_lng,
                "miles": miles,
            }
    return nearest_anchor_by_field


async def _anchors_within_radius(
    session,
    lat: float,
    lng: float,
    facility_type: str,
    search_miles: float,
    *,
    facility_table_available: bool,
    limit: int = MAX_ANCHOR_LIST_ITEMS,
) -> list[dict]:
    if not facility_table_available:
        return []
    lat_delta = search_miles / ZIP_MILES_PER_DEGREE
    cos_lat = max(0.15, abs(math.cos(math.radians(lat))))
    lng_delta = search_miles / (ZIP_MILES_PER_DEGREE * cos_lat)

    stmt = select(FacilityAnchor.name, FacilityAnchor.latitude, FacilityAnchor.longitude).where(
        and_(
            FacilityAnchor.facility_type == facility_type,
            FacilityAnchor.latitude.isnot(None),
            FacilityAnchor.longitude.isnot(None),
            FacilityAnchor.latitude.between(lat - lat_delta, lat + lat_delta),
            FacilityAnchor.longitude.between(lng - lng_delta, lng + lng_delta),
        )
    )
    anchor_rows = (await session.execute(stmt)).all()
    if not anchor_rows:
        return []

    nearby_anchors: list[dict] = []
    for anchor_row in anchor_rows:
        row_lat = _safe_float(anchor_row.latitude)
        row_lng = _safe_float(anchor_row.longitude)
        if row_lat is None or row_lng is None:
            continue
        miles = _haversine_miles(lat, lng, row_lat, row_lng)
        if miles > search_miles:
            continue
        nearby_anchors.append(
            {
                "name": str(anchor_row.name or facility_type),
                "lat": row_lat,
                "lng": row_lng,
                "miles": round(float(miles), 2),
            }
        )
    nearby_anchors.sort(key=lambda anchor: float(anchor.get("miles", 999999)))
    return nearby_anchors[: max(1, int(limit))]


async def _load_anchor_candidates(
    session,
    lat: float,
    lng: float,
    search_miles: float,
    *,
    facility_table_available: bool,
) -> dict[str, list[dict]]:
    if not facility_table_available:
        return {"Hospital": [], "FQHC": []}
    lat_delta = search_miles / ZIP_MILES_PER_DEGREE
    cos_lat = max(0.15, abs(math.cos(math.radians(lat))))
    lng_delta = search_miles / (ZIP_MILES_PER_DEGREE * cos_lat)

    stmt = select(
        FacilityAnchor.facility_type,
        FacilityAnchor.name,
        FacilityAnchor.latitude,
        FacilityAnchor.longitude,
    ).where(
        and_(
            FacilityAnchor.facility_type.in_(("Hospital", "FQHC")),
            FacilityAnchor.latitude.isnot(None),
            FacilityAnchor.longitude.isnot(None),
            FacilityAnchor.latitude.between(lat - lat_delta, lat + lat_delta),
            FacilityAnchor.longitude.between(lng - lng_delta, lng + lng_delta),
        )
    )
    anchor_rows = (await session.execute(stmt)).all()
    by_type: dict[str, list[dict]] = {"Hospital": [], "FQHC": []}
    for anchor_row in anchor_rows:
        row_lat = _safe_float(anchor_row.latitude)
        row_lng = _safe_float(anchor_row.longitude)
        if row_lat is None or row_lng is None:
            continue
        miles = _haversine_miles(lat, lng, row_lat, row_lng)
        by_type.setdefault(str(anchor_row.facility_type or ""), []).append(
            {
                "name": str(anchor_row.name or ""),
                "lat": row_lat,
                "lng": row_lng,
                "miles": miles,
            }
        )
    return by_type


def _pharmacy_geo_prefilter(lat: float, lng: float, lat_delta: float, lng_delta: float, radius_miles: float | None):
    """Build a conservative index envelope when the exact coordinate window is valid."""
    if radius_miles is None or not (
        0 < radius_miles <= 50 and abs(lat) + lat_delta < 90 and abs(lng) + lng_delta < 180
    ):
        return None
    point = func.public.Geography(
        func.public.ST_MakePoint(EntityAddressUnified.long.cast(Double), EntityAddressUnified.lat.cast(Double))
    )
    anchor = func.public.Geography(func.public.ST_MakePoint(lng, lat))
    # Use PostGIS's spherical index envelope with a metre of roundoff margin.
    envelope = func.public._ST_Expand(anchor, radius_miles * MILES_TO_METERS + 1)
    return point.op("OPERATOR(public.&&)")(envelope)


def _pharmacy_spatial_candidates(addresses, has_exact_precision, spatial_filter):
    """Prefilter pharmacy rows via the composite GiST (geo, taxonomy_array) index."""
    pharmacy_int_codes = (
        select(func.array_agg(NUCCTaxonomy.int_code)).where(NUCCTaxonomy.code.like("3336%")).scalar_subquery()
    )
    return (
        addresses.where(
            has_exact_precision,
            spatial_filter,
            or_(
                EntityAddressUnified.taxonomy_array.op("&&")(pharmacy_int_codes),
                EntityAddressUnified.taxonomy_array == literal_column("ARRAY[0]::int[]"),
                EntityAddressUnified.taxonomy_array.is_(None),
            ),
        )
        .offset(0)
        .subquery()
    )


def _pharmacy_geo_stmt(
    *,
    use_unified_addresses: bool,
    lat: float,
    lng: float,
    lat_delta: float,
    lng_delta: float,
    geography_radius_miles: float | None = None,
):
    """Fetch primary pharmacy addresses for exact distance scoring."""
    address_model = EntityAddressUnified if use_unified_addresses else NPIAddress
    # Keep the partial bbox index predicates visible in generic prepared plans.
    primary = literal("primary", literal_execute=True) if use_unified_addresses else "primary"
    coordinate_bounds = (lat - lat_delta, lat + lat_delta, lng - lng_delta, lng + lng_delta)
    if use_unified_addresses:
        # Numeric bounds keep the stored coordinates indexable with asyncpg.
        coordinate_bounds = tuple(literal(Decimal(str(bound)), type_=Numeric()) for bound in coordinate_bounds)
    lat_min, lat_max, lng_min, lng_max = coordinate_bounds
    addresses = select(address_model.npi, address_model.lat, address_model.long).where(
        address_model.type == primary,
        address_model.npi.isnot(None),
        address_model.lat.isnot(None),
        address_model.long.isnot(None),
    )
    spatial_filter = (
        _pharmacy_geo_prefilter(lat, lng, lat_delta, lng_delta, geography_radius_miles)
        if use_unified_addresses
        else None
    )
    address_columns = address_model
    has_exact_precision = func.coalesce(
        EntityAddressUnified.address_precision, literal("", literal_execute=True)
    ) != literal("city_zip", literal_execute=True)
    if spatial_filter is not None:
        candidates = _pharmacy_spatial_candidates(addresses, has_exact_precision, spatial_filter)
        address_columns = candidates.c
        addresses = select(candidates)
    addresses = addresses.where(
        address_columns.lat.between(lat_min, lat_max),
        address_columns.long.between(lng_min, lng_max),
    )
    is_same_npi = NPIDataTaxonomy.npi == address_columns.npi
    pharmacy_code = NPIDataTaxonomy.healthcare_provider_taxonomy_code.like("3336%")
    if not use_unified_addresses:
        return addresses.join(NPIDataTaxonomy, is_same_npi).where(pharmacy_code)

    pharmacy = select(NPIDataTaxonomy.npi).where(is_same_npi, pharmacy_code)
    if spatial_filter is None:
        # Keep the covering scan eligible for a parallel semi-join.
        return addresses.where(has_exact_precision, pharmacy.exists())
    return addresses.join(pharmacy.limit(1).lateral(), true())


async def _load_state_economics(session, nearest_state: str | None, *, economics_available: bool):
    return await load_state_economics(
        session,
        nearest_state,
        economics_available=economics_available,
        cache_by_state=_ECONOMICS_STATE_CACHE,
        ttl_seconds=TABLE_EXISTS_CACHE_TTL_SECONDS,
    )


@blueprint.get("/score")
async def get_site_score(request):
    """Return validated site-intelligence metrics for one coordinate pair."""

    lat_str = request.args.get("lat")
    lng_str = request.args.get("lng")

    if not lat_str or not lng_str:
        raise InvalidUsage("lat and lng parameters are required")

    try:
        lat = float(lat_str)
        lng = float(lng_str)
    except ValueError as exc:
        raise InvalidUsage("lat and lng must be numeric") from exc

    if not -90.0 <= lat <= 90.0:
        raise InvalidUsage("lat must be between -90 and 90")
    if not -180.0 <= lng <= 180.0:
        raise InvalidUsage("lng must be between -180 and 180")
    pharmacy_radius_miles = _parse_radius_miles(request.args.get("radius_miles"))
    target_scripts_per_day = _parse_target_scripts_per_day(request.args.get("target_scripts_per_day"))

    session = _get_session(request)
    score_response = await compute_site_score_payload(
        session,
        lat,
        lng,
        pharmacy_radius_miles,
        target_scripts_per_day,
    )
    return response.json(score_response)

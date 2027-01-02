# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Trade-area ZIP loading, dataset indexing, and competition aggregation."""

from __future__ import annotations

import math
from collections import defaultdict
from dataclasses import dataclass
from typing import Any

from sqlalchemy import and_, select

from api.site_intelligence.compat import site_intelligence_facade


@dataclass(frozen=True)
class TradeAreaZips:
    """Trade-area ZIP sets and distance lookup around a target coordinate."""

    radius_by_minutes: dict[int, float]
    max_radius: float
    lat_delta: float
    lng_delta: float
    zip_codes_by_minutes: dict[int, set[str]]
    zip_distance_map: dict[str, float]
    nearest_state: str | None
    all_zip_codes: list[str]


@dataclass(frozen=True)
class IndexedSiteDatasets:
    """Indexed population, chronic-measure, provider, and pharmacy lookups."""

    medicare_by_zip: dict[str, dict[str, int]]
    workers_by_zip: dict[str, dict[str, int]]
    latest_places_by_key: dict[tuple[str, str], tuple[int, float]]
    chronic_measure_name_by_key: dict[str, str]
    chronic_by_zip: dict[str, list[float]]
    all_providers_by_zip: dict[str, set[int]]
    np_pa_by_zip: dict[str, set[int]]
    active_pharmacies_by_zip: dict[str, set[int]]
    partd_pharmacies_by_zip: dict[str, set[int]]
    pharmacy_distance_map: dict[int, float]


@dataclass(frozen=True)
class SelectedRadiusMetrics:
    """Weighted demand and supply metrics inside the selected radius."""

    seniors_radius: int
    workers_radius: int
    chronic_avg_radius: float | None
    chronic_breakdown_radius: list[dict[str, Any]]
    provider_count_radius: int
    np_pa_count_radius: int
    pharmacy_count_radius: int
    active_pharmacy_count_radius: int
    selected_radius_method: str


@dataclass(frozen=True)
class BaselineTradeMetrics:
    """Baseline 15-minute metrics and per-drive-time trade-area summaries."""

    seniors_15: int
    workers_15: int
    provider_count_15: int
    np_pa_count_15: int
    pharmacy_count_15: int
    active_pharmacy_count_15: int
    chronic_avg_15: float | None
    trade_area_by_minutes: dict[str, dict[str, Any]]


@dataclass(frozen=True)
class AnchorEconomicsSummary:
    """Nearby hospital/FQHC anchors and state Medicaid gross-margin summary."""

    nearest_hospital: dict[str, Any] | None
    nearest_fqhc: dict[str, Any] | None
    hospitals_3mi: list[dict[str, Any]]
    fqhcs_3mi: list[dict[str, Any]]
    avg_margin: float
    weighted_margin_denominator: int
    top_generic: str
    top_margin: float


async def load_table_availability(session: Any) -> dict[str, bool]:
    """Check cached availability of every site-intelligence dataset table."""
    facade = site_intelligence_facade()
    table_availability_by_name: dict[str, bool] = {}
    for key, model in facade._TABLE_AVAILABILITY_MODELS:
        table_availability_by_name[key] = await facade._is_table_cached(session, model)
    return table_availability_by_name


async def load_trade_area_zips(
    session: Any,
    lat: float,
    lng: float,
    pharmacy_radius_miles: float | None,
) -> TradeAreaZips:
    """Load ZIP centroids within the bounding trade area and classify by drive time."""
    facade = site_intelligence_facade()
    radius_by_minutes = {
        minutes: facade._drive_minutes_to_radius_miles(minutes) for minutes in facade.TRADE_AREA_MINUTES
    }
    max_radius = max(radius_by_minutes[max(facade.TRADE_AREA_MINUTES)], pharmacy_radius_miles or 0.0)
    lat_delta = max_radius / facade.ZIP_MILES_PER_DEGREE
    cos_lat = max(0.15, abs(math.cos(math.radians(lat))))
    lng_delta = max_radius / (facade.ZIP_MILES_PER_DEGREE * cos_lat)
    geo_zip = facade.GeoZipLookup
    zip_stmt = select(geo_zip.zip_code, geo_zip.state, geo_zip.latitude, geo_zip.longitude).where(
        and_(
            geo_zip.latitude.between(lat - lat_delta, lat + lat_delta),
            geo_zip.longitude.between(lng - lng_delta, lng + lng_delta),
        )
    )
    zip_rows = (await session.execute(zip_stmt)).all()
    zip_codes_by_minutes, zip_distance_map, nearest_state = _classify_zip_rows(
        zip_rows, lat, lng, max_radius, radius_by_minutes
    )
    return TradeAreaZips(
        radius_by_minutes=radius_by_minutes,
        max_radius=max_radius,
        lat_delta=lat_delta,
        lng_delta=lng_delta,
        zip_codes_by_minutes=zip_codes_by_minutes,
        zip_distance_map=zip_distance_map,
        nearest_state=nearest_state,
        all_zip_codes=sorted(zip_distance_map.keys()),
    )


def _classify_zip_rows(
    zip_rows: list[Any],
    lat: float,
    lng: float,
    max_radius: float,
    radius_by_minutes: dict[int, float],
) -> tuple[dict[int, set[str]], dict[str, float], str | None]:
    facade = site_intelligence_facade()
    zip_codes_by_minutes: dict[int, set[str]] = {minutes: set() for minutes in facade.TRADE_AREA_MINUTES}
    nearest_state: str | None = None
    nearest_zip_distance: float | None = None
    zip_distance_map: dict[str, float] = {}

    for zip_row in zip_rows:
        zip_code = str(zip_row.zip_code or "").strip()
        row_lat = facade._safe_float(zip_row.latitude)
        row_lng = facade._safe_float(zip_row.longitude)
        if not zip_code or row_lat is None or row_lng is None:
            continue
        distance = facade._haversine_miles(lat, lng, row_lat, row_lng)
        if distance > max_radius:
            continue
        zip_distance_map[zip_code] = distance
        if nearest_zip_distance is None or distance < nearest_zip_distance:
            nearest_zip_distance = distance
            nearest_state = zip_row.state
        for minutes, radius_miles in radius_by_minutes.items():
            if distance <= radius_miles:
                zip_codes_by_minutes[minutes].add(zip_code)
    return zip_codes_by_minutes, zip_distance_map, nearest_state


def _index_medicare_and_workers(
    medicare_rows: list[Any],
    lodes_rows: list[Any],
) -> tuple[dict[str, dict[str, int]], dict[str, dict[str, int]]]:
    facade = site_intelligence_facade()
    medicare_by_zip: dict[str, dict[str, int]] = {}
    for medicare_row in medicare_rows:
        zip_code = str(medicare_row.zcta_code)
        year = facade._safe_int(getattr(medicare_row, "year", 0))
        current = medicare_by_zip.get(zip_code)
        if not current or year > current["year"]:
            medicare_by_zip[zip_code] = {
                "year": year,
                "total_beneficiaries": facade._safe_int(medicare_row.total_beneficiaries),
                "part_d_beneficiaries": facade._safe_int(medicare_row.part_d_beneficiaries),
            }

    workers_by_zip: dict[str, dict[str, int]] = {}
    for workplace_row in lodes_rows:
        zip_code = str(workplace_row.zcta_code)
        year = facade._safe_int(getattr(workplace_row, "year", 0))
        current = workers_by_zip.get(zip_code)
        if not current or year > current["year"]:
            workers_by_zip[zip_code] = {
                "year": year,
                "total_workers": facade._safe_int(workplace_row.total_workers),
            }
    return medicare_by_zip, workers_by_zip


def _index_chronic_places(
    places_rows: list[Any],
) -> tuple[dict[tuple[str, str], tuple[int, float]], dict[str, str], dict[str, list[float]]]:
    facade = site_intelligence_facade()
    latest_places_by_key: dict[tuple[str, str], tuple[int, float]] = {}
    chronic_measure_name_by_key: dict[str, str] = {}
    for place_row in places_rows:
        zip_code = str(place_row.zcta)
        measure_id = str(place_row.measure_id or "").strip()
        if not facade._is_chronic_measure(measure_id, place_row.measure_name):
            continue
        year = facade._safe_int(place_row.year)
        chronic_rate = facade._safe_float(place_row.data_value)
        if chronic_rate is None:
            continue
        measure_key = measure_id or str(place_row.measure_name or "unknown")
        key = (zip_code, measure_key)
        current = latest_places_by_key.get(key)
        if not current or year > current[0]:
            latest_places_by_key[key] = (year, chronic_rate)
        if measure_key not in chronic_measure_name_by_key:
            chronic_measure_name_by_key[measure_key] = str(place_row.measure_name or measure_key)

    chronic_by_zip: dict[str, list[float]] = defaultdict(list)
    for (zip_code, _), (_year, chronic_rate) in latest_places_by_key.items():
        chronic_by_zip[zip_code].append(chronic_rate)
    return latest_places_by_key, chronic_measure_name_by_key, chronic_by_zip


def _index_provider_and_partd_zips(
    provider_zip_rows: list[Any],
    partd_pharmacy_rows: list[Any],
) -> tuple[dict[str, set[int]], dict[str, set[int]], dict[str, set[int]], dict[str, set[int]]]:
    facade = site_intelligence_facade()
    all_providers_by_zip: dict[str, set[int]] = defaultdict(set)
    np_pa_by_zip: dict[str, set[int]] = defaultdict(set)
    for provider_zip_row in provider_zip_rows:
        zip_code = str(provider_zip_row.zip_code or "")
        npi = facade._safe_int(provider_zip_row.npi, default=0)
        if not zip_code or npi <= 0:
            continue
        all_providers_by_zip[zip_code].add(npi)
        provider_type = str(provider_zip_row.provider_type or "").lower()
        if any(hint in provider_type for hint in facade.NP_PA_TYPE_HINTS):
            np_pa_by_zip[zip_code].add(npi)

    active_pharmacies_by_zip: dict[str, set[int]] = defaultdict(set)
    partd_pharmacies_by_zip: dict[str, set[int]] = defaultdict(set)
    for partd_pharmacy_row in partd_pharmacy_rows:
        zip_code = str(partd_pharmacy_row.zip_code or "")
        npi = facade._safe_int(partd_pharmacy_row.npi, default=0)
        if not zip_code or npi <= 0:
            continue
        partd_pharmacies_by_zip[zip_code].add(npi)
        if bool(partd_pharmacy_row.medicare_active):
            active_pharmacies_by_zip[zip_code].add(npi)
    return all_providers_by_zip, np_pa_by_zip, active_pharmacies_by_zip, partd_pharmacies_by_zip


def _index_pharmacy_distances(
    pharmacy_rows: list[Any],
    lat: float,
    lng: float,
    max_radius: float,
) -> dict[int, float]:
    facade = site_intelligence_facade()
    pharmacy_distance_map: dict[int, float] = {}
    for pharmacy_row in pharmacy_rows:
        npi = facade._safe_int(pharmacy_row.npi, default=0)
        row_lat = facade._safe_float(pharmacy_row.lat)
        row_lng = facade._safe_float(pharmacy_row.long)
        if npi <= 0 or row_lat is None or row_lng is None:
            continue
        distance = facade._haversine_miles(lat, lng, row_lat, row_lng)
        if distance > max_radius:
            continue
        current = pharmacy_distance_map.get(npi)
        if current is None or distance < current:
            pharmacy_distance_map[npi] = distance
    return pharmacy_distance_map


def index_site_datasets(
    raw_datasets: tuple[Any, ...],
    *,
    lat: float,
    lng: float,
    max_radius: float,
) -> IndexedSiteDatasets:
    """Index raw trade-area query rows into per-ZIP and distance maps."""
    (
        medicare_rows,
        lodes_rows,
        places_rows,
        provider_zip_rows,
        partd_pharmacy_rows,
        pharmacy_rows,
    ) = raw_datasets
    medicare_by_zip, workers_by_zip = _index_medicare_and_workers(medicare_rows, lodes_rows)
    latest_places_by_key, chronic_measure_name_by_key, chronic_by_zip = _index_chronic_places(places_rows)
    all_providers_by_zip, np_pa_by_zip, active_pharmacies_by_zip, partd_pharmacies_by_zip = (
        _index_provider_and_partd_zips(provider_zip_rows, partd_pharmacy_rows)
    )
    pharmacy_distance_map = _index_pharmacy_distances(pharmacy_rows, lat, lng, max_radius)
    return IndexedSiteDatasets(
        medicare_by_zip=medicare_by_zip,
        workers_by_zip=workers_by_zip,
        latest_places_by_key=latest_places_by_key,
        chronic_measure_name_by_key=chronic_measure_name_by_key,
        chronic_by_zip=chronic_by_zip,
        all_providers_by_zip=all_providers_by_zip,
        np_pa_by_zip=np_pa_by_zip,
        active_pharmacies_by_zip=active_pharmacies_by_zip,
        partd_pharmacies_by_zip=partd_pharmacies_by_zip,
        pharmacy_distance_map=pharmacy_distance_map,
    )


def _compute_radius_chronic_metrics(
    indexed: IndexedSiteDatasets,
    zip_weight_by_code: dict[str, float],
    radius_zip_codes: list[str],
) -> tuple[float | None, list[dict[str, Any]]]:
    chronic_weighted_sum = 0.0
    chronic_weighted_den = 0.0
    for zip_code in radius_zip_codes:
        chronic_rates = indexed.chronic_by_zip.get(zip_code, [])
        weight = zip_weight_by_code.get(zip_code, 0.0)
        if not chronic_rates or weight <= 0:
            continue
        zip_avg = sum(chronic_rates) / len(chronic_rates)
        chronic_weighted_sum += zip_avg * weight
        chronic_weighted_den += weight
    chronic_avg_radius = (chronic_weighted_sum / chronic_weighted_den) if chronic_weighted_den > 0 else None

    chronic_measure_values: dict[str, tuple[float, float, int]] = defaultdict(lambda: (0.0, 0.0, 0))
    for (zip_code, measure_key), (_year, chronic_rate) in indexed.latest_places_by_key.items():
        weight = zip_weight_by_code.get(zip_code, 0.0)
        if weight <= 0:
            continue
        sum_v, sum_w, samples = chronic_measure_values[measure_key]
        chronic_measure_values[measure_key] = (sum_v + (chronic_rate * weight), sum_w + weight, samples + 1)

    chronic_breakdown_rows: list[dict[str, Any]] = []
    for measure_key, (sum_v, sum_w, samples) in sorted(chronic_measure_values.items()):
        if sum_w <= 0:
            continue
        chronic_breakdown_rows.append(
            {
                "measure_id": measure_key,
                "measure_name": indexed.chronic_measure_name_by_key.get(measure_key, measure_key),
                "avg_rate": round(sum_v / sum_w, 2),
                "zip_samples": samples,
            }
        )
    return chronic_avg_radius, chronic_breakdown_rows


def _weighted_zip_set_count(
    entries_by_zip: dict[str, set[int]],
    zip_weight_by_code: dict[str, float],
    radius_zip_codes: list[str],
) -> int:
    return int(
        round(
            sum(
                len(entries_by_zip.get(zip_code, set())) * zip_weight_by_code.get(zip_code, 0.0)
                for zip_code in radius_zip_codes
            )
        )
    )


def _resolve_effective_zip_weights(
    zip_distance_map: dict[str, float],
    zip_weight_by_code: dict[str, float],
    selected_radius_method: str,
    pharmacy_radius_value: float,
) -> tuple[dict[str, float], str]:
    if zip_weight_by_code:
        return zip_weight_by_code, selected_radius_method
    effective_weights = {
        zip_code: 1.0 for zip_code, distance in zip_distance_map.items() if distance <= pharmacy_radius_value
    }
    if not effective_weights and zip_distance_map:
        nearest_zip = min(zip_distance_map.items(), key=lambda pair: pair[1])[0]
        return {nearest_zip: 1.0}, "address_zip_fallback"
    return effective_weights, selected_radius_method


def compute_selected_radius_metrics(
    indexed: IndexedSiteDatasets,
    zip_distance_map: dict[str, float],
    zip_weight_by_code: dict[str, float],
    selected_radius_method: str,
    pharmacy_radius_value: float,
) -> SelectedRadiusMetrics:
    """Compute weighted demand, chronic-disease, and supply counts in the selected radius."""
    effective_weights, effective_method = _resolve_effective_zip_weights(
        zip_distance_map, zip_weight_by_code, selected_radius_method, pharmacy_radius_value
    )
    radius_zip_codes = list(effective_weights.keys())

    seniors_radius = int(
        round(
            sum(
                indexed.medicare_by_zip.get(zip_code, {}).get("total_beneficiaries", 0)
                * effective_weights.get(zip_code, 0.0)
                for zip_code in radius_zip_codes
            )
        )
    )
    workers_radius = int(
        round(
            sum(
                indexed.workers_by_zip.get(zip_code, {}).get("total_workers", 0) * effective_weights.get(zip_code, 0.0)
                for zip_code in radius_zip_codes
            )
        )
    )
    chronic_avg_radius, chronic_breakdown_radius = _compute_radius_chronic_metrics(
        indexed, effective_weights, radius_zip_codes
    )
    provider_count_radius = _weighted_zip_set_count(indexed.all_providers_by_zip, effective_weights, radius_zip_codes)
    np_pa_count_radius = _weighted_zip_set_count(indexed.np_pa_by_zip, effective_weights, radius_zip_codes)
    pharmacy_count_radius = (
        sum(1 for distance in indexed.pharmacy_distance_map.values() if distance <= pharmacy_radius_value)
        if indexed.pharmacy_distance_map
        else _weighted_zip_set_count(indexed.partd_pharmacies_by_zip, effective_weights, radius_zip_codes)
    )
    active_pharmacy_count_radius = _weighted_zip_set_count(
        indexed.active_pharmacies_by_zip, effective_weights, radius_zip_codes
    )
    return SelectedRadiusMetrics(
        seniors_radius=seniors_radius,
        workers_radius=workers_radius,
        chronic_avg_radius=chronic_avg_radius,
        chronic_breakdown_radius=chronic_breakdown_radius,
        provider_count_radius=provider_count_radius,
        np_pa_count_radius=np_pa_count_radius,
        pharmacy_count_radius=pharmacy_count_radius,
        active_pharmacy_count_radius=active_pharmacy_count_radius,
        selected_radius_method=effective_method,
    )


def _union_zip_set_count(entries_by_zip: dict[str, set[int]], zip_codes: list[str]) -> int:
    if not zip_codes:
        return 0
    return len(set().union(*(entries_by_zip.get(zip_code, set()) for zip_code in zip_codes)))


def compute_baseline_trade_metrics(
    indexed: IndexedSiteDatasets,
    trade_area: TradeAreaZips,
) -> BaselineTradeMetrics:
    """Summarize 5/10/15-minute drive-time trade areas and 15-minute baseline counts."""
    facade = site_intelligence_facade()
    trade_area_by_minutes: dict[str, dict[str, Any]] = {}
    for minutes in facade.TRADE_AREA_MINUTES:
        zip_codes = sorted(trade_area.zip_codes_by_minutes[minutes])
        seniors = sum(indexed.medicare_by_zip.get(zip_code, {}).get("total_beneficiaries", 0) for zip_code in zip_codes)
        workers = sum(indexed.workers_by_zip.get(zip_code, {}).get("total_workers", 0) for zip_code in zip_codes)
        chronic_rates = [
            chronic_rate for zip_code in zip_codes for chronic_rate in indexed.chronic_by_zip.get(zip_code, [])
        ]
        chronic_avg = (sum(chronic_rates) / len(chronic_rates)) if chronic_rates else None
        trade_area_by_minutes[str(minutes)] = {
            "radius_miles": round(trade_area.radius_by_minutes[minutes], 2),
            "zip_count": len(zip_codes),
            "metrics": {
                "total_seniors": seniors,
                "daytime_workers": workers,
                "provider_count": _union_zip_set_count(indexed.all_providers_by_zip, zip_codes),
                "np_pa_count": _union_zip_set_count(indexed.np_pa_by_zip, zip_codes),
                "active_pharmacy_count": _union_zip_set_count(indexed.active_pharmacies_by_zip, zip_codes),
                "avg_chronic_disease_rate": round(chronic_avg, 2) if chronic_avg is not None else None,
            },
        }

    zips_15 = sorted(trade_area.zip_codes_by_minutes[15])
    metrics_15 = trade_area_by_minutes["15"]["metrics"]
    if indexed.pharmacy_distance_map:
        pharmacy_count_15 = sum(
            1 for distance in indexed.pharmacy_distance_map.values() if distance <= trade_area.radius_by_minutes[15]
        )
    else:
        pharmacy_count_15 = _union_zip_set_count(indexed.partd_pharmacies_by_zip, zips_15)
    chronic_15_rates = [
        chronic_rate for zip_code in zips_15 for chronic_rate in indexed.chronic_by_zip.get(zip_code, [])
    ]
    chronic_avg_15 = (sum(chronic_15_rates) / len(chronic_15_rates)) if chronic_15_rates else None
    return BaselineTradeMetrics(
        seniors_15=metrics_15["total_seniors"],
        workers_15=metrics_15["daytime_workers"],
        provider_count_15=metrics_15["provider_count"],
        np_pa_count_15=metrics_15["np_pa_count"],
        pharmacy_count_15=pharmacy_count_15,
        active_pharmacy_count_15=metrics_15["active_pharmacy_count"],
        chronic_avg_15=chronic_avg_15,
        trade_area_by_minutes=trade_area_by_minutes,
    )


def _nearest_from_candidates(candidates: list[dict[str, Any]]) -> dict[str, Any] | None:
    if not candidates:
        return None
    nearest = min(candidates, key=lambda candidate: float(candidate.get("miles", 999999)))
    return {
        "name": str(nearest.get("name") or ""),
        "lat": nearest.get("lat"),
        "lng": nearest.get("lng"),
        "miles": float(nearest.get("miles") or 0.0),
    }


def _within_radius_from_candidates(candidates: list[dict[str, Any]], search_miles: float) -> list[dict[str, Any]]:
    facade = site_intelligence_facade()
    selected_anchors: list[dict[str, Any]] = [
        {
            "name": str(candidate.get("name") or ""),
            "lat": candidate.get("lat"),
            "lng": candidate.get("lng"),
            "miles": round(float(candidate.get("miles") or 0.0), 2),
        }
        for candidate in candidates
        if float(candidate.get("miles") or 0.0) <= search_miles
    ]
    selected_anchors.sort(key=lambda anchor: float(anchor.get("miles", 999999)))
    return selected_anchors[: facade.MAX_ANCHOR_LIST_ITEMS]


def summarize_anchors_and_economics(
    anchor_candidates: dict[str, list[dict[str, Any]]],
    economics_rows: list[Any],
) -> AnchorEconomicsSummary:
    """Select nearby hospital/FQHC anchors and compute weighted state margin."""
    facade = site_intelligence_facade()
    hospitals = anchor_candidates.get("Hospital", [])
    fqhcs = anchor_candidates.get("FQHC", [])
    nearest_hospital = _nearest_from_candidates(hospitals)
    nearest_fqhc = _nearest_from_candidates(fqhcs)
    hospitals_3mi = _within_radius_from_candidates(hospitals, facade.ANCHOR_COUNT_RADIUS_MILES)
    fqhcs_3mi = _within_radius_from_candidates(fqhcs, facade.ANCHOR_COUNT_RADIUS_MILES)

    weighted_margin_numerator = 0.0
    weighted_margin_denominator = 0
    top_generic = "N/A"
    top_margin = 0.0
    if economics_rows:
        first_economics = economics_rows[0]
        top_generic = str(first_economics.drug_name or "N/A")
        top_margin = facade._safe_float(first_economics.estimated_gross_margin, 0.0) or 0.0
        for economics_row in economics_rows:
            volume = facade._safe_int(economics_row.sdud_volume)
            margin = facade._safe_float(economics_row.estimated_gross_margin)
            if volume > 0 and margin is not None:
                weighted_margin_numerator += margin * volume
                weighted_margin_denominator += volume
    avg_margin = (weighted_margin_numerator / weighted_margin_denominator) if weighted_margin_denominator > 0 else 0.0
    return AnchorEconomicsSummary(
        nearest_hospital=nearest_hospital,
        nearest_fqhc=nearest_fqhc,
        hospitals_3mi=hospitals_3mi,
        fqhcs_3mi=fqhcs_3mi,
        avg_margin=avg_margin,
        weighted_margin_denominator=weighted_margin_denominator,
        top_generic=top_generic,
        top_margin=top_margin,
    )

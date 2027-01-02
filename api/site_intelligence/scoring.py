# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Site-intelligence scoring, drivers, and response assembly."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from api.site_intelligence.compat import site_intelligence_facade
from api.site_intelligence.demographics_and_competition import (
    AnchorEconomicsSummary,
    BaselineTradeMetrics,
    SelectedRadiusMetrics,
    compute_baseline_trade_metrics,
    compute_selected_radius_metrics,
    index_site_datasets,
    load_table_availability,
    load_trade_area_zips,
    summarize_anchors_and_economics,
)
from api.site_intelligence_queries import SiteTradeAreaQuery


@dataclass(frozen=True)
class SiteScoreBreakdown:
    """Component and composite scores plus resolved anchor distances."""

    demand: float
    prescriber: float
    competition: float
    economics: float
    anchors: float
    total: float
    nearest_hospital_miles: float | None
    nearest_fqhc_miles: float | None


def _empty_metrics_sections() -> dict[str, Any]:
    return {
        "demand_metrics": {
            "total_seniors": "0",
            "daytime_workers": "0",
            "chronic_disease_rate": "N/A",
        },
        "supply_metrics": {
            "np_pa_count": 0,
            "provider_count": 0,
            "active_pharmacy_count": 0,
            "nearest_hospital_miles": "N/A",
            "nearest_fqhc_miles": "N/A",
            "hospital_count_3mi": 0,
            "fqhc_count_3mi": 0,
            "hospitals_3mi": [],
            "fqhcs_3mi": [],
        },
        "economic_metrics": {
            "average_gross_profit_spread": "$0.00",
            "top_dispensed_generic": "N/A",
            "top_dispensed_margin": "$0.00",
        },
        "expected_volume": {"daily": 10, "weekly": 70, "monthly": 304, "annual": 3650},
        "score_components": {
            "demand": 0.0,
            "prescriber": 0.0,
            "competition": 0.0,
            "economics": 0.0,
            "anchors": 0.0,
            "total": 0.0,
        },
    }


def empty_site_score_payload(
    negative_reason: str,
    target_scripts_per_day: int,
    table_availability_by_name: dict[str, bool] | None = None,
) -> dict[str, Any]:
    """Build the fallback site-score response when ZIP coverage is unavailable."""
    facade = site_intelligence_facade()
    confidence = facade._confidence_percent(
        has_trade_area=False,
        has_demand=False,
        has_chronic=False,
        has_supply=False,
        has_economics=False,
        has_anchors=False,
    )
    response_body: dict[str, Any] = {
        "score_band": "Weak: Very Low Viability",
        "score_band_effective": "Weak: High Risk",
        "confidence": f"{confidence}%",
        "drivers": {"positive": [], "negative": [negative_reason]},
        **_empty_metrics_sections(),
        "target_assessment": {
            "target_daily": target_scripts_per_day,
            "target_met": False,
            "gap_daily": max(0, target_scripts_per_day - 10),
            "coverage_ratio": round(10 / target_scripts_per_day, 4),
        },
        "recommendation": {
            "base_decision": "Not Recommended",
            "final_decision": "Not Recommended",
            "rationale": "Current signals indicate elevated commercial risk for this location.",
            "target_adjusted": False,
        },
        "trade_areas": {},
    }
    if table_availability_by_name is not None:
        response_body["methodology"] = {
            "trade_area_minutes": list(facade.TRADE_AREA_MINUTES),
            "datasets_available": table_availability_by_name,
        }
    return response_body


def _score_demand_and_prescriber(seniors_radius: int, workers_radius: int, np_pa_count_15: int) -> tuple[float, float]:
    demand_score = 0.0
    if seniors_radius >= 15000:
        demand_score += 18
    elif seniors_radius >= 7000:
        demand_score += 12
    elif seniors_radius <= 1500:
        demand_score -= 8

    if workers_radius >= 30000:
        demand_score += 12
    elif workers_radius >= 12000:
        demand_score += 8
    elif workers_radius <= 4000:
        demand_score -= 4

    if np_pa_count_15 >= 80:
        prescriber_score = 25.0
    elif np_pa_count_15 >= 35:
        prescriber_score = 18.0
    elif np_pa_count_15 >= 15:
        prescriber_score = 10.0
    else:
        prescriber_score = -10.0
    return demand_score, prescriber_score


def _score_competition_and_economics(active_pharmacy_count_15: int, avg_margin: float) -> tuple[float, float]:
    if active_pharmacy_count_15 <= 4:
        competition_score = 18.0
    elif active_pharmacy_count_15 <= 10:
        competition_score = 10.0
    elif active_pharmacy_count_15 <= 20:
        competition_score = 2.0
    else:
        competition_score = -12.0

    if avg_margin >= 14.0:
        economics_score = 15.0
    elif avg_margin >= 9.0:
        economics_score = 10.0
    elif avg_margin >= 5.0:
        economics_score = 4.0
    else:
        economics_score = -4.0
    return competition_score, economics_score


def _score_anchors(
    nearest_hospital_miles: float | None,
    nearest_fqhc_miles: float | None,
) -> float:
    anchors_score = 0.0
    if nearest_hospital_miles is not None and nearest_hospital_miles <= 3.0:
        anchors_score += 6
    elif nearest_hospital_miles is not None and nearest_hospital_miles <= 7.0:
        anchors_score += 3
    if nearest_fqhc_miles is not None and nearest_fqhc_miles <= 3.0:
        anchors_score += 4
    elif nearest_fqhc_miles is not None and nearest_fqhc_miles <= 7.0:
        anchors_score += 2
    return anchors_score


def compute_score_breakdown(
    radius_metrics: SelectedRadiusMetrics,
    baseline: BaselineTradeMetrics,
    anchor_economics: AnchorEconomicsSummary,
) -> SiteScoreBreakdown:
    """Compute component scores and composite 0-100 site viability score."""
    facade = site_intelligence_facade()
    demand_score, prescriber_score = _score_demand_and_prescriber(
        radius_metrics.seniors_radius,
        radius_metrics.workers_radius,
        baseline.np_pa_count_15,
    )
    competition_score, economics_score = _score_competition_and_economics(
        baseline.active_pharmacy_count_15,
        anchor_economics.avg_margin,
    )
    nearest_hospital_miles = (
        facade._safe_float(anchor_economics.nearest_hospital.get("miles"))
        if anchor_economics.nearest_hospital
        else None
    )
    nearest_fqhc_miles = (
        facade._safe_float(anchor_economics.nearest_fqhc.get("miles")) if anchor_economics.nearest_fqhc else None
    )
    anchors_score = _score_anchors(nearest_hospital_miles, nearest_fqhc_miles)
    total_score = max(
        0.0,
        min(100.0, demand_score + prescriber_score + competition_score + economics_score + anchors_score),
    )
    return SiteScoreBreakdown(
        demand=demand_score,
        prescriber=prescriber_score,
        competition=competition_score,
        economics=economics_score,
        anchors=anchors_score,
        total=total_score,
        nearest_hospital_miles=nearest_hospital_miles,
        nearest_fqhc_miles=nearest_fqhc_miles,
    )


def build_score_drivers(
    radius_metrics: SelectedRadiusMetrics,
    baseline: BaselineTradeMetrics,
    anchor_economics: AnchorEconomicsSummary,
    breakdown: SiteScoreBreakdown,
) -> dict[str, list[str]]:
    """Collect positive and negative commercial viability drivers."""
    positive_drivers: list[str] = []
    negative_drivers: list[str] = []
    if radius_metrics.seniors_radius >= 7000:
        positive_drivers.append("High Medicare-eligible population in selected local radius")
    elif radius_metrics.seniors_radius <= 1500:
        negative_drivers.append("Low Medicare-eligible population in selected local radius")
    if radius_metrics.workers_radius >= 12000:
        positive_drivers.append("Strong daytime worker demand")
    if baseline.np_pa_count_15 >= 35:
        positive_drivers.append("Strong NP/PA prescriber density")
    elif baseline.np_pa_count_15 < 15:
        negative_drivers.append("Limited NP/PA prescriber density")
    if baseline.active_pharmacy_count_15 >= 20:
        negative_drivers.append("High active-pharmacy competition nearby")
    elif baseline.active_pharmacy_count_15 <= 4:
        positive_drivers.append("Limited active-pharmacy competition")
    if anchor_economics.avg_margin >= 9.0:
        positive_drivers.append("Favorable state-level Medicaid gross margin profile")
    elif anchor_economics.avg_margin < 5.0:
        negative_drivers.append("Weak state-level Medicaid gross margin profile")
    if breakdown.nearest_hospital_miles is not None and breakdown.nearest_hospital_miles <= 3.0:
        positive_drivers.append(f"Hospital anchor within {breakdown.nearest_hospital_miles:.1f} miles")
    if breakdown.nearest_fqhc_miles is not None and breakdown.nearest_fqhc_miles <= 3.0:
        positive_drivers.append(f"FQHC anchor within {breakdown.nearest_fqhc_miles:.1f} miles")
    return {"positive": positive_drivers, "negative": negative_drivers}


def build_target_and_recommendation(
    score: float,
    expected_volume: dict[str, int],
    target_scripts_per_day: int,
) -> tuple[dict[str, Any], dict[str, Any], str]:
    """Evaluate expected script volume against target and compute final recommendation."""
    facade = site_intelligence_facade()
    is_target_met = expected_volume["daily"] >= target_scripts_per_day
    target_gap = max(0, target_scripts_per_day - expected_volume["daily"])
    target_ratio = round(expected_volume["daily"] / target_scripts_per_day, 4) if target_scripts_per_day > 0 else 0.0
    base_decision, base_rationale = facade._base_recommendation_for_score(score)
    final_decision = base_decision
    is_target_adjusted = False
    if not is_target_met and base_decision == "Recommend":
        final_decision = "Conditional"
        is_target_adjusted = True
    recommendation_rationale = base_rationale
    if not is_target_met:
        recommendation_rationale = (
            f"{base_rationale} Expected daily scripts ({expected_volume['daily']}) are below "
            f"the configured target ({target_scripts_per_day})."
        )
    target_assessment = {
        "target_daily": target_scripts_per_day,
        "target_met": is_target_met,
        "gap_daily": target_gap,
        "coverage_ratio": target_ratio,
    }
    recommendation = {
        "base_decision": base_decision,
        "final_decision": final_decision,
        "rationale": recommendation_rationale,
        "target_adjusted": is_target_adjusted,
    }
    effective_score_band = facade._effective_score_band(final_decision, is_target_adjusted)
    return target_assessment, recommendation, effective_score_band


def _serialize_nearest_anchor(anchor: dict[str, Any] | None, miles: float | None) -> dict[str, Any] | None:
    if not anchor or miles is None:
        return None
    return {
        "name": anchor.get("name"),
        "lat": anchor.get("lat"),
        "lng": anchor.get("lng"),
        "miles": round(float(miles), 2),
    }


def _build_supply_metrics_payload(
    radius_metrics: SelectedRadiusMetrics,
    baseline: BaselineTradeMetrics,
    anchor_economics: AnchorEconomicsSummary,
    breakdown: SiteScoreBreakdown,
    pharmacy_radius_value: float,
) -> dict[str, Any]:
    return {
        "np_pa_count": baseline.np_pa_count_15,
        "np_pa_count_radius": radius_metrics.np_pa_count_radius,
        "provider_count": baseline.provider_count_15,
        "provider_count_radius": radius_metrics.provider_count_radius,
        "pharmacy_count": baseline.pharmacy_count_15,
        "active_pharmacy_count": baseline.active_pharmacy_count_15,
        "pharmacy_count_radius": radius_metrics.pharmacy_count_radius,
        "active_pharmacy_count_radius": radius_metrics.active_pharmacy_count_radius,
        "active_pharmacy_radius_miles": round(pharmacy_radius_value, 1),
        "nearest_hospital_miles": (
            f"{breakdown.nearest_hospital_miles:.1f}" if breakdown.nearest_hospital_miles is not None else "N/A"
        ),
        "nearest_fqhc_miles": (
            f"{breakdown.nearest_fqhc_miles:.1f}" if breakdown.nearest_fqhc_miles is not None else "N/A"
        ),
        "nearest_hospital": _serialize_nearest_anchor(
            anchor_economics.nearest_hospital,
            breakdown.nearest_hospital_miles,
        ),
        "nearest_fqhc": _serialize_nearest_anchor(
            anchor_economics.nearest_fqhc,
            breakdown.nearest_fqhc_miles,
        ),
        "hospital_count_3mi": len(anchor_economics.hospitals_3mi),
        "fqhc_count_3mi": len(anchor_economics.fqhcs_3mi),
        "hospitals_3mi": anchor_economics.hospitals_3mi,
        "fqhcs_3mi": anchor_economics.fqhcs_3mi,
    }


def _build_economic_metrics_payload(
    anchor_economics: AnchorEconomicsSummary,
    economics_rows: list[Any],
) -> dict[str, Any]:
    facade = site_intelligence_facade()
    return {
        "average_gross_profit_spread": f"${anchor_economics.avg_margin:.2f}",
        "top_dispensed_generic": anchor_economics.top_generic,
        "top_dispensed_margin": f"${anchor_economics.top_margin:.2f}",
        "top_generic_breakdown": [
            {
                "drug_name": str(economics_row.drug_name or "N/A").strip(),
                "estimated_margin": round(facade._safe_float(economics_row.estimated_gross_margin, 0.0) or 0.0, 2),
                "sdud_volume": facade._safe_int(economics_row.sdud_volume),
            }
            for economics_row in economics_rows[:10]
        ],
    }


def _build_demand_metrics_payload(
    radius_metrics: SelectedRadiusMetrics,
    baseline: BaselineTradeMetrics,
    pharmacy_radius_value: float,
) -> dict[str, Any]:
    return {
        "total_seniors": f"{radius_metrics.seniors_radius:,}",
        "daytime_workers": f"{radius_metrics.workers_radius:,}",
        "chronic_disease_rate": (
            f"{radius_metrics.chronic_avg_radius:.2f}% avg" if radius_metrics.chronic_avg_radius is not None else "N/A"
        ),
        "chronic_measure_breakdown": radius_metrics.chronic_breakdown_radius,
        "baseline_15_total_seniors": f"{baseline.seniors_15:,}",
        "baseline_15_daytime_workers": f"{baseline.workers_15:,}",
        "baseline_15_chronic_disease_rate": (
            f"{baseline.chronic_avg_15:.2f}% avg" if baseline.chronic_avg_15 is not None else "N/A"
        ),
        "radius_miles": round(pharmacy_radius_value, 1),
    }


def _build_methodology_payload(
    nearest_state: str | None,
    pharmacy_radius_value: float,
    selected_radius_method: str,
    table_availability_by_name: dict[str, bool],
) -> dict[str, Any]:
    facade = site_intelligence_facade()
    demand_scope = {
        "zcta_polygon_overlap": "selected_radius_zcta_polygon_overlap",
        "address_zip_fallback": "selected_radius_address_zip_fallback",
    }.get(selected_radius_method, "selected_radius_zip_centroid")
    return {
        "trade_area_minutes": list(facade.TRADE_AREA_MINUTES),
        "drive_speed_mph": float(facade.DEFAULT_DRIVE_SPEED_MPH),
        "drive_circuity_factor": float(facade.DEFAULT_DRIVE_CIRCUITY_FACTOR),
        "state_used_for_economics": nearest_state,
        "active_pharmacy_radius_miles": round(pharmacy_radius_value, 1),
        "demand_scope_radius_miles": round(pharmacy_radius_value, 1),
        "demand_scope": demand_scope,
        "datasets_available": table_availability_by_name,
    }


def _score_components_payload(breakdown: SiteScoreBreakdown) -> dict[str, float]:
    return {
        "demand": round(float(breakdown.demand), 1),
        "prescriber": round(float(breakdown.prescriber), 1),
        "competition": round(float(breakdown.competition), 1),
        "economics": round(float(breakdown.economics), 1),
        "anchors": round(float(breakdown.anchors), 1),
        "total": round(float(breakdown.total), 1),
    }


def _assemble_site_score_payload(
    radius_metrics: SelectedRadiusMetrics,
    baseline: BaselineTradeMetrics,
    anchor_economics: AnchorEconomicsSummary,
    economics_rows: list[Any],
    *,
    nearest_state: str | None,
    pharmacy_radius_value: float,
    target_scripts_per_day: int,
    table_availability_by_name: dict[str, bool],
) -> dict[str, Any]:
    facade = site_intelligence_facade()
    breakdown = compute_score_breakdown(radius_metrics, baseline, anchor_economics)
    expected_volume = facade._estimate_expected_volume(
        seniors=radius_metrics.seniors_radius,
        workers=radius_metrics.workers_radius,
        np_pa_count=radius_metrics.np_pa_count_radius,
        active_pharmacy_count=radius_metrics.active_pharmacy_count_radius,
        avg_margin=anchor_economics.avg_margin,
        nearest_hospital_miles=breakdown.nearest_hospital_miles,
        nearest_fqhc_miles=breakdown.nearest_fqhc_miles,
    )
    target_assessment, recommendation, effective_score_band = build_target_and_recommendation(
        breakdown.total, expected_volume, target_scripts_per_day
    )
    confidence = facade._confidence_percent(
        has_trade_area=True,
        has_demand=(radius_metrics.seniors_radius > 0 or radius_metrics.workers_radius > 0),
        has_chronic=(radius_metrics.chronic_avg_radius is not None),
        has_supply=(baseline.provider_count_15 > 0),
        has_economics=(anchor_economics.weighted_margin_denominator > 0),
        has_anchors=(breakdown.nearest_hospital_miles is not None or breakdown.nearest_fqhc_miles is not None),
    )
    return {
        "score_value": round(float(breakdown.total), 1),
        "score_band": facade._score_band(breakdown.total),
        "score_band_effective": effective_score_band,
        "confidence": f"{confidence}%",
        "drivers": build_score_drivers(radius_metrics, baseline, anchor_economics, breakdown),
        "demand_metrics": _build_demand_metrics_payload(radius_metrics, baseline, pharmacy_radius_value),
        "supply_metrics": _build_supply_metrics_payload(
            radius_metrics, baseline, anchor_economics, breakdown, pharmacy_radius_value
        ),
        "economic_metrics": _build_economic_metrics_payload(anchor_economics, economics_rows),
        "expected_volume": expected_volume,
        "score_components": _score_components_payload(breakdown),
        "target_assessment": target_assessment,
        "recommendation": recommendation,
        "trade_areas": baseline.trade_area_by_minutes,
        "methodology": _build_methodology_payload(
            nearest_state, pharmacy_radius_value, radius_metrics.selected_radius_method, table_availability_by_name
        ),
    }


async def compute_site_score_payload(
    session: Any,
    lat: float,
    lng: float,
    pharmacy_radius_miles: float | None,
    target_scripts_per_day: int,
) -> dict[str, Any]:
    """Compute the full site-intelligence score response for validated coordinates."""
    facade = site_intelligence_facade()
    table_availability_by_name = await load_table_availability(session)
    if not table_availability_by_name["geo_zip"]:
        return empty_site_score_payload(
            "ZIP reference dataset is unavailable", target_scripts_per_day, table_availability_by_name
        )

    trade_area = await load_trade_area_zips(session, lat, lng, pharmacy_radius_miles)
    if not trade_area.all_zip_codes:
        return empty_site_score_payload("No ZIP centroids found in a 15-minute trade area", target_scripts_per_day)

    pharmacy_radius_value = pharmacy_radius_miles or trade_area.radius_by_minutes[15]
    fetched = await facade.fetch_site_trade_area_datasets(
        session,
        SiteTradeAreaQuery(
            all_zip_codes=trade_area.all_zip_codes,
            table_availability_by_name=table_availability_by_name,
            lat=lat,
            lng=lng,
            lat_delta=trade_area.lat_delta,
            lng_delta=trade_area.lng_delta,
            max_radius=trade_area.max_radius,
            pharmacy_radius_value=pharmacy_radius_value,
            nearest_state=trade_area.nearest_state,
        ),
        facade,
    )
    zip_weight_by_code, selected_radius_method = fetched[6]
    anchor_candidates, economics_rows = fetched[7], fetched[8]
    indexed = index_site_datasets(tuple(fetched[:6]), lat=lat, lng=lng, max_radius=trade_area.max_radius)
    radius_metrics = compute_selected_radius_metrics(
        indexed, trade_area.zip_distance_map, zip_weight_by_code, selected_radius_method, pharmacy_radius_value
    )
    baseline = compute_baseline_trade_metrics(indexed, trade_area)
    anchor_economics = summarize_anchors_and_economics(anchor_candidates, economics_rows)
    return _assemble_site_score_payload(
        radius_metrics,
        baseline,
        anchor_economics,
        economics_rows,
        nearest_state=trade_area.nearest_state,
        pharmacy_radius_value=pharmacy_radius_value,
        target_scripts_per_day=target_scripts_per_day,
        table_availability_by_name=table_availability_by_name,
    )

# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Live v5.0 candidate scoring helpers mirroring Phase 5/6 SQL materialization with exact parity."""

from __future__ import annotations

import math
from collections.abc import Callable, Mapping
from typing import Any

from api.provider_quality_scoring_v41 import (
    evaluate_effect_v41,
    evaluate_partb_cost_v41,
    evaluate_qpp_cost_v41,
)
from process.provider_quality_parts.scoring_math import (
    ADMIN_MEASURE_MIN_UNITS_V50,
    CLIN_EC_480_MEASURE_ID_V50,
    CLIN_GRP_ADMIN_MEASURE_ID_V50,
    COST_ADMIN_EC_MEASURE_ID_V50,
    COST_ADMIN_GRP_MEASURE_ID_V50,
    COST_BENE_MEASURE_ID_V50,
    COST_QPP_MEASURE_ID_V50,
    QPP_MEASURE_ID_V50,
    aggregate_domain_v3,
)


def _with_measure_id(measure: dict[str, Any] | None, measure_id: str) -> dict[str, Any] | None:
    if measure is None:
        return None
    updated_map = dict(measure)
    updated_map["measure_id"] = measure_id
    return updated_map


def _parse_positive_int(raw_val: Any) -> int | None:
    if raw_val is None or isinstance(raw_val, bool):
        return None
    try:
        numeric = float(raw_val)
        if not math.isfinite(numeric) or numeric <= 0.0:
            return None
        parsed = int(numeric)
        return parsed if parsed > 0 else None
    except TypeError, ValueError, OverflowError:
        return None


def _resolved_org_member_count(observed_by_field: Mapping[str, Any]) -> int | None:
    resolved = _parse_positive_int(observed_by_field.get("resolved_org_member_count"))
    return resolved if resolved is not None else _parse_positive_int(observed_by_field.get("qpp_org_member_count"))


def _extract_precomputed_admin_measure(
    observed_by_field: Mapping[str, Any],
    measure_id: str,
) -> dict[str, Any] | None:
    admin_map = observed_by_field.get("v50_admin_measures")
    if not isinstance(admin_map, Mapping):
        return None
    candidate = admin_map.get(measure_id)
    if not isinstance(candidate, Mapping):
        return None
    try:
        log_rr = float(candidate["log_risk_ratio"])
        log_var = float(candidate["log_variance"])
    except KeyError, TypeError, ValueError:
        return None
    if not (math.isfinite(log_rr) and math.isfinite(log_var) and log_var > 0.0):
        return None
    cleaned_map = dict(candidate)
    cleaned_map["measure_id"] = measure_id
    return cleaned_map


def _admin_national_winner(measure: Mapping[str, Any], observed_by_field: Mapping[str, Any]) -> dict[str, Any]:
    peer_count = _parse_positive_int(measure.get("measure_peer_n")) or ADMIN_MEASURE_MIN_UNITS_V50
    specialty = (
        str(observed_by_field.get("feature_specialty_key") or observed_by_field.get("specialty") or "unknown")
        .strip()
        .lower()
    )
    row_map = {
        "benchmark_mode": "national",
        "geography_scope": "national",
        "geography_value": "national",
        "cohort_level": "L2",
        "specialty_key": specialty,
        "taxonomy_code": "all",
        "procedure_bucket": "class:clinician",
        "provider_class": "clinician",
        "peer_n": peer_count,
        "cov_cost_approp": None,
    }
    return {
        "row": row_map,
        "payload_lower": row_map,
        "geography_scope": "national",
        "selected_geography": "national",
        "cohort_level": "L2",
        "procedure_bucket": "class:clinician",
        "peer_count": peer_count,
        "min_peer_n": ADMIN_MEASURE_MIN_UNITS_V50,
    }


def _select_v50_cost_winner(
    base_map: Mapping[str, Any],
    active_qpp_cost: Mapping[str, Any] | None,
    ec_cost_m: Mapping[str, Any] | None,
    obs_with_org_map: Mapping[str, Any],
) -> dict[str, Any] | None:
    if base_map["partb_m"] is not None:
        return base_map["partb_win"]
    if active_qpp_cost is not None:
        return base_map["qpp_cost_win"]
    return _admin_national_winner(ec_cost_m, obs_with_org_map) if ec_cost_m is not None else None


def _select_v50_base_candidates(
    obs_map: dict[str, Any],
    candidates: list[dict[str, Any]],
    *,
    is_member_fn: Callable[[dict[str, Any], dict[str, Any]], bool],
    min_peer_fn: Callable[[dict[str, Any]], int],
    approp_fn: Callable[[dict[str, Any], dict[str, Any], bool], dict[str, Any] | None],
) -> dict[str, Any]:
    partb_m: dict[str, Any] | None = None
    partb_win: dict[str, Any] | None = None
    qpp_cost_m: dict[str, Any] | None = None
    qpp_cost_win: dict[str, Any] | None = None
    approp_dom: dict[str, Any] | None = None
    approp_win: dict[str, Any] | None = None
    qpp_eff_m: dict[str, Any] | None = None
    effect_win: dict[str, Any] | None = None
    for candidate in candidates:
        is_member = is_member_fn(obs_map, candidate)
        min_peer_n = min_peer_fn(candidate)
        if partb_m is None:
            partb_m = _with_measure_id(
                evaluate_partb_cost_v41(obs_map, candidate, is_member, min_peer_n), COST_BENE_MEASURE_ID_V50
            )
            partb_win = candidate if partb_m is not None else None
        if qpp_cost_m is None:
            qpp_cost_m = _with_measure_id(
                evaluate_qpp_cost_v41(obs_map, candidate, is_member, min_peer_n), COST_QPP_MEASURE_ID_V50
            )
            qpp_cost_win = candidate if qpp_cost_m is not None else None
        if approp_dom is None:
            approp_m = approp_fn(obs_map, candidate, is_member)
            if approp_m is not None:
                approp_dom = aggregate_domain_v3("appropriateness", [approp_m])
                approp_win = candidate
        if qpp_eff_m is None:
            qpp_eff_m = _with_measure_id(
                evaluate_effect_v41(obs_map, candidate, is_member, min_peer_n), QPP_MEASURE_ID_V50
            )
            effect_win = candidate if qpp_eff_m is not None else None
        if partb_m and qpp_cost_m and approp_dom and qpp_eff_m:
            break
    return {
        "partb_m": partb_m,
        "partb_win": partb_win,
        "qpp_cost_m": qpp_cost_m,
        "qpp_cost_win": qpp_cost_win,
        "approp_dom": approp_dom,
        "approp_win": approp_win,
        "qpp_eff_m": qpp_eff_m,
        "effect_win": effect_win,
    }


def _build_v50_cost_result(
    base_map: Mapping[str, Any],
    obs_with_org_map: Mapping[str, Any],
    attr_norm: str,
) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    ec_cost_m = _extract_precomputed_admin_measure(obs_with_org_map, COST_ADMIN_EC_MEASURE_ID_V50)
    grp_cost_m = _extract_precomputed_admin_measure(obs_with_org_map, COST_ADMIN_GRP_MEASURE_ID_V50)
    has_indiv_anchor = (base_map["partb_m"] is not None) or (ec_cost_m is not None)
    active_grp_cost = grp_cost_m if has_indiv_anchor else None
    has_active_admin_cost = (ec_cost_m is not None) or (active_grp_cost is not None)
    active_qpp_cost = (
        base_map["qpp_cost_m"]
        if (not has_active_admin_cost and (has_indiv_anchor or attr_norm == "individual"))
        else None
    )
    cost_measures = [
        measure for measure in (base_map["partb_m"], ec_cost_m, active_grp_cost, active_qpp_cost) if measure is not None
    ]
    cost_domain = aggregate_domain_v3("cost", cost_measures) if cost_measures else None
    cost_winner = _select_v50_cost_winner(base_map, active_qpp_cost, ec_cost_m, obs_with_org_map)
    return cost_domain, cost_winner


def select_v50_domain_results(
    observed_by_field: dict[str, Any],
    candidates: list[dict[str, Any]],
    *,
    is_member_fn: Callable[[dict[str, Any], dict[str, Any]], bool],
    min_peer_fn: Callable[[dict[str, Any]], int],
    approp_fn: Callable[[dict[str, Any], dict[str, Any], bool], dict[str, Any] | None],
) -> tuple[dict[str, dict[str, Any] | None], dict[str, dict[str, Any] | None], dict[str, Any]]:
    """Select v5.0 cohort winners with exact SQL Phase 5/6 attribution & governance parity."""
    obs_with_org_map = dict(observed_by_field)
    eff_org_mem = _resolved_org_member_count(observed_by_field)
    if eff_org_mem is not None:
        obs_with_org_map["qpp_org_member_count"] = eff_org_mem

    base_map = _select_v50_base_candidates(
        obs_with_org_map, candidates, is_member_fn=is_member_fn, min_peer_fn=min_peer_fn, approp_fn=approp_fn
    )
    attr_norm = str(obs_with_org_map.get("qpp_attribution_type") or "").strip().lower()
    cost_domain, cost_winner = _build_v50_cost_result(base_map, obs_with_org_map, attr_norm)

    ec_480_m = _extract_precomputed_admin_measure(obs_with_org_map, CLIN_EC_480_MEASURE_ID_V50)
    grp_clin_m = _extract_precomputed_admin_measure(obs_with_org_map, CLIN_GRP_ADMIN_MEASURE_ID_V50)
    eff_measures = [measure for measure in (base_map["qpp_eff_m"], ec_480_m) if measure is not None]
    effect_domain = aggregate_domain_v3("effectiveness", eff_measures) if eff_measures else None
    effect_winner = (
        base_map["effect_win"]
        if base_map["qpp_eff_m"] is not None
        else (_admin_national_winner(ec_480_m, obs_with_org_map) if ec_480_m is not None else None)
    )
    # Governance invariant: group-only 479/484/480 NEVER enters effectiveness domain or composite tier.
    active_grp_clin = grp_clin_m if (base_map["qpp_eff_m"] is None and ec_480_m is None) else None
    clinical_meta_map = {
        "has_qpp": base_map["qpp_eff_m"] is not None,
        "has_clin_ec_480": ec_480_m is not None,
        "ec_480_measure": ec_480_m,
        "group_clinical_measure": active_grp_clin,
        "attribution_scope": (
            "individual"
            if (ec_480_m is not None or (base_map["qpp_eff_m"] is not None and attr_norm == "individual"))
            else ("group_practice" if (base_map["qpp_eff_m"] is not None or active_grp_clin is not None) else None)
        ),
    }
    return (
        {"cost": cost_domain, "appropriateness": base_map["approp_dom"], "effectiveness": effect_domain},
        {"cost": cost_winner, "appropriateness": base_map["approp_win"], "effectiveness": effect_winner},
        clinical_meta_map,
    )

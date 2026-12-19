# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Live v4.1 candidate scoring helpers mirroring Phase 5/6 SQL materialization with exact parity."""

from __future__ import annotations

import math
from typing import Any, Callable

from process.provider_quality_parts.scoring_math import (
    COST_BENE_DEFAULT_SD_V4,
    COST_BENE_MEASURE_ID_V41,
    LooSdBounds,
    QppPeerDistribution,
    aggregate_domain_v3,
    compute_bene_cost_v4,
    compute_effectiveness_measure_v41,
    compute_qpp_cost_measure_v41,
    leave_one_out_log_sd,
    leave_one_out_qpp_quantiles,
)


def _to_float(raw_value: Any) -> float | None:
    if raw_value is None or isinstance(raw_value, bool):
        return None
    try:
        parsed = float(raw_value)
    except TypeError, ValueError:
        return None
    return parsed if math.isfinite(parsed) else None


def _to_int(raw_value: Any) -> int | None:
    if raw_value is None or isinstance(raw_value, bool):
        return None
    if isinstance(raw_value, float) and not math.isfinite(raw_value):
        return None
    try:
        return int(raw_value)
    except TypeError, ValueError, OverflowError:
        return None


def pooled_cost_bene_or_default(feature_map: dict[str, Any], effective_bene_n: float | None) -> float | None:
    """Return finite feature cost_effective_bene_n when present (0.0 on NaN/Inf to fail closed), else effective_bene_n."""
    raw_val = feature_map.get("cost_effective_bene_n")
    if raw_val is None:
        return effective_bene_n
    parsed = _to_float(raw_val)
    return parsed if parsed is not None else 0.0


def _resolve_v41_cost_bene_n(observed_by_field: dict[str, Any]) -> float | None:
    """Resolve v4.1 cost beneficiary count failing closed on explicit 0.0 or nonfinite supplied values."""
    raw_pooled = observed_by_field.get("cost_effective_bene_n")
    if raw_pooled is not None:
        return _to_float(raw_pooled)
    raw_eff = observed_by_field.get("effective_bene_n")
    if raw_eff is not None:
        return _to_float(raw_eff)
    if observed_by_field.get("has_v3_feature_row"):
        return None
    return _to_float(observed_by_field.get("total_beneficiaries"))


def normalize_qpp_score_payload(
    qpp_by_field: dict[str, Any],
    *,
    as_float: Callable[[Any], float | None],
    as_int: Callable[[Any], int | None],
) -> dict[str, Any]:
    """Normalize raw SELECT * QPP row dict including optional v4.1 organization metadata."""
    raw_org = str(qpp_by_field.get("org_pac_id") or "").strip()
    return {
        "quality_score": as_float(qpp_by_field.get("quality_score")),
        "cost_score": as_float(qpp_by_field.get("cost_score")),
        "final_score": as_float(qpp_by_field.get("final_score")),
        "attribution_type": str(qpp_by_field.get("attribution_type") or "").strip().lower() or None,
        "quality_score_spread": as_float(qpp_by_field.get("quality_score_spread")),
        "reporting_row_count": as_int(qpp_by_field.get("reporting_row_count")),
        "org_pac_id": raw_org or None,
        "org_member_count": as_int(qpp_by_field.get("org_member_count")),
    }


def evaluate_partb_cost_v41(
    observed_by_field: dict[str, Any],
    candidate: dict[str, Any],
    is_self_member: bool,
    min_peer_n: int,
) -> dict[str, Any] | None:
    """Evaluate v4.1 Part B peer-SD cost measure using pooled cost_effective_bene_n."""
    payload_lower = candidate["payload_lower"]
    eff_bene_n = _resolve_v41_cost_bene_n(observed_by_field)
    cost_val = _to_float(observed_by_field.get("cost_med_per_bene"))
    self_log = math.log(cost_val) if (cost_val is not None and cost_val > 0.0) else None
    peer_n_raw = _to_int(payload_lower.get("peer_n_cost"))
    log_sum = _to_float(payload_lower.get("target_log_cost_sum"))
    log_sq = _to_float(payload_lower.get("target_log_cost_sq_sum"))
    if log_sum is None or peer_n_raw is None:
        return None
    cost_p01 = _to_float(payload_lower.get("cost_p01"))
    cost_p99 = _to_float(payload_lower.get("cost_p99"))
    loo_n, loo_mean, loo_sd_eff = leave_one_out_log_sd(
        peer_n_raw,
        log_sum,
        log_sq,
        is_self_member,
        self_log,
        COST_BENE_DEFAULT_SD_V4,
        bounds=LooSdBounds(winsor_low=cost_p01, winsor_high=cost_p99),
    )
    return compute_bene_cost_v4(
        cost_val,
        eff_bene_n,
        loo_n,
        loo_mean,
        loo_sd_eff,
        min_peer_n,
        measure_id=COST_BENE_MEASURE_ID_V41,
        winsor_bounds=(cost_p01, cost_p99),
    )


def evaluate_qpp_cost_v41(
    observed_by_field: dict[str, Any],
    candidate: dict[str, Any],
    is_self_member: bool,
    min_peer_n: int,
) -> dict[str, Any] | None:
    """Evaluate v4.1 CMS MIPS cost_score measure using exact leave-one-org-out quantiles."""
    payload_lower = candidate["payload_lower"]
    obs_cost_score = _to_float(observed_by_field.get("qpp_cost_score"))
    peer_n_raw = _to_int(payload_lower.get("peer_n_qpp_cost"))
    if peer_n_raw is None or peer_n_raw <= 0:
        return None
    q25_triplet = (
        _to_float(payload_lower.get("qpp_cost_q25_0")),
        _to_float(payload_lower.get("qpp_cost_q25_1")),
        _to_float(payload_lower.get("qpp_cost_q25_2")),
    )
    q50_triplet = (
        _to_float(payload_lower.get("qpp_cost_q50_0")),
        _to_float(payload_lower.get("qpp_cost_q50_1")),
        _to_float(payload_lower.get("qpp_cost_q50_2")),
    )
    q75_triplet = (
        _to_float(payload_lower.get("qpp_cost_q75_0")),
        _to_float(payload_lower.get("qpp_cost_q75_1")),
        _to_float(payload_lower.get("qpp_cost_q75_2")),
    )
    loo_n, loo_median, loo_iqr = leave_one_out_qpp_quantiles(
        peer_n_raw,
        is_self_member,
        obs_cost_score,
        q25_triplet=q25_triplet if q25_triplet[0] is not None else None,
        q50_triplet=q50_triplet if q50_triplet[0] is not None else None,
        q75_triplet=q75_triplet if q75_triplet[0] is not None else None,
        fallback_median=_to_float(payload_lower.get("target_qpp_cost")),
        fallback_iqr=_to_float(payload_lower.get("target_qpp_cost_iqr")),
    )
    return compute_qpp_cost_measure_v41(
        obs_cost_score,
        observed_by_field.get("qpp_attribution_type"),
        QppPeerDistribution(loo_median, loo_iqr, loo_n, min_peer_n),
        org_member_count=_to_int(observed_by_field.get("qpp_org_member_count")),
        reporting_row_count=_to_int(observed_by_field.get("qpp_reporting_row_count")),
    )


def evaluate_effect_v41(
    observed_by_field: dict[str, Any],
    candidate: dict[str, Any],
    is_self_member: bool,
    min_peer_n: int,
) -> dict[str, Any] | None:
    """Evaluate v4.1 org-deduplicated QPP effectiveness measure with admin-zero exclusion."""
    payload_lower = candidate["payload_lower"]
    obs_qpp = _to_float(observed_by_field.get("qpp_quality_score"))
    peer_n_raw = _to_int(payload_lower.get("peer_n_effectiveness"))
    if peer_n_raw is None:
        peer_n_raw = int(candidate.get("peer_count") or 0)
    q25_triplet = (
        _to_float(payload_lower.get("qpp_q25_0")),
        _to_float(payload_lower.get("qpp_q25_1")),
        _to_float(payload_lower.get("qpp_q25_2")),
    )
    q50_triplet = (
        _to_float(payload_lower.get("qpp_q50_0")),
        _to_float(payload_lower.get("qpp_q50_1")),
        _to_float(payload_lower.get("qpp_q50_2")),
    )
    q75_triplet = (
        _to_float(payload_lower.get("qpp_q75_0")),
        _to_float(payload_lower.get("qpp_q75_1")),
        _to_float(payload_lower.get("qpp_q75_2")),
    )
    loo_n, loo_median, loo_iqr = leave_one_out_qpp_quantiles(
        peer_n_raw,
        is_self_member,
        obs_qpp,
        q25_triplet=q25_triplet if q25_triplet[0] is not None else None,
        q50_triplet=q50_triplet if q50_triplet[0] is not None else None,
        q75_triplet=q75_triplet if q75_triplet[0] is not None else None,
        fallback_median=_to_float(payload_lower.get("target_effectiveness")),
        fallback_iqr=_to_float(payload_lower.get("target_effectiveness_iqr")),
    )
    return compute_effectiveness_measure_v41(
        obs_qpp,
        observed_by_field.get("qpp_attribution_type"),
        _to_float(observed_by_field.get("qpp_final_score")),
        _to_float(observed_by_field.get("qpp_quality_spread")),
        QppPeerDistribution(loo_median, loo_iqr, loo_n, min_peer_n),
        cost_score=_to_float(observed_by_field.get("qpp_cost_score")),
        org_member_count=_to_int(observed_by_field.get("qpp_org_member_count")),
        reporting_row_count=_to_int(observed_by_field.get("qpp_reporting_row_count")),
    )


def select_v41_domain_results(
    observed_by_field: dict[str, Any],
    candidates: list[dict[str, Any]],
    *,
    is_member_fn: Callable[[dict[str, Any], dict[str, Any]], bool],
    min_peer_fn: Callable[[dict[str, Any]], int],
    approp_fn: Callable[[dict[str, Any], dict[str, Any], bool], dict[str, Any] | None],
) -> tuple[dict[str, dict[str, Any] | None], dict[str, dict[str, Any] | None]]:
    """Select independent v4.1 cohort winners with group QPP cost attribution safeguard."""
    partb_measure: dict[str, Any] | None = None
    partb_winner: dict[str, Any] | None = None
    qpp_cost_measure: dict[str, Any] | None = None
    qpp_cost_winner: dict[str, Any] | None = None
    approp_domain: dict[str, Any] | None = None
    approp_winner: dict[str, Any] | None = None
    effect_domain: dict[str, Any] | None = None
    effect_winner: dict[str, Any] | None = None

    for candidate in candidates:
        is_member = is_member_fn(observed_by_field, candidate)
        min_peer_n = min_peer_fn(candidate)
        if partb_measure is None:
            partb_measure = evaluate_partb_cost_v41(observed_by_field, candidate, is_member, min_peer_n)
            if partb_measure is not None:
                partb_winner = candidate
        if qpp_cost_measure is None:
            qpp_cost_measure = evaluate_qpp_cost_v41(observed_by_field, candidate, is_member, min_peer_n)
            if qpp_cost_measure is not None:
                qpp_cost_winner = candidate
        if approp_domain is None:
            approp_m = approp_fn(observed_by_field, candidate, is_member)
            if approp_m is not None:
                approp_domain = aggregate_domain_v3("appropriateness", [approp_m])
                approp_winner = candidate
        if effect_domain is None:
            effect_m = evaluate_effect_v41(observed_by_field, candidate, is_member, min_peer_n)
            if effect_m is not None:
                effect_domain = aggregate_domain_v3("effectiveness", [effect_m])
                effect_winner = candidate
        if partb_measure and qpp_cost_measure and approp_domain and effect_domain:
            break

    attr_norm = str(observed_by_field.get("qpp_attribution_type") or "").strip().lower()
    cost_measures: list[dict[str, Any]] = []
    if partb_measure is not None:
        cost_measures.append(partb_measure)
    if qpp_cost_measure is not None and (partb_measure is not None or attr_norm == "individual"):
        cost_measures.append(qpp_cost_measure)
    cost_domain = aggregate_domain_v3("cost", cost_measures) if cost_measures else None
    cost_winner = partb_winner if partb_measure is not None else (qpp_cost_winner if cost_measures else None)
    return (
        {"cost": cost_domain, "appropriateness": approp_domain, "effectiveness": effect_domain},
        {"cost": cost_winner, "appropriateness": approp_winner, "effectiveness": effect_winner},
    )

# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Provider quality v3.0 live scoring, cohort selection, and O(1) peer estimation helpers."""

from __future__ import annotations

import math
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any, AsyncIterator, Callable

import sanic
from sqlalchemy import text

from api.provider_quality_scoring_v41 import (
    evaluate_effect_v41,
    pooled_cost_bene_or_default,
    select_v41_domain_results,
)
from api.provider_quality_scoring_v50 import select_v50_domain_results
from api.provider_quality_values import (
    empty_domain_payload,
    geography_priority_for_benchmark_mode,
    is_value_match_or_generic,
    normalize_cohort_level,
    normalize_peer_geography_scope,
    provider_class_bucket,
    provider_class_from_bucket,
)
from api.reader_metadata_cache import bind_metadata_get, bind_metadata_set
from process.provider_quality_parts.config import (
    PROVIDER_QUALITY_MIN_STATE_PEER_N,
    PROVIDER_QUALITY_NATIONAL_MIN_PEER_N,
    PROVIDER_QUALITY_ZIP_MIN_PEER_N,
)
from process.provider_quality_parts.scoring_math import (
    APPROP_DEFAULT_TAU_SQ,
    BASE_DOMAIN_WEIGHTS,
    BASE_DOMAIN_WEIGHTS_V3,
    COST_BENE_DEFAULT_SD_V4,
    COST_BENE_DEFAULT_TAU_SQ,
    DEFAULT_COST_APPROP_CORR,
    HCC_APPROP_BETA,
    HCC_COST_BETA,
    HCC_RISK_MAX,
    HCC_RISK_MIN,
    MODEL_VERSION_V41,
    MODEL_VERSION_V50,
    QPP_CONFLICT_SPREAD_THRESHOLD,
    QPP_SCORING_PARAMS_V3,
    QPP_SCORING_PARAMS_V4,
    LooSdBounds,
    QppPeerDistribution,
    aggregate_domain_v3,
    combine_domains_v3,
    compute_appropriateness_measure_v3,
    compute_bene_cost_v3,
    compute_bene_cost_v4,
    compute_effectiveness_measure_v3,
    compute_procedure_cost_v3,
    cost_level_from_rr,
    estimated_confidence_v3,
    is_supported_model_version,
    is_v4_model_version,
    is_v41_model_version,
    is_v50_model_version,
    leave_one_out_log_sd,
    leave_one_out_log_stats,
    leave_one_out_qpp_quantiles,
    logistic_score_from_rr,
)
from process.provider_quality_parts.split_scoring import (
    ClinicalOutcomeOptions,
    compute_clinician_clinical_quality,
    compute_medicare_cost_efficiency,
    split_version_for_model_version,
    unavailable_clinical_quality,
    unavailable_cost_efficiency,
)


@dataclass(frozen=True)
class LiveScoreRequest:
    """Parameters for live candidate scoring (v4.0 with frozen v3.1 compatibility)."""

    benchmark_mode: str
    observed_by_field: dict[str, Any]
    candidates: list[dict[str, Any]]
    specialty_key: str | None
    taxonomy_code: str | None
    procedure_match_threshold: float
    build_candidate_context: Callable[..., dict[str, Any]]
    build_mode_payload: Callable[..., dict[str, Any]]
    model_version: str | None = None


@dataclass(frozen=True)
class PeerCandidateQuery:
    """Filter context for collecting v3.0 peer-target candidates."""

    benchmark_mode: str
    state_key: str | None
    zip5: str | None
    specialty_key: str | None
    taxonomy_code: str | None
    requested_procedure_codes: set[str]
    provider_class: str | None


@dataclass(frozen=True)
class PrecomputedEstimateRequest:
    """Lookup context for O(1) precomputed peer-distribution estimation."""

    schema: str
    peer_target_table: str
    profile_by_field: dict[str, Any]
    year: int
    mode: str
    specialty_key: str | None
    taxonomy_code: str | None
    provider_class: str | None
    model_version: str | None = None


@dataclass(frozen=True)
class ObservedQualityRequest:
    """Table and identity parameters for loading observed provider quality features."""

    schema: str
    feature_table: str
    provider_table: Any
    npi: int
    year: int
    qpp_table: str = "pricing_qpp_provider"


_BENCHMARK_MODE_ORDER = ("zip", "state", "national")


def _to_float(raw_value: Any) -> float | None:
    if raw_value is None or isinstance(raw_value, bool):
        return None
    try:
        parsed = float(raw_value)
    except TypeError, ValueError:
        return None
    return parsed if math.isfinite(parsed) else None


def _to_int(raw_value: Any) -> int | None:
    parsed = _to_float(raw_value)
    return int(parsed) if parsed is not None else None


def _normalize_class(raw_value: Any) -> str | None:
    cleaned = str(raw_value or "").strip().lower()
    return cleaned or None


def min_peer_n_for_scope(geography_scope: str | None) -> int:
    """Return the configured minimum required peer count for a geography scope."""
    normalized = normalize_peer_geography_scope(geography_scope)
    if normalized == "zip":
        return PROVIDER_QUALITY_ZIP_MIN_PEER_N
    if normalized == "state":
        return PROVIDER_QUALITY_MIN_STATE_PEER_N
    return PROVIDER_QUALITY_NATIONAL_MIN_PEER_N


def specialty_first_priority_rank(benchmark_mode: str, geography_scope: str | None, cohort_level: str | None) -> int:
    """Rank cohorts by specialty-preserving hierarchy (L0/L1 zip->state->national, then L2 state->national)."""
    scope = normalize_peer_geography_scope(geography_scope) or "national"
    level = normalize_cohort_level(cohort_level) or "L3"
    priority_by_key = {
        ("zip", "zip", "L0"): 0,
        ("zip", "zip", "L1"): 1,
        ("zip", "state", "L0"): 2,
        ("zip", "state", "L1"): 3,
        ("zip", "national", "L0"): 4,
        ("zip", "national", "L1"): 5,
        ("zip", "state", "L2"): 6,
        ("zip", "national", "L2"): 7,
        ("state", "state", "L0"): 0,
        ("state", "state", "L1"): 1,
        ("state", "national", "L0"): 2,
        ("state", "national", "L1"): 3,
        ("state", "state", "L2"): 4,
        ("state", "national", "L2"): 5,
        ("national", "national", "L0"): 0,
        ("national", "national", "L1"): 1,
        ("national", "national", "L2"): 2,
    }
    return priority_by_key.get((benchmark_mode, scope, level), 99)


def _cohort_key(candidate: dict[str, Any] | None) -> tuple[str | None, ...]:
    if not isinstance(candidate, dict):
        return ()
    payload_lower = candidate.get("payload_lower") or {}
    return (
        candidate.get("geography_scope"),
        candidate.get("selected_geography"),
        candidate.get("cohort_level"),
        str(payload_lower.get("specialty_key") or payload_lower.get("specialty") or "").strip().lower(),
        str(payload_lower.get("taxonomy_code") or payload_lower.get("taxonomy") or "").strip().lower(),
        str(payload_lower.get("procedure_bucket") or "").strip().lower(),
    )


def _is_candidate_self_member(
    observed_by_field: dict[str, Any],
    candidate: dict[str, Any],
) -> bool:
    """Check leave-one-out self-membership against a specific candidate cohort."""
    payload_lower = candidate.get("payload_lower") or {}
    obs_class = _normalize_class(observed_by_field.get("provider_class"))
    cand_class = _normalize_class(payload_lower.get("provider_class")) or provider_class_from_bucket(
        payload_lower.get("procedure_bucket")
    )
    if obs_class and obs_class != "unknown" and cand_class and cand_class != obs_class:
        return False
    obs_spec = str(observed_by_field.get("feature_specialty_key") or "").strip().lower()
    cand_spec = str(payload_lower.get("specialty_key") or payload_lower.get("specialty") or "").strip().lower()
    if cand_spec and cand_spec not in {"all", "__all__", "unknown"} and (not obs_spec or obs_spec != cand_spec):
        return False
    level = normalize_cohort_level(candidate.get("cohort_level")) or "L3"
    if level in {"L0", "L1"}:
        obs_tax = str(observed_by_field.get("feature_taxonomy_code") or "").strip().upper()
        cand_tax = str(payload_lower.get("taxonomy_code") or payload_lower.get("taxonomy") or "").strip().upper()
        if cand_tax and cand_tax not in {"ALL", "__ALL__", "UNKNOWN"} and (not obs_tax or obs_tax != cand_tax):
            return False
    scope = normalize_peer_geography_scope(candidate.get("geography_scope"))
    if scope == "national":
        return True
    selected_geo = str(candidate.get("selected_geography") or "").strip().lower()
    if scope == "state":
        state_key = str(observed_by_field.get("state_key") or "").strip().lower()
        return bool(state_key) and selected_geo in {state_key, f"state:{state_key}"}
    if scope == "zip":
        zip5 = str(observed_by_field.get("zip5") or "").strip()[:5]
        return bool(zip5) and (selected_geo in {zip5, f"zip:{zip5}"} or selected_geo.startswith(f"zip:{zip5}:"))
    return False


def _evaluate_approp_for_candidate(
    observed_by_field: dict[str, Any],
    candidate: dict[str, Any],
    is_self_member: bool,
) -> dict[str, Any] | None:
    payload_lower = candidate["payload_lower"]
    min_peer_n = int(candidate.get("min_peer_n") or min_peer_n_for_scope(candidate.get("geography_scope")))
    eff_bene_n = _to_float(observed_by_field.get("effective_bene_n")) or _to_float(
        observed_by_field.get("total_beneficiaries")
    )
    util_val = _to_float(observed_by_field.get("utilization_day_rate")) or _to_float(
        observed_by_field.get("utilization_adjusted")
    )
    self_log = math.log(util_val) if (util_val is not None and util_val > 0.0) else None
    peer_n_raw = _to_int(payload_lower.get("peer_n_appropriateness"))
    log_sum = _to_float(payload_lower.get("target_log_appropriateness_sum"))
    log_sq = _to_float(payload_lower.get("target_log_appropriateness_sq_sum"))
    if log_sum is not None and peer_n_raw is not None:
        loo_n, loo_mean, tau_sq = leave_one_out_log_stats(
            peer_n_raw,
            log_sum,
            log_sq,
            is_self_member,
            self_log,
            APPROP_DEFAULT_TAU_SQ,
            winsor_low=_to_float(payload_lower.get("approp_p01")),
            winsor_high=_to_float(payload_lower.get("approp_p99")),
        )
    else:
        if not observed_by_field.get("has_v3_feature_row"):
            legacy_util = _to_float(observed_by_field.get("legacy_utilization_adjusted"))
            if legacy_util is not None:
                util_val = legacy_util
            legacy_benes = _to_float(observed_by_field.get("legacy_effective_bene_n"))
            if eff_bene_n is None and legacy_benes is not None:
                eff_bene_n = legacy_benes
        fallback_target = _to_float(payload_lower.get("target_appropriateness"))
        loo_n = int(candidate.get("peer_count") or 0)
        loo_mean = math.log(fallback_target) if (fallback_target and fallback_target > 0.0) else None
        tau_sq = APPROP_DEFAULT_TAU_SQ
    return compute_appropriateness_measure_v3(util_val, eff_bene_n, loo_n, loo_mean, tau_sq, min_peer_n)


def _legacy_cost_target_inputs(
    observed_by_field: dict[str, Any],
    candidate: dict[str, Any],
    eff_bene_n: float | None,
    cost_val: float | None,
) -> tuple[float | None, float | None, int, float | None, float] | None:
    """Resolve legacy cost observation and target moments when peer targets lack v3 log sums."""
    legacy_cost = _to_float(observed_by_field.get("legacy_cost_adjusted"))
    has_v3_cost_metric = (
        _to_float(observed_by_field.get("cost_allowed_per_day")) is not None
        or _to_float(observed_by_field.get("cost_med_per_bene")) is not None
    )
    if (
        observed_by_field.get("has_v3_feature_row")
        or (legacy_cost is None and (has_v3_cost_metric or observed_by_field.get("has_v3_provider_summary")))
        or (
            legacy_cost is None
            and observed_by_field.get("feature_table_available")
            and not observed_by_field.get("legacy_feature_row")
        )
    ):
        return None
    resolved_cost = legacy_cost if legacy_cost is not None else cost_val
    legacy_benes = _to_float(observed_by_field.get("legacy_effective_bene_n"))
    resolved_benes = legacy_benes if (eff_bene_n is None and legacy_benes is not None) else eff_bene_n
    fallback_target = _to_float(candidate["payload_lower"].get("target_cost"))
    loo_mean = math.log(fallback_target) if (fallback_target and fallback_target > 0.0) else None
    return resolved_cost, resolved_benes, int(candidate.get("peer_count") or 0), loo_mean, COST_BENE_DEFAULT_TAU_SQ


def _resolve_live_model_version(request: LiveScoreRequest) -> str:
    if request.model_version and str(request.model_version).strip():
        return str(request.model_version).strip()
    return MODEL_VERSION_V41


def _evaluate_cost_v4_for_candidate(
    observed_by_field: dict[str, Any],
    candidate: dict[str, Any],
    is_self_member: bool,
) -> list[dict[str, Any]]:
    payload_lower = candidate["payload_lower"]
    min_peer_n = int(candidate.get("min_peer_n") or min_peer_n_for_scope(candidate.get("geography_scope")))
    eff_bene_n = _to_float(observed_by_field.get("effective_bene_n")) or _to_float(
        observed_by_field.get("total_beneficiaries")
    )
    cost_val = _to_float(observed_by_field.get("cost_med_per_bene"))
    self_log = math.log(cost_val) if (cost_val is not None and cost_val > 0.0) else None
    peer_n_raw = _to_int(payload_lower.get("peer_n_cost"))
    log_sum = _to_float(payload_lower.get("target_log_cost_sum"))
    log_sq = _to_float(payload_lower.get("target_log_cost_sq_sum"))
    if log_sum is None or peer_n_raw is None:
        return []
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
    bene_measure = compute_bene_cost_v4(
        cost_val,
        eff_bene_n,
        loo_n,
        loo_mean,
        loo_sd_eff,
        min_peer_n,
        winsor_bounds=(cost_p01, cost_p99),
    )
    return [bene_measure] if bene_measure is not None else []


def _resolve_v3_cost_loo_inputs(
    observed_by_field: dict[str, Any],
    candidate: dict[str, Any],
    is_self_member: bool,
    eff_bene_n: float | None,
    cost_val: float | None,
) -> tuple[float | None, float | None, int, float | None, float] | None:
    """Resolve LOO cost moments or legacy target inputs for frozen v3.1 live scoring."""
    payload_lower = candidate["payload_lower"]
    peer_n_raw = _to_int(payload_lower.get("peer_n_cost"))
    log_sum = _to_float(payload_lower.get("target_log_cost_sum"))
    if log_sum is not None and peer_n_raw is not None:
        self_log = math.log(cost_val) if (cost_val is not None and cost_val > 0.0) else None
        loo_n, loo_mean, tau_sq = leave_one_out_log_stats(
            peer_n_raw,
            log_sum,
            _to_float(payload_lower.get("target_log_cost_sq_sum")),
            is_self_member,
            self_log,
            COST_BENE_DEFAULT_TAU_SQ,
            winsor_low=_to_float(payload_lower.get("cost_p01")),
            winsor_high=_to_float(payload_lower.get("cost_p99")),
        )
        return cost_val, eff_bene_n, loo_n, loo_mean, tau_sq
    return _legacy_cost_target_inputs(observed_by_field, candidate, eff_bene_n, cost_val)


def _evaluate_cost_v3_for_candidate(
    observed_by_field: dict[str, Any],
    candidate: dict[str, Any],
    is_self_member: bool,
    *,
    allow_v31_cost_day: bool,
) -> list[dict[str, Any]]:
    """Evaluate frozen v3.1 cost-per-day and procedure O/E measures for one candidate cohort."""
    min_peer_n = int(candidate.get("min_peer_n") or min_peer_n_for_scope(candidate.get("geography_scope")))
    eff_bene_n = _to_float(observed_by_field.get("effective_bene_n")) or _to_float(
        observed_by_field.get("total_beneficiaries")
    )
    cost_per_day_val = _to_float(observed_by_field.get("cost_allowed_per_day"))
    has_v31_flag = observed_by_field.get("has_v31_cost_day_column")
    is_v31_cost_day = allow_v31_cost_day and (
        bool(has_v31_flag) if has_v31_flag is not None else (cost_per_day_val is not None)
    )
    cost_val = (
        cost_per_day_val
        if is_v31_cost_day
        else (
            _to_float(observed_by_field.get("cost_med_per_bene")) or _to_float(observed_by_field.get("cost_adjusted"))
        )
    )
    resolved = _resolve_v3_cost_loo_inputs(observed_by_field, candidate, is_self_member, eff_bene_n, cost_val)
    if resolved is None:
        return []
    cost_val, eff_bene_n, loo_n, loo_mean, tau_sq = resolved
    cost_measure_id = "cost_allowed_per_day_v3" if is_v31_cost_day else "cost_allowed_per_bene_v3"
    bene_measure = compute_bene_cost_v3(
        cost_val, eff_bene_n, loo_n, loo_mean, tau_sq, min_peer_n, measure_id=cost_measure_id
    )
    if bene_measure is None:
        return []
    cost_measures: list[dict[str, Any]] = [bene_measure]
    proc_measure = compute_procedure_cost_v3(
        _to_float(observed_by_field.get("cost_proc_oe")),
        eff_bene_n,
        _to_float(observed_by_field.get("cost_matched_allowed_share")),
        _to_float(observed_by_field.get("cost_matched_service_share")),
        loo_n,
        min_peer_n,
    )
    if proc_measure is not None:
        cost_measures.append(proc_measure)
    return cost_measures


def _evaluate_cost_for_candidate(
    observed_by_field: dict[str, Any],
    candidate: dict[str, Any],
    is_self_member: bool,
    *,
    use_v4: bool = True,
) -> list[dict[str, Any]]:
    """Evaluate cost measure(s) for one candidate peer cohort (v4.0 peer-SD or frozen v3.1)."""
    if use_v4:
        return _evaluate_cost_v4_for_candidate(observed_by_field, candidate, is_self_member)
    return _evaluate_cost_v3_for_candidate(observed_by_field, candidate, is_self_member, allow_v31_cost_day=True)


def _evaluate_effect_for_candidate(
    observed_by_field: dict[str, Any],
    candidate: dict[str, Any],
    is_self_member: bool,
    *,
    use_v4: bool = True,
) -> dict[str, Any] | None:
    payload_lower = candidate["payload_lower"]
    min_peer_n = int(candidate.get("min_peer_n") or min_peer_n_for_scope(candidate.get("geography_scope")))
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
    return compute_effectiveness_measure_v3(
        obs_qpp,
        observed_by_field.get("qpp_attribution_type"),
        _to_float(observed_by_field.get("qpp_final_score")),
        _to_float(observed_by_field.get("qpp_quality_spread")),
        QppPeerDistribution(loo_median, loo_iqr, loo_n, min_peer_n),
        reporting_row_count=_to_int(observed_by_field.get("qpp_reporting_row_count")),
        scoring_params=QPP_SCORING_PARAMS_V4 if use_v4 else QPP_SCORING_PARAMS_V3,
    )


def _format_public_domain(domain_by_field: dict[str, Any] | None) -> dict[str, Any]:
    if domain_by_field is None or domain_by_field.get("risk_ratio") is None:
        return empty_domain_payload()
    return {
        "risk_ratio_point": domain_by_field["risk_ratio"],
        "score_0_100": domain_by_field["score_0_100"],
        "evidence_n": domain_by_field.get("evidence_n"),
        "ci_75": {"low": domain_by_field.get("ci75_low"), "high": domain_by_field.get("ci75_high")},
        "ci_90": {"low": domain_by_field.get("ci90_low"), "high": domain_by_field.get("ci90_high")},
    }


def _candidate_min_peer_n(candidate: dict[str, Any]) -> int:
    return int(candidate.get("min_peer_n") or min_peer_n_for_scope(candidate.get("geography_scope")))


def _select_independent_domain_results(
    observed_by_field: dict[str, Any],
    candidates: list[dict[str, Any]],
    *,
    use_v4: bool = True,
    use_v41: bool = False,
) -> tuple[dict[str, dict[str, Any] | None], dict[str, dict[str, Any] | None]]:
    """Select the highest-priority valid cohort independently for each domain after LOO."""
    if use_v41:
        return select_v41_domain_results(
            observed_by_field,
            candidates,
            is_member_fn=_is_candidate_self_member,
            min_peer_fn=_candidate_min_peer_n,
            approp_fn=_evaluate_approp_for_candidate,
        )
    domain_by_name: dict[str, dict[str, Any] | None] = {"cost": None, "appropriateness": None, "effectiveness": None}
    winner_by_domain: dict[str, dict[str, Any] | None] = {"cost": None, "appropriateness": None, "effectiveness": None}
    for candidate in candidates:
        is_member = _is_candidate_self_member(observed_by_field, candidate)
        if domain_by_name["cost"] is None:
            cost_measures = _evaluate_cost_for_candidate(observed_by_field, candidate, is_member, use_v4=use_v4)
            if cost_measures:
                domain_by_name["cost"], winner_by_domain["cost"] = aggregate_domain_v3("cost", cost_measures), candidate
        if domain_by_name["appropriateness"] is None:
            approp_measure = _evaluate_approp_for_candidate(observed_by_field, candidate, is_member)
            if approp_measure is not None:
                domain_by_name["appropriateness"] = aggregate_domain_v3("appropriateness", [approp_measure])
                winner_by_domain["appropriateness"] = candidate
        if domain_by_name["effectiveness"] is None:
            effect_measure = _evaluate_effect_for_candidate(observed_by_field, candidate, is_member, use_v4=use_v4)
            if effect_measure is not None:
                domain_by_name["effectiveness"] = aggregate_domain_v3("effectiveness", [effect_measure])
                winner_by_domain["effectiveness"] = candidate
        if all(domain_by_name.values()):
            break
    return domain_by_name, winner_by_domain


def _resolve_cov_cost_approp(winner_by_domain: dict[str, dict[str, Any] | None]) -> float:
    cost_winner = winner_by_domain.get("cost")
    approp_winner = winner_by_domain.get("appropriateness")
    if cost_winner is None or approp_winner is None:
        return DEFAULT_COST_APPROP_CORR
    if _cohort_key(cost_winner) != _cohort_key(approp_winner):
        return DEFAULT_COST_APPROP_CORR
    raw_cov = _to_float((cost_winner.get("payload_lower") or {}).get("cov_cost_approp"))
    if raw_cov is None:
        raw_cov = _to_float((approp_winner.get("payload_lower") or {}).get("cov_cost_approp"))
    return raw_cov if raw_cov is not None else DEFAULT_COST_APPROP_CORR


def _unavailable_score_map(
    benchmark_mode: str, observed_by_field: dict[str, Any], *, model_version: str = MODEL_VERSION_V41
) -> dict[str, Any]:
    return {
        "model_version": model_version,
        "benchmark_mode": benchmark_mode,
        "tier": None,
        "borderline_status": False,
        "score_0_100": None,
        "estimated_cost_level": None,
        "risk_ratio_point": None,
        "ci75_low": None,
        "ci75_high": None,
        "ci90_low": None,
        "ci90_high": None,
        "low_score_threshold_failed": False,
        "low_confidence_threshold_failed": False,
        "high_score_threshold_passed": False,
        "high_confidence_threshold_passed": False,
        "score_method": "unavailable",
        "cost_source": "unavailable",
        "confidence_0_100": 0.0,
        "confidence_band": "none",
        "data_coverage_0_100": 0.0,
        "provider_class": observed_by_field.get("provider_class"),
        "location_source": observed_by_field.get("location_source"),
        "has_claims": False,
        "has_qpp": False,
        "has_rx": (_to_float(observed_by_field.get("total_rx_claims")) or 0.0) > 0.0,
        "has_enrollment": observed_by_field.get("has_enrollment"),
        "has_medicare_claims": observed_by_field.get("has_medicare_claims"),
    }


def _combined_score_map(
    benchmark_mode: str,
    observed_by_field: dict[str, Any],
    combined_by_field: dict[str, Any],
    *,
    model_version: str = MODEL_VERSION_V41,
    has_qpp_override: bool | None = None,
) -> dict[str, Any]:
    return {
        "model_version": model_version,
        "benchmark_mode": benchmark_mode,
        "tier": combined_by_field["tier"],
        "borderline_status": combined_by_field["borderline_status"],
        "score_0_100": combined_by_field["score_0_100"],
        "claims_only_score_0_100": combined_by_field["claims_only_score_0_100"],
        "claims_only_rr_point": combined_by_field["claims_only_rr_point"],
        "estimated_cost_level": combined_by_field["estimated_cost_level"],
        "risk_ratio_point": combined_by_field["risk_ratio_point"],
        "ci75_low": combined_by_field["ci75_low"],
        "ci75_high": combined_by_field["ci75_high"],
        "ci90_low": combined_by_field["ci90_low"],
        "ci90_high": combined_by_field["ci90_high"],
        "low_score_threshold_failed": combined_by_field["low_score_threshold_failed"],
        "low_confidence_threshold_failed": combined_by_field["low_confidence_threshold_failed"],
        "high_score_threshold_passed": combined_by_field["high_score_threshold_passed"],
        "high_confidence_threshold_passed": combined_by_field["high_confidence_threshold_passed"],
        "score_method": combined_by_field["score_method"],
        "cost_source": combined_by_field["cost_source"],
        "confidence_0_100": combined_by_field["confidence_0_100"],
        "confidence_band": combined_by_field["confidence_band"],
        "data_coverage_0_100": combined_by_field["data_coverage_0_100"],
        "provider_class": observed_by_field.get("provider_class"),
        "location_source": observed_by_field.get("location_source"),
        "has_claims": combined_by_field["has_claims"],
        "has_qpp": combined_by_field["has_qpp"] if has_qpp_override is None else has_qpp_override,
        "has_rx": (_to_float(observed_by_field.get("total_rx_claims")) or 0.0) > 0.0,
        "has_enrollment": observed_by_field.get("has_enrollment"),
        "has_medicare_claims": observed_by_field.get("has_medicare_claims"),
    }


def _resolve_live_clinical_effectiveness(
    observed_by_field: dict[str, Any],
    candidates: list[dict[str, Any]],
    domain_by_name: dict[str, dict[str, Any] | None],
    *,
    use_v4: bool = True,
    use_v41: bool = False,
    ec_480_measure: dict[str, Any] | None = None,
) -> tuple[dict[str, Any] | None, list[str], bool]:
    """Resolve clinical effectiveness domain while rejecting nonpositive QPP targets and retaining EC 480."""
    eff_domain = domain_by_name.get("effectiveness")
    if eff_domain is None:
        return None, [], False
    obs_val, tgt = _to_float(eff_domain.get("observed")), _to_float(eff_domain.get("target"))
    if obs_val is not None and tgt is not None and tgt > 0.0:
        return eff_domain, [], False
    for candidate in candidates:
        is_member = _is_candidate_self_member(observed_by_field, candidate)
        measure = (
            evaluate_effect_v41(observed_by_field, candidate, is_member, _candidate_min_peer_n(candidate))
            if use_v41
            else _evaluate_effect_for_candidate(observed_by_field, candidate, is_member, use_v4=use_v4)
        )
        if measure is None:
            continue
        fb_obs, fb_tgt = _to_float(measure.get("observed")), _to_float(measure.get("target"))
        if fb_obs is not None and fb_tgt is not None and fb_tgt > 0.0:
            eff_measures = [measure, ec_480_measure] if ec_480_measure is not None else [measure]
            return aggregate_domain_v3("effectiveness", eff_measures), ["degenerate_qpp_target_fallback"], False
    if ec_480_measure is not None:
        return aggregate_domain_v3("effectiveness", [ec_480_measure]), ["degenerate_qpp_target"], True
    return None, ["degenerate_qpp_target"], False


def _score_live_unsupported_version(
    request: LiveScoreRequest,
    obs: dict[str, Any],
    active_model_version: str,
    split_version: str,
) -> dict[str, Any]:
    empty_domains_map = {name: empty_domain_payload() for name in ("appropriateness", "effectiveness", "cost")}
    cohort_context = request.build_candidate_context(
        request.candidates[0] if request.candidates else None,
        request.specialty_key,
        request.taxonomy_code,
        request.procedure_match_threshold,
    )["cohort_context"]
    score_by_field = _unavailable_score_map(request.benchmark_mode, obs, model_version=active_model_version)
    score_by_field["unavailable_reasons"] = ["unsupported_model_version"]
    mode_payload = request.build_mode_payload(score_by_field, empty_domains_map, cohort_context=cohort_context)
    mode_payload["clinical_quality"] = unavailable_clinical_quality(
        reasons=["unsupported_model_version"], split_version=split_version
    )
    mode_payload["cost_efficiency"] = unavailable_cost_efficiency(
        reasons=["unsupported_model_version"], split_version=split_version
    )
    return mode_payload


def _compute_live_clinical_quality(
    request: LiveScoreRequest,
    obs: dict[str, Any],
    domain_by_name: dict[str, dict[str, Any] | None],
    *,
    split_version: str,
    use_v4: bool,
    use_v41: bool,
    v50_clin_meta: dict[str, Any] | None,
) -> dict[str, Any]:
    if v50_clin_meta is not None and not v50_clin_meta.get("has_qpp") and v50_clin_meta.get("has_clin_ec_480"):
        return compute_clinician_clinical_quality(
            domain_by_name.get("effectiveness"),
            domain_by_name.get("appropriateness"),
            split_version=split_version,
            options=ClinicalOutcomeOptions(
                basis_override="clinical_outcomes",
                attribution_scope="individual",
                allow_qpp_veto=False,
            ),
        )
    ec_480_measure = v50_clin_meta.get("ec_480_measure") if v50_clin_meta else None
    clinical_eff, clinical_reasons, ec480_only_fallback = _resolve_live_clinical_effectiveness(
        obs,
        request.candidates,
        domain_by_name,
        use_v4=use_v4,
        use_v41=use_v41,
        ec_480_measure=ec_480_measure,
    )
    if ec480_only_fallback:
        return compute_clinician_clinical_quality(
            clinical_eff,
            domain_by_name.get("appropriateness"),
            extra_reasons=clinical_reasons,
            split_version=split_version,
            options=ClinicalOutcomeOptions(
                basis_override="clinical_outcomes",
                attribution_scope="individual",
                allow_qpp_veto=False,
            ),
        )
    v50_opts = (
        ClinicalOutcomeOptions(
            attribution_scope=v50_clin_meta.get("attribution_scope"),
            group_clinical_measure=v50_clin_meta.get("group_clinical_measure"),
        )
        if v50_clin_meta
        else None
    )
    return compute_clinician_clinical_quality(
        clinical_eff,
        domain_by_name.get("appropriateness"),
        extra_reasons=clinical_reasons,
        split_version=split_version,
        options=v50_opts,
    )


def _build_live_score_map(
    request: LiveScoreRequest,
    obs: dict[str, Any],
    combined: dict[str, Any] | None,
    *,
    active_model_version: str,
    v50_clin_meta: dict[str, Any] | None,
) -> dict[str, Any]:
    if combined is None:
        return _unavailable_score_map(request.benchmark_mode, obs, model_version=active_model_version)
    has_qpp_override = None if v50_clin_meta is None else bool(v50_clin_meta.get("has_qpp"))
    return _combined_score_map(
        request.benchmark_mode, obs, combined, model_version=active_model_version, has_qpp_override=has_qpp_override
    )


def score_live_candidates_v3(request: LiveScoreRequest) -> dict[str, Any]:
    """Compute a live quality mode payload with full-kernel v5.0 / v4.1 / v4.0 / v3.1 isolation."""
    obs, active_model_version = request.observed_by_field, _resolve_live_model_version(request)
    split_version = split_version_for_model_version(active_model_version)
    if not is_supported_model_version(active_model_version):
        return _score_live_unsupported_version(request, obs, active_model_version, split_version)

    use_v4 = is_v4_model_version(active_model_version)
    use_v41 = is_v41_model_version(active_model_version)
    v50_clin_meta: dict[str, Any] | None = None
    if is_v50_model_version(active_model_version):
        domain_by_name, winner_by_domain, v50_clin_meta = select_v50_domain_results(
            obs,
            request.candidates,
            is_member_fn=_is_candidate_self_member,
            min_peer_fn=_candidate_min_peer_n,
            approp_fn=_evaluate_approp_for_candidate,
        )
    else:
        domain_by_name, winner_by_domain = _select_independent_domain_results(
            obs, request.candidates, use_v4=use_v4, use_v41=use_v41
        )
    primary_winner = (
        winner_by_domain.get("cost")
        or winner_by_domain.get("appropriateness")
        or winner_by_domain.get("effectiveness")
        or (request.candidates[0] if request.candidates else None)
    )
    cohort_context = request.build_candidate_context(
        primary_winner, request.specialty_key, request.taxonomy_code, request.procedure_match_threshold
    )["cohort_context"]
    combined = combine_domains_v3(
        domain_by_name,
        cov_cost_approp=_resolve_cov_cost_approp(winner_by_domain),
        low_qpp_veto=False if (v50_clin_meta is not None and not v50_clin_meta.get("has_qpp")) else None,
        domain_weights=BASE_DOMAIN_WEIGHTS if use_v4 else BASE_DOMAIN_WEIGHTS_V3,
    )
    clinical_quality = _compute_live_clinical_quality(
        request,
        obs,
        domain_by_name,
        split_version=split_version,
        use_v4=use_v4,
        use_v41=use_v41,
        v50_clin_meta=v50_clin_meta,
    )
    cost_efficiency = compute_medicare_cost_efficiency(domain_by_name.get("cost"), split_version=split_version)
    public_domains_by_name = {
        name: _format_public_domain(domain_by_name.get(name)) for name in ("appropriateness", "effectiveness", "cost")
    }
    score_by_field = _build_live_score_map(
        request, obs, combined, active_model_version=active_model_version, v50_clin_meta=v50_clin_meta
    )
    mode_payload = request.build_mode_payload(score_by_field, public_domains_by_name, cohort_context=cohort_context)
    mode_payload["clinical_quality"] = clinical_quality
    mode_payload["cost_efficiency"] = cost_efficiency
    return mode_payload


def _candidate_from_peer_row(
    peer_target_row: dict[str, Any],
    query: PeerCandidateQuery,
    geography_priority: list[tuple[str, str]],
    normalized_class: str | None,
    helpers_by_name: dict[str, Callable[..., Any]],
) -> dict[str, Any] | None:
    payload_lower = helpers_by_name["get_payload_lower"](peer_target_row)
    row_mode = str(helpers_by_name["pick_first"](payload_lower, "benchmark_mode", "mode") or "").strip().lower()
    if row_mode and row_mode in _BENCHMARK_MODE_ORDER and row_mode != query.benchmark_mode:
        return None
    geography_match = helpers_by_name["matched_geography"](payload_lower, geography_priority)
    if geography_match is None:
        return None
    geography_rank, selected_geography = geography_match
    row_scope, _row_geo_val, _ = helpers_by_name["extract_geography"](payload_lower)
    cohort_level = (
        normalize_cohort_level(
            helpers_by_name["pick_first"](payload_lower, "cohort_level", "cohort_tier", "cohort", "level")
        )
        or "L3"
    )
    if cohort_level == "L3":
        return None
    row_class = _normalize_class(
        helpers_by_name["pick_first"](payload_lower, "provider_class")
    ) or provider_class_from_bucket(helpers_by_name["pick_first"](payload_lower, "procedure_bucket"))
    if row_class and (not normalized_class or normalized_class == "unknown" or row_class != normalized_class):
        return None
    return _build_ranked_candidate(
        peer_target_row,
        payload_lower,
        query,
        (geography_rank, selected_geography, row_scope, cohort_level, row_class),
        helpers_by_name,
    )


def _is_specific_cohort_token(raw_value: Any) -> bool:
    cleaned = str(raw_value or "").strip().lower()
    return bool(cleaned) and cleaned not in {"all", "__all__", "any", "*", "unknown", "none", "null", "n/a", "na"}


def _build_ranked_candidate(
    peer_target_row: dict[str, Any],
    payload_lower: dict[str, Any],
    query: PeerCandidateQuery,
    geo_tuple: tuple[int, str, str | None, str, str | None],
    helpers_by_name: dict[str, Callable[..., Any]],
) -> dict[str, Any] | None:
    geography_rank, selected_geography, row_scope, cohort_level, row_class = geo_tuple
    row_specialty = helpers_by_name["pick_first"](payload_lower, "specialty_key", "specialty")
    row_taxonomy = helpers_by_name["pick_first"](payload_lower, "taxonomy_code", "taxonomy")
    is_specialty_match = is_value_match_or_generic(row_specialty, query.specialty_key, upper=False)
    is_taxonomy_match = is_value_match_or_generic(row_taxonomy, query.taxonomy_code, upper=True)
    if cohort_level == "L1" and query.taxonomy_code:
        row_tax_upper = str(row_taxonomy or "").strip().upper()
        if row_tax_upper in {"", "UNKNOWN", "ALL"} or row_tax_upper != query.taxonomy_code.upper():
            is_taxonomy_match = False
    if query.specialty_key:
        if not is_specialty_match:
            return None
    elif _is_specific_cohort_token(row_specialty) and not (
        cohort_level in {"L0", "L1"} and query.taxonomy_code and is_taxonomy_match
    ):
        return None
    if cohort_level in {"L0", "L1"}:
        if query.taxonomy_code:
            if not is_taxonomy_match:
                return None
        elif _is_specific_cohort_token(row_taxonomy) and (
            row_class is not None or not (query.specialty_key and is_specialty_match)
        ):
            return None
    procedure_match_ratio, procedure_bucket = helpers_by_name["procedure_match"](
        payload_lower, query.requested_procedure_codes
    )
    peer_count = helpers_by_name["peer_count"](payload_lower)
    min_peer_n = min_peer_n_for_scope(row_scope)
    return {
        "row": peer_target_row,
        "payload_lower": payload_lower,
        "geography_scope": row_scope,
        "geography_rank": geography_rank,
        "priority_rank": specialty_first_priority_rank(query.benchmark_mode, row_scope, cohort_level),
        "cohort_level": cohort_level,
        "cohort_rank": int(cohort_level[-1]),
        "specialty_match": is_specialty_match,
        "taxonomy_match": is_taxonomy_match,
        "procedure_match_ratio": procedure_match_ratio,
        "strict_match": bool(is_specialty_match and is_taxonomy_match and peer_count >= min_peer_n),
        "procedure_bucket": procedure_bucket,
        "peer_count": peer_count,
        "min_peer_n": min_peer_n,
        "selected_geography": selected_geography,
    }


def collect_peer_target_candidates_v3(
    peer_target_rows: list[dict[str, Any]],
    query: PeerCandidateQuery,
    helpers_by_name: dict[str, Callable[..., Any]],
) -> list[dict[str, Any]]:
    """Filter and rank v3.0 peer-target candidates excluding cross-specialty L3 cohorts."""
    if not query.specialty_key and not query.taxonomy_code:
        return []
    geography_priority = geography_priority_for_benchmark_mode(
        query.benchmark_mode, state_key=query.state_key, zip5=query.zip5
    )
    normalized_class = _normalize_class(query.provider_class)
    candidates: list[dict[str, Any]] = []
    for peer_target_row in peer_target_rows:
        candidate = _candidate_from_peer_row(
            peer_target_row, query, geography_priority, normalized_class, helpers_by_name
        )
        if candidate is not None:
            candidates.append(candidate)
    return sorted(candidates, key=helpers_by_name["sort_key"])


def _precomputed_probe_rows(
    mode: str,
    profile_by_field: dict[str, Any],
    specialty_key: str | None,
    taxonomy_code: str | None,
) -> list[tuple[int, str, str, str, str, int]]:
    geo_pairs = geography_priority_for_benchmark_mode(
        mode,
        state_key=profile_by_field.get("state_key"),
        zip5=profile_by_field.get("zip5"),
    )
    probes: list[tuple[int, str, str, str, str, int]] = []
    if taxonomy_code:
        tax_lower = taxonomy_code.lower()
        for scope, raw_val in geo_pairs:
            geo_val = "national" if scope == "national" else f"{scope}:{raw_val}"
            probes.append(
                (
                    specialty_first_priority_rank(mode, scope, "L1"),
                    scope,
                    geo_val,
                    "L1",
                    tax_lower,
                    min_peer_n_for_scope(scope),
                )
            )
    if specialty_key:
        for scope, raw_val in geo_pairs:
            if scope == "zip":
                continue
            geo_val = "national" if scope == "national" else f"{scope}:{raw_val}"
            probes.append(
                (
                    specialty_first_priority_rank(mode, scope, "L2"),
                    scope,
                    geo_val,
                    "L2",
                    "all",
                    min_peer_n_for_scope(scope),
                )
            )
    probes.sort(key=lambda probe: probe[0])
    return probes


def _build_precomputed_estimate_query(
    request: PrecomputedEstimateRequest,
    probes: list[tuple[int, str, str, str, str, int]],
    *,
    require_cost_estimate: bool = False,
) -> tuple[str, dict[str, Any]]:
    clause_parts: list[str] = []
    rank_cases: list[str] = []
    param_by_name: dict[str, Any] = {
        "year": request.year,
        "benchmark_mode": request.mode,
        "procedure_bucket": provider_class_bucket(request.provider_class),
    }
    specialty_clause = "AND specialty_key = :specialty_key "
    param_by_name["specialty_key"] = request.specialty_key.lower() if request.specialty_key else "unknown"
    for idx, (priority, scope, geo_val, level, tax_key, min_peer_n) in enumerate(probes):
        clause = (
            f"(geography_scope = :scope_{idx} AND geography_value = :geo_{idx}"
            f" AND cohort_level = :lvl_{idx} AND taxonomy_code = :tax_{idx} AND est_peer_n >= :min_{idx})"
        )
        clause_parts.append(clause)
        rank_cases.append(f"WHEN {clause} THEN {priority}")
        param_by_name[f"scope_{idx}"] = scope
        param_by_name[f"geo_{idx}"] = geo_val
        param_by_name[f"lvl_{idx}"] = level
        param_by_name[f"tax_{idx}"] = tax_key
        param_by_name[f"min_{idx}"] = min_peer_n
    required_metric_clause = (
        "AND est_rr_cost IS NOT NULL AND est_rr_cost > 0 AND est_rr_cost < 'Infinity'::float8 "
        if require_cost_estimate
        else "AND est_rr_point IS NOT NULL "
    )
    query_sql = (
        f"SELECT geography_scope, geography_value, cohort_level, specialty_key, taxonomy_code, "
        f"est_peer_n, est_rr_point, est_rr_p10, est_rr_p25, est_rr_p75, est_rr_p90, "
        f"est_score_0_100, est_rr_cost, est_rr_approp, est_rr_effect "
        f"FROM {request.schema}.{request.peer_target_table} "
        f"WHERE year = :year AND benchmark_mode = :benchmark_mode AND procedure_bucket = :procedure_bucket "
        f"{specialty_clause}{required_metric_clause}"
        f"AND ({' OR '.join(clause_parts)}) "
        f"ORDER BY CASE {' '.join(rank_cases)} ELSE 99 END ASC, est_peer_n DESC LIMIT 1"
    )
    return query_sql, param_by_name


def _estimated_domain_payloads(est_by_field: dict[str, Any]) -> dict[str, dict[str, Any]]:
    domain_payloads_by_name = {
        "appropriateness": empty_domain_payload(),
        "effectiveness": empty_domain_payload(),
        "cost": empty_domain_payload(),
    }
    for domain_name, col_name in (
        ("cost", "est_rr_cost"),
        ("appropriateness", "est_rr_approp"),
        ("effectiveness", "est_rr_effect"),
    ):
        domain_rr = _to_float(est_by_field.get(col_name))
        if domain_rr is not None and domain_rr > 0.0:
            domain_payloads_by_name[domain_name] = {
                "risk_ratio_point": domain_rr,
                "score_0_100": logistic_score_from_rr(domain_rr),
                "evidence_n": None,
                "ci_75": {"low": None, "high": None},
                "ci_90": {"low": None, "high": None},
            }
    return domain_payloads_by_name


def _estimated_score_fields(
    request: PrecomputedEstimateRequest,
    peer_count: int,
    rr_point: float,
    cost_rr: float | None,
    data_coverage_fn: Callable[[dict[str, Any]], float],
    *,
    model_version: str = MODEL_VERSION_V41,
) -> dict[str, Any]:
    profile = request.profile_by_field
    return {
        "model_version": model_version,
        "benchmark_mode": request.mode,
        "tier": "acceptable",
        "borderline_status": False,
        "score_0_100": logistic_score_from_rr(rr_point),
        "estimated_cost_level": cost_level_from_rr(cost_rr),
        "score_method": "estimated",
        "confidence_0_100": estimated_confidence_v3(profile, peer_count),
        "confidence_band": "low",
        "cost_source": "peer_estimated",
        "data_coverage_0_100": data_coverage_fn(profile),
        "provider_class": profile.get("provider_class"),
        "location_source": profile.get("location_source"),
        "has_claims": False,
        "has_qpp": False,
        "has_rx": False,
        "has_enrollment": profile.get("has_enrollment"),
        "has_medicare_claims": profile.get("has_medicare_claims"),
        "risk_ratio_point": rr_point,
        "ci75_low": None,
        "ci75_high": None,
        "ci90_low": None,
        "ci90_high": None,
        "low_score_threshold_failed": False,
        "low_confidence_threshold_failed": False,
        "high_score_threshold_passed": False,
        "high_confidence_threshold_passed": False,
    }


def _format_precomputed_estimate_document(
    request: PrecomputedEstimateRequest,
    est_by_field: dict[str, Any],
    peer_count: int,
    rr_point: float,
    callbacks_by_name: dict[str, Callable[..., Any]],
) -> dict[str, Any]:
    domain_payloads_by_name = _estimated_domain_payloads(est_by_field)
    scope = str(est_by_field.get("geography_scope") or request.mode)
    level = str(est_by_field.get("cohort_level") or "L2")
    cost_rr = _to_float(domain_payloads_by_name["cost"].get("risk_ratio_point"))
    active_model_version = (
        str(request.model_version).strip()
        if request.model_version and str(request.model_version).strip()
        else MODEL_VERSION_V41
    )
    split_version = split_version_for_model_version(active_model_version)
    score_by_field = _estimated_score_fields(
        request,
        peer_count,
        rr_point,
        cost_rr,
        callbacks_by_name["data_coverage"],
        model_version=active_model_version,
    )
    mode_document = callbacks_by_name["build_mode_payload"](
        score_by_field,
        domain_payloads_by_name,
        cohort_context={
            "selected_geography": callbacks_by_name["selected_geo_label"](scope, est_by_field.get("geography_value")),
            "selected_cohort_level": level,
            "peer_count": peer_count,
            "specialty_key": request.specialty_key or est_by_field.get("specialty_key"),
            "taxonomy_code": request.taxonomy_code if level == "L1" else None,
            "procedure_bucket": None,
            "computed_live": False,
            "procedure_match_threshold": None,
        },
    )
    mode_document["peer_distribution"] = {
        "p10": _to_float(est_by_field.get("est_rr_p10")),
        "p25": _to_float(est_by_field.get("est_rr_p25")),
        "p50": rr_point,
        "p75": _to_float(est_by_field.get("est_rr_p75")),
        "p90": _to_float(est_by_field.get("est_rr_p90")),
    }
    is_facility_class = str(request.profile_by_field.get("provider_class") or "").strip().lower() == "facility"
    mode_document["clinical_quality"] = unavailable_clinical_quality(
        reasons=["estimated_peer_cohort_only"],
        coverage_0_100=0.0 if is_v4_model_version(split_version) and not is_facility_class else None,
        split_version=split_version,
    )
    mode_document["cost_efficiency"] = compute_medicare_cost_efficiency(
        None,
        peer_estimated_rr=cost_rr,
        peer_estimated_confidence=_to_float(score_by_field.get("confidence_0_100")),
        split_version=split_version,
    )
    return mode_document


def _extract_pgcode_from_chain(error: BaseException) -> str | None:
    visited_ids: set[int] = set()
    current: BaseException | None = error
    while current is not None and id(current) not in visited_ids:
        visited_ids.add(id(current))
        pgcode = getattr(current, "pgcode", None) or getattr(current, "sqlstate", None)
        if pgcode:
            return str(pgcode)
        current = getattr(current, "orig", None) or current.__cause__ or current.__context__
    return None


def _is_missing_schema_object_error(error: BaseException) -> bool:
    """Return True strictly for missing table/column errors (SQLSTATE 42703/42P01)."""
    pgcode = _extract_pgcode_from_chain(error)
    if pgcode is not None:
        return pgcode in {"42703", "42P01"}
    visited_ids: set[int] = set()
    current: BaseException | None = error
    while current is not None and id(current) not in visited_ids:
        visited_ids.add(id(current))
        message = str(current).lower()
        if (
            "undefinedcolumn" in message
            or "undefinedtable" in message
            or ("column " in message and "does not exist" in message)
            or ("relation " in message and "does not exist" in message)
        ):
            return True
        current = getattr(current, "orig", None) or current.__cause__ or current.__context__
    return False


def _is_operational_db_error(error: BaseException) -> bool:
    """Return True for SQLAlchemy, connection/timeout, or non-schema-drift SQLSTATE errors."""
    from sqlalchemy.exc import SQLAlchemyError

    if _is_missing_schema_object_error(error):
        return False
    if _extract_pgcode_from_chain(error) is not None:
        return True
    return isinstance(error, (SQLAlchemyError, TimeoutError, ConnectionError, OSError))


@asynccontextmanager
async def _optional_query_savepoint(session) -> AsyncIterator[None]:
    """Isolate optional schema-probing SELECTs in a savepoint so 42703/42P01 never aborts the outer transaction."""
    begin_nested = getattr(session, "begin_nested", None)
    if callable(begin_nested):
        async with begin_nested():
            yield
    else:
        yield


async def load_precomputed_estimated_mode_v3(
    session,
    request: PrecomputedEstimateRequest,
    callbacks_by_name: dict[str, Callable[..., Any]],
) -> dict[str, Any] | None:
    """Single-query O(1) lookup against precomputed predictive peer-distribution quantiles."""
    if not request.specialty_key and not request.taxonomy_code:
        return None
    probes = _precomputed_probe_rows(
        request.mode, request.profile_by_field, request.specialty_key, request.taxonomy_code
    )
    if not probes:
        return None
    query_sql, param_by_name = _build_precomputed_estimate_query(request, probes)
    try:
        async with _optional_query_savepoint(session):
            est_row = (await session.execute(text(query_sql), param_by_name)).first()
    except sanic.exceptions.ServiceUnavailable:
        raise
    except Exception as error:
        if _is_missing_schema_object_error(error):
            return None
        raise
    if est_row is None:
        return None
    est_by_field = callbacks_by_name["row_to_dict"](est_row)
    peer_count = _to_int(est_by_field.get("est_peer_n")) or 0
    scope = str(est_by_field.get("geography_scope") or request.mode)
    rr_point = _to_float(est_by_field.get("est_rr_point"))
    if peer_count < min_peer_n_for_scope(scope) or rr_point is None or rr_point <= 0.0:
        return None
    return _format_precomputed_estimate_document(request, est_by_field, peer_count, rr_point, callbacks_by_name)


_V3_PROVIDER_SUMMARY_COLS = (
    "med_tot_benes",
    "med_tot_srvcs",
    "med_tot_allowed_amount",
    "med_tot_standardized_amount",
    "drug_tot_allowed_amount",
    "bene_avg_risk_score",
    "bene_avg_age",
    "bene_dual_count",
    "bene_age_lt65_count",
)


def _has_v3_provider_summary_cols(provider_by_field: dict[str, Any]) -> bool:
    return any(provider_by_field.get(col) is not None for col in _V3_PROVIDER_SUMMARY_COLS)


def _fallback_claims_metrics(
    provider_by_field: dict[str, Any],
    *,
    is_drug_only: bool = False,
) -> tuple[float | None, float | None, float | None]:
    """Compute claims cost/utilization fallback strictly when no v3.1 feature row exists."""
    if is_drug_only:
        return None, None, None
    has_v3_summary = _has_v3_provider_summary_cols(provider_by_field)
    med_benes = _to_float(provider_by_field.get("med_tot_benes"))
    eff_bene_n = (
        med_benes
        if med_benes is not None
        else (None if has_v3_summary else _to_float(provider_by_field.get("total_beneficiaries")))
    )
    med_allowed = _to_float(provider_by_field.get("med_tot_standardized_amount"))
    if med_allowed is None:
        med_allowed = _to_float(provider_by_field.get("med_tot_allowed_amount"))
    if med_allowed is None and not has_v3_summary:
        med_allowed = _to_float(provider_by_field.get("total_allowed_amount"))
    med_srvcs = _to_float(provider_by_field.get("med_tot_srvcs"))
    if med_srvcs is None and not has_v3_summary:
        med_srvcs = _to_float(provider_by_field.get("total_services"))
    cost_per_bene = (
        (med_allowed / eff_bene_n) if (med_allowed and med_allowed > 0 and eff_bene_n and eff_bene_n > 0) else None
    )
    util_rate = (med_srvcs / eff_bene_n) if (med_srvcs and med_srvcs > 0 and eff_bene_n and eff_bene_n > 0) else None
    raw_hcc = _to_float(provider_by_field.get("bene_avg_risk_score"))
    if raw_hcc is not None and raw_hcc > 0.0:
        hcc_clamped = min(max(raw_hcc, HCC_RISK_MIN), HCC_RISK_MAX)
        if cost_per_bene is not None:
            cost_per_bene = cost_per_bene / (hcc_clamped**HCC_COST_BETA)
        if util_rate is not None:
            util_rate = util_rate / (hcc_clamped**HCC_APPROP_BETA)
    return eff_bene_n, cost_per_bene, util_rate


def _fallback_cost_per_day(
    provider_by_field: dict[str, Any],
    *,
    is_drug_only: bool = False,
) -> float | None:
    if is_drug_only:
        return None
    has_v3_summary = _has_v3_provider_summary_cols(provider_by_field)
    med_allowed = _to_float(provider_by_field.get("med_tot_standardized_amount"))
    if med_allowed is None:
        med_allowed = _to_float(provider_by_field.get("med_tot_allowed_amount"))
    if med_allowed is None and not has_v3_summary:
        med_allowed = _to_float(provider_by_field.get("total_allowed_amount"))
    med_srvcs = _to_float(provider_by_field.get("med_tot_srvcs"))
    if med_srvcs is None and not has_v3_summary:
        med_srvcs = _to_float(provider_by_field.get("total_services"))
    if not (med_allowed and med_allowed > 0.0 and med_srvcs and med_srvcs > 0.0):
        return None
    cost_per_day = med_allowed / med_srvcs
    raw_hcc = _to_float(provider_by_field.get("bene_avg_risk_score"))
    if raw_hcc is not None and raw_hcc > 0.0:
        hcc_clamped = min(max(raw_hcc, HCC_RISK_MIN), HCC_RISK_MAX)
        cost_per_day = cost_per_day / (hcc_clamped**HCC_COST_BETA)
    return cost_per_day


def _resolve_observed_claims_metrics(
    provider_by_field: dict[str, Any],
    feature_map: dict[str, Any],
    *,
    is_drug_only: bool = False,
) -> tuple[float | None, float | None, float | None, float | None]:
    """Return authoritative feature-table claims metrics or HCC-damped provider fallback metrics."""
    if feature_map:
        return (
            _to_float(feature_map.get("effective_bene_n")),
            _to_float(feature_map.get("cost_med_per_bene")),
            _to_float(feature_map.get("cost_allowed_per_day")),
            _to_float(feature_map.get("utilization_day_rate")),
        )
    eff_bene_n, cost_per_bene, util_rate = _fallback_claims_metrics(provider_by_field, is_drug_only=is_drug_only)
    cost_per_day = _fallback_cost_per_day(provider_by_field, is_drug_only=is_drug_only)
    return eff_bene_n, cost_per_bene, cost_per_day, util_rate


def _observed_identity_fields(
    request: ObservedQualityRequest,
    provider_by_field: dict[str, Any],
    feature_map: dict[str, Any],
    callbacks_by_name: dict[str, Callable[..., Any]],
) -> dict[str, Any]:
    return {
        "npi": request.npi,
        "year": request.year,
        "state_key": str(feature_map.get("state") or provider_by_field.get("state") or "").strip().upper() or None,
        "zip5": str(feature_map.get("zip5") or provider_by_field.get("zip5") or "").strip()[:5] or None,
        "provider_class": _normalize_class(feature_map.get("provider_class")) or "unknown",
        "location_source": str(feature_map.get("location_source") or "").strip()
        or ("claims_pricing" if provider_by_field else "qpp_only"),
        "has_enrollment": bool(callbacks_by_name["as_bool"](feature_map.get("has_enrollment"))),
        "has_medicare_claims": (
            bool(callbacks_by_name["as_bool"](feature_map.get("has_medicare_claims")))
            if feature_map
            else bool(provider_by_field)
        ),
        "feature_specialty_key": callbacks_by_name["parse_specialty"](
            feature_map.get("specialty_key") or provider_by_field.get("provider_type")
        ),
        "feature_taxonomy_code": str(feature_map.get("taxonomy_code") or "").strip().upper() or None,
    }


_V3_FEATURE_METRIC_COLUMNS = (
    "cost_proc_oe",
    "cost_med_per_bene",
    "cost_allowed_per_day",
    "cost_matched_allowed_share",
    "cost_matched_service_share",
    "cost_summary_coverage",
    "utilization_day_rate",
    "utilization_raw_day_rate",
    "effective_bene_n",
    "bene_avg_risk_score",
    "facility_service_share",
    "dual_eligible_share",
)


def _has_v3_feature_metrics(feature_map: dict[str, Any]) -> bool:
    """Return True when a feature row holds populated v3.0 metrics rather than pre-v3 NULL defaults."""
    return bool(feature_map) and any(feature_map.get(col_name) is not None for col_name in _V3_FEATURE_METRIC_COLUMNS)


def _legacy_observed_claims_fallback(
    provider_by_field: dict[str, Any],
    feature_map: dict[str, Any],
    *,
    is_drug_only: bool = False,
) -> tuple[float | None, float | None, float | None]:
    """Resolve legacy claims evidence for pre-v3 years with legacy peer targets."""
    if _has_v3_feature_metrics(feature_map):
        return None, None, None
    fb_benes, fb_cost, fb_util = _fallback_claims_metrics(provider_by_field, is_drug_only=is_drug_only)
    legacy_cost = _to_float(feature_map.get("cost_adjusted"))
    legacy_util = _to_float(feature_map.get("utilization_adjusted"))
    return (
        fb_benes,
        legacy_cost if legacy_cost is not None else fb_cost,
        legacy_util if legacy_util is not None else fb_util,
    )


def _apply_v31_cost_day_flag(observed_map: dict[str, Any], has_v31_cost_day: bool) -> dict[str, Any]:
    observed_map["has_v31_cost_day_column"] = has_v31_cost_day
    if not has_v31_cost_day:
        observed_map["cost_allowed_per_day"] = None
        observed_map["cost_adjusted"] = observed_map.get("cost_med_per_bene")
    else:
        observed_map["cost_adjusted"] = observed_map.get("cost_allowed_per_day")
    return observed_map


def _v50_feature_org_fields(feature_map: dict[str, Any]) -> dict[str, Any]:
    return {
        "resolved_org_pac_id": feature_map.get("resolved_org_pac_id"),
        "resolved_aco_id": feature_map.get("resolved_aco_id"),
        "resolved_org_member_count": _to_int(feature_map.get("resolved_org_member_count")),
        "org_link_source": feature_map.get("org_link_source"),
        "is_prior_year_carry_forward": feature_map.get("is_prior_year_carry_forward"),
    }


def _assemble_observed_quality_map(
    request: ObservedQualityRequest,
    provider_by_field: dict[str, Any],
    feature_map: dict[str, Any],
    qpp_by_field: dict[str, Any],
    rx_totals: tuple[float, float],
    callbacks_by_name: dict[str, Callable[..., Any]],
    *,
    is_drug_only: bool = False,
    feature_table_available: bool = False,
) -> dict[str, Any]:
    """Assemble the normalized observed-quality dict from feature, claims, QPP, and Rx rows."""
    effective_bene_n, cost_med_per_bene, cost_allowed_per_day, utilization_day_rate = _resolve_observed_claims_metrics(
        provider_by_field, feature_map, is_drug_only=is_drug_only
    )
    has_v3_feature_metrics = _has_v3_feature_metrics(feature_map)
    has_v31_cost_day = "cost_allowed_per_day" in feature_map
    legacy_benes, legacy_cost_adjusted, legacy_utilization_adjusted = _legacy_observed_claims_fallback(
        provider_by_field, feature_map, is_drug_only=is_drug_only
    )
    qpp_spread = _to_float(qpp_by_field.get("quality_score_spread"))
    total_rx_claims, total_rx_beneficiaries = rx_totals
    return {
        **_observed_identity_fields(request, provider_by_field, feature_map, callbacks_by_name),
        "total_services": _to_float(provider_by_field.get("total_services")) or 0.0,
        "total_beneficiaries": _to_float(provider_by_field.get("total_beneficiaries")) or 0.0,
        "total_allowed_amount": _to_float(provider_by_field.get("total_allowed_amount")) or 0.0,
        "effective_bene_n": effective_bene_n,
        "cost_effective_bene_n": pooled_cost_bene_or_default(feature_map, effective_bene_n),
        "cost_proc_oe": _to_float(feature_map.get("cost_proc_oe")),
        "cost_matched_allowed_share": _to_float(feature_map.get("cost_matched_allowed_share")),
        "cost_matched_service_share": _to_float(feature_map.get("cost_matched_service_share")),
        "cost_med_per_bene": cost_med_per_bene,
        "cost_allowed_per_day": cost_allowed_per_day,
        "has_v31_cost_day_column": has_v31_cost_day,
        "has_v3_feature_row": has_v3_feature_metrics,
        "legacy_feature_row": bool(feature_map and not has_v3_feature_metrics),
        "feature_table_available": feature_table_available,
        "has_v3_provider_summary": _has_v3_provider_summary_cols(provider_by_field),
        "legacy_effective_bene_n": legacy_benes,
        "legacy_cost_adjusted": legacy_cost_adjusted,
        "legacy_utilization_adjusted": legacy_utilization_adjusted,
        "utilization_day_rate": utilization_day_rate,
        "total_rx_claims": total_rx_claims,
        "total_rx_beneficiaries": total_rx_beneficiaries,
        "utilization_adjusted": utilization_day_rate,
        "cost_adjusted": cost_allowed_per_day if has_v31_cost_day else cost_med_per_bene,
        "qpp_quality_score": qpp_by_field.get("quality_score"),
        "qpp_cost_score": qpp_by_field.get("cost_score"),
        "qpp_final_score": qpp_by_field.get("final_score"),
        "qpp_attribution_type": qpp_by_field.get("attribution_type"),
        "qpp_quality_spread": qpp_spread,
        "qpp_reporting_row_count": _to_int(qpp_by_field.get("reporting_row_count")),
        "qpp_org_pac_id": qpp_by_field.get("org_pac_id"),
        "qpp_org_member_count": _to_int(qpp_by_field.get("org_member_count")),
        **_v50_feature_org_fields(feature_map),
        "qpp_conflict_flag": bool(qpp_spread is not None and qpp_spread > QPP_CONFLICT_SPREAD_THRESHOLD),
        "rx_claim_rate": (total_rx_claims / total_rx_beneficiaries) if total_rx_beneficiaries > 0 else None,
    }


async def _load_table_columns_map(
    session,
    schema: str,
    table_names: tuple[str, ...],
    callbacks_by_name: dict[str, Callable[..., Any]],
) -> dict[str, set[str]]:
    rows = (
        await session.execute(
            text(
                "SELECT table_name, column_name FROM information_schema.columns "
                "WHERE table_schema = :schema AND table_name = ANY(:tables)"
            ),
            {"schema": schema, "tables": list(table_names)},
        )
    ).all()
    columns_by_table: dict[str, set[str]] = {name: set() for name in table_names}
    for row in rows:
        entry = callbacks_by_name["row_to_dict"](row)
        table_name = str(entry.get("table_name") or "")
        col_name = str(entry.get("column_name") or "")
        if table_name in columns_by_table and col_name:
            columns_by_table[table_name].add(col_name)
    return columns_by_table


def _build_location_non_drug_clause(loc_cols: set[str], has_proc_code: bool, non_drug_regex: str) -> str:
    if "reported_code" in loc_cols and has_proc_code:
        code_expr = (
            "COALESCE(NULLIF(UPPER(BTRIM(COALESCE(l.reported_code, ''))), ''),"
            " UPPER(BTRIM(COALESCE(pp.reported_code, ''))))"
        )
    elif "reported_code" in loc_cols:
        code_expr = "UPPER(BTRIM(COALESCE(l.reported_code, '')))"
    elif has_proc_code:
        code_expr = "UPPER(BTRIM(COALESCE(pp.reported_code, '')))"
    else:
        code_expr = ""
    if "drug_ind" in loc_cols and code_expr:
        return (
            f"UPPER(BTRIM(COALESCE(l.drug_ind, ''))) = 'N'"
            f" OR (NULLIF(BTRIM(COALESCE(l.drug_ind, '')), '') IS NULL AND {code_expr} !~ '{non_drug_regex}')"
        )
    if "drug_ind" in loc_cols:
        return "UPPER(BTRIM(COALESCE(l.drug_ind, ''))) <> 'Y'"
    return f"{code_expr} !~ '{non_drug_regex}'" if code_expr else ""


async def _query_drug_only_counts(
    session, sql_text: str, params_by_name: dict[str, Any], row_to_dict: Callable[..., Any]
) -> tuple[int, int]:
    counts_row = (await session.execute(text(sql_text), params_by_name)).first()
    if counts_row is None:
        return 0, 0
    counts_by_key = row_to_dict(counts_row)
    return _to_int(counts_by_key.get("drug_cnt")) or 0, _to_int(counts_by_key.get("non_drug_cnt")) or 0


async def _is_provider_drug_only_in_locations(
    session,
    request: ObservedQualityRequest,
    callbacks_by_name: dict[str, Callable[..., Any]],
) -> bool:
    """Detect drug-only legacy providers via location/procedure tables without triggering 42703 transaction aborts."""
    from db.models import PricingProviderProcedure, PricingProviderProcedureLocation
    from process.provider_quality_parts.cohort_sql_features import _NON_DRUG_FALLBACK_REGEX

    loc_table = PricingProviderProcedureLocation.__tablename__
    proc_table = PricingProviderProcedure.__tablename__
    cols_by_table = await _load_table_columns_map(session, request.schema, (loc_table, proc_table), callbacks_by_name)
    loc_cols, has_proc_code = cols_by_table[loc_table], "reported_code" in cols_by_table[proc_table]
    params_by_name = {"npi": request.npi, "year": request.year}
    if loc_cols:
        non_drug = _build_location_non_drug_clause(loc_cols, has_proc_code, _NON_DRUG_FALLBACK_REGEX)
        if non_drug:
            proc_join = (
                f"LEFT JOIN {request.schema}.{proc_table} pp"
                " ON pp.npi = l.npi AND pp.year = l.year AND pp.procedure_code = l.procedure_code"
                if has_proc_code
                else ""
            )
            loc_sql = (
                f"SELECT COUNT(*) FILTER (WHERE NOT ({non_drug}))::int AS drug_cnt,"
                f" COUNT(*) FILTER (WHERE ({non_drug}))::int AS non_drug_cnt"
                f" FROM {request.schema}.{loc_table} l {proc_join} WHERE l.npi = :npi AND l.year = :year"
            )
            drug_cnt, non_drug_cnt = await _query_drug_only_counts(
                session, loc_sql, params_by_name, callbacks_by_name["row_to_dict"]
            )
            if drug_cnt > 0 or non_drug_cnt > 0:
                return drug_cnt > 0 and non_drug_cnt == 0
    if not has_proc_code:
        return False
    pp_non_drug = f"UPPER(BTRIM(COALESCE(reported_code, ''))) !~ '{_NON_DRUG_FALLBACK_REGEX}'"
    proc_sql = (
        f"SELECT COUNT(*) FILTER (WHERE NOT ({pp_non_drug}))::int AS drug_cnt,"
        f" COUNT(*) FILTER (WHERE ({pp_non_drug}))::int AS non_drug_cnt"
        f" FROM {request.schema}.{proc_table} WHERE npi = :npi AND year = :year"
    )
    drug_cnt, non_drug_cnt = await _query_drug_only_counts(
        session, proc_sql, params_by_name, callbacks_by_name["row_to_dict"]
    )
    return drug_cnt > 0 and non_drug_cnt == 0


async def _has_v31_cost_day(session, schema: str, feature_table: str, year: int) -> bool:
    """Return True when feature_table has populated v3.1 per-day costs for year (bind-cached 60s/5s)."""
    cache_key = f"{schema}.{feature_table}:{year}"
    has_entry, cached_flag = bind_metadata_get(session, "pricing_v31_cost_day", cache_key)
    if has_entry:
        return bool(cached_flag)
    try:
        async with _optional_query_savepoint(session):
            exists_val = await session.execute(
                text(
                    f"SELECT EXISTS (SELECT 1 FROM {schema}.{feature_table} "
                    "WHERE year = :year AND cost_allowed_per_day IS NOT NULL LIMIT 1)"
                ),
                {"year": year},
            )
            has_populated = bool(exists_val.scalar())
    except sanic.exceptions.ServiceUnavailable:
        raise
    except Exception as error:
        if not _is_missing_schema_object_error(error):
            raise
        has_populated = False
    return bool(
        bind_metadata_set(
            session,
            "pricing_v31_cost_day",
            cache_key,
            has_populated,
            positive_ttl=60.0,
            negative_ttl=5.0,
            is_positive=has_populated,
        )
    )


async def _load_optional_feature_row(
    session,
    request: ObservedQualityRequest,
    callbacks_by_name: dict[str, Callable[..., Any]],
) -> tuple[bool, dict[str, Any] | None, bool]:
    feature_table_available = await callbacks_by_name["is_table_available"](session, request.feature_table)
    if not feature_table_available:
        return False, None, False
    try:
        async with _optional_query_savepoint(session):
            query_result = await session.execute(
                text(
                    f"SELECT * FROM {request.schema}.{request.feature_table} WHERE npi = :npi AND year = :year LIMIT 1"
                ),
                {"npi": request.npi, "year": request.year},
            )
            keys_fn = getattr(query_result, "keys", None)
            result_columns = set(keys_fn()) if callable(keys_fn) else set()
            feature_row = query_result.first()
        feature_dict = callbacks_by_name["row_to_dict"](feature_row) if feature_row is not None else None
        if isinstance(feature_dict, dict) and _to_float(feature_dict.get("cost_allowed_per_day")) is not None:
            has_v31_cost_day = True
        elif "cost_allowed_per_day" in result_columns:
            has_v31_cost_day = await _has_v31_cost_day(session, request.schema, request.feature_table, request.year)
        else:
            has_v31_cost_day = False
        return True, feature_dict, has_v31_cost_day
    except sanic.exceptions.ServiceUnavailable:
        raise
    except Exception as error:
        if not _is_missing_schema_object_error(error):
            raise
        return True, None, False


async def _load_optional_v50_admin_measures(
    session,
    request: ObservedQualityRequest,
    callbacks_by_name: dict[str, Callable[..., Any]],
) -> dict[str, dict[str, Any]]:
    """Load pre-shrunk v5.0 CMS ADMIN measures persisted by materialization (rolling-safe on pre-v5 schemas).

    Note: ``cost_admin_grp_v50`` is intentionally persisted only when the provider has a materialized
    individual anchor (zero-leak contract); live override scoring reuses persisted pre-shrunk rows
    without running live national CMS table scans.
    """
    if not await callbacks_by_name["is_table_available"](session, "pricing_provider_quality_measure"):
        return {}
    sql_text = (
        f"SELECT DISTINCT ON (measure_id) measure_id, domain, observed, target, "
        f"log_risk_ratio, log_variance, shrinkage_reliability, risk_ratio, "
        f"ci75_low, ci75_high, ci90_low, ci90_high, evidence_n, measure_peer_n, raw_cms_rate "
        f"FROM {request.schema}.pricing_provider_quality_measure "
        f"WHERE npi = :npi AND year = :year "
        f"  AND measure_id IN ('cost_admin_ec_v50', 'cost_admin_grp_v50', 'clin_ec_480_v50', 'clin_grp_admin_v50') "
        f"ORDER BY measure_id ASC, benchmark_mode ASC"
    )
    try:
        async with _optional_query_savepoint(session):
            query_result = await session.execute(text(sql_text), {"npi": request.npi, "year": request.year})
            raw_rows = query_result.all() if hasattr(query_result, "all") else list(query_result)
            measure_rows = [callbacks_by_name["row_to_dict"](row_entry) for row_entry in raw_rows]
    except sanic.exceptions.ServiceUnavailable:
        raise
    except Exception as error:
        if _is_missing_schema_object_error(error):
            return {}
        raise
    return {str(row_entry["measure_id"]): row_entry for row_entry in measure_rows if row_entry.get("measure_id")}


async def load_provider_quality_observed_v3(
    session,
    request: ObservedQualityRequest,
    callbacks_by_name: dict[str, Callable[..., Any]],
) -> dict[str, Any] | None:
    """Load observed v3.0 quality features, QPP metadata, and Rx presence for one provider."""
    from sqlalchemy import and_, literal_column, select

    provider_row = (
        await session.execute(
            select(literal_column("*"))
            .select_from(request.provider_table)
            .where(and_(request.provider_table.c.npi == request.npi, request.provider_table.c.year == request.year))
        )
    ).first()
    feature_table_available, feature_by_field, has_v31_cost_day = await _load_optional_feature_row(
        session, request, callbacks_by_name
    )
    qpp_by_field = await callbacks_by_name["load_qpp_scores"](session, npi=request.npi, year=request.year)
    v50_admin_measures = await _load_optional_v50_admin_measures(session, request, callbacks_by_name)
    if (
        provider_row is None
        and feature_by_field is None
        and qpp_by_field.get("quality_score") is None
        and qpp_by_field.get("cost_score") is None
        and not v50_admin_measures
    ):
        return None
    provider_by_field = callbacks_by_name["row_to_dict"](provider_row) if provider_row is not None else {}
    is_drug_only = (
        await _is_provider_drug_only_in_locations(session, request, callbacks_by_name)
        if not feature_by_field and provider_by_field and not _has_v3_provider_summary_cols(provider_by_field)
        else False
    )
    rx_totals = await callbacks_by_name["load_rx_totals"](session, npi=request.npi, year=request.year)
    observed_map = _assemble_observed_quality_map(
        request,
        provider_by_field,
        feature_by_field or {},
        qpp_by_field,
        rx_totals,
        callbacks_by_name,
        is_drug_only=is_drug_only,
        feature_table_available=feature_table_available,
    )
    if v50_admin_measures:
        observed_map["v50_admin_measures"] = v50_admin_measures
    return _apply_v31_cost_day_flag(observed_map, has_v31_cost_day)

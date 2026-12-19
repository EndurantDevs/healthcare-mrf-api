# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Pure split-pillar scoring math for Clinical Quality and Cost Efficiency (v4.0 with v3.2 compat)."""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from process.provider_quality_parts.scoring_math import (
    ESTIMATED_CONFIDENCE_CAP,
    GROUP_CLINICAL_CONFIDENCE_CAP_V50,
    LOW_TIER_RR_MIN,
    MIN_TIER_CONFIDENCE,
    MODEL_VERSION_UNSUPPORTED,
    Z_90,
    compute_confidence_v3,
    confidence_band_from_score,
    cost_level_from_rr,
    evaluate_tier_v3,
    is_low_qpp_high_tier_vetoed,
    is_supported_model_version,
    is_v4_model_version,
    is_v41_model_version,
    logistic_score_from_rr,
    resolve_scoring_kernel,
    round_half_up_2,
)

SPLIT_MODEL_VERSION_V3 = "v3.2"
SPLIT_MODEL_VERSION_V4 = "v4.0"
SPLIT_MODEL_VERSION_V41 = "v4.1"
SPLIT_MODEL_VERSION_V50 = "v5.0"
SPLIT_MODEL_VERSION = SPLIT_MODEL_VERSION_V50

MEDICARE_COST_BENCHMARK_METHOD_V3 = "medicare_cost_domain"
MEDICARE_COST_BENCHMARK_METHOD_V4 = "medicare_peer_standardized_cost"

CLINICAL_APPROP_WEIGHT = 0.5
CLINICAL_APPROP_VAR_WEIGHT = CLINICAL_APPROP_WEIGHT * CLINICAL_APPROP_WEIGHT
CLINICAL_COVERAGE_FULL = 100.0
CLINICAL_COVERAGE_BOTH = CLINICAL_COVERAGE_FULL
CLINICAL_COVERAGE_EFF_ONLY = round_half_up_2(200.0 / 3.0)
CLINICAL_COVERAGE_APP_ONLY = round_half_up_2(100.0 / 3.0)
CLINICAL_APP_ONLY_LOW_APP_RR_MIN = 1.50
CLINICAL_APP_ONLY_LOW_CI90_LOW_MIN = 1.15
CLINICAL_SAFETY_CAP_APP_RR_MIN = 1.50
CLINICAL_SAFETY_CAP_CI90_LOW_MIN = 1.15
CLINICAL_SAFETY_CAP_APP_RR_MIN_V41 = 2.00
CLINICAL_SAFETY_CAP_CI90_LOW_MIN_V41 = 1.50


def split_version_for_model_version(model_version: Any) -> str:
    """Resolve canonical split-pillar model_version matching the active score generation."""
    if model_version is None or not str(model_version).strip():
        return SPLIT_MODEL_VERSION
    kernel = resolve_scoring_kernel(model_version)
    if kernel == "v5.0":
        return SPLIT_MODEL_VERSION_V50
    if kernel == "v4.1":
        return SPLIT_MODEL_VERSION_V41
    if kernel == "v4.0":
        return SPLIT_MODEL_VERSION_V4
    if kernel == "v3.1":
        return SPLIT_MODEL_VERSION_V3
    return MODEL_VERSION_UNSUPPORTED


CARE_COMPARE_STAR_MIN = 1.0
CARE_COMPARE_STAR_MAX = 5.0
CARE_COMPARE_STAR_HIGH_MIN = 4.0
CARE_COMPARE_STAR_LOW_MAX = 2.0
CARE_COMPARE_OUTCOME_MIN_FAMILIES = 2
CARE_COMPARE_OUTCOME_PRIOR_K = 2.0
CARE_COMPARE_OUTCOME_HIGH_SCORE_MIN = 70.0
CARE_COMPARE_OUTCOME_LOW_SCORE_MAX = 30.0
CARE_COMPARE_VETO_MIN_WORSE = 2
CARE_COMPARE_DISCORDANCE_MIN_BETTER = 2

_VALID_PERFORMANCE_TIERS = frozenset({"better", "same", "worse"})
_DIALYSIS_FAMILY_BY_MEASURE: dict[str, str] = {
    "DFC_ED30": "dialysis_ed",
    "DFC_SEDR": "dialysis_ed",
    "DFC_SMR": "dialysis_mortality",
    "DFC_SHR": "dialysis_hospitalization",
    "DFC_SRR": "dialysis_readmission",
    "DFC_SIR": "dialysis_infection",
    "DFC_FISTULA": "dialysis_fistula",
    "DFC_FYSWR": "dialysis_waitlist",
    "DFC_STRR": "dialysis_transfusion",
}
_HOSPITAL_UNPLANNED_FAMILY_BY_MEASURE: dict[str, str] = {
    "OP_32": "hospital_outpatient_colonoscopy",
    "OP_35_ADM": "hospital_chemo_unplanned",
    "OP_35_ED": "hospital_chemo_unplanned",
    "OP_36": "hospital_outpatient_surgery_unplanned",
}


def _finite_float(raw_value: Any) -> float | None:
    if raw_value is None or isinstance(raw_value, bool):
        return None
    try:
        parsed = float(raw_value)
    except TypeError, ValueError:
        return None
    return parsed if math.isfinite(parsed) else None


_MAX_EXP_ARG = 50.0


def _safe_exp(log_value: float) -> float:
    return math.exp(max(-_MAX_EXP_ARG, min(_MAX_EXP_ARG, log_value)))


def is_valid_domain_stats(
    domain_row: Mapping[str, Any] | None,
    *,
    require_non_negative_log_rr: bool = False,
) -> bool:
    """Return True when a domain row carries finite log_risk_ratio and strictly positive log_variance."""
    if not isinstance(domain_row, Mapping):
        return False
    log_rr = _finite_float(domain_row.get("log_risk_ratio"))
    log_var = _finite_float(domain_row.get("log_variance"))
    if log_rr is None or log_var is None or log_var <= 0.0:
        return False
    if require_non_negative_log_rr and log_rr < 0.0:
        return False
    return True


def _domain_reliability(domain_row: Mapping[str, Any]) -> float:
    rel = _finite_float(domain_row.get("shrinkage_reliability"))
    if rel is None:
        return 0.0
    return max(0.0, min(1.0, rel))


def _ci_bounds(log_rr: float, se: float) -> tuple[float, float]:
    return _safe_exp(log_rr - Z_90 * se), _safe_exp(log_rr + Z_90 * se)


def format_utilization_screen(approp_domain: Mapping[str, Any] | None) -> dict[str, Any] | None:
    """Format Part B appropriateness as secondary utilization-screen metadata without blending."""
    if not isinstance(approp_domain, Mapping):
        return None
    rr = _finite_float(approp_domain.get("risk_ratio"))
    if rr is None:
        rr = _finite_float(approp_domain.get("risk_ratio_point"))
    if rr is None or rr <= 0.0:
        return None
    score = _finite_float(approp_domain.get("score_0_100"))
    if score is None:
        score = logistic_score_from_rr(rr)
    return {
        "risk_ratio_point": rr,
        "score_0_100": score,
        "evidence_n": _finite_float(approp_domain.get("evidence_n")),
    }


_UNAVAILABLE_CLINICAL_NULL_FIELDS: dict[str, Any] = {
    "score_0_100": None,
    "tier": None,
    "borderline_status": None,
    "confidence_0_100": None,
    "confidence_band": None,
    "risk_ratio_point": None,
    "ci_90": None,
    "low_qpp_veto": None,
}


def unavailable_clinical_quality(
    *,
    reasons: Sequence[str] = (),
    facility: dict[str, Any] | None = None,
    facilities: Sequence[dict[str, Any]] = (),
    utilization_screen: dict[str, Any] | None = None,
    source: str = "unavailable",
    basis: str | None = None,
    coverage_0_100: float | None = None,
    split_version: str = SPLIT_MODEL_VERSION,
) -> dict[str, Any]:
    """Return a canonical unavailable or unresolved clinical_quality object."""
    return {
        "model_version": split_version,
        "source": source,
        "basis": basis,
        **_UNAVAILABLE_CLINICAL_NULL_FIELDS,
        "data_coverage_0_100": coverage_0_100,
        "facility": facility,
        "facilities": list(facilities),
        "utilization_screen": utilization_screen,
        "reasons": list(reasons),
    }


def _is_utilization_safety_cap_triggered(
    approp_domain: Mapping[str, Any] | None,
    *,
    split_version: str = SPLIT_MODEL_VERSION,
) -> bool:
    """Return True when high-precision excess utilization warrants capping high clinical_quality tier."""
    if not is_valid_domain_stats(approp_domain, require_non_negative_log_rr=True):
        return False
    assert approp_domain is not None
    la = float(approp_domain["log_risk_ratio"])
    va = max(float(approp_domain["log_variance"]), 1e-9)
    ra = _domain_reliability(approp_domain)
    app_se = math.sqrt(va)
    app_rr = _safe_exp(la)
    app_ci90_low = _safe_exp(la - Z_90 * app_se)
    app_conf = compute_confidence_v3(app_se, ra, 1.0)
    use_v41_cap = is_v41_model_version(split_version)
    rr_min = CLINICAL_SAFETY_CAP_APP_RR_MIN_V41 if use_v41_cap else CLINICAL_SAFETY_CAP_APP_RR_MIN
    ci90_min = CLINICAL_SAFETY_CAP_CI90_LOW_MIN_V41 if use_v41_cap else CLINICAL_SAFETY_CAP_CI90_LOW_MIN
    return app_rr >= rr_min and app_ci90_low >= ci90_min and app_conf >= MIN_TIER_CONFIDENCE


@dataclass(frozen=True)
class ClinicalOutcomeOptions:
    """Optional v5.0 clinical outcome overrides (basis, attribution scope, group fallback, veto flag)."""

    basis_override: str | None = None
    attribution_scope: str | None = None
    group_clinical_measure: Mapping[str, Any] | None = None
    allow_qpp_veto: bool = True


def _clinician_v4_qpp_payload(
    eff_domain: Mapping[str, Any],
    approp_domain: Mapping[str, Any] | None,
    *,
    utilization_screen: dict[str, Any] | None,
    qpp_observed: Any,
    qpp_target: Any,
    reasons: list[str],
    split_version: str,
    options: ClinicalOutcomeOptions | None = None,
) -> dict[str, Any]:
    opts = options or ClinicalOutcomeOptions()
    le = float(eff_domain["log_risk_ratio"])
    ve = max(float(eff_domain["log_variance"]), 1e-9)
    re_val = _domain_reliability(eff_domain)
    se = math.sqrt(ve)
    rr = _safe_exp(le)
    ci90_low, ci90_high = _ci_bounds(le, se)
    conf = compute_confidence_v3(se, re_val, 1.0)
    is_low_qpp_vetoed = is_low_qpp_high_tier_vetoed(qpp_observed, qpp_target) if opts.allow_qpp_veto else False
    tier_info = evaluate_tier_v3(rr, ci90_low, ci90_high, conf, low_qpp_veto=is_low_qpp_vetoed)
    tier = tier_info["tier"] if conf >= MIN_TIER_CONFIDENCE else None
    is_borderline = bool(tier_info["borderline_status"])
    if conf < MIN_TIER_CONFIDENCE and "insufficient_confidence" not in reasons:
        reasons.append("insufficient_confidence")
    if tier == "high" and _is_utilization_safety_cap_triggered(approp_domain, split_version=split_version):
        tier = "acceptable"
        is_borderline = True
        if "utilization_safety_cap" not in reasons:
            reasons.append("utilization_safety_cap")
    card_map: dict[str, Any] = {
        "model_version": split_version,
        "source": "clinician",
        "basis": opts.basis_override or "effectiveness_only",
        "score_0_100": logistic_score_from_rr(rr),
        "tier": tier,
        "borderline_status": is_borderline,
        "confidence_0_100": conf,
        "confidence_band": confidence_band_from_score(conf),
        "data_coverage_0_100": CLINICAL_COVERAGE_FULL,
        "risk_ratio_point": rr,
        "ci_90": {"low": ci90_low, "high": ci90_high},
        "low_qpp_veto": is_low_qpp_vetoed,
        "facility": None,
        "facilities": [],
        "utilization_screen": utilization_screen,
        "reasons": reasons,
    }
    if opts.attribution_scope is not None:
        card_map["attribution_scope"] = opts.attribution_scope
    return card_map


def compute_group_clinical_outcomes_v50(
    group_measure: Mapping[str, Any],
    *,
    utilization_screen: dict[str, Any] | None = None,
    extra_reasons: Sequence[str] = (),
    split_version: str = SPLIT_MODEL_VERSION_V50,
) -> dict[str, Any]:
    """Build v5.0 group-only clinical outcomes payload (strictly tier=None, confidence < 55.0)."""
    reasons = [str(reason) for reason in extra_reasons if reason]
    if "group_practice_clinical_outcomes_only" not in reasons:
        reasons.append("group_practice_clinical_outcomes_only")
    le = float(group_measure["log_risk_ratio"])
    ve = max(float(group_measure["log_variance"]), 1e-9)
    rel = _domain_reliability(group_measure)
    se = math.sqrt(ve)
    rr = _safe_exp(le)
    ci90_low, ci90_high = _ci_bounds(le, se)
    raw_conf = compute_confidence_v3(se, rel, 1.0)
    capped_conf = round_half_up_2(min(raw_conf, GROUP_CLINICAL_CONFIDENCE_CAP_V50))
    card_map: dict[str, Any] = {
        "model_version": split_version,
        "source": "clinician",
        "basis": "group_clinical_outcomes",
        "attribution_scope": "group_practice",
        "score_0_100": logistic_score_from_rr(rr),
        "tier": None,
        "borderline_status": False,
        "confidence_0_100": capped_conf,
        "confidence_band": confidence_band_from_score(capped_conf),
        "data_coverage_0_100": CLINICAL_COVERAGE_EFF_ONLY,
        "risk_ratio_point": rr,
        "ci_90": {"low": ci90_low, "high": ci90_high},
        "low_qpp_veto": False,
        "facility": None,
        "facilities": [],
        "utilization_screen": utilization_screen,
        "reasons": reasons,
    }
    raw_rate = _finite_float(group_measure.get("raw_cms_rate"))
    adj_rate = _finite_float(group_measure.get("observed"))
    if raw_rate is not None:
        card_map["raw_cms_rate"] = raw_rate
    if adj_rate is not None:
        card_map["adjusted_cms_rate"] = adj_rate
    return card_map


def _clinician_app_only_payload(
    approp_domain: Mapping[str, Any],
    reasons: list[str],
    *,
    split_version: str = SPLIT_MODEL_VERSION_V3,
) -> dict[str, Any]:
    la = float(approp_domain["log_risk_ratio"])
    va = float(approp_domain["log_variance"])
    ra = _domain_reliability(approp_domain)
    log_rr = CLINICAL_APPROP_WEIGHT * la
    log_var = max(CLINICAL_APPROP_VAR_WEIGHT * va, 1e-9)
    se = math.sqrt(log_var)
    rr = _safe_exp(log_rr)
    ci90_low, ci90_high = _ci_bounds(log_rr, se)
    conf = compute_confidence_v3(se, ra, 1.0)
    app_rr = _safe_exp(la)
    is_low = (
        conf >= MIN_TIER_CONFIDENCE
        and app_rr >= CLINICAL_APP_ONLY_LOW_APP_RR_MIN
        and ci90_low >= CLINICAL_APP_ONLY_LOW_CI90_LOW_MIN
    )
    tier = "low" if is_low else None
    if conf < MIN_TIER_CONFIDENCE and "insufficient_confidence" not in reasons:
        reasons.append("insufficient_confidence")
    is_borderline = (not is_low) and (
        app_rr >= CLINICAL_APP_ONLY_LOW_APP_RR_MIN or (rr >= LOW_TIER_RR_MIN and ci90_low > 1.0)
    )
    return {
        "model_version": split_version,
        "source": "clinician",
        "basis": "appropriateness_only",
        "score_0_100": logistic_score_from_rr(rr),
        "tier": tier,
        "borderline_status": is_borderline,
        "confidence_0_100": conf,
        "confidence_band": confidence_band_from_score(conf),
        "data_coverage_0_100": CLINICAL_COVERAGE_APP_ONLY,
        "risk_ratio_point": rr,
        "ci_90": {"low": ci90_low, "high": ci90_high},
        "low_qpp_veto": False,
        "facility": None,
        "facilities": [],
        "utilization_screen": None,
        "reasons": reasons,
    }


def _clinician_with_eff_payload(
    eff_domain: Mapping[str, Any],
    approp_domain: Mapping[str, Any] | None,
    *,
    qpp_observed: Any,
    qpp_target: Any,
    reasons: list[str],
    split_version: str = SPLIT_MODEL_VERSION_V3,
) -> dict[str, Any]:
    le = float(eff_domain["log_risk_ratio"])
    ve = float(eff_domain["log_variance"])
    re_val = _domain_reliability(eff_domain)
    if approp_domain is not None:
        la = float(approp_domain["log_risk_ratio"])
        va = float(approp_domain["log_variance"])
        ra = _domain_reliability(approp_domain)
        log_rr = le + CLINICAL_APPROP_WEIGHT * la
        log_var = max(ve + CLINICAL_APPROP_VAR_WEIGHT * va, 1e-9)
        rel = (re_val + CLINICAL_APPROP_WEIGHT * ra) / (1.0 + CLINICAL_APPROP_WEIGHT)
        coverage = CLINICAL_COVERAGE_BOTH
        basis = "effectiveness_and_appropriateness"
    else:
        log_rr = le
        log_var = max(ve, 1e-9)
        rel = re_val
        coverage = CLINICAL_COVERAGE_EFF_ONLY
        basis = "effectiveness_only"

    se = math.sqrt(log_var)
    rr = _safe_exp(log_rr)
    ci90_low, ci90_high = _ci_bounds(log_rr, se)
    conf = compute_confidence_v3(se, rel, 1.0)
    is_low_qpp_vetoed = is_low_qpp_high_tier_vetoed(qpp_observed, qpp_target)
    tier_info = evaluate_tier_v3(rr, ci90_low, ci90_high, conf, low_qpp_veto=is_low_qpp_vetoed)
    tier = tier_info["tier"] if conf >= MIN_TIER_CONFIDENCE else None
    if conf < MIN_TIER_CONFIDENCE and "insufficient_confidence" not in reasons:
        reasons.append("insufficient_confidence")
    return {
        "model_version": split_version,
        "source": "clinician",
        "basis": basis,
        "score_0_100": logistic_score_from_rr(rr),
        "tier": tier,
        "borderline_status": bool(tier_info["borderline_status"]),
        "confidence_0_100": conf,
        "confidence_band": confidence_band_from_score(conf),
        "data_coverage_0_100": coverage,
        "risk_ratio_point": rr,
        "ci_90": {"low": ci90_low, "high": ci90_high},
        "low_qpp_veto": is_low_qpp_vetoed,
        "facility": None,
        "facilities": [],
        "utilization_screen": None,
        "reasons": reasons,
    }


def _clinician_v4_clinical_quality(
    eff_row: Mapping[str, Any] | None,
    app_row: Mapping[str, Any] | None,
    appropriateness_domain: Mapping[str, Any] | None,
    *,
    qpp_observed: Any,
    qpp_target: Any,
    reasons: list[str],
    split_version: str,
    options: ClinicalOutcomeOptions | None = None,
) -> dict[str, Any]:
    """Compute v4/v5 clinician Clinical Quality payload with strict group-outcomes isolation."""
    opts = options or ClinicalOutcomeOptions()
    utilization_screen = format_utilization_screen(appropriateness_domain)
    if eff_row is not None and opts.basis_override == "clinical_outcomes":
        indiv_opts = ClinicalOutcomeOptions(
            basis_override="clinical_outcomes",
            attribution_scope=opts.attribution_scope or "individual",
            allow_qpp_veto=False,
        )
        return _clinician_v4_qpp_payload(
            eff_row,
            app_row,
            utilization_screen=utilization_screen,
            qpp_observed=None,
            qpp_target=None,
            reasons=reasons,
            split_version=split_version,
            options=indiv_opts,
        )
    obs_num, tgt_num = _finite_float(qpp_observed), _finite_float(qpp_target)
    if eff_row is not None and (obs_num is None or tgt_num is None or tgt_num <= 0.0):
        eff_row = None
        missing_reason = "degenerate_qpp_target" if (tgt_num is not None and tgt_num <= 0.0) else "missing_qpp_target"
        if missing_reason not in reasons:
            reasons.append(missing_reason)
    if eff_row is not None:
        return _clinician_v4_qpp_payload(
            eff_row,
            app_row,
            utilization_screen=utilization_screen,
            qpp_observed=obs_num,
            qpp_target=tgt_num,
            reasons=reasons,
            split_version=split_version,
            options=opts,
        )
    if is_valid_domain_stats(opts.group_clinical_measure):
        assert opts.group_clinical_measure is not None
        return compute_group_clinical_outcomes_v50(
            opts.group_clinical_measure,
            utilization_screen=utilization_screen,
            extra_reasons=reasons,
            split_version=split_version,
        )
    if not reasons:
        reasons.append("no_qpp_clinical_quality_data")
    return unavailable_clinical_quality(
        reasons=reasons, utilization_screen=utilization_screen, coverage_0_100=0.0, split_version=split_version
    )


def compute_clinician_clinical_quality(
    effectiveness_domain: Mapping[str, Any] | None,
    appropriateness_domain: Mapping[str, Any] | None,
    *,
    qpp_observed: Any = None,
    qpp_target: Any = None,
    extra_reasons: Sequence[str] = (),
    split_version: str = SPLIT_MODEL_VERSION,
    options: ClinicalOutcomeOptions | None = None,
) -> dict[str, Any]:
    """Compute independent clinician Clinical Quality (v4/v5 QPP+outcomes or v3.2 compat; fail-closed on unknown)."""
    opts = options or ClinicalOutcomeOptions()
    reasons = [str(reason) for reason in extra_reasons if reason]
    if not is_supported_model_version(split_version):
        if "unsupported_model_version" not in reasons:
            reasons.append("unsupported_model_version")
        return unavailable_clinical_quality(reasons=reasons, split_version=split_version)
    eff_row = effectiveness_domain if is_valid_domain_stats(effectiveness_domain) else None
    app_row = (
        appropriateness_domain
        if is_valid_domain_stats(appropriateness_domain, require_non_negative_log_rr=True)
        else None
    )
    eff_obs = qpp_observed if qpp_observed is not None else (eff_row.get("observed") if eff_row else None)
    eff_tgt = qpp_target if qpp_target is not None else (eff_row.get("target") if eff_row else None)
    tgt_num = _finite_float(eff_tgt)
    if eff_row is not None and opts.basis_override != "clinical_outcomes" and tgt_num is not None and tgt_num <= 0.0:
        eff_row = None
        if "degenerate_qpp_target" not in reasons:
            reasons.append("degenerate_qpp_target")
    if is_v4_model_version(split_version):
        return _clinician_v4_clinical_quality(
            eff_row,
            app_row,
            appropriateness_domain,
            qpp_observed=eff_obs,
            qpp_target=eff_tgt,
            reasons=reasons,
            split_version=split_version,
            options=opts,
        )
    if eff_row is not None:
        return _clinician_with_eff_payload(
            eff_row,
            app_row,
            qpp_observed=eff_obs,
            qpp_target=eff_tgt,
            reasons=reasons,
            split_version=split_version,
        )
    if app_row is not None:
        return _clinician_app_only_payload(app_row, reasons, split_version=split_version)
    if not reasons:
        reasons.append("no_clinical_quality_evidence")
    return unavailable_clinical_quality(reasons=reasons, split_version=split_version)


def care_compare_measure_family(
    facility_type: str | None,
    measure_domain: str | None,
    measure_id: str | None,
) -> str | None:
    """Map a benchmarked Care Compare clinical outcome measure to its non-overlapping clinical family."""
    ftype = str(facility_type or "").strip().lower()
    domain = str(measure_domain or "").strip().lower()
    mid = str(measure_id or "").strip().upper()
    if not ftype or not domain or not mid:
        return None
    if ftype == "hospital":
        if domain == "complications_deaths":
            if mid.startswith("PSI_"):
                return "hospital_patient_safety"
            if mid == "ISCMR":
                return "hospital_mortality_readmission"
            return f"hospital_cd:{mid.lower()}"
        if domain == "unplanned_visits":
            return _HOSPITAL_UNPLANNED_FAMILY_BY_MEASURE.get(mid, f"hospital_uv:{mid.lower()}")
        return None
    if ftype == "asc" and domain == "asc_quality":
        return f"asc:{mid}"
    if ftype == "dialysis" and domain == "dialysis_outcomes":
        return _DIALYSIS_FAMILY_BY_MEASURE.get(mid, f"dialysis:{mid}")
    if ftype == "home_health" and domain == "home_health_outcomes":
        return f"home_health:{mid}"
    return None


def _deduplicate_clinical_measures(
    facility_type: str,
    measures: Sequence[Mapping[str, Any]],
) -> list[tuple[str, str]]:
    """Return deduplicated (family, performance_tier) pairs over eligible clinical outcome rows."""
    best_by_measure: dict[tuple[str, str], tuple[tuple[int, str], str, str]] = {}
    for row in measures:
        tier = str(row.get("performance_tier") or "").strip().lower()
        if tier not in _VALID_PERFORMANCE_TIERS:
            continue
        domain = str(row.get("measure_domain") or "").strip().lower()
        mid = str(row.get("measure_id") or "").strip().upper()
        family = care_compare_measure_family(facility_type, domain, mid)
        if family is None:
            continue
        raw_year = row.get("reporting_year")
        year_key = int(raw_year) if isinstance(raw_year, (int, float)) and not isinstance(raw_year, bool) else -1
        end_key = str(row.get("end_date") or "")
        rank_key = (year_key, end_key)
        measure_key = (domain, mid)
        existing = best_by_measure.get(measure_key)
        if existing is None or rank_key >= existing[0]:
            best_by_measure[measure_key] = (rank_key, family, tier)
    return [(entry[1], entry[2]) for entry in best_by_measure.values()]


def summarize_care_compare_outcomes(
    facility_type: str,
    measures: Sequence[Mapping[str, Any]],
) -> dict[str, Any]:
    """Summarize deduplicated eligible clinical outcomes into family directions and counts."""
    deduped = _deduplicate_clinical_measures(facility_type, measures)
    counts_by_tier = {"better": 0, "same": 0, "worse": 0}
    scores_by_family: dict[str, list[float]] = {}
    direction_map = {"better": 1.0, "same": 0.0, "worse": -1.0}
    for family, tier in deduped:
        counts_by_tier[tier] += 1
        scores_by_family.setdefault(family, []).append(direction_map[tier])
    family_directions = [sum(vals) / len(vals) for vals in scores_by_family.values()]
    families_better = sum(1 for direction in family_directions if direction > 0.0)
    families_worse = sum(1 for direction in family_directions if direction < 0.0)
    return {
        "measures_better": counts_by_tier["better"],
        "measures_same": counts_by_tier["same"],
        "measures_worse": counts_by_tier["worse"],
        "eligible_family_count": len(family_directions),
        "families_better": families_better,
        "families_worse": families_worse,
        "family_directions": family_directions,
    }


def format_care_compare_facility_summary(
    facility_row: Mapping[str, Any],
    *,
    outcome_summary: Mapping[str, Any] | None = None,
    rating_basis: str | None = None,
) -> dict[str, Any]:
    """Serialize one Care Compare facility record into the canonical split-pillar summary shape."""
    stars = _finite_float(facility_row.get("overall_star_rating"))
    if stars is not None and not (CARE_COMPARE_STAR_MIN <= stars <= CARE_COMPARE_STAR_MAX):
        stars = None
    link_conf = _finite_float(facility_row.get("match_confidence"))
    if outcome_summary is not None:
        better = int(outcome_summary.get("measures_better") or 0)
        same = int(outcome_summary.get("measures_same") or 0)
        worse = int(outcome_summary.get("measures_worse") or 0)
        fam_count = int(outcome_summary.get("eligible_family_count") or 0)
    else:
        better = int(facility_row.get("measures_better") or 0)
        same = int(facility_row.get("measures_same") or 0)
        worse = int(facility_row.get("measures_worse") or 0)
        fam_count = 0
    return {
        "facility_type": str(facility_row.get("facility_type") or "").strip().lower() or None,
        "medicare_ccn": str(facility_row.get("medicare_ccn") or "").strip() or None,
        "facility_name": str(facility_row.get("facility_name") or "").strip() or None,
        "overall_star_rating": stars,
        "rating_basis": rating_basis,
        "measures_better": better,
        "measures_same": same,
        "measures_worse": worse,
        "eligible_family_count": fam_count,
        "link_method": str(facility_row.get("match_method") or "").strip() or None,
        "link_confidence": link_conf,
        "source_modified": str(facility_row.get("source_modified") or "").strip() or None,
    }


def _score_starred_facility(
    stars: float,
    outcome_summary: Mapping[str, Any],
) -> tuple[float, str, bool | None, list[str]]:
    score = round_half_up_2(max(0.0, min(100.0, 20.0 * (stars - 0.5))))
    if stars >= CARE_COMPARE_STAR_HIGH_MIN:
        tier = "high"
    elif stars <= CARE_COMPARE_STAR_LOW_MAX:
        tier = "low"
    else:
        tier = "acceptable"

    families_better = int(outcome_summary.get("families_better") or 0)
    families_worse = int(outcome_summary.get("families_worse") or 0)
    is_borderline = False
    reasons: list[str] = []
    if tier == "high" and families_worse >= CARE_COMPARE_VETO_MIN_WORSE and families_worse > families_better:
        tier = "acceptable"
        is_borderline = True
        reasons.append("outcome_safety_cap")
    elif tier == "low" and families_better >= CARE_COMPARE_DISCORDANCE_MIN_BETTER and families_better > families_worse:
        reasons.append("outcome_discordance")
    return score, tier, is_borderline, reasons


def _score_starless_facility(
    outcome_summary: Mapping[str, Any],
) -> tuple[float | None, str | None, bool | None, list[str]]:
    family_directions: list[float] = list(outcome_summary.get("family_directions") or [])
    family_count = len(family_directions)
    if family_count == 0:
        return None, None, None, ["no_care_compare_rating_or_outcomes"]
    score = round_half_up_2(
        max(0.0, min(100.0, 50.0 + 40.0 * (sum(family_directions) / (family_count + CARE_COMPARE_OUTCOME_PRIOR_K))))
    )
    if family_count < CARE_COMPARE_OUTCOME_MIN_FAMILIES:
        return score, None, None, ["insufficient_outcome_families"]
    pos_count = sum(1 for direction in family_directions if direction > 0.0)
    neg_count = sum(1 for direction in family_directions if direction < 0.0)
    if score >= CARE_COMPARE_OUTCOME_HIGH_SCORE_MIN and pos_count >= 2 and neg_count == 0:
        return score, "high", False, []
    if score <= CARE_COMPARE_OUTCOME_LOW_SCORE_MAX and neg_count >= 2:
        return score, "low", pos_count > 0, []
    is_borderline = (
        (pos_count > 0 and neg_count > 0) or (pos_count >= 2 and neg_count == 0) or (neg_count >= 2 and pos_count == 0)
    )
    return score, "acceptable", is_borderline, []


def _multi_facility_clinical_quality(
    linked_facilities: Sequence[Mapping[str, Any]],
    measures_by_ccn: Mapping[tuple[str, str], Sequence[Mapping[str, Any]]] | None,
    utilization_screen: dict[str, Any] | None,
    *,
    split_version: str = SPLIT_MODEL_VERSION,
) -> dict[str, Any]:
    summaries: list[dict[str, Any]] = []
    for facility_entry in linked_facilities:
        ftype = str(facility_entry.get("facility_type") or "").strip().lower()
        ccn = str(facility_entry.get("medicare_ccn") or "").strip()
        stars = _finite_float(facility_entry.get("overall_star_rating"))
        has_valid_stars = stars is not None and CARE_COMPARE_STAR_MIN <= stars <= CARE_COMPARE_STAR_MAX
        outcome_summary = (
            summarize_care_compare_outcomes(ftype, (measures_by_ccn or {}).get((ftype, ccn), ()))
            if measures_by_ccn is not None
            else None
        )
        if has_valid_stars:
            basis: str | None = "overall_stars"
        elif outcome_summary is not None and outcome_summary["eligible_family_count"] > 0:
            basis = "outcomes_only"
        else:
            basis = None
        summaries.append(
            format_care_compare_facility_summary(
                facility_entry,
                outcome_summary=outcome_summary,
                rating_basis=basis,
            )
        )
    return unavailable_clinical_quality(
        source="cms_care_compare",
        basis="multiple_facilities",
        facilities=summaries,
        utilization_screen=utilization_screen,
        reasons=["ambiguous_facility"],
        split_version=split_version,
    )


def _single_facility_care_compare_payload(
    facility_row: Mapping[str, Any],
    measures_by_ccn: Mapping[tuple[str, str], Sequence[Mapping[str, Any]]] | None,
    utilization_screen: dict[str, Any] | None,
    split_version: str,
) -> dict[str, Any]:
    ftype = str(facility_row.get("facility_type") or "").strip().lower()
    ccn = str(facility_row.get("medicare_ccn") or "").strip()
    outcome_summary = summarize_care_compare_outcomes(ftype, (measures_by_ccn or {}).get((ftype, ccn), ()))
    stars = _finite_float(facility_row.get("overall_star_rating"))
    if stars is not None and CARE_COMPARE_STAR_MIN <= stars <= CARE_COMPARE_STAR_MAX:
        score, tier, is_borderline, reasons = _score_starred_facility(stars, outcome_summary)
        rating_basis: str | None = "overall_stars"
        clinical_source = "cms_care_compare"
    else:
        score, tier, is_borderline, reasons = _score_starless_facility(outcome_summary)
        rating_basis = "outcomes_only" if score is not None else None
        clinical_source = "cms_care_compare" if score is not None else "unavailable"
    summary = format_care_compare_facility_summary(
        facility_row, outcome_summary=outcome_summary, rating_basis=rating_basis
    )
    return {
        "model_version": split_version,
        "source": clinical_source,
        "basis": rating_basis,
        "score_0_100": score,
        "tier": tier,
        "borderline_status": is_borderline,
        "confidence_0_100": None,
        "confidence_band": None,
        "data_coverage_0_100": None,
        "risk_ratio_point": None,
        "ci_90": None,
        "low_qpp_veto": None,
        "facility": summary,
        "facilities": [summary],
        "utilization_screen": utilization_screen,
        "reasons": reasons,
    }


def compute_care_compare_clinical_quality(
    linked_facilities: Sequence[Mapping[str, Any]],
    *,
    measures_by_ccn: Mapping[tuple[str, str], Sequence[Mapping[str, Any]]] | None = None,
    utilization_screen: dict[str, Any] | None = None,
    split_version: str = SPLIT_MODEL_VERSION,
) -> dict[str, Any]:
    """Compute Type-2 facility Clinical Quality from CMS Care Compare stars and clinical outcomes."""
    if not linked_facilities:
        return unavailable_clinical_quality(
            reasons=["no_facility_clinical_quality_data"],
            utilization_screen=utilization_screen,
            split_version=split_version,
        )
    if len(linked_facilities) > 1:
        return _multi_facility_clinical_quality(
            linked_facilities, measures_by_ccn, utilization_screen, split_version=split_version
        )
    return _single_facility_care_compare_payload(
        linked_facilities[0], measures_by_ccn, utilization_screen, split_version
    )


def _medicare_baseline_dict(
    *,
    cost_source: str,
    score_0_100: float | None,
    cost_level: str | None,
    risk_ratio_point: float | None,
    confidence_0_100: float | None,
) -> dict[str, Any]:
    return {
        "source": cost_source,
        "score_0_100": score_0_100,
        "cost_level": cost_level,
        "risk_ratio_point": risk_ratio_point,
        "confidence_0_100": confidence_0_100,
    }


def unavailable_cost_efficiency(
    *,
    reasons: Sequence[str] = (),
    plan: dict[str, Any] | None = None,
    split_version: str = SPLIT_MODEL_VERSION,
) -> dict[str, Any]:
    """Return a canonical unavailable cost_efficiency object."""
    baseline_dict = _medicare_baseline_dict(
        cost_source="unavailable",
        score_0_100=None,
        cost_level=None,
        risk_ratio_point=None,
        confidence_0_100=None,
    )
    return {
        "model_version": split_version,
        "source": "unavailable",
        "score_0_100": None,
        "cost_level": None,
        "risk_ratio_point": None,
        "ci_90": None,
        "confidence_0_100": None,
        "confidence_band": "none",
        "benchmark_method": None,
        "plan": plan,
        "medicare_baseline": baseline_dict,
        "reasons": list(reasons),
    }


def _observed_medicare_cost_efficiency(
    cost_domain: Mapping[str, Any],
    reasons: list[str],
    *,
    split_version: str = SPLIT_MODEL_VERSION,
) -> dict[str, Any]:
    log_rr = float(cost_domain["log_risk_ratio"])
    log_var = max(float(cost_domain["log_variance"]), 1e-9)
    rel = _domain_reliability(cost_domain)
    se = math.sqrt(log_var)
    rr = _finite_float(cost_domain.get("risk_ratio"))
    if rr is None or rr <= 0.0:
        rr = _safe_exp(log_rr)
    ci90_low, ci90_high = _ci_bounds(log_rr, se)
    score = logistic_score_from_rr(rr)
    level = cost_level_from_rr(rr)
    conf = compute_confidence_v3(se, rel, 1.0)
    benchmark_method = (
        MEDICARE_COST_BENCHMARK_METHOD_V4 if is_v4_model_version(split_version) else MEDICARE_COST_BENCHMARK_METHOD_V3
    )
    baseline_dict = _medicare_baseline_dict(
        cost_source="medicare_claims",
        score_0_100=score,
        cost_level=level,
        risk_ratio_point=rr,
        confidence_0_100=conf,
    )
    return {
        "model_version": split_version,
        "source": "medicare_claims",
        "score_0_100": score,
        "cost_level": level,
        "risk_ratio_point": rr,
        "ci_90": {"low": ci90_low, "high": ci90_high},
        "confidence_0_100": conf,
        "confidence_band": confidence_band_from_score(conf),
        "benchmark_method": benchmark_method,
        "plan": None,
        "medicare_baseline": baseline_dict,
        "reasons": reasons,
    }


def _peer_estimated_medicare_cost_efficiency(
    est_rr: float,
    peer_estimated_confidence: float | None,
    reasons: list[str],
    *,
    split_version: str = SPLIT_MODEL_VERSION,
) -> dict[str, Any]:
    raw_conf = _finite_float(peer_estimated_confidence)
    conf = round_half_up_2(max(0.0, min(ESTIMATED_CONFIDENCE_CAP, raw_conf))) if raw_conf is not None else None
    score = logistic_score_from_rr(est_rr)
    level = cost_level_from_rr(est_rr)
    baseline_dict = _medicare_baseline_dict(
        cost_source="peer_estimated",
        score_0_100=score,
        cost_level=level,
        risk_ratio_point=est_rr,
        confidence_0_100=conf,
    )
    return {
        "model_version": split_version,
        "source": "peer_estimated",
        "score_0_100": score,
        "cost_level": level,
        "risk_ratio_point": est_rr,
        "ci_90": None,
        "confidence_0_100": conf,
        "confidence_band": confidence_band_from_score(conf) if conf is not None else "none",
        "benchmark_method": "medicare_peer_median",
        "plan": None,
        "medicare_baseline": baseline_dict,
        "reasons": reasons,
    }


def compute_medicare_cost_efficiency(
    cost_domain: Mapping[str, Any] | None,
    *,
    peer_estimated_rr: float | None = None,
    peer_estimated_confidence: float | None = None,
    extra_reasons: Sequence[str] = (),
    split_version: str = SPLIT_MODEL_VERSION,
) -> dict[str, Any]:
    """Compute plan-agnostic Medicare Cost Efficiency from observed cost domain or cost peer estimate."""
    reasons = [str(reason) for reason in extra_reasons if reason]
    if not is_supported_model_version(split_version):
        if "unsupported_model_version" not in reasons:
            reasons.append("unsupported_model_version")
        return unavailable_cost_efficiency(reasons=reasons, split_version=split_version)
    if is_valid_domain_stats(cost_domain):
        assert cost_domain is not None
        return _observed_medicare_cost_efficiency(cost_domain, reasons, split_version=split_version)

    est_rr = _finite_float(peer_estimated_rr)
    if est_rr is not None and est_rr > 0.0:
        return _peer_estimated_medicare_cost_efficiency(
            est_rr, peer_estimated_confidence, reasons, split_version=split_version
        )

    if not reasons:
        reasons.append("no_medicare_cost_evidence")
    return unavailable_cost_efficiency(reasons=reasons, split_version=split_version)


def summarize_clinical_quality(clinical_quality: Mapping[str, Any] | None) -> dict[str, Any]:
    """Return compact clinical_quality summary for list and procedure-ranking cards."""
    if not isinstance(clinical_quality, Mapping):
        return {"score_0_100": None, "tier": None, "source": "unavailable", "basis": None}
    return {
        "score_0_100": _finite_float(clinical_quality.get("score_0_100")),
        "tier": clinical_quality.get("tier"),
        "source": clinical_quality.get("source") or "unavailable",
        "basis": clinical_quality.get("basis"),
    }


def summarize_cost_efficiency(cost_efficiency: Mapping[str, Any] | None) -> dict[str, Any]:
    """Return compact cost_efficiency summary for list and procedure-ranking cards."""
    if not isinstance(cost_efficiency, Mapping):
        return {"score_0_100": None, "cost_level": None, "source": "unavailable"}
    return {
        "score_0_100": _finite_float(cost_efficiency.get("score_0_100")),
        "cost_level": cost_efficiency.get("cost_level"),
        "source": cost_efficiency.get("source") or "unavailable",
    }

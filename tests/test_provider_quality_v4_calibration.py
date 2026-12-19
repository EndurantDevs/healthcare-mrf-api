# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for provider quality v4.0 calibration, split pillars, and v3.1 version isolation."""

from __future__ import annotations

import math
from typing import Any

import pytest

from api.provider_quality_scoring import (
    LiveScoreRequest,
    _evaluate_cost_for_candidate,
    score_live_candidates_v3,
)
from api.provider_quality_split import SplitEnrichmentContext, enrich_provider_list_split_pillars
from process.provider_quality_parts.commercial_cost_scoring import (
    CommercialBasketInputs,
    compute_commercial_cost_efficiency,
)
from process.provider_quality_parts.config import _validated_build_model_version
from process.provider_quality_parts.scoring_math import (
    BASE_DOMAIN_WEIGHTS,
    BASE_DOMAIN_WEIGHTS_V3,
    COST_BENE_DEFAULT_SD_V4,
    COST_BENE_LOG_CAP_V4,
    COST_BENE_MEASURE_ID_V4,
    COST_BENE_SD_CEIL,
    COST_BENE_SD_FLOOR,
    COST_BENE_TAU_SQ_V4,
    COST_BENE_VAR_FLOOR,
    COST_BENE_VAR_NUM,
    COST_LEVEL_1_MAX,
    COST_LEVEL_4_MAX,
    COST_SCALE_LOG_PER_SD,
    MODEL_VERSION_V3,
    MODEL_VERSION_V4,
    QPP_MEASURE_ID_V3,
    QPP_MEASURE_ID_V4,
    QPP_SCALE_LOG_PER_SD,
    QPP_SCORING_PARAMS_V3,
    QPP_SCORING_PARAMS_V4,
    QppPeerDistribution,
    combine_domains_v3,
    compute_bene_cost_v4,
    compute_effectiveness_measure_v3,
    cost_level_from_rr,
    is_v4_model_version,
    leave_one_out_log_sd,
)
from process.provider_quality_parts.split_scoring import (
    MEDICARE_COST_BENCHMARK_METHOD_V3,
    MEDICARE_COST_BENCHMARK_METHOD_V4,
    SPLIT_MODEL_VERSION_V3,
    SPLIT_MODEL_VERSION_V4,
    compute_clinician_clinical_quality,
    compute_medicare_cost_efficiency,
    split_version_for_model_version,
)


def _domain_row_map(log_rr: float, log_var: float, rel: float, *, evidence_n: float = 200.0) -> dict[str, float]:
    """Build a synthetic domain row mapping for split-pillar and composite unit tests."""
    return {
        "risk_ratio": math.exp(log_rr),
        "log_risk_ratio": log_rr,
        "log_variance": log_var,
        "shrinkage_reliability": rel,
        "score_0_100": 50.0,
        "evidence_n": evidence_n,
    }


def _sample_live_target_and_observed() -> tuple[dict[str, Any], dict[str, Any]]:
    """Build deterministic peer-target candidate and observed clinician dicts for live kernel tests."""
    log_vals = [math.log(500.0) + (0.40 if idx % 2 == 0 else -0.40) for idx in range(60)]
    target_row_map = {
        "geography_scope": "state",
        "geography_value": "state:IL",
        "cohort_level": "L1",
        "specialty_key": "cardiology",
        "taxonomy_code": "207rc0000x",
        "procedure_bucket": "class:clinician",
        "provider_class": "clinician",
        "peer_n": 60,
        "peer_n_cost": 60,
        "peer_n_appropriateness": 60,
        "peer_n_effectiveness": 60,
        "target_cost": 500.0,
        "target_appropriateness": 2.0,
        "target_effectiveness": 80.0,
        "target_log_cost_sum": sum(log_vals),
        "target_log_cost_sq_sum": sum(val * val for val in log_vals),
        "target_log_appropriateness_sum": 60.0 * math.log(2.0),
        "target_log_appropriateness_sq_sum": 60.0 * (math.log(2.0) ** 2 + 0.09),
        "target_effectiveness_iqr": 10.0,
        "cov_cost_approp": 0.25,
    }
    candidate_map = {
        "row": target_row_map,
        "payload_lower": target_row_map,
        "geography_scope": "state",
        "selected_geography": "state:IL",
        "cohort_level": "L1",
        "peer_count": 60,
        "min_peer_n": 30,
    }
    observed_map = {
        "state_key": "IL",
        "zip5": "60601",
        "provider_class": "clinician",
        "feature_specialty_key": "cardiology",
        "feature_taxonomy_code": "207RC0000X",
        "has_v3_feature_row": True,
        "has_v31_cost_day_column": True,
        "effective_bene_n": 200.0,
        "cost_med_per_bene": 320.0,
        "cost_allowed_per_day": 500.0,
        "cost_proc_oe": 0.65,
        "cost_matched_allowed_share": 0.90,
        "cost_matched_service_share": 0.90,
        "utilization_day_rate": 2.0,
        "qpp_quality_score": 92.0,
        "qpp_attribution_type": "group",
        "qpp_quality_spread": 0.0,
    }
    return candidate_map, observed_map


def test_v4_version_helpers_and_scale_alignment():
    """Verify v4.0 version predicates and 1:1 log-per-SD alignment with cost tiers and QPP."""
    assert is_v4_model_version("v4.0") is True
    assert is_v4_model_version("v4.1") is True
    assert is_v4_model_version("v3.1") is False
    assert is_v4_model_version("v3.2") is False
    assert is_v4_model_version(None) is False
    assert split_version_for_model_version(MODEL_VERSION_V4) == SPLIT_MODEL_VERSION_V4
    assert split_version_for_model_version(MODEL_VERSION_V3) == SPLIT_MODEL_VERSION_V3
    assert COST_SCALE_LOG_PER_SD == pytest.approx(QPP_SCALE_LOG_PER_SD, abs=1e-12)
    assert math.exp(-COST_SCALE_LOG_PER_SD) == pytest.approx(COST_LEVEL_1_MAX, abs=1e-12)
    assert math.exp(COST_SCALE_LOG_PER_SD) == pytest.approx(COST_LEVEL_4_MAX, abs=1e-12)


def test_leave_one_out_log_sd_bounds_and_unclamped_variance():
    """Verify LOO SD uses unclamped winsorized variance bounded to [0.25, 0.90] with cancellation guard."""
    tight_vals = [math.log(500.0) + (0.05 if idx % 2 == 0 else -0.05) for idx in range(50)]
    loo_n, loo_mean, sd_tight = leave_one_out_log_sd(
        50, sum(tight_vals), sum(val * val for val in tight_vals), True, tight_vals[0], COST_BENE_DEFAULT_SD_V4
    )
    assert loo_n == 49
    assert loo_mean == pytest.approx(sum(tight_vals[1:]) / 49.0, abs=1e-12)
    assert sd_tight == pytest.approx(COST_BENE_SD_FLOOR, abs=1e-12)

    mod_vals = [math.log(500.0) + (0.70 if idx % 2 == 0 else -0.70) for idx in range(100)]
    _, _, sd_mod = leave_one_out_log_sd(
        100, sum(mod_vals), sum(val * val for val in mod_vals), False, None, COST_BENE_DEFAULT_SD_V4
    )
    expected_mod = math.sqrt(sum((val - math.log(500.0)) ** 2 for val in mod_vals) / 99.0)
    assert sd_mod == pytest.approx(expected_mod, abs=1e-12) and sd_mod > 0.65

    wide_vals = [math.log(500.0) + (1.50 if idx % 2 == 0 else -1.50) for idx in range(50)]
    _, _, sd_wide = leave_one_out_log_sd(
        50, sum(wide_vals), sum(val * val for val in wide_vals), False, None, COST_BENE_DEFAULT_SD_V4
    )
    assert sd_wide == pytest.approx(COST_BENE_SD_CEIL, abs=1e-12)

    _, _, sd_cancel = leave_one_out_log_sd(10, 100.0, 999.9999, False, None, COST_BENE_DEFAULT_SD_V4)
    assert sd_cancel == pytest.approx(COST_BENE_SD_FLOOR, abs=1e-12)

    loo_n_small, _, sd_small = leave_one_out_log_sd(1, 5.0, 25.0, False, None, COST_BENE_DEFAULT_SD_V4)
    assert loo_n_small == 1 and sd_small == pytest.approx(COST_BENE_DEFAULT_SD_V4, abs=1e-12)

    assert _validated_build_model_version("v5.0") == "v5.0"
    assert _validated_build_model_version("v5.0.1") == "v5.0.1"
    for invalid_ver in ("v3.1", "v4.0", "v4.1", "v5.0'; DROP TABLE x;--", "v5.0a", "V5.0"):
        with pytest.raises(ValueError, match="v5.0"):
            _validated_build_model_version(invalid_ver)


def test_compute_bene_cost_v4_scaling_shrinkage_and_caps():
    """Verify compute_bene_cost_v4 peer-SD scaling, winsorized numerator, max(2/n, 0.0036) variance, and caps."""
    loo_mean = math.log(500.0)
    sd_eff = 0.50
    low_m = compute_bene_cost_v4(math.exp(loo_mean - sd_eff), 556.0, 200, loo_mean, sd_eff, 30)
    assert low_m is not None and low_m["measure_id"] == COST_BENE_MEASURE_ID_V4
    expected_var_raw = max(COST_BENE_VAR_NUM / 556.0, COST_BENE_VAR_FLOOR) * (COST_SCALE_LOG_PER_SD / sd_eff) ** 2
    expected_eff_var = expected_var_raw + (COST_BENE_TAU_SQ_V4 / 200.0)
    expected_rel = COST_BENE_TAU_SQ_V4 / (COST_BENE_TAU_SQ_V4 + expected_eff_var)
    assert low_m["shrinkage_reliability"] == pytest.approx(expected_rel, abs=1e-12)
    assert low_m["log_risk_ratio"] == pytest.approx(expected_rel * (-COST_SCALE_LOG_PER_SD), abs=1e-12)
    assert low_m["log_variance"] == pytest.approx(expected_rel * expected_eff_var, abs=1e-12)
    assert cost_level_from_rr(math.exp(-COST_SCALE_LOG_PER_SD - 1e-6)) == "$"

    # Winsorization clamps observation log-cost to [p01, p99] before standardization
    p01, p99 = loo_mean - 0.80, loo_mean + 0.80
    wins_m = compute_bene_cost_v4(500.0 * math.exp(5.0), 5000.0, 200, loo_mean, sd_eff, 30, winsor_bounds=(p01, p99))
    assert wins_m is not None
    expected_wins_raw = ((p99 - loo_mean) / sd_eff) * COST_SCALE_LOG_PER_SD
    assert wins_m["log_risk_ratio"] == pytest.approx(wins_m["shrinkage_reliability"] * expected_wins_raw, abs=1e-12)

    extreme_m = compute_bene_cost_v4(500.0 * math.exp(10.0), 5000.0, 200, loo_mean, sd_eff, 30)
    assert extreme_m is not None
    assert extreme_m["log_risk_ratio"] == pytest.approx(
        extreme_m["shrinkage_reliability"] * COST_BENE_LOG_CAP_V4, abs=1e-12
    )
    assert cost_level_from_rr(extreme_m["risk_ratio"]) == "$$$$$"
    assert compute_bene_cost_v4(500.0, 10.0, 200, loo_mean, sd_eff, 30) is None
    assert compute_bene_cost_v4(500.0, 50.0, 29, loo_mean, sd_eff, 30) is None

    # v4 candidate missing peer log moments must return [] and never fall through to v3 cost scoring
    missing_log_candidate_map = {
        "peer_count": 120,
        "geography_scope": "national",
        "payload_lower": {"target_cost": 500.0},
    }
    obs_with_proc_map = {
        "effective_bene_n": 200.0,
        "cost_med_per_bene": 400.0,
        "cost_allowed_per_day": 200.0,
        "cost_proc_oe": 0.80,
        "cost_matched_allowed_share": 0.90,
        "cost_matched_service_share": 0.90,
    }
    assert _evaluate_cost_for_candidate(obs_with_proc_map, missing_log_candidate_map, False, use_v4=True) == []


def test_v4_composite_weights_and_missing_domain_renormalization():
    """Verify v4.0 0.50/0.10/0.40 base weights and renormalization across missing-domain combos."""
    assert BASE_DOMAIN_WEIGHTS == {"cost": 0.50, "appropriateness": 0.10, "effectiveness": 0.40}
    assert BASE_DOMAIN_WEIGHTS_V3 == {"cost": 0.40, "appropriateness": 0.20, "effectiveness": 0.40}
    cost_dom_map = _domain_row_map(-0.30, 0.01, 0.90)
    app_dom_map = _domain_row_map(0.10, 0.02, 0.80)
    eff_dom_map = _domain_row_map(0.20, 0.01, 0.85)

    full_v4 = combine_domains_v3({"cost": cost_dom_map, "appropriateness": app_dom_map, "effectiveness": eff_dom_map})
    assert full_v4 is not None
    assert math.log(full_v4["risk_ratio_point"]) == pytest.approx(0.50 * (-0.30) + 0.10 * 0.10 + 0.40 * 0.20, abs=1e-12)
    assert full_v4["data_coverage_0_100"] == pytest.approx(100.0, abs=1e-9)

    no_qpp = combine_domains_v3({"cost": cost_dom_map, "appropriateness": app_dom_map})
    assert no_qpp is not None
    assert math.log(no_qpp["risk_ratio_point"]) == pytest.approx(
        (50.0 / 60.0) * (-0.30) + (10.0 / 60.0) * 0.10, abs=1e-12
    )
    assert no_qpp["data_coverage_0_100"] == pytest.approx(60.0, abs=1e-9)

    qpp_only = combine_domains_v3({"effectiveness": eff_dom_map})
    assert qpp_only is not None and math.log(qpp_only["risk_ratio_point"]) == pytest.approx(0.20, abs=1e-12)
    assert qpp_only["data_coverage_0_100"] == pytest.approx(40.0, abs=1e-9)

    full_v3 = combine_domains_v3(
        {"cost": cost_dom_map, "appropriateness": app_dom_map, "effectiveness": eff_dom_map},
        domain_weights=BASE_DOMAIN_WEIGHTS_V3,
    )
    assert full_v3 is not None
    assert math.log(full_v3["risk_ratio_point"]) == pytest.approx(0.40 * (-0.30) + 0.20 * 0.10 + 0.40 * 0.20, abs=1e-12)


def test_v4_qpp_recalibration_vs_v31():
    """Verify QPP v4.0 (SD floor 12.0, var_group 0.015) increases signal vs frozen v3.1 (20.0, 0.025)."""
    dist = QppPeerDistribution(peer_n=100, median=82.0, iqr=10.0, min_peer_n=30)
    m_v4 = compute_effectiveness_measure_v3(97.0, "group", 97.0, 0.0, dist, scoring_params=QPP_SCORING_PARAMS_V4)
    m_v3 = compute_effectiveness_measure_v3(97.0, "group", 97.0, 0.0, dist, scoring_params=QPP_SCORING_PARAMS_V3)
    assert m_v4 is not None and m_v3 is not None
    assert m_v4["measure_id"] == QPP_MEASURE_ID_V4
    assert m_v3["measure_id"] == QPP_MEASURE_ID_V3
    assert m_v4["shrinkage_reliability"] > m_v3["shrinkage_reliability"]
    assert m_v4["log_risk_ratio"] < m_v3["log_risk_ratio"]


def test_v4_clinician_clinical_quality_pure_qpp_and_unavailable():
    """Verify v4.0 pure-QPP clinician clinical_quality and unavailable status when QPP is absent."""
    high_eff_map = _domain_row_map(-0.25, 0.008, 0.85)
    normal_approp_map = _domain_row_map(0.05, 0.01, 0.80, evidence_n=150.0)
    extreme_approp_map = _domain_row_map(math.log(1.65), 0.01, 0.85, evidence_n=400.0)

    cq_normal = compute_clinician_clinical_quality(
        high_eff_map, normal_approp_map, qpp_observed=95.0, qpp_target=80.0, split_version=SPLIT_MODEL_VERSION_V4
    )
    assert cq_normal["model_version"] == SPLIT_MODEL_VERSION_V4
    assert cq_normal["basis"] == "effectiveness_only"
    assert cq_normal["data_coverage_0_100"] == pytest.approx(100.0)
    assert cq_normal["tier"] == "high"
    assert cq_normal["risk_ratio_point"] == pytest.approx(math.exp(-0.25), abs=1e-9)
    assert cq_normal["utilization_screen"]["risk_ratio_point"] == pytest.approx(math.exp(0.05), abs=1e-9)

    cq_no_qpp = compute_clinician_clinical_quality(None, extreme_approp_map, split_version=SPLIT_MODEL_VERSION_V4)
    assert cq_no_qpp["model_version"] == SPLIT_MODEL_VERSION_V4
    assert cq_no_qpp["source"] == "unavailable" and cq_no_qpp["tier"] is None and cq_no_qpp["score_0_100"] is None
    assert cq_no_qpp["data_coverage_0_100"] == pytest.approx(0.0)
    assert cq_no_qpp["utilization_screen"] is not None
    assert "no_qpp_clinical_quality_data" in cq_no_qpp["reasons"]

    cq_v32 = compute_clinician_clinical_quality(None, extreme_approp_map, split_version=SPLIT_MODEL_VERSION_V3)
    assert cq_v32["model_version"] == SPLIT_MODEL_VERSION_V3 and cq_v32["basis"] == "appropriateness_only"
    assert cq_v32["tier"] == "low"

    # Missing or nonfinite QPP observed/target must fail closed in v4.0, while observed 0.0 remains valid
    for bad_obs, bad_tgt in (
        (None, 80.0),
        (float("nan"), 80.0),
        (95.0, None),
        (95.0, float("inf")),
        (95.0, 0.0),
    ):
        cq_bad = compute_clinician_clinical_quality(
            high_eff_map,
            normal_approp_map,
            qpp_observed=bad_obs,
            qpp_target=bad_tgt,
            split_version=SPLIT_MODEL_VERSION_V4,
        )
        assert cq_bad["source"] == "unavailable" and cq_bad["tier"] is None
        assert cq_bad["data_coverage_0_100"] == pytest.approx(0.0)

    cq_zero = compute_clinician_clinical_quality(
        high_eff_map, normal_approp_map, qpp_observed=0.0, qpp_target=80.0, split_version=SPLIT_MODEL_VERSION_V4
    )
    assert cq_zero["source"] == "clinician" and cq_zero["low_qpp_veto"] is True and cq_zero["tier"] == "acceptable"


def test_v4_clinician_utilization_safety_cap_precision_gates():
    """Verify utilization_safety_cap fires only when rr >= 1.50, ci90_low >= 1.15, and confidence >= 55."""
    high_eff_map = _domain_row_map(-0.25, 0.008, 0.85)
    precise_approp_map = _domain_row_map(math.log(1.65), 0.01, 0.85, evidence_n=400.0)
    wide_se_approp_map = _domain_row_map(math.log(1.65), 0.16, 0.20, evidence_n=15.0)
    low_rel_approp_map = _domain_row_map(math.log(1.65), 0.025, 0.0, evidence_n=20.0)

    cq_capped = compute_clinician_clinical_quality(
        high_eff_map, precise_approp_map, qpp_observed=95.0, qpp_target=80.0, split_version=SPLIT_MODEL_VERSION_V4
    )
    assert cq_capped["tier"] == "acceptable" and cq_capped["borderline_status"] is True
    assert "utilization_safety_cap" in cq_capped["reasons"]
    assert cq_capped["risk_ratio_point"] == pytest.approx(math.exp(-0.25), abs=1e-9)

    for weak_approp_map in (wide_se_approp_map, low_rel_approp_map):
        cq_uncapped = compute_clinician_clinical_quality(
            high_eff_map, weak_approp_map, qpp_observed=95.0, qpp_target=80.0, split_version=SPLIT_MODEL_VERSION_V4
        )
        assert cq_uncapped["tier"] == "high"
        assert "utilization_safety_cap" not in cq_uncapped["reasons"]


def test_v4_cost_efficiency_benchmark_method_and_commercial_version_preservation():
    """Verify benchmark_method v4.0 vs v3.2 and commercial PTG overlay preserving active split version."""
    cost_dom_map = _domain_row_map(-0.25, 0.01, 0.90)
    ce_v4 = compute_medicare_cost_efficiency(cost_dom_map, split_version=SPLIT_MODEL_VERSION_V4)
    ce_v3 = compute_medicare_cost_efficiency(cost_dom_map, split_version=SPLIT_MODEL_VERSION_V3)
    assert ce_v4["model_version"] == SPLIT_MODEL_VERSION_V4
    assert ce_v4["benchmark_method"] == MEDICARE_COST_BENCHMARK_METHOD_V4
    assert ce_v3["model_version"] == SPLIT_MODEL_VERSION_V3
    assert ce_v3["benchmark_method"] == MEDICARE_COST_BENCHMARK_METHOD_V3

    pe_v4 = compute_medicare_cost_efficiency(
        None, peer_estimated_rr=0.95, peer_estimated_confidence=30.0, split_version=SPLIT_MODEL_VERSION_V4
    )
    assert pe_v4["model_version"] == SPLIT_MODEL_VERSION_V4 and pe_v4["benchmark_method"] == "medicare_peer_median"

    comm_inputs = CommercialBasketInputs(
        basket_kind="specialty_core",
        billing_class="professional",
        log_rr=-0.20,
        log_rr_mad=0.05,
        effective_code_n=12.0,
        weight_coverage=0.85,
        codes_considered=15,
        codes_matched=12,
        min_peer_n=40,
    )
    overlay_v4 = compute_commercial_cost_efficiency(
        comm_inputs, release_month="2026-12", medicare_cost_efficiency=ce_v4
    )
    overlay_v3 = compute_commercial_cost_efficiency(
        comm_inputs, release_month="2026-12", medicare_cost_efficiency=ce_v3
    )
    assert overlay_v4["model_version"] == SPLIT_MODEL_VERSION_V4
    assert overlay_v3["model_version"] == SPLIT_MODEL_VERSION_V3
    assert overlay_v4["risk_ratio_point"] == pytest.approx(overlay_v3["risk_ratio_point"], abs=1e-12)
    assert overlay_v4["cost_level"] == overlay_v3["cost_level"]


def test_live_scoring_v4_vs_frozen_v31_kernel_isolation():
    """Verify score_live_candidates_v3 runs v4.0 kernel by default and full frozen v3.1 when pinned."""
    candidate_map, observed_map = _sample_live_target_and_observed()

    def _run(version: str) -> dict[str, Any]:
        return score_live_candidates_v3(
            LiveScoreRequest(
                benchmark_mode="state",
                observed_by_field=observed_map,
                candidates=[candidate_map],
                specialty_key="cardiology",
                taxonomy_code="207RC0000X",
                procedure_match_threshold=0.5,
                build_candidate_context=lambda *_args: {"cohort_context": {}},
                build_mode_payload=lambda score_map, domains, cohort_context: {
                    **score_map,
                    "domains": domains,
                    "cohort_context": cohort_context,
                },
                model_version=version,
            )
        )

    res_v4 = _run(MODEL_VERSION_V4)
    res_v3 = _run(MODEL_VERSION_V3)
    assert res_v4["model_version"] == MODEL_VERSION_V4 and res_v3["model_version"] == MODEL_VERSION_V3
    assert res_v4["clinical_quality"]["model_version"] == SPLIT_MODEL_VERSION_V4
    assert res_v4["clinical_quality"]["basis"] == "effectiveness_only"
    assert res_v4["cost_efficiency"]["benchmark_method"] == MEDICARE_COST_BENCHMARK_METHOD_V4
    assert res_v3["clinical_quality"]["model_version"] == SPLIT_MODEL_VERSION_V3
    assert res_v3["clinical_quality"]["basis"] == "effectiveness_and_appropriateness"
    assert res_v3["cost_efficiency"]["benchmark_method"] == MEDICARE_COST_BENCHMARK_METHOD_V3
    assert res_v4["score_0_100"] != res_v3["score_0_100"]


def _provider_list_fixture_batches() -> list[list[dict[str, Any]]]:
    """Return mock DB query batches for provider-list v4.0 safety-cap and unavailable tests."""
    score_meta_rows = [
        {
            "npi": 1111111111,
            "benchmark_mode": "national",
            "provider_class": "clinician",
            "score_method": "direct",
            "score_0_100": 75.0,
            "model_version": MODEL_VERSION_V4,
        },
        {
            "npi": 2222222222,
            "benchmark_mode": "national",
            "provider_class": "clinician",
            "score_method": "direct",
            "score_0_100": 62.0,
            "model_version": MODEL_VERSION_V4,
        },
    ]
    domain_rows = [
        {
            "npi": 1111111111,
            "benchmark_mode": "national",
            "domain": "effectiveness",
            "measure_count": 1,
            **_domain_row_map(-0.25, 0.008, 0.85, evidence_n=100.0),
        },
        {
            "npi": 1111111111,
            "benchmark_mode": "national",
            "domain": "appropriateness",
            "measure_count": 1,
            **_domain_row_map(math.log(1.65), 0.01, 0.85, evidence_n=400.0),
        },
        {
            "npi": 1111111111,
            "benchmark_mode": "national",
            "domain": "cost",
            "measure_count": 1,
            **_domain_row_map(math.log(0.78), 0.01, 0.90, evidence_n=400.0),
        },
        {
            "npi": 2222222222,
            "benchmark_mode": "national",
            "domain": "appropriateness",
            "measure_count": 1,
            **_domain_row_map(math.log(1.70), 0.01, 0.85, evidence_n=300.0),
        },
        {
            "npi": 2222222222,
            "benchmark_mode": "national",
            "domain": "cost",
            "measure_count": 1,
            **_domain_row_map(math.log(0.82), 0.01, 0.90, evidence_n=300.0),
        },
    ]
    npi_rows = [{"npi": 1111111111, "entity_type_code": 1}, {"npi": 2222222222, "entity_type_code": 1}]
    qpp_measure_rows = [{"npi": 1111111111, "benchmark_mode": "national", "observed": 95.0, "target": 80.0}]
    return [score_meta_rows, domain_rows, npi_rows, qpp_measure_rows]


@pytest.mark.asyncio
async def test_provider_list_split_enrichment_v4_safety_cap_and_unavailable():
    """Verify provider list batch enrichment enforces v4.0 pure-QPP and precision-gated safety cap."""

    class _FakeSession:
        def __init__(self, responses: list[list[dict[str, Any]]]) -> None:
            self._responses = list(responses)

        async def execute(self, _stmt: Any, _params: Any = None) -> list[dict[str, Any]]:
            return self._responses.pop(0) if self._responses else []

    async def _is_table_always_available(_session: Any, _table: str) -> bool:
        return True

    ctx = SplitEnrichmentContext(
        schema="mrf",
        is_table_available=_is_table_always_available,
        row_to_dict=lambda row: dict(row),
        parse_specialty=lambda val: str(val).lower() if val else None,
    )
    provider_entries = [{"npi": 1111111111}, {"npi": 2222222222}]
    session = _FakeSession(_provider_list_fixture_batches())
    await enrich_provider_list_split_pillars(
        session, provider_items=provider_entries, year=2024, benchmark_mode="national", ctx=ctx
    )
    assert provider_entries[0]["clinical_quality"]["tier"] == "acceptable"
    assert provider_entries[0]["clinical_quality"]["source"] == "clinician"
    assert provider_entries[0]["cost_efficiency"]["cost_level"] == "$"
    assert provider_entries[1]["clinical_quality"]["source"] == "unavailable"
    assert provider_entries[1]["clinical_quality"]["tier"] is None
    assert provider_entries[1]["cost_efficiency"]["cost_level"] == "$$"


def _precomputed_estimate_doc(provider_class: str, model_version: str) -> dict[str, Any]:
    from api.provider_quality_scoring import PrecomputedEstimateRequest, _format_precomputed_estimate_document

    callbacks_by_name = {
        "data_coverage": lambda _profile: 25.0,
        "selected_geo_label": lambda scope, value: f"{scope}:{value}",
        "build_mode_payload": lambda score, domains, cohort_context: {
            **score,
            "domains": domains,
            "cohort_context": cohort_context,
        },
    }
    est_row_map = {
        "geography_scope": "national",
        "geography_value": "US",
        "cohort_level": "L2",
        "est_rr_cost": 1.0,
        "est_rr_p10": 0.8,
        "est_rr_p25": 0.9,
        "est_rr_p75": 1.1,
        "est_rr_p90": 1.2,
    }
    request = PrecomputedEstimateRequest(
        schema="mrf",
        peer_target_table="pricing_provider_quality_peer_target",
        profile_by_field={"provider_class": provider_class},
        year=2024,
        mode="national",
        specialty_key="cardiology",
        taxonomy_code=None,
        provider_class=provider_class,
        model_version=model_version,
    )
    return _format_precomputed_estimate_document(request, est_row_map, 100, 1.0, callbacks_by_name)


def test_v4_estimated_and_fallback_unavailable_clinician_coverage_zero():
    """Verify v4 estimated-only and fallback clinician clinical_quality uses 0.0 coverage, preserving v3/facility."""
    from api.provider_quality_split import _clinical_for_fallback_mode

    assert _precomputed_estimate_doc("clinician", MODEL_VERSION_V4)["clinical_quality"][
        "data_coverage_0_100"
    ] == pytest.approx(0.0)
    assert _precomputed_estimate_doc("facility", MODEL_VERSION_V4)["clinical_quality"]["data_coverage_0_100"] is None
    assert _precomputed_estimate_doc("clinician", MODEL_VERSION_V3)["clinical_quality"]["data_coverage_0_100"] is None

    fb_v4_clinician = _clinical_for_fallback_mode(
        {"score_method": "unavailable", "provider_class": "clinician"},
        is_facility_path=False,
        facility_clinical=None,
        split_version=SPLIT_MODEL_VERSION_V4,
    )
    fb_v4_facility = _clinical_for_fallback_mode(
        {"score_method": "unavailable", "provider_class": "facility"},
        is_facility_path=False,
        facility_clinical=None,
        split_version=SPLIT_MODEL_VERSION_V4,
    )
    fb_v3_clinician = _clinical_for_fallback_mode(
        {"score_method": "unavailable", "provider_class": "clinician"},
        is_facility_path=False,
        facility_clinical=None,
        split_version=SPLIT_MODEL_VERSION_V3,
    )
    assert fb_v4_clinician["data_coverage_0_100"] == pytest.approx(0.0)
    assert fb_v4_facility["data_coverage_0_100"] is None
    assert fb_v3_clinician["data_coverage_0_100"] is None

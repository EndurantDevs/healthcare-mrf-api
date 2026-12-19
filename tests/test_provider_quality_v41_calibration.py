# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for provider-quality v4.1 calibration, admin-zero filters, attribution guards, and kernel isolation."""

from __future__ import annotations

import math
from typing import Any

import pytest

from api.provider_quality_scoring import (
    LiveScoreRequest,
    ObservedQualityRequest,
    _assemble_observed_quality_map,
    score_live_candidates_v3,
)
from api.provider_quality_scoring_v41 import (
    _to_int,
    evaluate_partb_cost_v41,
    normalize_qpp_score_payload,
    pooled_cost_bene_or_default,
)
from process.provider_quality_parts.config import _validated_build_model_version
from process.provider_quality_parts.scoring_math import (
    COST_BENE_MEASURE_ID_V4,
    COST_BENE_MEASURE_ID_V41,
    COST_BENE_PRIOR_SCALE_V41,
    COST_INTRA_DOMAIN_CORR_V41,
    COST_QPP_MEASURE_ID_V41,
    COST_QPP_PRIOR_SCALE_V41,
    MODEL_VERSION_V3,
    MODEL_VERSION_V4,
    MODEL_VERSION_V41,
    QPP_MEASURE_ID_V4,
    QPP_MEASURE_ID_V41,
    QPP_ORG_SIZE_VAR_PIVOT,
    QPP_ORG_SIZE_VAR_SCALE_COST,
    QPP_ORG_SIZE_VAR_SCALE_QUAL,
    QPP_VAR_CONFLICT_ADD,
    QPP_VAR_GROUP,
    QPP_VAR_INDIVIDUAL,
    QppPeerDistribution,
    aggregate_domain_v3,
    compute_effectiveness_measure_v41,
    compute_qpp_cost_measure_v41,
    is_v4_model_version,
    is_v41_model_version,
    is_valid_qpp_cost_v41,
    is_valid_qpp_quality_v41,
    qpp_sampling_var_v41,
    resolve_scoring_kernel,
)
from process.provider_quality_parts.split_scoring import (
    CLINICAL_SAFETY_CAP_APP_RR_MIN,
    CLINICAL_SAFETY_CAP_APP_RR_MIN_V41,
    CLINICAL_SAFETY_CAP_CI90_LOW_MIN,
    CLINICAL_SAFETY_CAP_CI90_LOW_MIN_V41,
    SPLIT_MODEL_VERSION_V3,
    SPLIT_MODEL_VERSION_V4,
    SPLIT_MODEL_VERSION_V41,
    compute_care_compare_clinical_quality,
    compute_clinician_clinical_quality,
    split_version_for_model_version,
)


def _domain_row_map(log_rr: float, log_var: float, rel: float, *, evidence_n: float = 150.0) -> dict[str, float]:
    return {
        "risk_ratio": math.exp(log_rr),
        "log_risk_ratio": log_rr,
        "log_variance": log_var,
        "shrinkage_reliability": rel,
        "score_0_100": 50.0,
        "evidence_n": evidence_n,
    }


def _v41_candidate_map() -> dict[str, Any]:
    log_vals = [math.log(500.0) + (0.40 if idx % 2 == 0 else -0.40) for idx in range(60)]
    target_map = {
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
        "peer_n_qpp_cost": 60,
        "target_cost": 500.0,
        "target_appropriateness": 2.0,
        "target_effectiveness": 80.0,
        "target_effectiveness_iqr": 12.0,
        "target_qpp_cost": 75.0,
        "target_qpp_cost_iqr": 14.0,
        "target_log_cost_sum": sum(log_vals),
        "target_log_cost_sq_sum": sum(val * val for val in log_vals),
        "target_log_appropriateness_sum": 60.0 * math.log(2.0),
        "target_log_appropriateness_sq_sum": 60.0 * (math.log(2.0) ** 2 + 0.09),
        "cov_cost_approp": 0.25,
    }
    return {
        "row": target_map,
        "payload_lower": target_map,
        "geography_scope": "state",
        "selected_geography": "state:IL",
        "cohort_level": "L1",
        "peer_count": 60,
        "min_peer_n": 30,
    }


def _run_v41_live_score(candidate_map: dict[str, Any], observed_map: dict[str, Any], version: str) -> dict[str, Any]:
    return score_live_candidates_v3(
        LiveScoreRequest(
            benchmark_mode="state",
            observed_by_field=observed_map,
            candidates=[candidate_map],
            specialty_key="cardiology",
            taxonomy_code="207RC0000X",
            procedure_match_threshold=0.8,
            build_candidate_context=lambda *_args: {"cohort_context": {}},
            build_mode_payload=lambda score_map, domains, cohort_context=None: {**score_map, "domains": domains},
            model_version=version,
        )
    )


def test_v41_kernel_and_split_version_dispatch() -> None:
    """Explicit kernel resolution isolates v3.1, v4.0, v4.1, and v5.0 and fails closed on unknown versions."""
    from process.provider_quality_parts.scoring_math import MODEL_VERSION_UNSUPPORTED, MODEL_VERSION_V50
    from process.provider_quality_parts.split_scoring import SPLIT_MODEL_VERSION_V50

    assert resolve_scoring_kernel(MODEL_VERSION_V3) == MODEL_VERSION_V3
    assert resolve_scoring_kernel(MODEL_VERSION_V4) == MODEL_VERSION_V4
    assert resolve_scoring_kernel(MODEL_VERSION_V41) == MODEL_VERSION_V41
    assert resolve_scoring_kernel("v4.1.2") == MODEL_VERSION_V41
    assert resolve_scoring_kernel("v4.1-rc1") == MODEL_VERSION_UNSUPPORTED
    assert resolve_scoring_kernel("v5.0") == MODEL_VERSION_V50
    assert resolve_scoring_kernel("v6.0") == MODEL_VERSION_UNSUPPORTED
    assert is_v41_model_version(MODEL_VERSION_V41) is True
    assert is_v41_model_version(MODEL_VERSION_V4) is False
    assert is_v4_model_version(MODEL_VERSION_V41) is True
    assert split_version_for_model_version(MODEL_VERSION_V3) == SPLIT_MODEL_VERSION_V3
    assert split_version_for_model_version(MODEL_VERSION_V4) == SPLIT_MODEL_VERSION_V4
    assert split_version_for_model_version(MODEL_VERSION_V41) == SPLIT_MODEL_VERSION_V41
    assert split_version_for_model_version(MODEL_VERSION_V50) == SPLIT_MODEL_VERSION_V50
    assert _validated_build_model_version(MODEL_VERSION_V50) == MODEL_VERSION_V50
    with pytest.raises(ValueError, match="v5.0"):
        _validated_build_model_version(MODEL_VERSION_V4)
    with pytest.raises(ValueError, match="v5.0"):
        _validated_build_model_version(MODEL_VERSION_V41)


def test_v41_qpp_admin_zero_and_cost_filters() -> None:
    """v4.1 excludes administrative non-submission zeros while preserving genuine low scores."""
    assert is_valid_qpp_quality_v41(0.0, "group", 0.0) is False
    assert is_valid_qpp_quality_v41(0.0, "individual", 0.0) is False
    assert is_valid_qpp_quality_v41(0.0, "individual", 22.0, cost_score=74.0) is False
    assert is_valid_qpp_quality_v41(0.0, "apm", 85.0) is False
    assert is_valid_qpp_quality_v41(0.0, "individual", None) is True
    assert is_valid_qpp_quality_v41(0.0, "individual", 22.0, cost_score=None) is True
    assert is_valid_qpp_quality_v41(5.0, "group", 5.0) is True
    assert is_valid_qpp_quality_v41(float("nan"), "individual", 80.0) is False
    assert is_valid_qpp_quality_v41(101.0, "individual", 80.0) is False

    assert is_valid_qpp_cost_v41(0.0) is False
    assert is_valid_qpp_cost_v41(-1.0) is False
    assert is_valid_qpp_cost_v41(100.5) is False
    assert is_valid_qpp_cost_v41(float("nan")) is False
    assert is_valid_qpp_cost_v41(None) is False
    assert is_valid_qpp_cost_v41(7.04) is True
    assert is_valid_qpp_cost_v41(100.0) is True


def test_v41_org_size_variance_scaling() -> None:
    """Group variance grows smoothly with org_member_count while individual variance stays fixed."""
    assert qpp_sampling_var_v41("individual", 500, org_var_scale=QPP_ORG_SIZE_VAR_SCALE_QUAL) == pytest.approx(
        QPP_VAR_INDIVIDUAL
    )
    assert qpp_sampling_var_v41("individual", 500, org_var_scale=QPP_ORG_SIZE_VAR_SCALE_COST) == pytest.approx(
        QPP_VAR_INDIVIDUAL
    )
    v_small = qpp_sampling_var_v41("group", 5, org_var_scale=QPP_ORG_SIZE_VAR_SCALE_QUAL)
    v_large = qpp_sampling_var_v41("group", 500, org_var_scale=QPP_ORG_SIZE_VAR_SCALE_QUAL)
    expected_large = QPP_VAR_GROUP + QPP_ORG_SIZE_VAR_SCALE_QUAL * math.log1p(500.0 / QPP_ORG_SIZE_VAR_PIVOT)
    assert v_large == pytest.approx(expected_large, rel=1e-9)
    assert v_large > v_small > QPP_VAR_GROUP

    v_cost_large = qpp_sampling_var_v41("group", 500, org_var_scale=QPP_ORG_SIZE_VAR_SCALE_COST)
    expected_cost = QPP_VAR_GROUP + QPP_ORG_SIZE_VAR_SCALE_COST * math.log1p(500.0 / QPP_ORG_SIZE_VAR_PIVOT)
    assert v_cost_large == pytest.approx(expected_cost, rel=1e-9)
    assert qpp_sampling_var_v41(
        "group", 5, org_var_scale=QPP_ORG_SIZE_VAR_SCALE_QUAL, quality_score_spread=25.0
    ) == pytest.approx(v_small + QPP_VAR_CONFLICT_ADD)


def test_v41_cost_pair_precision_weighted_aggregation() -> None:
    """v4.1 combines Part B and QPP cost_score via 65/35 prior-scaled precision weights with rho=0.35."""
    partb_measure_map = {
        "measure_id": COST_BENE_MEASURE_ID_V41,
        "log_risk_ratio": -0.20,
        "log_variance": 0.020,
        "shrinkage_reliability": 0.72,
        "evidence_n": 180.0,
    }
    qpp_measure_map = {
        "measure_id": COST_QPP_MEASURE_ID_V41,
        "log_risk_ratio": 0.10,
        "log_variance": 0.040,
        "shrinkage_reliability": 0.60,
        "evidence_n": 1.0,
    }
    dom = aggregate_domain_v3("cost", [partb_measure_map, qpp_measure_map])
    assert dom is not None
    p1, p2 = COST_BENE_PRIOR_SCALE_V41 / 0.020, COST_QPP_PRIOR_SCALE_V41 / 0.040
    w1, w2 = p1 / (p1 + p2), p2 / (p1 + p2)
    exp_log = w1 * (-0.20) + w2 * 0.10
    exp_var = (w1**2) * 0.020 + (w2**2) * 0.040 + 2.0 * COST_INTRA_DOMAIN_CORR_V41 * w1 * w2 * math.sqrt(0.020 * 0.040)
    assert dom["log_risk_ratio"] == pytest.approx(exp_log, abs=1e-12)
    assert dom["log_variance"] == pytest.approx(exp_var, abs=1e-12)
    assert dom["shrinkage_reliability"] == pytest.approx(w1 * 0.72 + w2 * 0.60, abs=1e-12)
    assert dom["measure_count"] == 2


def test_v41_live_qpp_cost_safeguards() -> None:
    """Group-only QPP cost is suppressed, explicit 0.0 benes fail closed, and v4.0 stays isolated."""
    candidate_map = _v41_candidate_map()
    base_obs_map: dict[str, Any] = {
        "state_key": "IL",
        "zip5": "60601",
        "provider_class": "clinician",
        "feature_specialty_key": "cardiology",
        "feature_taxonomy_code": "207RC0000X",
        "has_v3_feature_row": True,
        "qpp_quality_score": 88.0,
        "qpp_cost_score": 92.0,
        "qpp_final_score": 88.0,
        "qpp_quality_spread": 0.0,
        "qpp_reporting_row_count": 1,
        "qpp_org_member_count": 80,
    }
    grp_no_partb = _run_v41_live_score(
        candidate_map, {**base_obs_map, "qpp_attribution_type": "group"}, MODEL_VERSION_V41
    )
    assert grp_no_partb["domains"]["cost"]["risk_ratio_point"] is None
    assert grp_no_partb["domains"]["effectiveness"]["risk_ratio_point"] is not None

    ind_no_partb = _run_v41_live_score(
        candidate_map, {**base_obs_map, "qpp_attribution_type": "individual"}, MODEL_VERSION_V41
    )
    assert ind_no_partb["domains"]["cost"]["risk_ratio_point"] < 1.0

    paired_obs_map = {
        **base_obs_map,
        "qpp_attribution_type": "group",
        "cost_med_per_bene": 500.0,
        "effective_bene_n": 150.0,
        "cost_effective_bene_n": 240.0,
    }
    grp_with_partb = _run_v41_live_score(candidate_map, paired_obs_map, MODEL_VERSION_V41)
    v40_with_partb = _run_v41_live_score(candidate_map, paired_obs_map, MODEL_VERSION_V4)
    assert grp_with_partb["domains"]["cost"]["risk_ratio_point"] < 1.0
    assert v40_with_partb["domains"]["cost"]["risk_ratio_point"] == pytest.approx(1.0, abs=1e-6)
    assert v40_with_partb["model_version"] == MODEL_VERSION_V4

    for invalid_bene in (0.0, float("nan"), float("inf")):
        assembled_map = _assemble_observed_quality_map(
            ObservedQualityRequest("mrf", "pricing_provider_quality_feature", "pricing_provider", 1000000001, 2024),
            {"total_beneficiaries": 200.0, "med_tot_benes": 150.0, "state": "IL", "zip5": "60601"},
            {"cost_effective_bene_n": invalid_bene, "effective_bene_n": 150.0, "cost_med_per_bene": 500.0},
            {},
            (0.0, 0.0),
            {"as_bool": bool, "parse_specialty": lambda val: str(val).lower() if val else None},
        )
        assert assembled_map["cost_effective_bene_n"] == pytest.approx(0.0)
        assert evaluate_partb_cost_v41(assembled_map, candidate_map, False, 30) is None
        assert (
            evaluate_partb_cost_v41({**paired_obs_map, "cost_effective_bene_n": invalid_bene}, candidate_map, False, 30)
            is None
        )
    assert pooled_cost_bene_or_default({}, 150.0) == pytest.approx(150.0)
    assert _to_int(float("inf")) is None and _to_int(float("nan")) is None


def test_v41_clinical_safety_cap_thresholds_and_care_compare_invariance() -> None:
    """v4.1 raises clinical safety cap to 2.00/1.50 while keeping v4.0 frozen at 1.50/1.15 and Type-2 unchanged."""
    assert CLINICAL_SAFETY_CAP_APP_RR_MIN == pytest.approx(1.50)
    assert CLINICAL_SAFETY_CAP_CI90_LOW_MIN == pytest.approx(1.15)
    assert CLINICAL_SAFETY_CAP_APP_RR_MIN_V41 == pytest.approx(2.00)
    assert CLINICAL_SAFETY_CAP_CI90_LOW_MIN_V41 == pytest.approx(1.50)

    eff_high = _domain_row_map(math.log(0.75), 0.008, 0.80)
    approp_mod = _domain_row_map(math.log(1.75), 0.015, 0.85)
    approp_extreme = _domain_row_map(math.log(2.15), 0.015, 0.85)
    approp_wide = _domain_row_map(math.log(2.15), 0.090, 0.50)

    res_v40_mod = compute_clinician_clinical_quality(
        eff_high, approp_mod, qpp_observed=95.0, qpp_target=75.0, split_version=SPLIT_MODEL_VERSION_V4
    )
    res_v41_mod = compute_clinician_clinical_quality(
        eff_high, approp_mod, qpp_observed=95.0, qpp_target=75.0, split_version=SPLIT_MODEL_VERSION_V41
    )
    assert res_v40_mod["tier"] == "acceptable" and "utilization_safety_cap" in res_v40_mod["reasons"]
    assert res_v41_mod["tier"] == "high" and "utilization_safety_cap" not in res_v41_mod["reasons"]

    res_v41_ext = compute_clinician_clinical_quality(
        eff_high, approp_extreme, qpp_observed=95.0, qpp_target=75.0, split_version=SPLIT_MODEL_VERSION_V41
    )
    assert res_v41_ext["tier"] == "acceptable" and "utilization_safety_cap" in res_v41_ext["reasons"]

    res_v41_wide = compute_clinician_clinical_quality(
        eff_high, approp_wide, qpp_observed=95.0, qpp_target=75.0, split_version=SPLIT_MODEL_VERSION_V41
    )
    assert res_v41_wide["tier"] == "high" and "utilization_safety_cap" not in res_v41_wide["reasons"]

    care_compare_map = {
        "facility_type": "hospital",
        "medicare_ccn": "140001",
        "overall_rating": 4,
        "facility_name": "General Hospital",
    }
    cc_v40 = compute_care_compare_clinical_quality([care_compare_map], split_version=SPLIT_MODEL_VERSION_V4)
    cc_v41 = compute_care_compare_clinical_quality([care_compare_map], split_version=SPLIT_MODEL_VERSION_V41)
    assert cc_v41["score_0_100"] == pytest.approx(cc_v40["score_0_100"])
    assert cc_v41["tier"] == cc_v40["tier"]
    assert cc_v41["model_version"] == SPLIT_MODEL_VERSION_V41


def test_v41_measure_ids_and_qpp_payload_normalization() -> None:
    """Measure helpers emit v4.1 IDs and payload normalizer preserves org metadata."""
    dist = QppPeerDistribution(75.0, 12.0, 50, 30)
    eff_m = compute_effectiveness_measure_v41(90.0, "group", 90.0, 0.0, dist, org_member_count=60)
    cost_m = compute_qpp_cost_measure_v41(88.0, "group", dist, org_member_count=60)
    assert eff_m is not None and eff_m["measure_id"] == QPP_MEASURE_ID_V41 and QPP_MEASURE_ID_V41 != QPP_MEASURE_ID_V4
    assert (
        cost_m is not None
        and cost_m["measure_id"] == COST_QPP_MEASURE_ID_V41
        and COST_BENE_MEASURE_ID_V41 != COST_BENE_MEASURE_ID_V4
    )
    assert compute_effectiveness_measure_v41(0.0, "group", 0.0, 0.0, dist) is None
    assert compute_qpp_cost_measure_v41(0.0, "group", dist) is None

    norm = normalize_qpp_score_payload(
        {
            "quality_score": "84.5",
            "cost_score": "77.2",
            "final_score": "83.0",
            "attribution_type": " Group ",
            "quality_score_spread": "2.5",
            "reporting_row_count": "2",
            "org_pac_id": " 1234567890 ",
            "org_member_count": "42",
        },
        as_float=lambda val: float(val) if val is not None else None,
        as_int=lambda val: int(val) if val is not None else None,
    )
    assert norm["org_pac_id"] == "1234567890"
    assert norm["org_member_count"] == 42
    assert norm["cost_score"] == pytest.approx(77.2)
    assert norm["attribution_type"] == "group"

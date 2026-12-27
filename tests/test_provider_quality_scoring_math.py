# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit, boundary, and counterfactual tests for the canonical provider-quality v3.0 math kernel."""

from __future__ import annotations

import math
from pathlib import Path
from unittest.mock import AsyncMock

import pytest

from api.provider_quality_scoring import (
    LiveScoreRequest,
    ObservedQualityRequest,
    PrecomputedEstimateRequest,
    load_precomputed_estimated_mode_v3,
    load_provider_quality_observed_v3,
    score_live_candidates_v3,
)
from process.provider_quality_parts.scoring_math import (
    APPROP_DEFAULT_TAU_SQ,
    COST_BENE_DEFAULT_TAU_SQ,
    LOO_TAU_SQ_MAX,
    LOO_TAU_SQ_MIN,
    QppPeerDistribution,
    aggregate_domain_v3,
    combine_domains_v3,
    compute_appropriateness_measure_v3,
    compute_bene_cost_v3,
    compute_effectiveness_measure_v3,
    compute_procedure_cost_v3,
    confidence_band_from_score,
    cost_level_from_rr,
    estimated_confidence_v3,
    evaluate_tier_v3,
    is_valid_qpp_quality_score,
    leave_one_out_log_stats,
    leave_one_out_qpp_quantiles,
    logistic_score_from_rr,
    round_half_up_2,
    sanitize_svi_score,
)


def _exact_percentile_cont(sorted_values: list[float], fraction: float) -> float:
    count = len(sorted_values)
    assert count > 0
    position = (count - 1) * fraction
    low_idx = math.floor(position)
    high_idx = math.ceil(position)
    if low_idx == high_idx:
        return float(sorted_values[low_idx])
    weight = position - low_idx
    return float(sorted_values[low_idx]) + weight * (float(sorted_values[high_idx]) - float(sorted_values[low_idx]))


def _order_stat_triplet(sorted_values: list[float], fraction: float) -> tuple[float, float, float]:
    count = len(sorted_values)
    assert count >= 3
    base_idx = math.floor((count - 2) * fraction)
    return (
        float(sorted_values[base_idx]),
        float(sorted_values[base_idx + 1]),
        float(sorted_values[base_idx + 2]),
    )


def test_round_half_up_matches_postgres_numeric_rounding():
    assert round_half_up_2(2.675) == 2.68
    assert round_half_up_2(50.005) == 50.01
    assert round_half_up_2(-1.005) == -1.01
    assert round_half_up_2(None) == 0.0
    assert round_half_up_2(float("nan")) == 0.0
    assert round_half_up_2(float("inf")) == 0.0


def test_configured_model_version_default_is_unified_across_worker_and_api(monkeypatch):
    """Worker config and Pricing API share one canonical v5.0 model-version default."""
    from api.endpoint import pricing as pricing_module
    from process.provider_quality_parts import config as quality_config
    from process.provider_quality_parts.scoring_math import (
        DEFAULT_PROVIDER_QUALITY_MODEL_VERSION,
        MODEL_VERSION_V50,
        PROVIDER_QUALITY_MODEL_VERSION_ENV,
        resolve_configured_model_version,
    )

    monkeypatch.delenv(PROVIDER_QUALITY_MODEL_VERSION_ENV, raising=False)
    assert DEFAULT_PROVIDER_QUALITY_MODEL_VERSION == MODEL_VERSION_V50
    assert resolve_configured_model_version() == MODEL_VERSION_V50
    assert quality_config.PROVIDER_QUALITY_MODEL_VERSION == pricing_module.PROVIDER_QUALITY_MODEL_VERSION
    monkeypatch.setenv(PROVIDER_QUALITY_MODEL_VERSION_ENV, " v5.0.2 ")
    assert resolve_configured_model_version() == "v5.0.2"
    monkeypatch.setenv(PROVIDER_QUALITY_MODEL_VERSION_ENV, "   ")
    assert resolve_configured_model_version() == MODEL_VERSION_V50


def test_sanitize_svi_score_rejects_sentinels_and_non_finite():
    assert sanitize_svi_score(0.0) == 0.0
    assert sanitize_svi_score(0.5432) == pytest.approx(0.5432)
    assert sanitize_svi_score(1.0) == 1.0
    for invalid_value in (-999.0, -999, -0.001, 1.001, None, True, "", "NA", float("nan"), float("inf")):
        assert sanitize_svi_score(invalid_value) is None


def test_winsorized_loo_eliminates_extreme_outlier_self_subtraction_error():
    """Exact winsorized LOO matches brute-force leave-one-out even for extreme unclamped outliers."""
    base_peers = [math.log(100.0)] * 29
    extreme_self = math.log(10000.0)
    raw_values = [*base_peers, extreme_self]
    p01 = _exact_percentile_cont(sorted(raw_values), 0.01)
    p99 = _exact_percentile_cont(sorted(raw_values), 0.99)
    winsorized_values = [min(p99, max(p01, val)) for val in raw_values]

    loo_n, loo_mean, loo_tau_sq = leave_one_out_log_stats(
        len(winsorized_values),
        sum(winsorized_values),
        sum(val * val for val in winsorized_values),
        is_member=True,
        self_log=extreme_self,
        default_tau_sq=COST_BENE_DEFAULT_TAU_SQ,
        winsor_low=p01,
        winsor_high=p99,
    )
    assert loo_n == 29
    assert loo_mean == pytest.approx(math.log(100.0), abs=1e-12)
    assert loo_tau_sq == pytest.approx(LOO_TAU_SQ_MIN, abs=1e-12)


def test_loo_log_stats_non_member_and_variance_clamping():
    values = [0.0, 4.0, 8.0, 12.0]
    loo_n, loo_mean, loo_tau_sq = leave_one_out_log_stats(
        len(values),
        sum(values),
        sum(val * val for val in values),
        is_member=False,
        self_log=0.0,
        default_tau_sq=APPROP_DEFAULT_TAU_SQ,
    )
    assert loo_n == 4
    assert loo_mean == pytest.approx(6.0, abs=1e-12)
    assert loo_tau_sq == pytest.approx(LOO_TAU_SQ_MAX, abs=1e-12)

    single_n, single_mean, single_tau = leave_one_out_log_stats(
        1, 2.0, 4.0, is_member=True, self_log=2.0, default_tau_sq=0.15
    )
    assert (single_n, single_mean, single_tau) == (0, None, 0.15)


@pytest.mark.parametrize(
    "scores",
    [
        [0.0] * 15 + [95.0] + [100.0] * 15,
        [10.0, 20.0, 30.0, 40.0, 50.0, 60.0],
        [75.0] * 12,
        [12.5, 44.0, 44.0, 44.0, 80.0, 91.2, 99.5, 100.0, 100.0],
    ],
)
def test_exact_o1_loo_qpp_quantiles_match_bruteforce_for_every_member(scores):
    sorted_scores = sorted(scores)
    q25_triplet = _order_stat_triplet(sorted_scores, 0.25)
    q50_triplet = _order_stat_triplet(sorted_scores, 0.50)
    q75_triplet = _order_stat_triplet(sorted_scores, 0.75)

    for idx, self_score in enumerate(sorted_scores):
        remaining = sorted_scores[:idx] + sorted_scores[idx + 1 :]
        expected_median = _exact_percentile_cont(remaining, 0.50)
        expected_iqr = max(_exact_percentile_cont(remaining, 0.75) - _exact_percentile_cont(remaining, 0.25), 0.0)
        loo_n, loo_median, loo_iqr = leave_one_out_qpp_quantiles(
            len(sorted_scores),
            is_member=True,
            self_qpp=self_score,
            q25_triplet=q25_triplet,
            q50_triplet=q50_triplet,
            q75_triplet=q75_triplet,
        )
        assert loo_n == len(sorted_scores) - 1
        assert loo_median == pytest.approx(expected_median, abs=1e-12)
        assert loo_iqr == pytest.approx(expected_iqr, abs=1e-12)

    non_member_n, non_member_med, non_member_iqr = leave_one_out_qpp_quantiles(
        len(sorted_scores),
        is_member=False,
        self_qpp=50.0,
        q25_triplet=q25_triplet,
        q50_triplet=q50_triplet,
        q75_triplet=q75_triplet,
        fallback_median=_exact_percentile_cont(sorted_scores, 0.50),
        fallback_iqr=max(
            _exact_percentile_cont(sorted_scores, 0.75) - _exact_percentile_cont(sorted_scores, 0.25),
            0.0,
        ),
    )
    assert non_member_n == len(sorted_scores)
    assert non_member_med == pytest.approx(_exact_percentile_cont(sorted_scores, 0.50), abs=1e-12)
    assert non_member_iqr == pytest.approx(
        max(_exact_percentile_cont(sorted_scores, 0.75) - _exact_percentile_cont(sorted_scores, 0.25), 0.0),
        abs=1e-12,
    )


@pytest.mark.parametrize(
    ("quality_score", "attribution_type", "final_score", "expected"),
    [
        (0.0, "apm", 59.9, True),
        (0.0, "apm", 60.0, False),
        (0.0, "apm_entity", 92.0, False),
        (0.0, "individual", 95.0, True),
        (0.0, "group", 95.0, True),
        (85.0, "apm", 95.0, True),
        (-0.1, "individual", 50.0, False),
        (100.1, "individual", 50.0, False),
        (None, "individual", 50.0, False),
        (float("nan"), "individual", 50.0, False),
    ],
)
def test_qpp_validity_apm_zero_placeholder_boundaries(quality_score, attribution_type, final_score, expected):
    assert is_valid_qpp_quality_score(quality_score, attribution_type, final_score) is expected


def test_measure_kernels_enforce_deadbands_gates_and_uncertainty():
    below_deadband = compute_appropriateness_measure_v3(1.24, 100.0, 50, 0.0, 0.12, 30)
    assert below_deadband is not None
    assert below_deadband["log_risk_ratio"] == pytest.approx(0.0)
    assert below_deadband["risk_ratio"] == pytest.approx(1.0)

    above_deadband = compute_appropriateness_measure_v3(2.0, 100.0, 50, 0.0, 0.12, 30)
    assert above_deadband is not None
    assert above_deadband["risk_ratio"] > 1.0

    assert compute_bene_cost_v3(500.0, 10.0, 50, math.log(500.0), 0.15, 30) is None
    valid_cost = compute_bene_cost_v3(400.0, 50.0, 50, math.log(500.0), 0.15, 30)
    assert valid_cost is not None
    assert valid_cost["risk_ratio"] < 1.0

    assert compute_procedure_cost_v3(0.85, 19.0, 0.80, 0.80, 50, 30) is None
    assert compute_procedure_cost_v3(0.85, 50.0, 0.49, 0.80, 50, 30) is None
    assert compute_procedure_cost_v3(0.85, 50.0, 0.80, 0.39, 50, 30) is None
    valid_oe = compute_procedure_cost_v3(0.85, 50.0, 0.80, 0.80, 50, 30)
    assert valid_oe is not None
    assert valid_oe["risk_ratio"] < 1.0

    peer_dist = QppPeerDistribution(median=80.0, iqr=13.49, peer_n=100, min_peer_n=30)
    ind_qpp = compute_effectiveness_measure_v3(95.0, "individual", 95.0, 0.0, peer_dist, reporting_row_count=2)
    grp_qpp = compute_effectiveness_measure_v3(95.0, "group", 95.0, 0.0, peer_dist, reporting_row_count=3)
    conflict_qpp = compute_effectiveness_measure_v3(95.0, "group", 95.0, 25.0, peer_dist, reporting_row_count=4)
    assert ind_qpp is not None and grp_qpp is not None and conflict_qpp is not None
    assert ind_qpp["evidence_n"] == 2.0
    assert grp_qpp["evidence_n"] == 3.0
    assert ind_qpp["risk_ratio"] < 1.0
    assert ind_qpp["shrinkage_reliability"] > grp_qpp["shrinkage_reliability"] > conflict_qpp["shrinkage_reliability"]


def test_aggregate_domain_rejects_more_than_four_measures():
    bene_cost = compute_bene_cost_v3(450.0, 80.0, 60, math.log(500.0), 0.15, 30)
    proc_cost = compute_procedure_cost_v3(0.90, 80.0, 0.80, 0.80, 60, 30)
    assert bene_cost is not None and proc_cost is not None

    assert aggregate_domain_v3("cost", []) is None
    single_dom = aggregate_domain_v3("cost", [bene_cost])
    dual_dom = aggregate_domain_v3("cost", [bene_cost, proc_cost])
    quad_dom = aggregate_domain_v3("cost", [bene_cost, proc_cost, bene_cost, proc_cost])
    assert single_dom is not None and dual_dom is not None and quad_dom is not None
    assert dual_dom["log_variance"] < max(bene_cost["log_variance"], proc_cost["log_variance"])
    assert quad_dom["measure_count"] == 4
    with pytest.raises(ValueError, match="Unsupported measure count"):
        aggregate_domain_v3("cost", [bene_cost, proc_cost, bene_cost, proc_cost, bene_cost])


def test_confidence_fixes_single_bene_paradox_and_qpp_only_inversion():
    one_bene_approp = compute_appropriateness_measure_v3(1.0, 1.0, 50, 0.0, 0.04, 30)
    assert one_bene_approp is not None
    one_bene_score = combine_domains_v3({"appropriateness": aggregate_domain_v3("appropriateness", [one_bene_approp])})
    assert one_bene_score is not None
    assert one_bene_score["confidence_0_100"] < 25.0
    assert one_bene_score["confidence_band"] == "low"

    peer_dist = QppPeerDistribution(median=80.0, iqr=15.0, peer_n=200, min_peer_n=30)
    qpp_only_measure = compute_effectiveness_measure_v3(95.0, "individual", 95.0, 0.0, peer_dist, reporting_row_count=1)
    assert qpp_only_measure is not None
    qpp_only_score = combine_domains_v3({"effectiveness": aggregate_domain_v3("effectiveness", [qpp_only_measure])})

    claims_cost = compute_bene_cost_v3(380.0, 120.0, 200, math.log(500.0), 0.15, 30)
    claims_oe = compute_procedure_cost_v3(0.76, 120.0, 0.85, 0.85, 200, 30)
    claims_approp = compute_appropriateness_measure_v3(1.0, 120.0, 200, 0.0, 0.12, 30)
    assert claims_cost is not None and claims_oe is not None and claims_approp is not None
    claims_only_score = combine_domains_v3(
        {
            "cost": aggregate_domain_v3("cost", [claims_cost, claims_oe]),
            "appropriateness": aggregate_domain_v3("appropriateness", [claims_approp]),
        }
    )
    assert qpp_only_score is not None and claims_only_score is not None
    assert qpp_only_score["confidence_0_100"] < 55.0
    assert qpp_only_score["tier"] == "acceptable"
    assert claims_only_score["confidence_0_100"] > qpp_only_score["confidence_0_100"]
    assert claims_only_score["data_coverage_0_100"] == 60.0
    assert qpp_only_score["data_coverage_0_100"] == 40.0


def test_symmetric_tiers_borderline_and_cost_levels():
    high_eval = evaluate_tier_v3(0.869, 0.78, 0.99, 60.0)
    assert high_eval["tier"] == "high"
    assert high_eval["borderline_status"] is False

    low_eval = evaluate_tier_v3(1.15, 1.01, 1.28, 60.0)
    assert low_eval["tier"] == "low"
    assert low_eval["borderline_status"] is False

    conf_downgraded = evaluate_tier_v3(0.80, 0.70, 0.92, 54.99)
    assert conf_downgraded["tier"] == "acceptable"
    assert conf_downgraded["borderline_status"] is True

    assert evaluate_tier_v3(0.0, 0.0, 0.0, 80.0)["tier"] is None
    assert cost_level_from_rr(0.799) == "$"
    assert cost_level_from_rr(0.80) == "$$"
    assert cost_level_from_rr(0.90) == "$$"
    assert cost_level_from_rr(0.91) == "$$$"
    assert cost_level_from_rr(1.10) == "$$$"
    assert cost_level_from_rr(1.25) == "$$$$"
    assert cost_level_from_rr(1.251) == "$$$$$"
    assert cost_level_from_rr(None) is None
    assert confidence_band_from_score(80.0) == "high"
    assert confidence_band_from_score(55.0) == "medium"
    assert confidence_band_from_score(10.0) == "low"
    assert confidence_band_from_score(0.0) == "none"
    assert logistic_score_from_rr(1.0) == 50.0


def test_estimated_confidence_ignores_unknown_sentinels_and_caps_at_40():
    unknown_profile_by_field = {
        "taxonomy_code": "unknown",
        "specialty_key": "UNKNOWN",
        "zip5": "unknown",
        "state_key": "unknown",
        "provider_class": "unknown",
        "location_source": "unknown",
    }
    assert estimated_confidence_v3(unknown_profile_by_field, 0) == 12.0
    rich_profile_by_field = {
        "taxonomy_code": "207Q00000X",
        "specialty_key": "family_medicine",
        "zip5": "60601",
        "state_key": "IL",
        "provider_class": "individual",
        "location_source": "cms_doctors",
    }
    assert estimated_confidence_v3(rich_profile_by_field, 500) == 40.0


def _live_national_candidate() -> dict[str, object]:
    return {
        "geography_scope": "national",
        "selected_geography": "national",
        "cohort_level": "L1",
        "peer_count": 150,
        "min_peer_n": 100,
        "payload_lower": {
            "peer_n_cost": 150,
            "target_log_cost_sum": 150 * math.log(500.0),
            "target_log_cost_sq_sum": 150 * (math.log(500.0) ** 2 + 0.15),
            "peer_n_appropriateness": 150,
            "target_log_appropriateness_sum": 150 * math.log(2.0),
            "target_log_appropriateness_sq_sum": 150 * (math.log(2.0) ** 2 + 0.12),
        },
    }


def _score_live_with_rx(total_rx_claims: float) -> dict[str, object]:
    return score_live_candidates_v3(
        LiveScoreRequest(
            benchmark_mode="national",
            observed_by_field={
                "effective_bene_n": 80.0,
                "cost_med_per_bene": 420.0,
                "utilization_day_rate": 2.0,
                "total_rx_claims": total_rx_claims,
                "provider_class": "individual",
                "location_source": "cms_doctors",
                "feature_specialty_key": "family_medicine",
                "feature_taxonomy_code": "207Q00000X",
            },
            candidates=[_live_national_candidate()],
            specialty_key="family_medicine",
            taxonomy_code="207Q00000X",
            procedure_match_threshold=0.8,
            build_candidate_context=lambda *_args: {"cohort_context": {"selected_geography": "national"}},
            build_mode_payload=lambda score_map, domains, cohort_context=None: {
                **score_map,
                "domains": domains,
                "cohort_context": cohort_context,
            },
        )
    )


def test_counterfactual_volume_doubling_increases_confidence():
    base_cost = compute_bene_cost_v3(420.0, 40.0, 120, math.log(500.0), 0.15, 30)
    doubled_cost = compute_bene_cost_v3(420.0, 80.0, 120, math.log(500.0), 0.15, 30)
    assert base_cost is not None and doubled_cost is not None
    assert doubled_cost["log_variance"] < base_cost["log_variance"]
    assert doubled_cost["shrinkage_reliability"] > base_cost["shrinkage_reliability"]

    base_score = combine_domains_v3({"cost": aggregate_domain_v3("cost", [base_cost])})
    doubled_score = combine_domains_v3({"cost": aggregate_domain_v3("cost", [doubled_cost])})
    assert base_score is not None and doubled_score is not None
    assert doubled_score["confidence_0_100"] > base_score["confidence_0_100"]


def test_counterfactual_rx_presence_does_not_alter_v3_score():
    with_rx = _score_live_with_rx(5000.0)
    without_rx = _score_live_with_rx(0.0)
    assert isinstance(without_rx["score_0_100"], (int, float))
    assert isinstance(without_rx["risk_ratio_point"], (int, float))
    assert without_rx["tier"] is not None
    assert with_rx["score_0_100"] == without_rx["score_0_100"]
    assert with_rx["risk_ratio_point"] == without_rx["risk_ratio_point"]
    assert with_rx["tier"] == without_rx["tier"]
    assert with_rx["has_rx"] is True
    assert without_rx["has_rx"] is False


class _StaticResult:
    def __init__(self, row_map):
        self._row_map = row_map

    def first(self):
        return self._row_map

    def all(self):
        return (
            list(self._row_map)
            if isinstance(self._row_map, list)
            else ([] if self._row_map is None else [self._row_map])
        )

    def scalar(self):
        return self._row_map


class _StaticSession:
    def __init__(self, responses):
        self._responses = list(responses)
        self.queries = []

    async def execute(self, stmt, params=None):
        self.queries.append((str(stmt), params))
        return self._responses.pop(0)


def _sample_precomputed_peer_row_map() -> dict[str, object]:
    return {
        "geography_scope": "state",
        "geography_value": "state:IL",
        "cohort_level": "L2",
        "specialty_key": "family_medicine",
        "taxonomy_code": "all",
        "est_peer_n": 42,
        "est_rr_point": 0.96,
        "est_rr_p10": 0.80,
        "est_rr_p25": 0.88,
        "est_rr_p75": 1.05,
        "est_rr_p90": 1.15,
        "est_score_0_100": 53.82,
        "est_rr_cost": 0.94,
        "est_rr_approp": 1.00,
        "est_rr_effect": 0.98,
    }


@pytest.mark.asyncio
async def test_precomputed_estimate_returns_peer_distribution_without_fake_ci():
    """Verify O(1) precomputed estimates expose peer distribution without fabricated CIs."""
    session = _StaticSession([_StaticResult(_sample_precomputed_peer_row_map())])
    mode_doc = await load_precomputed_estimated_mode_v3(
        session,
        PrecomputedEstimateRequest(
            schema="mrf",
            peer_target_table="pricing_provider_quality_peer_target",
            profile_by_field={
                "state_key": "IL",
                "zip5": "60601",
                "provider_class": "individual",
                "location_source": "cms_doctors",
                "specialty_key": "family_medicine",
            },
            year=2024,
            mode="state",
            specialty_key="family_medicine",
            taxonomy_code=None,
            provider_class="individual",
        ),
        {
            "row_to_dict": lambda row_map: dict(row_map),
            "selected_geo_label": lambda scope, geo_val: str(geo_val),
            "data_coverage": lambda _profile: 35.0,
            "build_mode_payload": lambda score_map, domains, cohort_context=None: {
                **score_map,
                "domains": domains,
                "cohort_context": cohort_context,
            },
        },
    )
    assert mode_doc is not None
    assert mode_doc["score_method"] == "estimated"
    assert mode_doc["tier"] == "acceptable"
    assert mode_doc["ci75_low"] is None
    assert mode_doc["ci90_high"] is None
    assert mode_doc["domains"]["cost"]["evidence_n"] is None
    assert mode_doc["peer_distribution"] == {"p10": 0.80, "p25": 0.88, "p50": 0.96, "p75": 1.05, "p90": 1.15}
    assert session.queries[0][1]["tax_0"] == "all"


@pytest.mark.asyncio
async def test_observed_loader_supports_qpp_only_provider_without_claims_row():
    from sqlalchemy import Column, Integer, MetaData, Table

    dummy_table = Table(
        "pricing_provider",
        MetaData(),
        Column("npi", Integer),
        Column("year", Integer),
    )
    session = _StaticSession(
        [
            _StaticResult(None),
            _StaticResult(
                {
                    "npi": 1234567890,
                    "year": 2024,
                    "state": "IL",
                    "zip5": "60601",
                    "provider_class": "individual",
                    "location_source": "cms_doctors",
                    "specialty_key": "internal_medicine",
                    "taxonomy_code": "207R00000X",
                }
            ),
            _StaticResult([]),
        ]
    )
    observed_map = await load_provider_quality_observed_v3(
        session,
        ObservedQualityRequest(
            schema="mrf",
            feature_table="pricing_provider_quality_feature",
            provider_table=dummy_table,
            npi=1234567890,
            year=2024,
        ),
        {
            "is_table_available": AsyncMock(return_value=True),
            "load_qpp_scores": AsyncMock(
                return_value={"quality_score": 88.0, "attribution_type": "individual", "reporting_row_count": 1}
            ),
            "load_rx_totals": AsyncMock(return_value=(0.0, 0.0)),
            "row_to_dict": lambda row_map: dict(row_map),
            "parse_specialty": lambda raw: raw,
            "as_bool": lambda raw: bool(raw),
        },
    )
    assert observed_map is not None
    assert observed_map["qpp_quality_score"] == 88.0
    assert observed_map["feature_specialty_key"] == "internal_medicine"
    assert observed_map["feature_taxonomy_code"] == "207R00000X"


def test_publish_lock_error_classifier_and_shard_bounds():
    from process.provider_quality_parts import materialize_shards, publish_helpers

    class _PgCodeError(RuntimeError):
        pgcode = "55P03"

    assert publish_helpers._is_lock_timeout_error(_PgCodeError("busy")) is True
    assert publish_helpers._is_lock_timeout_error(RuntimeError("canceling statement due to lock timeout")) is True
    assert publish_helpers._is_lock_timeout_error(RuntimeError("syntax error")) is False
    assert materialize_shards._parse_shard_npi_bounds({"npi_lower": "100", "npi_upper": "200"}) == (100, 200)
    assert materialize_shards._parse_shard_npi_bounds({}) == (None, None)


@pytest.mark.asyncio
async def test_publish_helpers_preserve_compatible_years_and_count_stage(monkeypatch):
    from contextlib import asynccontextmanager

    from process.provider_quality_parts import publish_helpers

    executed_statements: list[str] = []

    class _FakeDb:
        @asynccontextmanager
        async def transaction(self):
            yield

        async def all(self, sql, **_kwargs):
            executed_statements.append(sql)
            return [{"year": 2023}]

        async def status(self, sql, **_kwargs):
            executed_statements.append(sql)

        async def scalar(self, sql, **_kwargs):
            executed_statements.append(sql)
            return 17

    class _DummyStage:
        __tablename__ = "stage_score"

    monkeypatch.setattr(publish_helpers, "db", _FakeDb())
    monkeypatch.setattr(publish_helpers, "_is_table_available", AsyncMock(return_value=True))
    monkeypatch.setattr(publish_helpers, "_table_columns", AsyncMock(return_value={"npi", "year", "model_version"}))

    compat = await publish_helpers._compatible_prior_years("mrf", (2024,))
    assert compat == (2023,)
    preserved = await publish_helpers._preserve_prior_years_in_stage(
        {"PricingProviderQualityScore": _DummyStage}, "mrf", (2024,)
    )
    assert preserved == (2023,)
    assert any("INSERT INTO mrf.stage_score" in stmt for stmt in executed_statements)
    counts_by_metric = await publish_helpers._collect_stage_row_counts(
        {"PricingProviderQualityScore": _DummyStage}, "mrf", (2024,)
    )
    assert counts_by_metric["score_rows"] == 17
    assert counts_by_metric["qpp_rows"] == 0


@pytest.mark.asyncio
async def test_claims_pricing_unsorted_aba_input_partitions_without_loss(tmp_path, monkeypatch):
    """Sorted and unsorted A/B/A provider_service CSVs produce identical rows via loader entrypoint."""
    import importlib

    claims_pricing = importlib.import_module("process.claims_pricing")
    header = (
        "Rndrng_NPI,HCPCS_Cd,HCPCS_Drug_Ind,Place_Of_Srvc,Tot_Benes,Tot_Srvcs,Tot_Bene_Day_Srvcs,"
        "Avg_Mdcr_Alowd_Amt,Avg_Mdcr_Stdzd_Amt,Avg_Sbmtd_Chrg,Rndrng_Prvdr_State_Abrvtn,Rndrng_Prvdr_Zip5\n"
    )
    row_a1 = "1000000001,99213,Y,O,10,15,12,100.0,95.0,200.0,IL,60601\n"
    row_a2 = "1000000001,99213,N,O,10,5,4,100.0,95.0,200.0,IL,60601\n"
    row_a3 = "1000000001,99213,N,O,10,2,2,100.0,95.0,200.0,IL,60601\n"
    row_b1 = "1000000002,99213,N,O,5,8,6,90.0,85.0,180.0,IL,60601\n"
    sorted_csv = tmp_path / "sorted_provider_service.csv"
    unsorted_csv = tmp_path / "unsorted_provider_service.csv"
    sorted_csv.write_text(header + row_a1 + row_a2 + row_a3 + row_b1, encoding="utf-8")
    unsorted_csv.write_text(header + row_a1 + row_b1 + row_a2 + row_a3, encoding="utf-8")

    class _DummyProc:
        __tablename__ = "dummy_proc"

    class _DummyLoc:
        __tablename__ = "dummy_loc"

    async def _run_loader(
        csv_file: Path,
    ) -> tuple[dict[tuple[object, ...], dict[str, object]], dict[object, dict[str, object]]]:
        procs_by_key: dict[tuple[object, ...], dict[str, object]] = {}
        locs_by_key: dict[object, dict[str, object]] = {}

        async def _capture_push(rows, model_cls):
            for entry in rows:
                cleaned_by_field = {key: val for key, val in entry.items() if key != "updated_at"}
                if model_cls is _DummyLoc:
                    locs_by_key[cleaned_by_field["location_key"]] = cleaned_by_field
                else:
                    procs_by_key[
                        (cleaned_by_field["npi"], cleaned_by_field["year"], cleaned_by_field["procedure_code"])
                    ] = cleaned_by_field

        monkeypatch.setattr(claims_pricing, "_push_objects_with_retry", _capture_push)
        await claims_pricing._load_provider_service_rows(
            str(csv_file), _DummyProc, _DummyLoc, year=2024, test_mode=False
        )
        return procs_by_key, locs_by_key

    sorted_procs, sorted_locs = await _run_loader(sorted_csv)
    unsorted_procs, unsorted_locs = await _run_loader(unsorted_csv)
    assert sorted_procs == unsorted_procs and sorted_locs == unsorted_locs
    npi1_loc = next(val for val in unsorted_locs.values() if val["npi"] == 1000000001)
    assert npi1_loc["total_services"] == pytest.approx(22.0)
    assert npi1_loc["total_beneficiary_day_services"] == pytest.approx(18.0)
    assert npi1_loc["drug_ind"] is None


def test_cms_suppressed_fallback_and_candidate_loo_membership():
    """CMS <11 suppressed rows do not leak drug spend; L2 LOO stays True under taxonomy override."""
    from api.provider_quality_scoring import _fallback_claims_metrics, _is_candidate_self_member

    suppressed_by_field = {
        "total_beneficiaries": 25.0,
        "total_allowed_amount": 90000.0,
        "total_services": 40.0,
        "med_tot_benes": None,
        "med_tot_allowed_amount": None,
        "drug_tot_allowed_amount": None,
        "bene_avg_age": 72.5,
    }
    assert _fallback_claims_metrics(suppressed_by_field) == (None, None, None)

    observed_by_field = {
        "provider_class": "individual",
        "feature_specialty_key": "internal_medicine",
        "feature_taxonomy_code": "207R00000X",
        "state_key": "IL",
        "zip5": "60601",
    }
    l2_zip_ring_map = {
        "cohort_level": "L2",
        "geography_scope": "zip",
        "selected_geography": "zip:60601:r10",
        "payload_lower": {"specialty_key": "internal_medicine", "taxonomy_code": "all", "provider_class": "individual"},
    }
    l1_other_tax_map = {
        "cohort_level": "L1",
        "geography_scope": "state",
        "selected_geography": "state:IL",
        "payload_lower": {
            "specialty_key": "internal_medicine",
            "taxonomy_code": "207RC0000X",
            "provider_class": "individual",
        },
    }
    assert _is_candidate_self_member(observed_by_field, l2_zip_ring_map) is True
    assert _is_candidate_self_member(observed_by_field, l1_other_tax_map) is False


def _make_finalize_ctx(
    provider_quality: object,
    *,
    manifest: dict[str, object],
    done_chunks: int = 2,
    include_svi: bool = False,
) -> object:
    class _StageTable:
        def __init__(self, name: str):
            self.__tablename__ = name

    classes_by_name: dict[str, object] = {
        "PricingProviderQualityScore": _StageTable("stage_score"),
        "PricingQppProvider": _StageTable("stage_qpp"),
    }
    if include_svi:
        classes_by_name["PricingSviZcta"] = _StageTable("stage_svi")
    return provider_quality._FinalizeExecutionContext(
        run_id="r1",
        schema="mrf",
        import_id_val="pq",
        stage_suffix="s1",
        is_test_mode=False,
        manifest=manifest,
        classes=classes_by_name,
        is_degraded_run=False,
        is_test_or_degraded=False,
        total_chunks=2,
        done_chunks=done_chunks,
    )


@pytest.mark.asyncio
async def test_validate_stage_ready_for_publish_rejects_empty_and_incomplete():
    """Pre-publish stage gate blocks empty metrics, empty QPP provenance, and incomplete chunks."""
    import importlib

    provider_quality = importlib.import_module("process.provider_quality")
    valid_manifest_by_key = {
        "run_id": "r1",
        "stage_suffix": "s1",
        "sources": {"qpp_provider": [{"reporting_year": 2024}], "svi_zcta": [{"reporting_year": 2024}]},
    }
    valid_counts_by_metric = {"score_rows": 10, "measure_rows": 10, "domain_rows": 10, "qpp_rows": 5, "svi_rows": 5}
    with pytest.raises(RuntimeError, match="empty"):
        await provider_quality._validate_stage_ready_for_publish(
            _make_finalize_ctx(provider_quality, manifest=valid_manifest_by_key), {"score_rows": 0}, (2024,)
        )

    missing_qpp_manifest_by_key = {
        "run_id": "r1",
        "stage_suffix": "s1",
        "sources": {"qpp_provider": [], "svi_zcta": [{"reporting_year": 2024}]},
    }
    with pytest.raises(RuntimeError, match="QPP"):
        await provider_quality._validate_stage_ready_for_publish(
            _make_finalize_ctx(provider_quality, manifest=missing_qpp_manifest_by_key), valid_counts_by_metric, (2024,)
        )

    with pytest.raises(RuntimeError, match="Incomplete"):
        await provider_quality._validate_stage_ready_for_publish(
            _make_finalize_ctx(provider_quality, manifest=valid_manifest_by_key, done_chunks=1),
            valid_counts_by_metric,
            (2024,),
        )

    with pytest.raises(RuntimeError, match="Incomplete"):
        await provider_quality._validate_stage_ready_for_publish(
            _make_finalize_ctx(provider_quality, manifest={**valid_manifest_by_key, "total_chunks": 3}, done_chunks=2),
            valid_counts_by_metric,
            (2024,),
        )

    for blank_manifest in (
        {"stage_suffix": "s1"},
        {"run_id": "", "stage_suffix": "s1"},
        {"run_id": "   ", "stage_suffix": "s1"},
    ):
        with pytest.raises(RuntimeError, match="Manifest run_id"):
            await provider_quality._validate_stage_ready_for_publish(
                _make_finalize_ctx(provider_quality, manifest=blank_manifest), valid_counts_by_metric, (2024,)
            )
        with pytest.raises(RuntimeError, match="Manifest run_id"):
            provider_quality._validate_sharded_finalize_preconditions(
                _make_finalize_ctx(provider_quality, manifest=blank_manifest)
            )


@pytest.mark.asyncio
async def test_validate_stage_requires_per_year_coverage(monkeypatch):
    """Pre-publish stage gate verifies every target year has QPP, SVI, and usable score rows."""
    import importlib

    provider_quality = importlib.import_module("process.provider_quality")
    manifest_by_key = {
        "run_id": "r1",
        "stage_suffix": "s1",
        "sources": {"qpp_provider": [{"reporting_year": 2024}], "svi_zcta": [{"reporting_year": 2024}]},
    }
    base_ctx = _make_finalize_ctx(provider_quality, manifest=manifest_by_key, include_svi=True)
    valid_counts_by_metric = {"score_rows": 10, "measure_rows": 10, "domain_rows": 10, "qpp_rows": 5, "svi_rows": 5}
    monkeypatch.setattr(
        provider_quality.db,
        "all",
        AsyncMock(side_effect=[[{"year": 2023, "cnt": 5}, {"year": 2024, "cnt": 5}], [{"year": 2023, "cnt": 5}]]),
    )
    with pytest.raises(RuntimeError, match="SVI source rows missing target years"):
        await provider_quality._validate_stage_ready_for_publish(base_ctx, valid_counts_by_metric, (2023, 2024))

    monkeypatch.setattr(provider_quality.db, "all", AsyncMock(return_value=[{"year": 2024, "cnt": 10}]))
    await provider_quality._validate_stage_ready_for_publish(base_ctx, valid_counts_by_metric, (2024,))


@pytest.mark.asyncio
async def test_materialize_progress_uses_phase_scard_recovery():
    """Phase-specific Redis completion sets ignore stale INCRBY from previous phases."""
    from process.provider_quality_parts import state

    class _FakeRedis:
        def __init__(self):
            self.kv: dict[str, str] = {}
            self.sets: dict[str, set[str]] = {}

        async def set(self, key, val, ex=None):
            self.kv[key] = str(val)

        async def get(self, key):
            return self.kv.get(key)

        async def incrby(self, key, amount):
            updated = int(self.kv.get(key, "0")) + int(amount)
            self.kv[key] = str(updated)
            return updated

        async def delete(self, *keys):
            for key in keys:
                self.kv.pop(key, None)
                self.sets.pop(key, None)

        async def sadd(self, key, member):
            bucket = self.sets.setdefault(key, set())
            if member in bucket:
                return 0
            bucket.add(member)
            return 1

        async def scard(self, key):
            return len(self.sets.get(key, set()))

        async def expire(self, _key, _ttl):
            return 1

    redis = _FakeRedis()
    await state._set_materialize_phase(redis, "run1", "measure", total=2)
    assert await state._is_new_materialize_shard_completion(redis, "run1", "measure:0", phase="measure") is True
    assert await state._is_new_materialize_shard_completion(redis, "run1", "measure:0", phase="measure") is False
    assert await state._get_materialize_progress(redis, "run1") == (2, 1, 0)
    await state._set_materialize_phase(redis, "run1", "domain", total=2)
    await state._mark_materialize_done(redis, "run1")
    await state._mark_materialize_done(redis, "run1")
    assert await state._is_new_materialize_shard_completion(redis, "run1", "domain:0", phase="domain") is True
    assert await state._get_materialize_progress(redis, "run1") == (2, 1, 0)


def test_fallback_claims_metrics_applies_hcc_damping():
    """Fallback claims metrics apply v3.0 HCC damping when feature table is absent."""
    from api.provider_quality_scoring import _fallback_claims_metrics

    hcc_provider_by_field = {
        "med_tot_benes": 50.0,
        "med_tot_srvcs": 300.0,
        "med_tot_standardized_amount": 100000.0,
        "bene_avg_risk_score": 2.0,
    }
    eff_benes, adj_cost, adj_util = _fallback_claims_metrics(hcc_provider_by_field)
    assert eff_benes == 50.0
    assert adj_cost == pytest.approx(2000.0 / (2.0**0.70), rel=1e-6)
    assert adj_util == pytest.approx(6.0 / (2.0**0.40), rel=1e-6)


def test_v3_candidate_filters_reject_unrelated_cohorts():
    """Missing identity blocks facility cohorts; v3.0 L1 requires matching taxonomy."""
    from api.provider_quality_scoring import (
        PeerCandidateQuery,
        _is_missing_schema_object_error,
        collect_peer_target_candidates_v3,
    )

    class _SqlStateErr(Exception):
        def __init__(self, pgcode: str, msg: str):
            super().__init__(msg)
            self.pgcode = pgcode

    assert _is_missing_schema_object_error(_SqlStateErr("42703", "column does not exist")) is True
    assert _is_missing_schema_object_error(_SqlStateErr("42883", "function does not exist")) is False

    helpers_by_name = {
        "get_payload_lower": lambda row_map: dict(row_map),
        "pick_first": lambda pl, *keys: next((pl[k] for k in keys if pl.get(k) not in (None, "")), None),
        "matched_geography": lambda *_args: (0, "national"),
        "extract_geography": lambda *_args: ("national", "US", "national"),
        "procedure_match": lambda *_args: (1.0, None),
        "peer_count": lambda pl: int(pl.get("peer_n") or 0),
        "sort_key": lambda cand: (cand["priority_rank"],),
    }
    facility_cohort_by_field = {
        "geography_scope": "national",
        "geography_value": "national",
        "cohort_level": "L2",
        "specialty_key": "oncology",
        "taxonomy_code": "all",
        "procedure_bucket": "class:facility",
        "peer_n": 200,
    }
    matches = collect_peer_target_candidates_v3(
        [facility_cohort_by_field],
        PeerCandidateQuery("national", None, None, None, None, set(), "unknown"),
        helpers_by_name,
    )
    assert matches == []

    v3_l1_by_field = {
        "geography_scope": "national",
        "geography_value": "national",
        "cohort_level": "L1",
        "specialty_key": "cardiology",
        "taxonomy_code": "207RI0011X",
        "procedure_bucket": "class:clinician",
        "peer_n": 200,
    }
    l1_matches = collect_peer_target_candidates_v3(
        [v3_l1_by_field],
        PeerCandidateQuery("national", None, None, "cardiology", None, set(), "clinician"),
        helpers_by_name,
    )
    assert l1_matches == []


class _InMemoryPlanRedis:
    def __init__(self):
        self.kv_by_key: dict[str, object] = {}

    async def get(self, key: str):
        return self.kv_by_key.get(key)

    async def set(self, key: str, value: object, ex: int | None = None, nx: bool = False):
        if nx and key in self.kv_by_key:
            return 0
        self.kv_by_key[key] = value
        return 1

    async def incrby(self, key: str, delta: int):
        self.kv_by_key[key] = int(self.kv_by_key.get(key, 0)) + delta
        return self.kv_by_key[key]

    async def expire(self, _key: str, _ttl: int):
        return 1

    async def delete(self, *keys: str):
        for key in keys:
            self.kv_by_key.pop(key, None)

    async def lrange(self, _key: str, _start: int, _end: int):
        return []


@pytest.mark.asyncio
async def test_phase_plan_persists_across_retries_and_waiter_rejects_zero_total():
    """Persisted shard plans prevent range/modulo mixing; zero-total phase refuses completion."""
    import importlib

    provider_quality = importlib.import_module("process.provider_quality")
    from process.provider_quality_parts import state

    redis = _InMemoryPlanRedis()
    first_spec = provider_quality._ShardEnqueueSpec(
        "r1", "phase5_measure", (2024,), 8, "s1", "mrf", False, {2024: [(i, i + 10) for i in range(0, 80, 10)]}
    )
    second_spec = provider_quality._ShardEnqueueSpec("r1", "phase5_measure", (2024,), 4, "s1", "mrf", False, None)
    assert await provider_quality._resolve_persisted_phase_plan(redis, first_spec) == (
        8,
        {2024: [(i, i + 10) for i in range(0, 80, 10)]},
    )
    assert await provider_quality._resolve_persisted_phase_plan(redis, second_spec) == (
        8,
        {2024: [(i, i + 10) for i in range(0, 80, 10)]},
    )

    await state._mark_materialize_failed(redis, "r1")
    await state._set_materialize_phase(redis, "r1", "phase5_measure", total=2, clear_done_set=False)
    assert await state._get_materialize_progress(redis, "r1") == (2, 0, 1)

    with pytest.raises(RuntimeError, match="zero total shards"):
        await provider_quality._wait_for_materialize_phase_completion(_InMemoryPlanRedis(), "r2", "phase5_measure")

    small_redis = _InMemoryPlanRedis()
    await state._set_materialize_phase(small_redis, "r3", "phase5_measure", total=4, clear_done_set=False)
    small_redis.kv_by_key[state._mat_done_key("r3")] = 4
    await provider_quality._wait_for_materialize_phase_completion(
        small_redis, "r3", "phase5_measure", expected_total=8, year_count=1
    )


@pytest.mark.asyncio
async def test_round7_scoring_and_finalize_guards(monkeypatch):
    """Verify sharded manifest identity gate, drug-only fallback suppression, and legacy target-cost guard."""
    import importlib

    from api.endpoint import pricing
    from api.provider_quality_scoring import _evaluate_cost_for_candidate, _fallback_claims_metrics

    provider_quality = importlib.import_module("process.provider_quality")

    sharded_mock = AsyncMock()
    monkeypatch.setattr(provider_quality, "mark_control_run", AsyncMock())
    monkeypatch.setattr(provider_quality, "_materialize_quality_rows_sharded", sharded_mock)
    monkeypatch.setattr(provider_quality, "_cohort_models_present", lambda _classes: True)
    monkeypatch.setattr(provider_quality, "PROVIDER_QUALITY_COHORT_ENABLED", True)
    monkeypatch.setattr(provider_quality, "PROVIDER_QUALITY_MATERIALIZE_SHARDED_ENABLED", True)
    with pytest.raises(RuntimeError, match="Missing finalized provider-quality run manifest"):
        await provider_quality._materialize_and_prepare_finalize_stage(
            object(), _make_finalize_ctx(provider_quality, manifest={})
        )
    with pytest.raises(RuntimeError, match="does not match"):
        await provider_quality._materialize_and_prepare_finalize_stage(
            object(),
            _make_finalize_ctx(provider_quality, manifest={"stage_suffix": "wrong_stage", "run_id": "r1"}),
        )
    sharded_mock.assert_not_awaited()

    legacy_candidate_by_key = {
        "peer_count": 50,
        "geography_scope": "national",
        "payload_lower": {"target_cost": 24000.0},
    }
    observed_by_field = {"cost_med_per_bene": 400.0, "effective_bene_n": 60.0, "feature_table_available": True}
    assert _evaluate_cost_for_candidate(observed_by_field, legacy_candidate_by_key, False) == []

    assert _fallback_claims_metrics(
        {"total_allowed_amount": 25000.0, "total_beneficiaries": 22.0}, is_drug_only=True
    ) == (None, None, None)
    assert _fallback_claims_metrics(
        {"total_allowed_amount": 25000.0, "total_beneficiaries": 22.0, "bene_dual_count": 5.0}
    ) == (None, None, None)

    async def _partial_resolve(_session, _system, code, expand_codes=False):
        return {"internal_codes": [100] if code == "99213" else []}

    monkeypatch.setattr(pricing, "_resolve_code_context", _partial_resolve)
    resolved_override = await pricing._resolve_procedure_override_codes(object(), ["99213", "200"], "CPT")
    assert resolved_override == {"100", "unmapped:200"}
    assert pricing._procedure_match_ratio({"procedure_bucket": "200"}, resolved_override)[0] == 0.0


@pytest.mark.asyncio
async def test_round8_finalize_rejects_foreign_or_padded_manifest(monkeypatch):
    """Reject foreign or whitespace-padded manifests before honoring test/degraded flags."""
    import importlib

    provider_quality = importlib.import_module("process.provider_quality")
    for bad_manifest_by_key in (
        {"run_id": "run_b", "stage_suffix": "s_b", "degraded_sources": [{"dataset_key": "qpp_provider"}]},
        {"run_id": " run_a ", "stage_suffix": "s_a", "degraded_sources": [{"dataset_key": "qpp_provider"}]},
        {"run_id": "run_a", "stage_suffix": " s_a ", "test_mode": True},
    ):
        failed_mock = AsyncMock()
        monkeypatch.setattr(provider_quality, "ensure_database", AsyncMock())
        monkeypatch.setattr(
            provider_quality, "_read_manifest", lambda _path, manifest_payload=bad_manifest_by_key: manifest_payload
        )
        monkeypatch.setattr(provider_quality, "_mark_provider_quality_finalize_failed", failed_mock)
        redis = _InMemoryPlanRedis()
        with pytest.raises(RuntimeError, match="Manifest"):
            await provider_quality.provider_quality_finalize(
                {"redis": redis},
                {"run_id": "run_a", "stage_suffix": "s_a", "manifest_path": "foreign.json"},
            )
        failed_mock.assert_awaited_once()
        assert not any("finalized" in key for key in redis.kv_by_key)

    degraded_foreign_ctx = provider_quality._FinalizeExecutionContext(
        classes={},
        schema="mrf",
        run_id="run_a",
        import_id_val="pq",
        stage_suffix="s_a",
        is_test_mode=True,
        manifest={"run_id": " run_a ", "stage_suffix": "s_a", "test_mode": True},
        is_degraded_run=True,
        is_test_or_degraded=True,
        total_chunks=2,
        done_chunks=2,
    )
    with pytest.raises(RuntimeError, match="Manifest"):
        provider_quality._validate_sharded_finalize_preconditions(degraded_foreign_ctx)


@pytest.mark.asyncio
async def test_round8_legacy_drug_only_and_missing_table_guards(monkeypatch):
    """Detect J-code-only providers without feature table and preflight optional tables before SELECT."""
    from sqlalchemy import Column, Integer, MetaData, Table

    from api.endpoint import pricing

    dummy_table = Table("pricing_provider", MetaData(), Column("npi", Integer), Column("year", Integer))
    legacy_drug_session = _StaticSession(
        [
            _StaticResult(
                {"npi": 1234567890, "year": 2024, "total_allowed_amount": 25000.0, "total_beneficiaries": 25.0}
            ),
            _StaticResult([{"table_name": "pricing_provider_procedure", "column_name": "reported_code"}]),
            _StaticResult({"drug_cnt": 2, "non_drug_cnt": 0}),
        ]
    )
    observed = await load_provider_quality_observed_v3(
        legacy_drug_session,
        ObservedQualityRequest(
            schema="mrf",
            feature_table="pricing_provider_quality_feature",
            provider_table=dummy_table,
            npi=1234567890,
            year=2024,
        ),
        {
            "is_table_available": AsyncMock(return_value=False),
            "load_qpp_scores": AsyncMock(return_value={}),
            "load_rx_totals": AsyncMock(return_value=(0.0, 0.0)),
            "row_to_dict": lambda row_map: dict(row_map),
            "parse_specialty": lambda raw: raw,
            "as_bool": lambda raw: bool(raw),
        },
    )
    assert observed is not None
    assert observed["cost_med_per_bene"] is None
    assert observed["utilization_day_rate"] is None
    assert observed["effective_bene_n"] is None

    class _NoSelectSession:
        def __init__(self):
            self.executed_sql: list[str] = []

        async def execute(self, statement, _params=None):
            self.executed_sql.append(str(statement))
            return _StaticResult(None)

    monkeypatch.setattr(pricing, "ENABLE_PRICING_SCHEMA_CACHE", False)
    for loader_fn, loader_kwargs, expected_value in (
        (pricing._load_provider_rx_totals, {"npi": 1234567890, "year": 2024}, (0.0, 0.0)),
        (pricing._load_provider_svi, {"zip5": "60601", "year": 2024}, pricing.PROVIDER_QUALITY_DEFAULT_SVI),
        (pricing._load_quality_peer_targets, {"year": 2024}, []),
    ):
        probe_session = _NoSelectSession()
        assert await loader_fn(probe_session, **loader_kwargs) == expected_value
        assert len(probe_session.executed_sql) == 1
        assert "to_regclass" in probe_session.executed_sql[0]


@pytest.mark.asyncio
async def test_external_sort_preserves_equal_npi_order_and_ragged_qpp_row_serializes(tmp_path):
    """Preserve original row order across external sort runs and serialize ragged QPP rows with None keys."""
    import csv
    import importlib

    claims_pricing = importlib.import_module("process.claims_pricing")
    provider_quality = importlib.import_module("process.provider_quality")

    src_csv = tmp_path / "split_runs.csv"
    src_csv.write_text(
        "Rndrng_NPI,HCPCS_Desc\n1000000001,a_first\n1000000002,b_first\n1000000002,b_second\n",
        encoding="utf-8",
    )
    merged_path = await claims_pricing._external_sort_csv_by_npi(str(src_csv), str(tmp_path), max_rows_per_run=2)
    with open(merged_path, "r", encoding="utf-8", newline="") as handle:
        merged_rows = list(csv.DictReader(handle))
    assert [row["HCPCS_Desc"] for row in merged_rows] == ["a_first", "b_first", "b_second"]
    assert all(claims_pricing._ROW_SEQ_COL not in row for row in merged_rows)

    ragged_parsed = provider_quality._qpp_entry(
        {"NPI": "1234567893", "quality_category_score": "88.0", None: ["extra_col"]},
        reporting_year=2024,
    )
    assert ragged_parsed is not None and "extra_col" in ragged_parsed["raw_json_text"]


def test_round11_pricing_overrides_and_legacy_feature_fallback():
    """Verify threshold-0 procedure gate, specialty filter, and pre-v3 identity-only feature preservation."""
    import importlib

    pricing = importlib.import_module("api.endpoint.pricing")
    scoring = importlib.import_module("api.provider_quality_scoring")

    generic_candidate_by_field = {
        "payload_lower": {"procedure_bucket": "class:clinician"},
        "procedure_match_ratio": 0.0,
    }
    assert (
        pricing._collect_provider_scope_variant_candidates(
            [generic_candidate_by_field],
            provider_specialty_key=None,
            provider_taxonomy_code=None,
            provider_procedure_codes={"99213"},
            procedure_match_threshold=0.0,
            enforce_procedure_threshold=True,
        )
        == []
    )
    identity = pricing._estimated_quality_identity(
        {"taxonomy_code": "207R00000X", "taxonomy_classification": "Internal Medicine", "provider_class": "clinician"},
        None,
        None,
    )
    assert identity.specialty_key == "internal medicine"
    est_sql, est_params = scoring._build_precomputed_estimate_query(
        PrecomputedEstimateRequest(
            schema="mrf",
            peer_target_table="pricing_provider_quality_peer_target",
            profile_by_field={"state_key": "MA"},
            year=2024,
            mode="state",
            provider_class="clinician",
            specialty_key=None,
            taxonomy_code="207R00000X",
        ),
        [(1, "state", "state:MA", "L1", "207r00000x", 30)],
    )
    assert "AND specialty_key = :specialty_key" in est_sql and est_params["specialty_key"] == "unknown"

    legacy_observed = scoring._assemble_observed_quality_map(
        ObservedQualityRequest(
            schema="mrf",
            feature_table="pricing_provider_quality_feature",
            provider_table=None,
            npi=1111111111,
            year=2023,
        ),
        {"total_services": 1000.0, "total_beneficiaries": 200.0, "total_allowed_amount": 24000.0},
        {"npi": 1111111111, "year": 2023, "cost_med_per_bene": None, "utilization_day_rate": None},
        {},
        (0.0, 0.0),
        {"parse_specialty": lambda value: value, "as_bool": bool},
        feature_table_available=True,
    )
    legacy_target_by_field = {"peer_count": 120, "geography_scope": "national", "payload_lower": {"target_cost": 120.0}}
    assert len(scoring._evaluate_cost_for_candidate(legacy_observed, legacy_target_by_field, False, use_v4=False)) == 1


def test_round11_claims_unknown_amount_and_offline_migration(monkeypatch):
    """Verify negative services preserve unknown-amount state and offline migration emits DDL."""
    import importlib
    from contextlib import nullcontext
    from importlib.util import module_from_spec, spec_from_file_location
    from types import SimpleNamespace

    claims_pricing = importlib.import_module("process.claims_pricing")
    location_by_key: dict[int, dict] = {}
    for svc_cnt, allowed_avg in ((2.0, None), (-2.0, None), (5.0, 20.0)):
        cand, _inv = claims_pricing._provider_service_candidate(
            {
                "Rndrng_NPI": "1234567890",
                "HCPCS_Cd": "99213",
                "Tot_Srvcs": str(svc_cnt),
                "Avg_Mdcr_Alowd_Amt": "" if allowed_avg is None else str(allowed_avg),
            },
            2024,
        )
        assert cand is not None
        if cand.location_key not in location_by_key:
            location_by_key[cand.location_key] = claims_pricing._provider_location_fields(cand, cand.location_key)
        else:
            claims_pricing._merge_provider_location_candidate(location_by_key[cand.location_key], cand)
    normalized_locs = list(location_by_key.values())
    claims_pricing._normalize_location_drug_ind_rows(normalized_locs)
    assert normalized_locs[0]["total_services"] == 5.0 and normalized_locs[0]["total_allowed_amount"] is None

    mig_path = Path(__file__).resolve().parents[1] / "alembic/versions/20261216230000_provider_quality_v3_inputs.py"
    mig_spec = spec_from_file_location("pq_v3_offline_mig_test", mig_path)
    assert mig_spec is not None and mig_spec.loader is not None
    mig_mod = module_from_spec(mig_spec)
    mig_spec.loader.exec_module(mig_mod)
    emitted_sql_statements: list[str] = []
    offline_ctx = SimpleNamespace(as_sql=True, autocommit_block=nullcontext)
    offline_op = SimpleNamespace(
        get_context=lambda: offline_ctx,
        get_bind=lambda: SimpleNamespace(execute=lambda _sql: None),
        execute=lambda ddl_sql: emitted_sql_statements.append(str(ddl_sql)),
    )
    monkeypatch.setattr(mig_mod, "op", offline_op)
    mig_mod.upgrade()
    mig_mod.downgrade()
    assert any("ALTER TABLE IF EXISTS" in ddl and "ADD COLUMN IF NOT EXISTS" in ddl for ddl in emitted_sql_statements)
    assert any("ALTER TABLE IF EXISTS" in ddl and "DROP COLUMN IF EXISTS" in ddl for ddl in emitted_sql_statements)


def test_v3_migrated_models_opt_out_of_runtime_schema_sync():
    """Verify every table altered by the v3 migration opts out of unbounded startup sync-structure DDL."""
    import importlib

    models_mod = importlib.import_module("db.models")
    for model_name in (
        "PricingProvider",
        "PricingProviderProcedureLocation",
        "PricingQppProvider",
        "PricingSviZcta",
        "PricingProviderQualityFeature",
        "PricingProviderQualityProcedureLSH",
        "PricingProviderQualityPeerTarget",
        "PricingProviderQualityMeasure",
        "PricingProviderQualityDomain",
        "PricingProviderQualityScore",
        "PricingQualityRun",
    ):
        assert getattr(models_mod, model_name).__runtime_schema_sync__ is False


@pytest.mark.asyncio
async def test_round11_provider_quality_finalize_recovery_and_sources(monkeypatch, tmp_path):
    """Verify SVI vintage fallback, metastore guard, post-swap recovery, and finalized fast-path."""
    import importlib

    provider_quality = importlib.import_module("process.provider_quality")
    assert provider_quality._extract_svi_release_year("https://example.org/custom_svi.csv") is None
    svi_parsed = provider_quality._svi_entry({"ZCTA": "02108", "Year": "2022", "RPL_THEMES": "0.4"}, 2024)
    assert svi_parsed is not None and svi_parsed["release_year"] == 2022
    assert provider_quality._metastore_csv_urls({"distribution": 1}) == []

    redis = _InMemoryPlanRedis()
    exec_ctx = _make_finalize_ctx(
        provider_quality,
        manifest={"run_id": "r1", "stage_suffix": "s1", "total_chunks": 2, "published_years": [2024]},
    )
    publish_mock = AsyncMock()
    meta_attempts = [0]

    async def _flaky_meta(*_args, **_kwargs):
        meta_attempts[0] += 1
        if meta_attempts[0] == 1:
            raise RuntimeError("metadata transient failure")

    monkeypatch.setattr(provider_quality, "_materialize_and_prepare_finalize_stage", AsyncMock(return_value=(2024,)))
    monkeypatch.setattr(provider_quality, "_collect_stage_row_counts", AsyncMock(return_value={"score_rows": 10}))
    monkeypatch.setattr(provider_quality, "_validate_stage_ready_for_publish", AsyncMock())
    monkeypatch.setattr(provider_quality, "_publish_by_table_rename", publish_mock)
    monkeypatch.setattr(provider_quality, "_insert_run_metadata", _flaky_meta)
    monkeypatch.setattr(provider_quality, "_cleanup_temp_tables", AsyncMock())
    with pytest.raises(RuntimeError, match="metadata transient failure"):
        await provider_quality._execute_finalize_body(redis, exec_ctx)
    assert publish_mock.await_count == 1
    outcome = await provider_quality._execute_finalize_body(redis, exec_ctx)
    assert outcome.is_published is True and publish_mock.await_count == 1

    monkeypatch.setattr(provider_quality, "ensure_database", AsyncMock())
    await redis.set(provider_quality._state_key("r1", "manifest_path"), str(tmp_path / "deleted_manifest.json"))
    repeat_result = await provider_quality.provider_quality_finalize(
        {"redis": redis}, {"run_id": "r1", "import_id": "imp1"}
    )
    assert repeat_result["already_finalized"] is True

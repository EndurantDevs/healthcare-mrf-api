# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit and governance tests for Provider Quality v5.0 math, attribution, parsers, and API loaders."""

from __future__ import annotations

import math
from contextlib import asynccontextmanager
from typing import Any
from unittest.mock import AsyncMock

import pytest

from api.provider_quality_scoring import LiveScoreRequest, score_live_candidates_v3
from api.provider_quality_scoring_v50 import (
    _extract_precomputed_admin_measure,
    _parse_positive_int,
    select_v50_domain_results,
)
from api.provider_quality_v50 import (
    _format_episode_profile_row,
    load_v50_clinical_measures,
    load_v50_provider_enrichment,
)
from process.provider_quality_parts.config import _validated_build_model_version
from process.provider_quality_parts.scoring_math import (
    CLIN_EC_480_MEASURE_ID_V50,
    CLIN_GRP_ADMIN_MEASURE_ID_V50,
    COST_ADMIN_EC_MEASURE_ID_V50,
    COST_ADMIN_EC_PRIOR_SCALE_V50,
    COST_ADMIN_GRP_MEASURE_ID_V50,
    COST_ADMIN_GRP_PRIOR_SCALE_V50,
    COST_BENE_MEASURE_ID_V50,
    COST_BENE_PRIOR_SCALE_V50,
    COST_INTRA_DOMAIN_CORR_V50,
    COST_QPP_MEASURE_ID_V50,
    COST_QPP_PRIOR_SCALE_V50_ALONE,
    COST_QPP_PRIOR_SCALE_V50_WITH_ADMIN,
    GROUP_CLINICAL_CONFIDENCE_CAP_V50,
    MIN_TIER_CONFIDENCE,
    MODEL_VERSION_UNSUPPORTED,
    MODEL_VERSION_V3,
    MODEL_VERSION_V4,
    MODEL_VERSION_V41,
    MODEL_VERSION_V50,
    QPP_MEASURE_ID_V50,
    aggregate_domain_v3,
    is_supported_model_version,
    is_v50_model_version,
    resolve_scoring_kernel,
)
from process.provider_quality_parts.split_scoring import (
    SPLIT_MODEL_VERSION_V50,
    ClinicalOutcomeOptions,
    compute_clinician_clinical_quality,
    compute_group_clinical_outcomes_v50,
    compute_medicare_cost_efficiency,
    split_version_for_model_version,
)
from process.provider_quality_parts.v50_catalog import (
    EPISODE_DEFINITIONS,
    is_expected_admin_lower_is_better,
    match_episode_keys_for_codes,
    normalize_facility_affiliation_type,
    normalize_medicare_ccn,
    procedural_episode_case_sql,
    procedural_episode_code_pairs,
)
from process.provider_quality_parts.v50_ingest import (
    _CmsFeedSpec,
    _flush_cms_measure_entries,
    _resolve_single_cms_source,
    parse_ec_public_measure_row,
    parse_facility_affiliation_row,
    parse_grp_public_measure_rows,
    parse_utilization_row,
)


def _measure(
    measure_id: str,
    log_rr: float,
    log_var: float,
    *,
    rel: float = 0.85,
    observed: float = 1.0,
    target: float = 1.0,
    raw_cms_rate: float | None = None,
) -> dict[str, Any]:
    return {
        "measure_id": measure_id,
        "log_risk_ratio": log_rr,
        "log_variance": log_var,
        "shrinkage_reliability": rel,
        "risk_ratio": math.exp(log_rr),
        "evidence_n": 100.0,
        "measure_peer_n": 200.0,
        "observed": observed,
        "target": target,
        "raw_cms_rate": raw_cms_rate,
    }


def _candidate(peer_n: int = 100) -> dict[str, Any]:
    mean = math.log(500.0)
    sd = 0.40
    target_map = {
        "benchmark_mode": "national",
        "geography_scope": "national",
        "geography_value": "national",
        "cohort_level": "L2",
        "specialty_key": "internal_medicine",
        "taxonomy_code": "all",
        "procedure_bucket": "class:clinician",
        "provider_class": "clinician",
        "peer_n": peer_n,
        "peer_n_cost": peer_n,
        "peer_n_appropriateness": peer_n,
        "peer_n_effectiveness": peer_n,
        "peer_n_qpp_cost": peer_n,
        "target_cost": 500.0,
        "target_appropriateness": 1.0,
        "target_effectiveness": 80.0,
        "target_effectiveness_iqr": 12.0,
        "target_qpp_cost": 70.0,
        "target_qpp_cost_iqr": 15.0,
        "target_log_cost_sum": mean * peer_n,
        "target_log_cost_sq_sum": (mean * mean + sd * sd) * peer_n,
        "cost_p01": mean - 1.5,
        "cost_p99": mean + 1.5,
        "target_log_appropriateness_sum": 0.0,
        "target_log_appropriateness_sq_sum": 0.04 * peer_n,
        "approp_p01": -1.0,
        "approp_p99": 1.0,
        "cov_cost_approp": 0.25,
    }
    return {
        "row": target_map,
        "payload_lower": target_map,
        "geography_scope": "national",
        "selected_geography": "national",
        "cohort_level": "L2",
        "peer_count": peer_n,
        "min_peer_n": 30,
    }


def test_v50_kernel_resolution_and_fail_closed_version_guards() -> None:
    """v5.0 kernel resolves cleanly and unknown model versions fail closed across all scoring entry points."""
    assert resolve_scoring_kernel(MODEL_VERSION_V3) == MODEL_VERSION_V3
    assert resolve_scoring_kernel(MODEL_VERSION_V4) == MODEL_VERSION_V4
    assert resolve_scoring_kernel(MODEL_VERSION_V41) == MODEL_VERSION_V41
    assert resolve_scoring_kernel(MODEL_VERSION_V50) == MODEL_VERSION_V50
    assert resolve_scoring_kernel("v5.0.3") == MODEL_VERSION_V50
    assert is_v50_model_version("v5.0") is True
    assert is_v50_model_version("v4.1") is False
    assert split_version_for_model_version("v5.0") == SPLIT_MODEL_VERSION_V50
    assert _validated_build_model_version("v5.0") == "v5.0"

    for bad_version in ("v6.0", "v5.1", "v4.1-rc1", "unknown_v99"):
        assert resolve_scoring_kernel(bad_version) == MODEL_VERSION_UNSUPPORTED
        assert is_supported_model_version(bad_version) is False
        clin_result = compute_clinician_clinical_quality(None, None, split_version=bad_version)
        assert clin_result["source"] == "unavailable"
        assert "unsupported_model_version" in clin_result["reasons"]
        cost_result = compute_medicare_cost_efficiency(None, split_version=bad_version)
        assert cost_result["source"] == "unavailable"
        assert "unsupported_model_version" in cost_result["reasons"]

    live_bad = score_live_candidates_v3(
        LiveScoreRequest(
            benchmark_mode="national",
            observed_by_field={"specialty": "internal_medicine", "provider_class": "clinician"},
            candidates=[_candidate()],
            specialty_key="internal_medicine",
            taxonomy_code="207R00000X",
            procedure_match_threshold=0.8,
            build_candidate_context=lambda *_args: {"cohort_context": {}},
            build_mode_payload=lambda score_map, domains, cohort_context=None: {**score_map, "domains": domains},
            model_version="v6.0",
        )
    )
    assert live_bad["tier"] is None
    assert live_bad["score_method"] == "unavailable"
    assert "unsupported_model_version" in live_bad["unavailable_reasons"]


def test_v50_exact_multi_measure_cost_aggregation_and_qpp_downweight() -> None:
    """Verify exact N-measure (1..4) correlated variance and QPP cost downweighting (0.35 -> 0.15) with ADMIN cost."""
    partb = _measure(COST_BENE_MEASURE_ID_V50, -0.20, 0.02, rel=0.90)
    qpp_cost = _measure(COST_QPP_MEASURE_ID_V50, +0.30, 0.04, rel=0.70)
    admin_ec = _measure(COST_ADMIN_EC_MEASURE_ID_V50, -0.35, 0.015, rel=0.88)
    admin_grp = _measure(COST_ADMIN_GRP_MEASURE_ID_V50, -0.10, 0.05, rel=0.65)

    dom_no_admin = aggregate_domain_v3("cost", [partb, qpp_cost])
    assert dom_no_admin is not None
    w_partb, w_qpp = COST_BENE_PRIOR_SCALE_V50 / 0.02, COST_QPP_PRIOR_SCALE_V50_ALONE / 0.04
    expected_lrr_no_admin = (w_partb * (-0.20) + w_qpp * 0.30) / (w_partb + w_qpp)
    assert dom_no_admin["log_risk_ratio"] == pytest.approx(expected_lrr_no_admin, abs=1e-9)

    dom_all_four = aggregate_domain_v3("cost", [partb, qpp_cost, admin_ec, admin_grp])
    assert dom_all_four is not None
    assert dom_all_four["measure_count"] == 4
    raw_weights = [
        COST_BENE_PRIOR_SCALE_V50 / 0.02,
        COST_QPP_PRIOR_SCALE_V50_WITH_ADMIN / 0.04,
        COST_ADMIN_EC_PRIOR_SCALE_V50 / 0.015,
        COST_ADMIN_GRP_PRIOR_SCALE_V50 / 0.05,
    ]
    norm_weights = [weight / sum(raw_weights) for weight in raw_weights]
    measure_vals = [-0.20, 0.30, -0.35, -0.10]
    measure_vars = [0.02, 0.04, 0.015, 0.05]
    rho = COST_INTRA_DOMAIN_CORR_V50
    expected_lrr = sum(weight * val for weight, val in zip(norm_weights, measure_vals, strict=True))
    diag_term = sum((weight**2) * variance for weight, variance in zip(norm_weights, measure_vars, strict=True))
    corr_term = sum(weight * math.sqrt(variance) for weight, variance in zip(norm_weights, measure_vars, strict=True))
    expected_var = (1.0 - rho) * diag_term + rho * (corr_term**2)
    assert dom_all_four["log_risk_ratio"] == pytest.approx(expected_lrr, abs=1e-9)
    assert dom_all_four["log_variance"] == pytest.approx(expected_var, abs=1e-9)
    assert dom_all_four["log_risk_ratio"] < dom_no_admin["log_risk_ratio"]


def test_v50_zero_anchor_cost_and_group_clinical_isolation() -> None:
    """Zero-anchor clinician gets NO group cost $; group-only clinical outcomes emit tier=None and cap confidence."""
    grp_cost = _measure(COST_ADMIN_GRP_MEASURE_ID_V50, -0.25, 0.04)
    grp_clin = _measure(
        CLIN_GRP_ADMIN_MEASURE_ID_V50,
        -0.30,
        0.02,
        rel=0.90,
        observed=12.4,
        target=15.0,
        raw_cms_rate=14.1,
    )
    obs_group_only_map = {
        "specialty": "internal_medicine",
        "provider_class": "clinician",
        "qpp_cost_score": 85.0,
        "qpp_attribution_type": "group",
        "qpp_org_member_count": 20,
        "v50_admin_measures": {
            COST_ADMIN_GRP_MEASURE_ID_V50: grp_cost,
            CLIN_GRP_ADMIN_MEASURE_ID_V50: grp_clin,
        },
    }
    domains_by_name, _winners, clin_meta = select_v50_domain_results(
        obs_group_only_map,
        [_candidate()],
        is_member_fn=lambda _obs, _cand: False,
        min_peer_fn=lambda _cand: 30,
        approp_fn=lambda _obs, _cand, _min_n: None,
    )
    assert domains_by_name["cost"] is None
    assert domains_by_name["effectiveness"] is None
    assert clin_meta["group_clinical_measure"] is not None

    group_payload_map = compute_clinician_clinical_quality(
        domains_by_name["effectiveness"],
        domains_by_name["appropriateness"],
        split_version=SPLIT_MODEL_VERSION_V50,
        options=ClinicalOutcomeOptions(group_clinical_measure=clin_meta["group_clinical_measure"]),
    )
    assert group_payload_map["source"] == "clinician"
    assert group_payload_map["basis"] == "group_clinical_outcomes"
    assert group_payload_map["attribution_scope"] == "group_practice"
    assert group_payload_map["tier"] is None
    assert group_payload_map["confidence_0_100"] <= GROUP_CLINICAL_CONFIDENCE_CAP_V50
    assert group_payload_map["confidence_0_100"] < MIN_TIER_CONFIDENCE
    assert group_payload_map["raw_cms_rate"] == pytest.approx(14.1)
    assert group_payload_map["adjusted_cms_rate"] == pytest.approx(12.4)


def test_v50_ec480_individual_outcomes_and_ec_cost_unlock() -> None:
    """EC_480=0.0% gets individual clinical_outcomes without QPP veto; EC ADMIN cost unlocks group cost blending."""
    ec_480 = _measure(CLIN_EC_480_MEASURE_ID_V50, -0.35, 0.008, rel=0.92, observed=0.0, target=3.2)
    obs_ec480_map = {
        "specialty": "orthopedic_surgery",
        "provider_class": "clinician",
        "v50_admin_measures": {CLIN_EC_480_MEASURE_ID_V50: ec_480},
    }
    ec_domains, _winners, clin_meta = select_v50_domain_results(
        obs_ec480_map,
        [_candidate()],
        is_member_fn=lambda _obs, _cand: False,
        min_peer_fn=lambda _cand: 30,
        approp_fn=lambda _obs, _cand, _min_n: None,
    )
    assert ec_domains["effectiveness"] is not None
    assert clin_meta["has_clin_ec_480"] is True
    assert clin_meta["group_clinical_measure"] is None
    ec480_payload_map = compute_clinician_clinical_quality(
        ec_domains["effectiveness"],
        None,
        qpp_observed=0.0,
        qpp_target=3.2,
        split_version=SPLIT_MODEL_VERSION_V50,
        options=ClinicalOutcomeOptions(
            basis_override="clinical_outcomes",
            attribution_scope="individual",
            allow_qpp_veto=False,
        ),
    )
    assert ec480_payload_map["basis"] == "clinical_outcomes"
    assert ec480_payload_map["attribution_scope"] == "individual"
    assert ec480_payload_map["low_qpp_veto"] is False
    assert ec480_payload_map["tier"] == "high"

    ec_cost = _measure(COST_ADMIN_EC_MEASURE_ID_V50, -0.20, 0.02)
    grp_cost = _measure(COST_ADMIN_GRP_MEASURE_ID_V50, -0.25, 0.04)
    obs_ec_and_grp_map = {
        "specialty": "internal_medicine",
        "provider_class": "clinician",
        "qpp_cost_score": 85.0,
        "qpp_attribution_type": "group",
        "qpp_org_member_count": 20,
        "v50_admin_measures": {
            COST_ADMIN_EC_MEASURE_ID_V50: ec_cost,
            COST_ADMIN_GRP_MEASURE_ID_V50: grp_cost,
        },
    }
    cost_domains, _, _ = select_v50_domain_results(
        obs_ec_and_grp_map,
        [_candidate()],
        is_member_fn=lambda _obs, _cand: False,
        min_peer_fn=lambda _cand: 30,
        approp_fn=lambda _obs, _cand, _min_n: None,
    )
    assert cost_domains["cost"] is not None
    # EC ADMIN cost unlocks GRP ADMIN cost and suppresses redundant QPP cost score (no CMS-on-CMS double-counting).
    assert cost_domains["cost"]["measure_count"] == 2


def test_v50_ec_admin_only_live_scoring() -> None:
    """EC-ADMIN-only clinician with empty peer-target candidates scores live with national L2 admin winner."""
    ec_cost = _measure(COST_ADMIN_EC_MEASURE_ID_V50, -0.20, 0.02)
    ec_only_live = score_live_candidates_v3(
        LiveScoreRequest(
            benchmark_mode="state",
            observed_by_field={
                "specialty": "internal_medicine",
                "provider_class": "clinician",
                "v50_admin_measures": {COST_ADMIN_EC_MEASURE_ID_V50: ec_cost},
            },
            candidates=[],
            specialty_key="internal_medicine",
            taxonomy_code="207R00000X",
            procedure_match_threshold=0.8,
            build_candidate_context=lambda winner, *_args: {
                "cohort_context": {
                    "selected_geography": winner["selected_geography"],
                    "cohort_level": winner["cohort_level"],
                    "peer_count": winner["peer_count"],
                }
            },
            build_mode_payload=lambda score_map, domains, cohort_context=None: {
                **score_map,
                "domains": domains,
                "cohort_context": cohort_context,
            },
            model_version=MODEL_VERSION_V50,
        )
    )
    assert ec_only_live["score_method"] == "direct"
    assert ec_only_live["cost_efficiency"]["source"] == "medicare_claims"
    assert ec_only_live["cohort_context"]["selected_geography"] == "national"
    assert ec_only_live["cohort_context"]["cohort_level"] == "L2"


def test_v50_catalog_mapping_and_facility_normalization() -> None:
    """Verify 20-episode catalog, HCPCS mapping, facility type normalization, CCN padding, and measure guards."""
    assert len(EPISODE_DEFINITIONS) == 20
    assert match_episode_keys_for_codes(["27447"]) == ["knee_arthroplasty"]
    assert match_episode_keys_for_codes(["66984"]) == ["cataract"]
    assert match_episode_keys_for_codes(["45378", "27130"]) == ["colonoscopy", "hip_arthroplasty"]
    code_pair_map = dict(procedural_episode_code_pairs())
    assert len(code_pair_map) == len(procedural_episode_code_pairs())
    assert code_pair_map["27447"] == "knee_arthroplasty"
    assert code_pair_map["G0105"] == "colonoscopy"
    assert code_pair_map["G0121"] == "colonoscopy"
    assert "44202" not in code_pair_map
    assert "J3301" not in code_pair_map
    assert normalize_facility_affiliation_type("Hospital") == "hospital"
    assert normalize_facility_affiliation_type("Home health agency") == "home_health"
    assert normalize_facility_affiliation_type("Long-term care hospital") == "ltch"
    assert normalize_facility_affiliation_type("Unknown Clinic") is None
    assert normalize_medicare_ccn("10001") == "010001"
    assert normalize_medicare_ccn("1234567890") == "1234567890"
    assert is_expected_admin_lower_is_better("MIPS_EC_480_overall", "ec") is True
    assert is_expected_admin_lower_is_better("COST_EC_COST_KA_1_overall", "ec") is True
    assert is_expected_admin_lower_is_better("COST_GRP_TPCC_1_overall", "grp") is True
    assert is_expected_admin_lower_is_better("QPP_SELF_REPORTED", "ec") is False


def test_v50_ec_csv_parser_guards() -> None:
    """EC parser trims leading spaces, handles blank patient_count, and rejects non-ADMIN or invs_msr=N rows."""
    ec_row = parse_ec_public_measure_row(
        {
            "NPI": " 1234567890 ",
            " measure_cd": " MIPS_EC_480_overall ",
            " measure_title": " Hip/Knee Complications ",
            " prf_rate": " 0 ",
            " patient_count": "",
            " invs_msr": " Y ",
            " collection_type": " ADMIN ",
            " star_value": " 5 ",
        },
        reporting_year=2024,
    )
    assert ec_row is not None
    assert ec_row["entity_id"] == "1234567890"
    assert ec_row["entity_type"] == "ec"
    assert ec_row["measure_cd"] == "MIPS_EC_480_overall"
    assert ec_row["prf_rate"] == 0.0
    assert ec_row["patient_count"] is None
    assert ec_row["invs_msr"] is True

    bad_invs_map = {
        "NPI": "1234567890",
        " measure_cd": "MIPS_EC_480_overall",
        " prf_rate": "2.1",
        " invs_msr": "N",
        " collection_type": "ADMIN",
    }
    assert parse_ec_public_measure_row(bad_invs_map, reporting_year=2024) is None

    blank_invs_map = {**bad_invs_map, " invs_msr": " "}
    assert parse_ec_public_measure_row(blank_invs_map, reporting_year=2024) is None

    non_admin_map = {
        "NPI": "1234567890",
        " measure_cd": "MIPS_EC_480_overall",
        " prf_rate": "2.1",
        " invs_msr": "Y",
        " collection_type": "MIPS_CQM",
    }
    assert parse_ec_public_measure_row(non_admin_map, reporting_year=2024) is None


def test_v50_grp_util_and_affiliation_parsers() -> None:
    """Group parser preserves all observed ACO IDs for conflict detection and enforces invs_msr=Y."""
    single_aco_rows = parse_grp_public_measure_rows(
        {
            " org_PAC_ID": " 0042100001 ",
            " ACO_ID_1": " A1200 ",
            " ACO_ID_2": " ",
            " measure_cd": " COST_GRP_TPCC_1_overall ",
            " prf_rate": " 1850.5 ",
            " patient_count": " 140 ",
            " invs_msr": " Y ",
            " collection_type": " ADMIN ",
        },
        reporting_year=2024,
    )
    rows_by_scope = {grp_row["entity_type"]: grp_row for grp_row in single_aco_rows}
    assert set(rows_by_scope) == {"grp", "org_aco"}
    assert rows_by_scope["grp"]["aco_id"] == "A1200"
    assert rows_by_scope["org_aco"]["aco_id"] == "A1200"
    assert rows_by_scope["org_aco"]["measure_cd"] == "ACO_AFFILIATION:A1200"

    blank_invs_grp = parse_grp_public_measure_rows(
        {
            " org_PAC_ID": " 0042100001 ",
            " ACO_ID_1": " A1200 ",
            " measure_cd": " COST_GRP_TPCC_1_overall ",
            " prf_rate": " 1850.5 ",
            " invs_msr": "",
            " collection_type": " ADMIN ",
        },
        reporting_year=2024,
    )
    assert len(blank_invs_grp) == 1 and blank_invs_grp[0]["entity_type"] == "org_aco"

    multi_aco_rows = parse_grp_public_measure_rows(
        {
            " org_PAC_ID": " 0042100002 ",
            " ACO_ID_1": " A4500 ",
            " ACO_ID_2": " A1200 ",
            " measure_cd": " COST_GRP_TPCC_1_overall ",
            " prf_rate": " 1850.5 ",
            " patient_count": " 140 ",
            " invs_msr": " Y ",
            " collection_type": " ADMIN ",
        },
        reporting_year=2024,
    )
    grp_entries = [entry for entry in multi_aco_rows if entry["entity_type"] == "grp"]
    aco_entries = [entry for entry in multi_aco_rows if entry["entity_type"] == "org_aco"]
    assert len(grp_entries) == 1 and grp_entries[0]["aco_id"] is None
    assert sorted(entry["aco_id"] for entry in aco_entries) == ["A1200", "A4500"]
    assert sorted(entry["measure_cd"] for entry in aco_entries) == ["ACO_AFFILIATION:A1200", "ACO_AFFILIATION:A4500"]


def test_v50_util_and_affiliation_parsers() -> None:
    """Utilization & facility affiliation parsers normalize procedure counts, types, and CCNs."""
    util_row = parse_utilization_row(
        {
            "NPI": "1234567890",
            "Procedure_Category": "Knee replacement",
            "Count": "250",
            "Percentile": "92",
        },
        reporting_year=2024,
    )
    assert util_row is not None
    assert util_row["entity_type"] == "util"
    assert util_row["prf_rate"] == 92.0
    assert util_row["count_display"] == "250"

    assert (
        parse_utilization_row(
            {
                "NPI": "1234567893",
                "Procedure_Category": "Knee replacement",
                "Count": "250",
                "Percentile": "92",
                "Profile_Display_Indicator": "N",
            },
            reporting_year=2024,
        )
        is None
    )
    assert (
        parse_utilization_row(
            {
                "NPI": "1234567893",
                "Procedure_Category": "Knee replacement",
                "Count": "1-10",
                "Percentile": "",
                "Profile_Display_Indicator": " Y ",
            },
            reporting_year=2024,
        )
        is not None
    )

    aff_row = parse_facility_affiliation_row(
        {"NPI": "1234567890", "facility_type": "Hospital", "Facility Affiliations Certification Number": "10001"},
        reporting_year=2024,
        chunk_id="chunk_1",
    )
    assert aff_row == {
        "npi": 1234567890,
        "year": 2024,
        "medicare_ccn": "010001",
        "facility_type": "hospital",
        "chunk_id": "chunk_1",
    }


def test_v50_episode_formatter_strips_non_individual_cost_level() -> None:
    """_format_episode_profile_row suppresses cost_level unless attribution_scope is individual."""
    grp_ep = _format_episode_profile_row(
        {
            "episode_key": "knee_arthroplasty",
            "episode_label": "Knee Arthroplasty",
            "episode_category": "procedural",
            "attribution_scope": "group_practice",
            "cost_score_0_100": 78.0,
            "cost_level": "$$",
            "partb_service_count": 42.0,
        },
        matched_keys={"knee_arthroplasty"},
    )
    assert grp_ep["cost_level"] is None
    assert grp_ep["matched_requested_code"] is True

    ind_ep = _format_episode_profile_row(
        {
            "episode_key": "knee_arthroplasty",
            "episode_label": "Knee Arthroplasty",
            "episode_category": "procedural",
            "attribution_scope": "individual",
            "cost_score_0_100": 82.0,
            "cost_level": "$",
        },
        matched_keys=set(),
    )
    assert ind_ep["cost_level"] == "$"
    assert ind_ep["matched_requested_code"] is False


class _UndefinedColError(Exception):
    pgcode = "42703"


class _RollingSession:
    def __init__(self) -> None:
        self.calls = 0
        self.tx_aborted = False
        self.savepoints_used = 0

    @asynccontextmanager
    async def begin_nested(self):
        self.savepoints_used += 1
        prior_aborted = self.tx_aborted
        try:
            yield
        except Exception:
            self.tx_aborted = prior_aborted
            raise

    async def execute(self, stmt, _params=None):
        if self.tx_aborted:
            raise RuntimeError("current transaction is aborted without savepoint rollback")
        self.calls += 1
        if "attribution_scope" in str(stmt):
            self.tx_aborted = True
            raise _UndefinedColError("column attribution_scope does not exist")
        return [
            {
                "benchmark_mode": "national",
                "measure_id": QPP_MEASURE_ID_V50,
                "domain": "effectiveness",
                "observed": 92.0,
                "target": 80.0,
                "log_risk_ratio": -0.2,
                "log_variance": 0.01,
                "shrinkage_reliability": 0.85,
            }
        ]


@pytest.mark.asyncio
async def test_v50_api_loaders_tolerate_pre_migration_v41_schemas() -> None:
    """API loaders gracefully handle absent v5.0 tables and pre-migration measure schemas without 500s."""
    enrichment = await load_v50_provider_enrichment(
        object(),
        npi=1234567890,
        year=2024,
        schema="mrf",
        requested_procedure_codes=["27447"],
        is_table_available=AsyncMock(return_value=False),
        safe_fetchall=AsyncMock(return_value=[]),
        row_to_dict=dict,
    )
    assert enrichment == {}

    rolling_session = _RollingSession()
    meta_by_key = await load_v50_clinical_measures(
        rolling_session,
        npi=1234567890,
        year=2024,
        schema="mrf",
        is_table_available=AsyncMock(return_value=True),
        safe_fetchall=AsyncMock(return_value=[]),
        row_to_dict=dict,
    )
    assert rolling_session.savepoints_used >= 2
    assert meta_by_key["qpp_by_mode"]["national"] == (92.0, 80.0)


def test_group_clinical_outcomes_confidence_strictly_capped() -> None:
    """Even with near-zero variance, compute_group_clinical_outcomes_v50 NEVER emits a tier or confidence >= 55."""
    payload_map = compute_group_clinical_outcomes_v50(
        {
            "log_risk_ratio": -0.45,
            "log_variance": 1e-6,
            "shrinkage_reliability": 0.999,
            "raw_cms_rate": 10.5,
            "observed": 9.8,
        }
    )
    assert payload_map["tier"] is None
    assert payload_map["confidence_0_100"] <= GROUP_CLINICAL_CONFIDENCE_CAP_V50
    assert payload_map["confidence_0_100"] < MIN_TIER_CONFIDENCE
    assert payload_map["basis"] == "group_clinical_outcomes"
    assert payload_map["attribution_scope"] == "group_practice"
    assert payload_map["raw_cms_rate"] == pytest.approx(10.5)
    assert payload_map["adjusted_cms_rate"] == pytest.approx(9.8)


@pytest.mark.asyncio
async def test_v50_input_guards_and_strict_py_enforcement(monkeypatch) -> None:
    """Verify non-positive/infinite guards on scoring helpers and fail-closed PY mismatch rejection on CMS ingest."""
    assert _parse_positive_int(12) == 12
    assert _parse_positive_int("42") == 42
    for bad_int in (None, True, 0, -5, float("inf"), float("nan"), "bad"):
        assert _parse_positive_int(bad_int) is None

    bad_obs_map = {
        "v50_admin_measures": {
            COST_ADMIN_EC_MEASURE_ID_V50: {"log_risk_ratio": float("nan"), "log_variance": 0.02},
            COST_ADMIN_GRP_MEASURE_ID_V50: {"log_risk_ratio": -0.1, "log_variance": 0.0},
            CLIN_EC_480_MEASURE_ID_V50: {"log_risk_ratio": float("inf"), "log_variance": 0.02},
        }
    }
    assert _extract_precomputed_admin_measure(bad_obs_map, COST_ADMIN_EC_MEASURE_ID_V50) is None
    assert _extract_precomputed_admin_measure(bad_obs_map, COST_ADMIN_GRP_MEASURE_ID_V50) is None
    assert _extract_precomputed_admin_measure(bad_obs_map, CLIN_EC_480_MEASURE_ID_V50) is None

    fake_meta_map = {"distribution": [{"downloadURL": "https://example.invalid/ec.csv", "mediaType": "text/csv"}]}
    monkeypatch.setattr(
        "process.provider_quality_parts.v50_ingest._fetch_cms_metastore_dataset", AsyncMock(return_value=fake_meta_map)
    )
    ec_spec = _CmsFeedSpec("cms_ec_public", "7d6a-e7a6", "", "", "", True, "EC")
    with pytest.raises(RuntimeError, match="missing performance year"):
        await _resolve_single_cms_source(ec_spec, [2024], lambda _meta: None, fail_on_source_error=True)
    degraded_missing_py = await _resolve_single_cms_source(
        ec_spec, [2024], lambda _meta: None, fail_on_source_error=False
    )
    assert len(degraded_missing_py) == 1 and degraded_missing_py[0]["url"] == ""
    wrong_py = await _resolve_single_cms_source(ec_spec, [2024], lambda _meta: 2025, fail_on_source_error=True)
    matched_py = await _resolve_single_cms_source(ec_spec, [2024], lambda _meta: 2024, fail_on_source_error=True)
    assert wrong_py == []
    assert len(matched_py) == 1 and matched_py[0]["reporting_year"] == 2024

    undated_override = _CmsFeedSpec("cms_ec_public", "7d6a-e7a6", "https://example.invalid/ec.csv", "", "", True, "EC")
    with pytest.raises(RuntimeError, match="explicit performance year"):
        await _resolve_single_cms_source(undated_override, [2024, 2025], lambda _meta: 2024, fail_on_source_error=True)
    dated_override = _CmsFeedSpec(
        "cms_ec_public", "7d6a-e7a6", "https://example.invalid/ec_2024.csv", "", "", True, "EC"
    )
    dated_res = await _resolve_single_cms_source(
        dated_override, [2024, 2025], lambda _meta: 2024, fail_on_source_error=True
    )
    assert len(dated_res) == 1 and dated_res[0]["reporting_year"] == 2024


@pytest.mark.asyncio
async def test_v50_catalog_codes_and_aco_flush(monkeypatch) -> None:
    """Verify screening colonoscopy, colon-rectal exclusion, safe CASE SQL, and cross-row ACO flush."""
    assert "colonoscopy" in match_episode_keys_for_codes(["G0105"])
    assert "colonoscopy" in match_episode_keys_for_codes(["G0121"])
    assert "colon_rectal" not in match_episode_keys_for_codes(["44202"])
    assert "colon_rectal" in match_episode_keys_for_codes(["44204"])
    assert "colon_rectal" in match_episode_keys_for_codes(["45110"])
    assert "colon_rectal" in match_episode_keys_for_codes(["45395"])
    case_sql = procedural_episode_case_sql("ep_code")
    assert "CASE WHEN ep_code ~ '^[0-9]{5}$' THEN" in case_sql

    pushed_batches: list[list[dict[str, Any]]] = []

    async def _capture_push(rows: list[dict[str, Any]], _cls: type) -> None:
        pushed_batches.append(list(rows))

    monkeypatch.setattr("process.provider_quality_parts.v50_ingest._push_objects_with_retry", _capture_push)
    conflict_entries = [
        *parse_grp_public_measure_rows({"org_PAC_ID": "ORG1", "ACO_ID_1": "A4500"}, reporting_year=2024),
        *parse_grp_public_measure_rows({"org_PAC_ID": "ORG1", "ACO_ID_1": "A1200"}, reporting_year=2024),
    ]
    await _flush_cms_measure_entries(conflict_entries, object)
    assert len(pushed_batches) == 1
    assert sorted(row["aco_id"] for row in pushed_batches[0]) == ["A1200", "A4500"]


def _national_l2_cov_candidate(cov_value: float) -> dict[str, Any]:
    row_by_field = {
        "benchmark_mode": "national",
        "geography_scope": "national",
        "geography_value": "national",
        "cohort_level": "L2",
        "specialty_key": "orthopedic surgery",
        "taxonomy_code": "all",
        "procedure_bucket": "class:clinician",
        "provider_class": "clinician",
        "peer_n": 250,
        "cov_cost_approp": cov_value,
        "target_effectiveness": 0.0,
        "target_effectiveness_iqr": 10.0,
        "target_appropriateness": 2.0,
    }
    return {
        "row": row_by_field,
        "payload_lower": dict(row_by_field),
        "geography_scope": "national",
        "selected_geography": "national",
        "cohort_level": "L2",
        "procedure_bucket": "class:clinician",
        "peer_count": 250,
        "min_peer_n": 20,
    }


def _score_live_v50_national(observed_map: dict[str, Any], candidate_map: dict[str, Any]) -> dict[str, Any]:
    return score_live_candidates_v3(
        LiveScoreRequest(
            benchmark_mode="national",
            observed_by_field=observed_map,
            candidates=[candidate_map],
            specialty_key="orthopedic surgery",
            taxonomy_code="207X00000X",
            procedure_match_threshold=0.8,
            build_candidate_context=lambda *_args: {"cohort_context": {}},
            build_mode_payload=lambda score_map, doms, cohort_context=None: {**score_map, "domains": doms},
            model_version=MODEL_VERSION_V50,
        )
    )


def test_v50_live_ec480_zero_qpp_and_cov_parity() -> None:
    """Verify live zero-target QPP retains EC 480, EC 480-only reports has_qpp=False, and ADMIN cov matches SQL."""
    ec480_measure_map = {
        "measure_id": CLIN_EC_480_MEASURE_ID_V50,
        "domain": "effectiveness",
        "observed": 0.0,
        "target": 2.5,
        "log_risk_ratio": -0.25,
        "log_variance": 0.015,
        "shrinkage_reliability": 0.72,
        "evidence_n": 30.0,
        "measure_peer_n": 200.0,
    }
    ec_cost_measure_map = {
        "measure_id": COST_ADMIN_EC_MEASURE_ID_V50,
        "domain": "cost",
        "observed": 900.0,
        "target": 1200.0,
        "log_risk_ratio": -0.20,
        "log_variance": 0.02,
        "shrinkage_reliability": 0.70,
        "evidence_n": 40.0,
        "measure_peer_n": 250.0,
    }
    nat_l2_cand_map = _national_l2_cov_candidate(0.55)
    obs_ec480_zero_qpp_map = {
        "provider_class": "clinician",
        "feature_specialty_key": "orthopedic surgery",
        "has_v3_feature_row": True,
        "effective_bene_n": 50.0,
        "total_beneficiaries": 50.0,
        "utilization_day_rate": 1.6,
        "qpp_quality_score": 85.0,
        "qpp_final_score": 85.0,
        "qpp_attribution_type": "individual",
        "v50_admin_measures": {
            CLIN_EC_480_MEASURE_ID_V50: ec480_measure_map,
            COST_ADMIN_EC_MEASURE_ID_V50: ec_cost_measure_map,
        },
    }
    live_zero_qpp_map = _score_live_v50_national(obs_ec480_zero_qpp_map, nat_l2_cand_map)
    assert live_zero_qpp_map["clinical_quality"]["basis"] == "clinical_outcomes"
    assert live_zero_qpp_map["clinical_quality"]["score_0_100"] is not None

    obs_ec480_only_map = {
        **obs_ec480_zero_qpp_map,
        "qpp_quality_score": None,
        "qpp_final_score": None,
        "qpp_attribution_type": None,
    }
    live_ec480_only_map = _score_live_v50_national(obs_ec480_only_map, nat_l2_cand_map)
    assert live_ec480_only_map["has_qpp"] is False
    live_zero_cov_map = _score_live_v50_national(obs_ec480_only_map, _national_l2_cov_candidate(0.0))
    assert live_ec480_only_map["ci90_high"] > live_zero_cov_map["ci90_high"]


class _EpisodeStubResult:
    def __init__(self, rows: list[dict[str, Any]] | None = None, scalar_value: Any = None) -> None:
        self._rows = list(rows or [])
        self._scalar_value = scalar_value

    def scalar(self) -> Any:
        return self._scalar_value

    def mappings(self) -> list[dict[str, Any]]:
        return list(self._rows)

    def fetchall(self) -> list[dict[str, Any]]:
        return list(self._rows)

    def __iter__(self):
        return iter(self._rows)


class _EpisodeStubNested:
    async def __aenter__(self) -> None:
        return None

    async def __aexit__(self, *_exc: object) -> bool:
        return False


def _make_episode_stub_session(*, xwalk_rows: list[dict[str, Any]] | None = None) -> Any:
    from types import SimpleNamespace

    sql_calls: list[str] = []
    xwalk_entries = list(xwalk_rows or [])

    async def _run_stub_query(statement: Any, _params: Any = None) -> _EpisodeStubResult:
        sql_text = str(statement)
        sql_calls.append(sql_text)
        if "to_regclass" in sql_text:
            return _EpisodeStubResult(scalar_value="mrf.pricing_provider_episode_profile")
        if "code_crosswalk" in sql_text:
            return _EpisodeStubResult(rows=xwalk_entries)
        if "pricing_provider_episode_profile" in sql_text:
            return _EpisodeStubResult(
                rows=[
                    {
                        "episode_key": "knee_arthroplasty",
                        "episode_label": "Elective Primary Knee Arthroplasty",
                        "episode_category": "procedural",
                        "attribution_scope": "individual",
                        "cost_score_0_100": 51.72,
                        "cost_level": "$$$",
                        "cost_risk_ratio": 0.98,
                        "cost_patient_count": 40,
                        "complication_score_0_100": None,
                        "complication_rate": None,
                        "complication_patient_count": None,
                        "cms_volume_count_display": "58",
                        "cms_volume_percentile": 83.0,
                        "partb_service_count": 49.0,
                        "partb_non_facility_share": None,
                        "org_pac_id": "1000000001",
                        "org_member_count": 28,
                        "performance_year": 2024,
                    }
                ]
            )
        return _EpisodeStubResult(rows=[])

    return SimpleNamespace(begin_nested=_EpisodeStubNested, execute=_run_stub_query, sql_calls=sql_calls)


def _base_v50_mode_payload() -> dict[str, Any]:
    return {
        "model_version": MODEL_VERSION_V50,
        "tier": "acceptable",
        "borderline_status": False,
        "score_0_100": 51.25,
        "estimated_cost_level": "$$$",
        "score_method": "direct",
        "confidence_0_100": 72.0,
        "confidence_band": "medium",
        "cost_source": "medicare_claims",
        "data_coverage_0_100": 100.0,
        "provider_class": "clinician",
        "evidence_profile": "claims_only",
        "unavailable_reasons": [],
        "cost_efficiency": {
            "model_version": MODEL_VERSION_V50,
            "source": "medicare_claims",
            "score_0_100": 51.25,
            "cost_level": "$$$",
        },
        "domains": {},
    }


def _v50_score_spec() -> Any:
    from api.provider_quality_split import ScoreResponseBuildSpec

    payload = _base_v50_mode_payload()
    return ScoreResponseBuildSpec(
        selected_payload=payload,
        selected_mode="zip",
        scores_by_benchmark_mode={"zip": payload, "state": None, "national": None},
        benchmark_mode="zip",
    )


@pytest.mark.asyncio
async def test_v50_episode_code_matching_without_plan_release(monkeypatch: pytest.MonkeyPatch) -> None:
    """Episode matching resolves CPT and HP_PROCEDURE_CODE without plan_release_id and skips PTG overlay."""
    import api.provider_quality_commercial as commercial_mod
    from api.provider_quality_split import (
        ProviderQualityResponseIdentity,
        finalize_provider_quality_response_payload,
    )

    overlay_calls: list[str] = []

    async def _fake_overlay(_session: Any, response_doc: dict[str, Any], *, request: Any) -> dict[str, Any]:
        overlay_calls.append(request.plan_release_id)
        return {**response_doc, "commercial_overlay_called": True}

    monkeypatch.setattr(commercial_mod, "apply_commercial_cost_overlay", _fake_overlay)

    doc_cpt = await finalize_provider_quality_response_payload(
        _make_episode_stub_session(),
        identity=ProviderQualityResponseIdentity(
            1234567890,
            2024,
            "latest",
            episode_procedure_codes=("27447",),
            episode_procedure_code_system="HP_PROCEDURE_CODE",
        ),
        spec=_v50_score_spec(),
    )
    assert [ep["episode_key"] for ep in doc_cpt["matched_episode_profiles"]] == ["knee_arthroplasty"]
    assert doc_cpt["matched_episode_profiles"][0]["matched_requested_code"] is True
    assert doc_cpt["cost_efficiency"]["source"] == "medicare_claims"

    sess_hp = _make_episode_stub_session(
        xwalk_rows=[{"source_code": "HP27447", "target_system": "CPT", "target_code": "27447"}]
    )
    doc_hp = await finalize_provider_quality_response_payload(
        sess_hp,
        identity=ProviderQualityResponseIdentity(
            1234567890,
            2024,
            "latest",
            episode_procedure_codes=("HP27447",),
            episode_procedure_code_system="HP_PROCEDURE_CODE",
        ),
        spec=_v50_score_spec(),
    )
    assert [ep["episode_key"] for ep in doc_hp["matched_episode_profiles"]] == ["knee_arthroplasty"]

    many_codes = tuple(f"{99000 + idx}" for idx in range(commercial_mod.MAX_REQUESTED_CODES + 2)) + ("27447",)
    doc_many = await finalize_provider_quality_response_payload(
        _make_episode_stub_session(),
        identity=ProviderQualityResponseIdentity(
            1234567890, 2024, "latest", episode_procedure_codes=many_codes, episode_procedure_code_system="CPT"
        ),
        spec=_v50_score_spec(),
    )
    assert [ep["episode_key"] for ep in doc_many["matched_episode_profiles"]] == ["knee_arthroplasty"]
    assert not overlay_calls


@pytest.mark.asyncio
async def test_v50_episode_code_matching_unmatched_absent_and_plan_scoped(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify unmatched/absent codes omit matched_episode_profiles while plan_release_id reuses resolved codes."""
    import api.provider_quality_commercial as commercial_mod
    from api.provider_quality_split import (
        ProviderQualityResponseIdentity,
        finalize_provider_quality_response_payload,
    )

    overlay_calls: list[str] = []

    async def _fake_overlay(_session: Any, response_doc: dict[str, Any], *, request: Any) -> dict[str, Any]:
        overlay_calls.append(request.plan_release_id)
        return {**response_doc, "commercial_overlay_called": True}

    monkeypatch.setattr(commercial_mod, "apply_commercial_cost_overlay", _fake_overlay)

    sess_unmatched = _make_episode_stub_session()
    doc_unmatched = await finalize_provider_quality_response_payload(
        sess_unmatched,
        identity=ProviderQualityResponseIdentity(
            1234567890, 2024, "latest", episode_procedure_codes=("99999",), episode_procedure_code_system="CPT"
        ),
        spec=_v50_score_spec(),
    )
    assert "matched_episode_profiles" not in doc_unmatched
    assert doc_unmatched["episode_profiles"][0]["matched_requested_code"] is False
    assert not any("code_crosswalk" in sql for sql in sess_unmatched.sql_calls)

    sess_absent = _make_episode_stub_session()
    doc_absent = await finalize_provider_quality_response_payload(
        sess_absent,
        identity=ProviderQualityResponseIdentity(1234567890, 2024, "latest"),
        spec=_v50_score_spec(),
    )
    assert "matched_episode_profiles" not in doc_absent
    assert doc_absent["episode_profiles"][0]["matched_requested_code"] is False
    assert not any("code_crosswalk" in sql for sql in sess_absent.sql_calls)

    sess_plan = _make_episode_stub_session()
    doc_plan = await finalize_provider_quality_response_payload(
        sess_plan,
        identity=ProviderQualityResponseIdentity(
            1234567890,
            2024,
            "latest",
            plan_release_id="hprelease_01ABCDEFGHJKMNPQRSTVWXYZ01",
            requested_procedure_codes=(("CPT", "27447"),),
            episode_procedure_codes=("27447",),
            episode_procedure_code_system="HP_PROCEDURE_CODE",
        ),
        spec=_v50_score_spec(),
    )
    assert [ep["episode_key"] for ep in doc_plan["matched_episode_profiles"]] == ["knee_arthroplasty"]
    assert not any("code_crosswalk" in sql for sql in sess_plan.sql_calls)
    assert overlay_calls == ["hprelease_01ABCDEFGHJKMNPQRSTVWXYZ01"]
    assert doc_plan["commercial_overlay_called"] is True


@pytest.mark.asyncio
async def test_pricing_score_endpoint_passes_episode_procedure_codes_without_plan(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """GET /pricing/providers/{npi}/score forwards procedure_codes for v5.0 episode matching even without a plan."""
    from types import SimpleNamespace

    import api.endpoint.pricing as pricing_ep

    captured_identities: list[Any] = []

    async def _fake_resolve_year(_session: Any, _year: Any) -> tuple[int, str]:
        return 2024, "latest"

    async def _fake_model_version(*_args: Any, **_kwargs: Any) -> str:
        return MODEL_VERSION_V50

    async def _fake_observed(*_args: Any, **_kwargs: Any) -> None:
        return None

    async def _fake_profile(*_args: Any, **_kwargs: Any) -> None:
        return None

    async def _fake_enrich(*_args: Any, **_kwargs: Any) -> None:
        return None

    async def _fake_finalize(_session: Any, *, identity: Any, spec: Any) -> dict[str, Any]:
        captured_identities.append(identity)
        return {"model_version": spec.selected_payload.get("model_version"), "npi": identity.provider_npi}

    monkeypatch.setattr(pricing_ep, "_is_table_available", lambda *_a, **_k: _async_val(True))
    monkeypatch.setattr(pricing_ep, "_resolve_quality_year", _fake_resolve_year)
    monkeypatch.setattr(pricing_ep, "resolve_active_quality_model_version", _fake_model_version)
    monkeypatch.setattr(pricing_ep, "_load_provider_quality_observed", _fake_observed)
    monkeypatch.setattr(pricing_ep, "_load_provider_quality_profile", _fake_profile)
    monkeypatch.setattr(pricing_ep, "enrich_fallback_or_live_score_modes", _fake_enrich)
    monkeypatch.setattr(pricing_ep, "_finalize_provider_quality_response_payload", _fake_finalize)

    req = SimpleNamespace(
        args={"procedure_codes": "27447", "procedure_code_system": "CPT"},
        ctx=SimpleNamespace(sa_session=_make_episode_stub_session()),
    )
    resp = await pricing_ep.get_pricing_provider_score(req, "1234567890")
    assert resp.status == 200
    assert len(captured_identities) == 1
    assert captured_identities[0].plan_release_id is None
    assert captured_identities[0].requested_procedure_codes == ()
    assert captured_identities[0].episode_procedure_codes == ("27447",)
    assert captured_identities[0].episode_procedure_code_system == "CPT"


async def _async_val(value: Any) -> Any:
    return value

# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit and endpoint contract tests for split Clinical Quality and Cost Efficiency (v3.2)."""

from __future__ import annotations

import json
import math
import types
from typing import Any

import pytest

from api.endpoint import pricing as pricing_module
from api.provider_quality_scoring import LiveScoreRequest, score_live_candidates_v3
from process.provider_quality_parts import scoring_math, split_scoring
from tests.test_pricing_api import FakeResult


@pytest.fixture(autouse=True)
def _reset_pricing_cache():
    pricing_module.clear_pricing_catalog_cache()
    yield
    pricing_module.clear_pricing_catalog_cache()


class RoutingFakeSession:
    """SQL-substring-dispatched async fake session for multi-table endpoint integration tests."""

    def __init__(self, handlers: list[tuple[str, Any]]) -> None:
        from tests.network_read_execution_support import with_read_session

        self._handlers = handlers
        self.queries: list[tuple[str, dict[str, Any]]] = []
        with_read_session(self)

    async def execute(self, stmt: Any, params: Any = None):
        sql = str(stmt)
        param_map = dict(params or {}) if isinstance(params, dict) else {}
        self.queries.append((sql, param_map))
        for pattern, handler in self._handlers:
            if pattern in sql:
                return handler(sql, param_map) if callable(handler) else handler
        return FakeResult([], 0)


def _make_routed_request(handlers: list[tuple[str, Any]], args: dict[str, str] | None = None):
    session = RoutingFakeSession(handlers)
    return types.SimpleNamespace(args=args or {}, ctx=types.SimpleNamespace(sa_session=session)), session


def _facility_dict(
    *,
    facility_type: str = "hospital",
    medicare_ccn: str = "100001",
    facility_name: str = "General Hospital",
    overall_star_rating: float | None = 4.0,
    npi: int | None = None,
) -> dict[str, Any]:
    facility_map: dict[str, Any] = {
        "facility_type": facility_type,
        "medicare_ccn": medicare_ccn,
        "facility_name": facility_name,
        "overall_star_rating": overall_star_rating,
        "match_method": "pecos_hospital_ccn",
        "match_confidence": 0.99,
        "source_modified": "2026-12-01",
    }
    if npi is not None:
        facility_map["npi"] = npi
    return facility_map


def test_clinician_clinical_quality_additive_combiner_no_clean_claims_dilution():
    """Clean appropriateness (log_rr=0) must not dilute a strong QPP clinical score."""
    eff_dict = {
        "log_risk_ratio": math.log(0.78),
        "log_variance": 0.006,
        "shrinkage_reliability": 0.88,
        "observed": 98.0,
        "target": 75.0,
    }
    clean_app_dict = {
        "log_risk_ratio": 0.0,
        "log_variance": 0.008,
        "shrinkage_reliability": 0.90,
        "risk_ratio": 1.0,
    }

    eff_only = split_scoring.compute_clinician_clinical_quality(eff_dict, None, split_version="v3.2")
    eff_plus_clean = split_scoring.compute_clinician_clinical_quality(eff_dict, clean_app_dict, split_version="v3.2")

    assert eff_only["model_version"] == "v3.2"
    assert eff_only["source"] == "clinician"
    assert eff_only["basis"] == "effectiveness_only"
    assert eff_only["data_coverage_0_100"] == pytest.approx(66.67)
    assert eff_only["tier"] == "high"
    assert eff_plus_clean["basis"] == "effectiveness_and_appropriateness"
    assert eff_plus_clean["data_coverage_0_100"] == pytest.approx(100.0)
    assert eff_plus_clean["score_0_100"] == pytest.approx(eff_only["score_0_100"])
    assert eff_plus_clean["risk_ratio_point"] == pytest.approx(eff_only["risk_ratio_point"])
    assert eff_plus_clean["tier"] == "high"


def test_clinician_clinical_quality_app_only_neutral_null_and_strict_low_gate():
    """Frozen v3.2 appropriateness-only clinicians get tier=null when neutral/moderate and tier=low only on strict overuse."""
    neutral = split_scoring.compute_clinician_clinical_quality(
        None,
        {"log_risk_ratio": 0.0, "log_variance": 0.01, "shrinkage_reliability": 0.90, "risk_ratio": 1.0},
        split_version="v3.2",
    )
    assert neutral["basis"] == "appropriateness_only"
    assert neutral["score_0_100"] == pytest.approx(50.0)
    assert neutral["tier"] is None
    assert neutral["borderline_status"] is False
    assert neutral["data_coverage_0_100"] == pytest.approx(33.33)

    moderate = split_scoring.compute_clinician_clinical_quality(
        None,
        {"log_risk_ratio": math.log(1.38), "log_variance": 0.01, "shrinkage_reliability": 0.90, "risk_ratio": 1.38},
        split_version="v3.2",
    )
    assert moderate["tier"] is None
    assert moderate["score_0_100"] < 50.0

    severe_low = split_scoring.compute_clinician_clinical_quality(
        None,
        {"log_risk_ratio": math.log(1.65), "log_variance": 0.008, "shrinkage_reliability": 0.92, "risk_ratio": 1.65},
        split_version="v3.2",
    )
    assert severe_low["tier"] == "low"
    assert severe_low["borderline_status"] is False
    assert severe_low["ci_90"]["low"] >= 1.15

    severe_wide_ci = split_scoring.compute_clinician_clinical_quality(
        None,
        {"log_risk_ratio": math.log(1.52), "log_variance": 0.05, "shrinkage_reliability": 0.80, "risk_ratio": 1.52},
        split_version="v3.2",
    )
    assert severe_wide_ci["ci_90"]["low"] < 1.15
    assert severe_wide_ci["tier"] is None
    assert severe_wide_ci["borderline_status"] is True


def test_clinician_clinical_quality_low_confidence_and_degenerate_qpp_target_and_veto():
    """Low confidence yields tier=null, target<=0 is rejected, and low-QPP veto blocks high tier."""
    low_conf_eff = split_scoring.compute_clinician_clinical_quality(
        {
            "log_risk_ratio": -0.05,
            "log_variance": 0.09,
            "shrinkage_reliability": 0.25,
            "observed": 80.0,
            "target": 78.0,
        },
        None,
    )
    assert low_conf_eff["confidence_0_100"] < 55.0
    assert low_conf_eff["tier"] is None
    assert "insufficient_confidence" in low_conf_eff["reasons"]

    degenerate = split_scoring.compute_clinician_clinical_quality(
        {
            "log_risk_ratio": -0.40,
            "log_variance": 0.01,
            "shrinkage_reliability": 0.85,
            "observed": 30.0,
            "target": 0.0,
        },
        None,
    )
    assert degenerate["source"] == "unavailable"
    assert degenerate["score_0_100"] is None
    assert "degenerate_qpp_target" in degenerate["reasons"]

    vetoed = split_scoring.compute_clinician_clinical_quality(
        {
            "log_risk_ratio": -0.35,
            "log_variance": 0.005,
            "shrinkage_reliability": 0.90,
            "observed": 10.0,
            "target": 85.0,
        },
        None,
    )
    assert vetoed["low_qpp_veto"] is True
    assert vetoed["tier"] == "acceptable"


@pytest.mark.parametrize(
    ("stars", "expected_score", "expected_tier"),
    [
        (1.0, 10.0, "low"),
        (1.5, 20.0, "low"),
        (2.0, 30.0, "low"),
        (2.5, 40.0, "acceptable"),
        (3.0, 50.0, "acceptable"),
        (3.5, 60.0, "acceptable"),
        (4.0, 70.0, "high"),
        (4.5, 80.0, "high"),
        (5.0, 90.0, "high"),
    ],
)
def test_care_compare_star_mapping_and_tier_thresholds(stars, expected_score, expected_tier):
    """Verify midpoint star mapping 20*(s-0.5), tier boundaries, and null clinician confidence."""
    facility_map = _facility_dict(overall_star_rating=stars)
    clinical = split_scoring.compute_care_compare_clinical_quality([facility_map])
    assert clinical["source"] == "cms_care_compare"
    assert clinical["basis"] == "overall_stars"
    assert clinical["score_0_100"] == pytest.approx(expected_score)
    assert clinical["tier"] == expected_tier
    assert clinical["confidence_0_100"] is None
    assert clinical["confidence_band"] is None
    assert clinical["risk_ratio_point"] is None
    assert clinical["ci_90"] is None
    assert clinical["facility"]["medicare_ccn"] == "100001"
    assert clinical["facility"]["link_confidence"] == pytest.approx(0.99)


def test_care_compare_outcome_safety_cap_and_psi_family_deduplication():
    """Safety cap evaluates deduplicated clinical families so correlated PSI_* measures do not double-count."""
    facility_map = _facility_dict(medicare_ccn="100002", facility_name="Safety Cap Hospital", overall_star_rating=4.0)
    psi_only_measures = [
        {"measure_domain": "complications_deaths", "measure_id": "PSI_90", "performance_tier": "worse"},
        {"measure_domain": "complications_deaths", "measure_id": "PSI_03", "performance_tier": "worse"},
        {"measure_domain": "patient_experience", "measure_id": "H_COMP_1", "performance_tier": "worse"},
    ]
    single_family = split_scoring.compute_care_compare_clinical_quality(
        [facility_map], measures_by_ccn={("hospital", "100002"): psi_only_measures}
    )
    assert single_family["tier"] == "high"
    assert single_family["borderline_status"] is False
    assert "outcome_safety_cap" not in single_family["reasons"]
    assert single_family["facility"]["eligible_family_count"] == 1

    multi_family_measures = [
        *psi_only_measures,
        {"measure_domain": "complications_deaths", "measure_id": "PSI_11", "performance_tier": "same"},
        {"measure_domain": "unplanned_visits", "measure_id": "OP_36", "performance_tier": "worse"},
        {"measure_domain": "complications_deaths", "measure_id": "ISCMR", "performance_tier": "better"},
    ]
    capped = split_scoring.compute_care_compare_clinical_quality(
        [facility_map], measures_by_ccn={("hospital", "100002"): multi_family_measures}
    )
    assert capped["score_0_100"] == pytest.approx(70.0)
    assert capped["tier"] == "acceptable"
    assert capped["borderline_status"] is True
    assert "outcome_safety_cap" in capped["reasons"]
    assert capped["facility"]["eligible_family_count"] == 3
    assert capped["facility"]["measures_worse"] == 3
    assert capped["facility"]["measures_better"] == 1
    assert capped["facility"]["measures_same"] == 1


def test_care_compare_starless_low_tier_allows_minority_positive_family():
    """A starless facility with 5 worse families and 1 better family (score <= 30) still receives tier=low."""
    hosp_map = _facility_dict(medicare_ccn="100009", facility_name="Low Outcome Hosp", overall_star_rating=None)
    measures = [
        {"measure_domain": "complications_deaths", "measure_id": "PSI_90", "performance_tier": "worse"},
        {"measure_domain": "complications_deaths", "measure_id": "ISCMR", "performance_tier": "worse"},
        {"measure_domain": "complications_deaths", "measure_id": "MORT_30_AMI", "performance_tier": "worse"},
        {"measure_domain": "complications_deaths", "measure_id": "MORT_30_HF", "performance_tier": "worse"},
        {"measure_domain": "unplanned_visits", "measure_id": "OP_36", "performance_tier": "worse"},
        {"measure_domain": "unplanned_visits", "measure_id": "OP_32", "performance_tier": "better"},
    ]
    clinical = split_scoring.compute_care_compare_clinical_quality(
        [hosp_map], measures_by_ccn={("hospital", "100009"): measures}
    )
    assert clinical["score_0_100"] == pytest.approx(30.0)
    assert clinical["tier"] == "low"
    assert clinical["borderline_status"] is True


def test_clinician_rejects_negative_approp_and_caps_overflow_exp():
    """Malformed negative appropriateness log_rr is rejected; huge finite log_rr never overflows exp."""
    neg_app = split_scoring.compute_clinician_clinical_quality(
        None, {"log_risk_ratio": -0.5, "log_variance": 0.01, "shrinkage_reliability": 0.9}
    )
    assert neg_app["source"] == "unavailable"
    extreme = split_scoring.compute_clinician_clinical_quality(
        {"log_risk_ratio": 1000.0, "log_variance": 0.01, "shrinkage_reliability": 0.9, "observed": 1.0, "target": 80.0},
        None,
    )
    assert math.isfinite(extreme["risk_ratio_point"])
    assert 0.0 <= extreme["score_0_100"] <= 100.0


def test_care_compare_starless_asc_outcomes():
    """Verify starless ASC shrunk outcome scoring across 0, 1, and 2 eligible families."""
    asc_map = _facility_dict(
        facility_type="asc", medicare_ccn="05C0001", facility_name="Metro ASC", overall_star_rating=None
    )

    no_measures = split_scoring.compute_care_compare_clinical_quality([asc_map], measures_by_ccn={})
    assert no_measures["source"] == "unavailable"
    assert "no_care_compare_rating_or_outcomes" in no_measures["reasons"]

    one_fam = split_scoring.compute_care_compare_clinical_quality(
        [asc_map],
        measures_by_ccn={
            ("asc", "05C0001"): [
                {"measure_domain": "asc_quality", "measure_id": "ASC-12", "performance_tier": "better"}
            ]
        },
    )
    assert one_fam["score_0_100"] == pytest.approx(63.33)
    assert one_fam["tier"] is None
    assert "insufficient_outcome_families" in one_fam["reasons"]

    two_better = split_scoring.compute_care_compare_clinical_quality(
        [asc_map],
        measures_by_ccn={
            ("asc", "05C0001"): [
                {"measure_domain": "asc_quality", "measure_id": "ASC-12", "performance_tier": "better"},
                {"measure_domain": "asc_quality", "measure_id": "ASC-17", "performance_tier": "better"},
            ]
        },
    )
    assert two_better["score_0_100"] == pytest.approx(70.0)
    assert two_better["tier"] == "high"
    assert two_better["borderline_status"] is False

    mixed = split_scoring.compute_care_compare_clinical_quality(
        [asc_map],
        measures_by_ccn={
            ("asc", "05C0001"): [
                {"measure_domain": "asc_quality", "measure_id": "ASC-12", "performance_tier": "better"},
                {"measure_domain": "asc_quality", "measure_id": "ASC-17", "performance_tier": "worse"},
            ]
        },
    )
    assert mixed["score_0_100"] == pytest.approx(50.0)
    assert mixed["tier"] == "acceptable"
    assert mixed["borderline_status"] is True


def test_care_compare_multi_ccn_ambiguity():
    """NPIs linked to multiple Care Compare CCNs return basis=multiple_facilities with null score/tier."""
    multi = split_scoring.compute_care_compare_clinical_quality(
        [
            _facility_dict(medicare_ccn="100001", facility_name="Campus A", overall_star_rating=5.0),
            _facility_dict(medicare_ccn="100002", facility_name="Campus B", overall_star_rating=2.0),
        ]
    )
    assert multi["source"] == "cms_care_compare"
    assert multi["basis"] == "multiple_facilities"
    assert multi["score_0_100"] is None
    assert multi["tier"] is None
    assert multi["facility"] is None
    assert len(multi["facilities"]) == 2
    assert "ambiguous_facility" in multi["reasons"]


def test_medicare_cost_efficiency_five_levels_and_peer_estimated_cap():
    """Verify 5-level cost_efficiency matches estimated_cost_level and caps peer_estimated confidence at 40."""
    for rr, expected_level in [(0.75, "$"), (0.85, "$$"), (1.0, "$$$"), (1.18, "$$$$"), (1.35, "$$$$$")]:
        cost_eff = split_scoring.compute_medicare_cost_efficiency(
            {"log_risk_ratio": math.log(rr), "log_variance": 0.01, "shrinkage_reliability": 0.85, "risk_ratio": rr}
        )
        assert cost_eff["source"] == "medicare_claims"
        assert cost_eff["cost_level"] == expected_level
        assert cost_eff["cost_level"] == scoring_math.cost_level_from_rr(rr)
        assert cost_eff["score_0_100"] == scoring_math.logistic_score_from_rr(rr)
        assert cost_eff["medicare_baseline"]["cost_level"] == expected_level
        assert cost_eff["plan"] is None

    est = split_scoring.compute_medicare_cost_efficiency(None, peer_estimated_rr=0.88, peer_estimated_confidence=65.0)
    assert est["source"] == "peer_estimated"
    assert est["cost_level"] == "$$"
    assert est["confidence_0_100"] == pytest.approx(40.0)
    assert est["benchmark_method"] == "medicare_peer_median"
    assert est["medicare_baseline"]["source"] == "peer_estimated"


@pytest.mark.asyncio
async def test_endpoint_care_compare_only_hospital():
    """Care-Compare-only Type-2 hospital (absent from quality_score) returns Care Compare clinical_quality."""
    hospital_npi = 1999999999
    profile_rows = [
        {
            "npi": hospital_npi,
            "provider_class": "facility",
            "location_source": "npi_address",
            "has_enrollment": True,
            "has_medicare_claims": False,
            "zip5": "10001",
            "state_key": "NY",
        }
    ]
    link_rows = [
        {
            **_facility_dict(
                medicare_ccn="330001", facility_name="Metro Medical Center", overall_star_rating=5.0, npi=hospital_npi
            ),
            "measures_better": 3,
            "measures_same": 8,
            "measures_worse": 0,
        }
    ]
    measure_rows = [
        {
            "facility_type": "hospital",
            "medicare_ccn": "330001",
            "measure_domain": "complications_deaths",
            "measure_id": "ISCMR",
            "performance_tier": "better",
            "reporting_year": 2024,
            "end_date": "2024-06-30",
        }
    ]
    handlers = [
        ("to_regclass", lambda _s, p: FakeResult(scalar=p.get("name") or "mrf.ok")),
        ("FROM mrf.pricing_provider_quality_score", FakeResult(rows=[])),
        ("FROM mrf.npi nd", FakeResult(rows=profile_rows)),
        ("SELECT npi, entity_type_code FROM mrf.npi", FakeResult(rows=[{"npi": hospital_npi, "entity_type_code": 2}])),
        ("FROM mrf.cms_care_compare_npi_link l", FakeResult(rows=link_rows)),
        ("FROM mrf.cms_care_compare_measure", FakeResult(rows=measure_rows)),
    ]
    req, _ = _make_routed_request(handlers, args={"year": "2024"})
    body_map = json.loads((await pricing_module.get_pricing_provider_score(req, str(hospital_npi))).body)

    assert body_map["score_method"] == "unavailable"
    assert body_map["score_0_100"] is None
    assert body_map["clinical_quality"]["source"] == "cms_care_compare"
    assert body_map["clinical_quality"]["score_0_100"] == pytest.approx(90.0)
    assert body_map["clinical_quality"]["tier"] == "high"
    assert body_map["clinical_quality"]["confidence_0_100"] is None
    assert body_map["clinical_quality"]["facility"]["medicare_ccn"] == "330001"
    assert body_map["cost_efficiency"]["source"] == "unavailable"


@pytest.mark.asyncio
async def test_endpoint_type1_blocks_care_compare():
    """Type-1 clinician accidentally in cms_care_compare_npi_link never receives Care Compare ratings."""
    type1_npi = 1888888881
    profile_rows = [
        {
            "npi": type1_npi,
            "provider_class": "unknown",
            "location_source": "unknown",
            "has_enrollment": False,
            "has_medicare_claims": False,
        }
    ]
    link_rows = [_facility_dict(medicare_ccn="330001", facility_name="Wrong", overall_star_rating=5.0, npi=type1_npi)]
    handlers = [
        ("to_regclass", lambda _s, p: FakeResult(scalar=p.get("name") or "mrf.ok")),
        ("FROM mrf.pricing_provider_quality_score", FakeResult(rows=[])),
        ("FROM mrf.npi nd", FakeResult(rows=profile_rows)),
        ("SELECT npi, entity_type_code FROM mrf.npi", FakeResult(rows=[{"npi": type1_npi, "entity_type_code": 1}])),
        ("FROM mrf.cms_care_compare_npi_link l", FakeResult(rows=link_rows)),
    ]
    req, _ = _make_routed_request(handlers, args={"year": "2024"})
    body_map = json.loads((await pricing_module.get_pricing_provider_score(req, str(type1_npi))).body)
    assert body_map["clinical_quality"]["source"] == "unavailable"
    assert body_map["clinical_quality"]["facility"] is None


@pytest.mark.asyncio
async def test_endpoint_missing_nppes_blocks_care_compare():
    """NPI missing from mrf.npi fails closed with entity_type_unverified against Care Compare."""
    unverified_npi = 1888888882
    link_rows = [
        _facility_dict(medicare_ccn="330001", facility_name="Unverified", overall_star_rating=5.0, npi=unverified_npi)
    ]
    handlers = [
        ("to_regclass", lambda _s, p: FakeResult(scalar=p.get("name") or "mrf.ok")),
        ("FROM mrf.pricing_provider_quality_score", FakeResult(rows=[])),
        ("FROM mrf.npi nd", FakeResult(rows=[])),
        ("SELECT npi, entity_type_code FROM mrf.npi", FakeResult(rows=[])),
        ("FROM mrf.cms_care_compare_npi_link l", FakeResult(rows=link_rows)),
    ]
    req, _ = _make_routed_request(handlers, args={"year": "2024"})
    body_map = json.loads((await pricing_module.get_pricing_provider_score(req, str(unverified_npi))).body)
    assert body_map["clinical_quality"]["source"] == "unavailable"
    assert "entity_type_unverified" in body_map["clinical_quality"]["reasons"]


def _qpp_only_score_and_domain_rows(npi: int) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    score_rows = [
        {
            "npi": npi,
            "year": 2024,
            "model_version": "v3.1",
            "benchmark_mode": mode,
            "tier": "high" if mode == "zip" else "acceptable",
            "borderline_status": False,
            "score_0_100": 68.0 if mode == "zip" else 50.0,
            "estimated_cost_level": None,
            "score_method": "mixed",
            "cost_source": "unavailable",
            "confidence_0_100": 60.0,
            "confidence_band": "medium",
            "data_coverage_0_100": 40.0,
            "provider_class": "clinician",
            "risk_ratio_point": 0.80 if mode == "zip" else 1.0,
            "has_claims": False,
            "has_qpp": True,
            "has_rx": False,
        }
        for mode in ("zip", "state", "national")
    ]
    domain_rows = [
        {
            "benchmark_mode": "zip",
            "domain": "effectiveness",
            "risk_ratio": 0.76,
            "score_0_100": 73.5,
            "log_risk_ratio": math.log(0.76),
            "log_variance": 0.015,
            "shrinkage_reliability": 0.72,
            "measure_count": 1,
            "evidence_n": 1.0,
        },
        {
            "benchmark_mode": "state",
            "domain": "effectiveness",
            "risk_ratio": 1.02,
            "score_0_100": 48.1,
            "log_risk_ratio": math.log(1.02),
            "log_variance": 0.015,
            "shrinkage_reliability": 0.72,
            "measure_count": 1,
            "evidence_n": 1.0,
        },
    ]
    return score_rows, domain_rows


def _materialized_qpp_only_handlers(npi: int) -> list[tuple[str, Any]]:
    score_rows, domain_rows = _qpp_only_score_and_domain_rows(npi)
    measure_rows = [
        {"benchmark_mode": "zip", "observed": 0.0, "target": 0.0},
        {"benchmark_mode": "state", "observed": 75.0, "target": 78.0},
    ]
    feature_rows = [
        {
            "state": "CA",
            "zip5": "90210",
            "provider_class": "clinician",
            "location_source": "npi_address",
            "has_enrollment": True,
            "has_medicare_claims": False,
            "specialty_key": "anesthesiology",
            "taxonomy_code": "207L00000X",
            "taxonomy_classification": "anesthesiology",
        }
    ]
    peer_cost_rows = [
        {
            "geography_scope": "state",
            "geography_value": "state:ca",
            "cohort_level": "L1",
            "specialty_key": "anesthesiology",
            "taxonomy_code": "207l00000x",
            "est_peer_n": 120,
            "est_rr_cost": 0.86,
        }
    ]
    return [
        ("to_regclass", lambda _s, p: FakeResult(scalar=p.get("name") or "mrf.ok")),
        ("FROM mrf.pricing_provider_quality_score", FakeResult(rows=score_rows)),
        ("FROM mrf.pricing_provider_quality_domain", FakeResult(rows=domain_rows)),
        ("FROM mrf.pricing_provider_quality_measure", FakeResult(rows=measure_rows)),
        ("FROM mrf.pricing_provider_quality_feature", FakeResult(rows=feature_rows)),
        ("FROM mrf.pricing_provider_quality_peer_target", FakeResult(rows=peer_cost_rows)),
    ]


@pytest.mark.asyncio
async def test_endpoint_qpp_only_cost_and_zip_fallback():
    """Materialized QPP-only clinician gets peer_estimated cost_efficiency and state fallback for target=0."""
    npi = 1669441275
    req, _ = _make_routed_request(_materialized_qpp_only_handlers(npi), args={"year": "2024", "benchmark_mode": "zip"})
    body_map = json.loads((await pricing_module.get_pricing_provider_score(req, str(npi))).body)

    assert body_map["tier"] == "high"
    assert body_map["score_0_100"] == pytest.approx(68.0)
    assert body_map["estimated_cost_level"] is None
    assert body_map["cost_source"] == "unavailable"

    cq = body_map["clinical_quality"]
    assert cq["source"] == "clinician"
    assert cq["score_0_100"] == pytest.approx(scoring_math.logistic_score_from_rr(1.02))
    assert cq["tier"] == "acceptable"
    assert "degenerate_qpp_target_fallback" in cq["reasons"]

    ce = body_map["cost_efficiency"]
    assert ce["source"] == "peer_estimated"
    assert ce["cost_level"] == "$$"
    assert ce["confidence_0_100"] <= 40.0
    assert ce["medicare_baseline"]["source"] == "peer_estimated"


def _live_anesthesia_candidate(scope: str, geography: str, peer_count: int, target_eff: float) -> dict[str, Any]:
    return {
        "geography_scope": scope,
        "selected_geography": geography,
        "cohort_level": "L1",
        "peer_count": peer_count,
        "min_peer_n": 30,
        "payload_lower": {
            "provider_class": "clinician",
            "specialty_key": "anesthesiology",
            "taxonomy_code": "207l00000x",
            "peer_n_effectiveness": peer_count,
            "target_effectiveness": target_eff,
            "target_effectiveness_iqr": 20.0 if target_eff > 0 else 0.0,
        },
    }


def test_live_scoring_rejects_degenerate_qpp_target():
    """Live override clinical_quality falls back from target=0 zip candidate to state candidate."""
    observed_by_field = {
        "npi": 1669441275,
        "year": 2024,
        "provider_class": "clinician",
        "state_key": "CA",
        "zip5": "90210",
        "feature_specialty_key": "anesthesiology",
        "feature_taxonomy_code": "207L00000X",
        "qpp_quality_score": 30.0,
        "qpp_attribution_type": "individual",
        "qpp_final_score": 70.0,
        "qpp_quality_spread": 0.0,
        "qpp_reporting_row_count": 1,
    }
    candidates = [
        _live_anesthesia_candidate("zip", "zip:90210", 50, 0.0),
        _live_anesthesia_candidate("state", "state:ca", 200, 80.0),
    ]
    mode_payload = score_live_candidates_v3(
        LiveScoreRequest(
            benchmark_mode="zip",
            observed_by_field=observed_by_field,
            candidates=candidates,
            specialty_key="anesthesiology",
            taxonomy_code="207L00000X",
            procedure_match_threshold=0.3,
            build_candidate_context=pricing_module._live_candidate_context,
            build_mode_payload=pricing_module._build_quality_mode_payload,
        )
    )
    assert mode_payload["score_0_100"] > 60.0
    assert mode_payload["clinical_quality"]["score_0_100"] < 30.0
    assert mode_payload["clinical_quality"]["tier"] == "low"
    assert "degenerate_qpp_target_fallback" in mode_payload["clinical_quality"]["reasons"]


def _provider_list_domain_rows() -> list[dict[str, Any]]:
    return [
        {
            "npi": 1003000126,
            "benchmark_mode": "national",
            "domain": "effectiveness",
            "risk_ratio": 0.78,
            "score_0_100": 71.7,
            "log_risk_ratio": math.log(0.78),
            "log_variance": 0.006,
            "shrinkage_reliability": 0.88,
            "measure_count": 1,
            "evidence_n": 1.0,
        },
        {
            "npi": 1003000126,
            "benchmark_mode": "national",
            "domain": "cost",
            "risk_ratio": 0.75,
            "score_0_100": 74.6,
            "log_risk_ratio": math.log(0.75),
            "log_variance": 0.01,
            "shrinkage_reliability": 0.90,
            "measure_count": 2,
            "evidence_n": 100.0,
        },
    ]


def _provider_list_handlers() -> list[tuple[str, Any]]:
    link_rows = [
        {
            **_facility_dict(
                medicare_ccn="330001", facility_name="Hospital One", overall_star_rating=4.0, npi=1999999999
            ),
            "measures_better": 1,
            "measures_same": 5,
            "measures_worse": 0,
        }
    ]
    provider_rows = [
        {"npi": 1003000126, "provider_name": "Doc One", "total_allowed_amount": 5000.0},
        {"npi": 1999999999, "provider_name": "Hospital One", "total_allowed_amount": 15000.0},
    ]
    entity_rows = [{"npi": 1003000126, "entity_type_code": 1}, {"npi": 1999999999, "entity_type_code": 2}]
    measure_rows = [
        {
            "npi": 1003000126,
            "benchmark_mode": "national",
            "measure_id": "qpp_quality_score_v50",
            "domain": "effectiveness",
            "observed": 95.0,
            "target": 75.0,
        }
    ]
    return [
        ("SELECT count", FakeResult(scalar=2)),
        ("FROM mrf.pricing_provider_quality_score", FakeResult(rows=[])),
        ("FROM mrf.pricing_provider_quality_domain", FakeResult(rows=_provider_list_domain_rows())),
        ("FROM mrf.pricing_provider_quality_measure", FakeResult(rows=measure_rows)),
        ("FROM mrf.pricing_provider", FakeResult(rows=provider_rows)),
        ("to_regclass", lambda _s, p: FakeResult(scalar=p.get("name") or "mrf.ok")),
        ("SELECT npi, entity_type_code FROM mrf.npi", FakeResult(rows=entity_rows)),
        ("FROM mrf.cms_care_compare_npi_link l", FakeResult(rows=link_rows)),
        ("FROM mrf.cms_care_compare_measure", FakeResult(rows=[])),
    ]


@pytest.mark.asyncio
async def test_list_pricing_providers_batch_enriches_split_summaries():
    """list_pricing_providers batch-attaches compact clinical_quality and cost_efficiency summaries."""
    req, _ = _make_routed_request(_provider_list_handlers(), args={"year": "2024", "limit": "10"})
    body_map = json.loads((await pricing_module.list_pricing_providers(req)).body)
    providers_by_npi = {entry["npi"]: entry for entry in body_map["items"]}

    assert providers_by_npi[1003000126]["clinical_quality"]["source"] == "clinician"
    assert providers_by_npi[1003000126]["clinical_quality"]["tier"] == "high"
    assert providers_by_npi[1003000126]["cost_efficiency"]["cost_level"] == "$"
    assert providers_by_npi[1003000126]["cost_efficiency"]["source"] == "medicare_claims"

    assert providers_by_npi[1999999999]["clinical_quality"]["source"] == "cms_care_compare"
    assert providers_by_npi[1999999999]["clinical_quality"]["score_0_100"] == pytest.approx(70.0)
    assert providers_by_npi[1999999999]["clinical_quality"]["tier"] == "high"
    assert providers_by_npi[1999999999]["cost_efficiency"]["source"] == "unavailable"


@pytest.mark.asyncio
async def test_sql_uses_paired_unnest_and_finite_cost_predicate():
    """Verify Care Compare measure lookup uses paired unnest join and peer cost uses explicit finite predicate."""
    from api.provider_quality_split import (
        _load_care_compare_measures_by_ccn,
        load_peer_estimated_cost_for_mode,
    )

    _, session = _make_routed_request(
        [
            ("to_regclass", lambda _s, p: FakeResult(scalar=p.get("name") or "mrf.ok")),
            ("FROM mrf.cms_care_compare_measure", FakeResult(rows=[])),
            ("FROM mrf.pricing_provider_quality_peer_target", FakeResult(rows=[])),
        ]
    )
    ctx = pricing_module._split_enrichment_context()
    await _load_care_compare_measures_by_ccn(session, [("hospital", "330001")], ctx)
    await load_peer_estimated_cost_for_mode(
        session,
        profile={
            "feature_specialty_key": "cardiology",
            "feature_taxonomy_code": "207RC0000X",
            "state_key": "CA",
            "zip5": "90210",
            "provider_class": "clinician",
        },
        year=2024,
        mode="zip",
        ctx=ctx,
    )
    measure_sqls = [sql for sql, _ in session.queries if "cms_care_compare_measure" in sql]
    assert measure_sqls and "unnest(CAST(:types AS varchar[]), CAST(:ccns AS varchar[]))" in measure_sqls[0]
    cost_sqls = [sql for sql, _ in session.queries if "pricing_provider_quality_peer_target" in sql]
    assert cost_sqls and "est_rr_cost > 0 AND est_rr_cost < 'Infinity'::float8" in cost_sqls[0]


@pytest.mark.asyncio
async def test_fallback_variants_and_estimated_utilization_screen_guard():
    """Estimated Type-2 modes never expose peer appropriateness as utilization_screen; live variants inherit Care Compare."""
    from api.provider_quality_split import FallbackSplitRequest, enrich_fallback_or_live_score_modes

    hospital_npi = 1999999988
    link_rows = [
        _facility_dict(medicare_ccn="330009", facility_name="City Hosp", overall_star_rating=4.0, npi=hospital_npi)
    ]
    _, session = _make_routed_request(
        [
            ("to_regclass", lambda _s, p: FakeResult(scalar=p.get("name") or "mrf.ok")),
            (
                "SELECT npi, entity_type_code FROM mrf.npi",
                FakeResult(rows=[{"npi": hospital_npi, "entity_type_code": 2}]),
            ),
            ("FROM mrf.cms_care_compare_npi_link l", FakeResult(rows=link_rows)),
            ("FROM mrf.cms_care_compare_measure", FakeResult(rows=[])),
        ]
    )
    estimated_mode_map = {
        "score_method": "estimated",
        "provider_class": "facility",
        "domains": {"appropriateness": {"risk_ratio_point": 1.25, "score_0_100": 35.0, "evidence_n": None}},
    }
    variant_mode_map = {
        "score_method": "direct",
        "provider_class": "facility",
        "clinical_quality": {"source": "clinician", "score_0_100": 50.0},
        "domains": {"appropriateness": {"risk_ratio_point": 1.15, "score_0_100": 42.0, "evidence_n": 90.0}},
    }
    await enrich_fallback_or_live_score_modes(
        session,
        request=FallbackSplitRequest(
            npi=hospital_npi,
            year=2024,
            selected_mode="national",
            selected_payload=estimated_mode_map,
            scores_by_benchmark_mode={"zip": None, "state": None, "national": estimated_mode_map},
            profile={"provider_class": "facility"},
            allow_estimated_fallback=False,
            variants_by_benchmark_mode={"national": [variant_mode_map]},
        ),
        ctx=pricing_module._split_enrichment_context(),
    )
    assert estimated_mode_map["clinical_quality"]["source"] == "cms_care_compare"
    assert estimated_mode_map["clinical_quality"]["utilization_screen"] is None
    assert variant_mode_map["clinical_quality"]["source"] == "cms_care_compare"
    assert variant_mode_map["clinical_quality"]["utilization_screen"]["risk_ratio_point"] == pytest.approx(1.15)
    assert estimated_mode_map["cost_efficiency"]["source"] == "unavailable"


def test_missing_qpp_target_fails_closed_with_fallback():
    """Missing QPP target fails closed when measure table is available and falls back to state."""
    from api.provider_quality_split import resolve_effective_qpp_for_mode

    raw_by_mode = {
        "zip": {"effectiveness": {"log_risk_ratio": -0.2, "log_variance": 0.01, "shrinkage_reliability": 0.8}},
        "state": {"effectiveness": {"log_risk_ratio": -0.1, "log_variance": 0.01, "shrinkage_reliability": 0.8}},
    }
    eff_fb, obs_fb, tgt_fb, reasons_fb = resolve_effective_qpp_for_mode("zip", raw_by_mode, {"state": (82.0, 78.0)})
    assert eff_fb is raw_by_mode["state"]["effectiveness"]
    assert obs_fb == pytest.approx(82.0)
    assert tgt_fb == pytest.approx(78.0)
    assert "degenerate_qpp_target_fallback" in reasons_fb

    eff_none, _, _, reasons_none = resolve_effective_qpp_for_mode("zip", raw_by_mode, {})
    assert eff_none is None
    assert "missing_qpp_target" in reasons_none


def test_precomputed_estimate_document_attaches_peer_cost_efficiency():
    """Verify _format_precomputed_estimate_document binds cost_rr and emits peer_estimated cost_efficiency."""
    from api.provider_quality_scoring import PrecomputedEstimateRequest, _format_precomputed_estimate_document

    request = PrecomputedEstimateRequest(
        schema="mrf",
        peer_target_table="pricing_provider_quality_peer_target",
        profile_by_field={"provider_class": "clinician", "state_key": "CA", "zip5": "90210"},
        year=2024,
        mode="state",
        specialty_key="cardiology",
        taxonomy_code="207RC0000X",
        provider_class="clinician",
    )
    est_by_field = {
        "geography_scope": "state",
        "geography_value": "state:ca",
        "cohort_level": "L1",
        "specialty_key": "cardiology",
        "est_rr_cost": 0.85,
        "est_rr_approp": 1.0,
    }
    callbacks_by_name = {
        "data_coverage": lambda _p: 35.0,
        "selected_geo_label": pricing_module._selected_geography_label,
        "build_mode_payload": pricing_module._build_quality_mode_payload,
    }
    doc = _format_precomputed_estimate_document(request, est_by_field, 150, 0.92, callbacks_by_name)
    assert doc["score_method"] == "estimated"
    assert doc["clinical_quality"]["source"] == "unavailable"
    assert "estimated_peer_cohort_only" in doc["clinical_quality"]["reasons"]
    assert doc["cost_efficiency"]["source"] == "peer_estimated"
    assert doc["cost_efficiency"]["cost_level"] == "$$"
    assert doc["cost_efficiency"]["confidence_0_100"] <= 40.0

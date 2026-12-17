# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for provider-quality v3.1 calibration, low-QPP veto, fallback latency, and migration."""

from __future__ import annotations

import math
from contextlib import nullcontext
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from api.endpoint import pricing as pricing_module
from process.provider_quality_parts import scoring_math


@pytest.fixture(autouse=True)
def _reset_pricing_catalog_cache():
    pricing_module.clear_pricing_catalog_cache()
    yield
    pricing_module.clear_pricing_catalog_cache()


def test_v31_weights_deadband_and_weighted_cost_domain_aggregation():
    """Verify v3.1 domain weights (0.40/0.20/0.40), ln(1.30) deadband, and 80/20 cost aggregation."""
    assert scoring_math.MODEL_VERSION_V3 == "v3.1"
    assert scoring_math.WEIGHT_COST == pytest.approx(0.40)
    assert scoring_math.WEIGHT_APPROPRIATENESS == pytest.approx(0.20)
    assert scoring_math.WEIGHT_EFFECTIVENESS == pytest.approx(0.40)
    assert scoring_math.WEIGHT_RX == pytest.approx(0.0)
    assert scoring_math.APPROP_DEADBAND_RATIO == pytest.approx(1.30)

    neutral_approp = scoring_math.compute_appropriateness_measure_v3(
        observed_day_rate=1.29,
        effective_bene_n=200.0,
        loo_peer_n=100,
        loo_log_mean=0.0,
        loo_tau_sq=0.09,
        min_peer_n=30,
    )
    assert neutral_approp is not None
    assert neutral_approp["log_risk_ratio"] == pytest.approx(0.0)
    assert scoring_math.logistic_score_from_rr(neutral_approp["risk_ratio"]) == pytest.approx(50.0)

    excess_approp = scoring_math.compute_appropriateness_measure_v3(
        observed_day_rate=1.50,
        effective_bene_n=200.0,
        loo_peer_n=100,
        loo_log_mean=0.0,
        loo_tau_sq=0.09,
        min_peer_n=30,
    )
    assert excess_approp is not None and excess_approp["log_risk_ratio"] > 0.0

    proc_measure_map = {
        "measure_id": "cost_proc_oe_v3",
        "domain": "cost",
        "log_risk_ratio": -0.20,
        "log_variance": 0.01,
        "shrinkage_reliability": 0.90,
        "evidence_n": 150.0,
    }
    day_measure_map = {
        "measure_id": "cost_allowed_per_day_v3",
        "domain": "cost",
        "log_risk_ratio": 0.30,
        "log_variance": 0.04,
        "shrinkage_reliability": 0.70,
        "evidence_n": 150.0,
    }
    cost_domain = scoring_math.aggregate_domain_v3("cost", [proc_measure_map, day_measure_map])
    assert cost_domain is not None
    expected_log_rr = 0.80 * (-0.20) + 0.20 * 0.30
    expected_var = (0.80**2) * 0.01 + (0.20**2) * 0.04 + 2.0 * 0.80 * 0.20 * 0.50 * math.sqrt(0.01 * 0.04)
    expected_rel = 0.80 * 0.90 + 0.20 * 0.70
    assert cost_domain["log_risk_ratio"] == pytest.approx(expected_log_rr, abs=1e-12)
    assert cost_domain["log_variance"] == pytest.approx(expected_var, abs=1e-12)
    assert cost_domain["shrinkage_reliability"] == pytest.approx(expected_rel, abs=1e-12)

    sole_cost = scoring_math.aggregate_domain_v3("cost", [day_measure_map])
    assert sole_cost is not None
    assert sole_cost["log_risk_ratio"] == pytest.approx(0.30)
    assert sole_cost["log_variance"] == pytest.approx(0.04)


def test_v31_low_qpp_high_tier_veto_boundaries():
    """Verify low-QPP veto caps high tier to acceptable without altering score_0_100 or borderline."""
    assert scoring_math.is_low_qpp_high_tier_vetoed(0.0, 85.0) is True
    assert scoring_math.is_low_qpp_high_tier_vetoed(12.5, 85.0) is True
    assert scoring_math.is_low_qpp_high_tier_vetoed(21.24, 85.0) is True
    assert scoring_math.is_low_qpp_high_tier_vetoed(21.25, 85.0) is False
    assert scoring_math.is_low_qpp_high_tier_vetoed(26.0, 100.0) is False
    assert scoring_math.is_low_qpp_high_tier_vetoed(0.0, 0.0) is False
    assert scoring_math.is_low_qpp_high_tier_vetoed(5.0, 25.0) is False

    high_cost_map = {
        "log_risk_ratio": -0.60,
        "risk_ratio": math.exp(-0.60),
        "log_variance": 0.005,
        "shrinkage_reliability": 0.95,
    }
    neutral_approp_map = {
        "log_risk_ratio": 0.0,
        "risk_ratio": 1.0,
        "log_variance": 0.005,
        "shrinkage_reliability": 0.95,
    }
    vetoed_effect_map = {
        "log_risk_ratio": 0.05,
        "risk_ratio": math.exp(0.05),
        "log_variance": 0.005,
        "shrinkage_reliability": 0.90,
        "observed": 10.0,
        "target": 85.0,
    }
    unvetoed_effect_map = {**vetoed_effect_map, "observed": 30.0}

    vetoed = scoring_math.combine_domains_v3(
        {"cost": high_cost_map, "appropriateness": neutral_approp_map, "effectiveness": vetoed_effect_map}
    )
    unvetoed = scoring_math.combine_domains_v3(
        {"cost": high_cost_map, "appropriateness": neutral_approp_map, "effectiveness": unvetoed_effect_map}
    )
    assert vetoed is not None and unvetoed is not None
    assert vetoed["score_0_100"] == unvetoed["score_0_100"]
    assert vetoed["high_score_threshold_passed"] is True
    assert vetoed["high_confidence_threshold_passed"] is True
    assert vetoed["tier"] == "acceptable"
    assert vetoed["borderline_status"] is False
    assert unvetoed["tier"] == "high"

    low_cost_map = {
        "log_risk_ratio": 0.60,
        "risk_ratio": math.exp(0.60),
        "log_variance": 0.005,
        "shrinkage_reliability": 0.95,
    }
    low_result = scoring_math.combine_domains_v3(
        {"cost": low_cost_map, "appropriateness": neutral_approp_map, "effectiveness": vetoed_effect_map}
    )
    assert low_result is not None and low_result["tier"] == "low"


@pytest.mark.asyncio
async def test_estimated_fallback_tries_precomputed_first_and_caches_availability(monkeypatch):
    """Verify O(1) precomputed hit executes zero EXISTS checks and availability cache uses asymmetric TTLs."""
    fake_bind = object()
    execute_calls: list[str] = []

    class _BoundSession:
        info: dict[str, object] = {}

        def get_bind(self):
            return fake_bind

        async def execute(self, stmt, _params=None):
            sql_text = str(stmt)
            execute_calls.append(sql_text)
            if "to_regclass" in sql_text and "pg_attribute" not in sql_text:
                return SimpleNamespace(scalar=lambda: "mrf.pricing_provider_quality_peer_target")
            if "pg_attribute" in sql_text:
                return SimpleNamespace(fetchall=lambda: [("year",), ("est_rr_point",)])
            if "SELECT EXISTS" in sql_text:
                return SimpleNamespace(scalar=lambda: True)
            return SimpleNamespace(scalar=lambda: False)

    session = _BoundSession()
    precomputed_map = {"score_method": "estimated", "score_0_100": 51.0}
    exists_spy = AsyncMock(return_value=True)
    monkeypatch.setattr(pricing_module, "_has_populated_v3_precomputed_estimates", exists_spy)
    monkeypatch.setattr(pricing_module, "_load_precomputed_estimated_mode", AsyncMock(return_value=precomputed_map))
    profile_map = {
        "specialty_key": "internal_medicine",
        "taxonomy_code": "207R00000X",
        "zip5": "60601",
        "state_key": "IL",
        "provider_class": "individual",
    }

    first = await pricing_module._load_estimated_quality_modes(
        session, profile=profile_map, year=2024, benchmark_mode="zip"
    )
    assert first["zip"] == precomputed_map
    exists_spy.assert_not_awaited()
    assert len(execute_calls) == 2

    second = await pricing_module._load_estimated_quality_modes(
        session, profile=profile_map, year=2024, benchmark_mode="zip"
    )
    assert second["zip"] == precomputed_map
    assert len(execute_calls) == 2


@pytest.mark.asyncio
async def test_precomputed_availability_asymmetric_ttl_and_exception_safety(monkeypatch):
    """Verify negative availability expires after 5s, positive stays 60s, and exceptions are never cached."""
    fake_bind = object()
    clock_values = [100.0]
    monkeypatch.setattr("api.reader_metadata_cache.time.monotonic", lambda: clock_values[0])
    exists_responses = iter([False, RuntimeError("transient db error"), True])
    exists_call_ticks: list[int] = []

    class _BoundSession:
        info: dict[str, object] = {}

        def get_bind(self):
            return fake_bind

        async def execute(self, stmt, _params=None):
            sql_text = str(stmt)
            if "to_regclass" in sql_text and "pg_attribute" not in sql_text:
                return SimpleNamespace(scalar=lambda: "mrf.pricing_provider_quality_peer_target")
            if "pg_attribute" in sql_text:
                return SimpleNamespace(fetchall=lambda: [("year",), ("est_rr_point",)])
            exists_call_ticks.append(1)
            outcome = next(exists_responses)
            if isinstance(outcome, Exception):
                raise outcome
            return SimpleNamespace(scalar=lambda: outcome)

    session = _BoundSession()
    assert await pricing_module._has_populated_v3_precomputed_estimates(session, 2024) is False
    assert len(exists_call_ticks) == 1
    clock_values[0] = 103.0
    assert await pricing_module._has_populated_v3_precomputed_estimates(session, 2024) is False
    assert len(exists_call_ticks) == 1

    clock_values[0] = 106.0
    with pytest.raises(RuntimeError, match="transient db error"):
        await pricing_module._has_populated_v3_precomputed_estimates(session, 2024)
    assert len(exists_call_ticks) == 2

    assert await pricing_module._has_populated_v3_precomputed_estimates(session, 2024) is True
    assert len(exists_call_ticks) == 3
    clock_values[0] = 150.0
    assert await pricing_module._has_populated_v3_precomputed_estimates(session, 2024) is True
    assert len(exists_call_ticks) == 3


def test_v31_offline_migration_emits_concurrent_partial_index_and_column_ddl(monkeypatch):
    """Verify offline v3.1 migration emits non-blocking column DDL and CONCURRENTLY partial index."""
    mig_path = (
        Path(__file__).resolve().parents[1]
        / "alembic/versions/20261217120000_provider_quality_v31_calibration_and_partial_idx.py"
    )
    mig_spec = spec_from_file_location("pq_v31_offline_mig_test", mig_path)
    assert mig_spec is not None and mig_spec.loader is not None
    mig_mod = module_from_spec(mig_spec)
    mig_spec.loader.exec_module(mig_mod)
    emitted_statements: list[str] = []
    offline_ctx = SimpleNamespace(as_sql=True, autocommit_block=nullcontext)
    offline_op = SimpleNamespace(
        get_context=lambda: offline_ctx,
        get_bind=lambda: SimpleNamespace(execute=lambda _sql: None),
        execute=lambda ddl_sql: emitted_statements.append(str(ddl_sql)),
    )
    monkeypatch.setattr(mig_mod, "op", offline_op)
    mig_mod.upgrade()
    mig_mod.downgrade()
    assert any("ADD COLUMN IF NOT EXISTS cost_allowed_per_day DOUBLE PRECISION" in ddl for ddl in emitted_statements)
    assert "SET lock_timeout = '0'" in emitted_statements
    assert any(
        "CREATE INDEX CONCURRENTLY IF NOT EXISTS" in ddl and "est_rr_point IS NOT NULL" in ddl
        for ddl in emitted_statements
    )
    assert any("DROP INDEX CONCURRENTLY IF EXISTS" in ddl for ddl in emitted_statements)
    assert any("DROP COLUMN IF EXISTS cost_allowed_per_day" in ddl for ddl in emitted_statements)


@pytest.mark.asyncio
async def test_estimated_fallback_never_mixes_precomputed_and_legacy_across_modes(monkeypatch):
    """Verify a precomputed hit on any mode skips EXISTS and prevents legacy fallback on sibling misses."""
    fake_bind = object()

    class _BoundSession:
        info: dict[str, object] = {}

        def get_bind(self):
            return fake_bind

        async def execute(self, stmt, _params=None):
            sql_text = str(stmt)
            if "to_regclass" in sql_text and "pg_attribute" not in sql_text:
                return SimpleNamespace(scalar=lambda: "mrf.pricing_provider_quality_peer_target")
            return SimpleNamespace(fetchall=lambda: [("year",), ("est_rr_point",)])

    precomputed_zip_map = {"score_method": "estimated", "score_0_100": 52.0}

    async def _fake_precomputed(_session, *, mode: str, **_kwargs):
        return precomputed_zip_map if mode == "zip" else None

    exists_spy = AsyncMock(return_value=False)
    legacy_spy = AsyncMock(return_value={"score_method": "legacy"})
    monkeypatch.setattr(pricing_module, "_load_precomputed_estimated_mode", _fake_precomputed)
    monkeypatch.setattr(pricing_module, "_has_populated_v3_precomputed_estimates", exists_spy)
    monkeypatch.setattr(pricing_module, "_load_estimated_mode_with_fallback", legacy_spy)
    profile_map = {
        "specialty_key": "internal_medicine",
        "taxonomy_code": "207R00000X",
        "zip5": "60601",
        "state_key": "IL",
        "provider_class": "individual",
    }

    scores_by_mode = await pricing_module._load_estimated_quality_modes(_BoundSession(), profile=profile_map, year=2024)
    assert scores_by_mode["zip"] == precomputed_zip_map
    assert scores_by_mode["state"] is None
    assert scores_by_mode["national"] is None
    exists_spy.assert_not_awaited()
    legacy_spy.assert_not_awaited()


def test_v31_cost_column_avoids_per_bene_mixing():
    """Verify v3.1 feature rows with NULL cost_allowed_per_day do not mix per-beneficiary cost into per-day targets."""
    from api.provider_quality_scoring import _evaluate_cost_for_candidate

    observed_map = {
        "has_v31_cost_day_column": True,
        "cost_allowed_per_day": None,
        "cost_med_per_bene": 950.0,
        "effective_bene_n": 100.0,
    }
    candidate_map = {
        "geography_scope": "state",
        "min_peer_n": 30,
        "payload_lower": {
            "peer_n_cost": 100,
            "target_log_cost_sum": 500.0,
            "target_log_cost_sq_sum": 2520.0,
        },
    }
    assert _evaluate_cost_for_candidate(observed_map, candidate_map, is_self_member=False) == []

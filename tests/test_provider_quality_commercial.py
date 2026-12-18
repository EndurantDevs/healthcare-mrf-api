# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit and integration tests for Phase 2 commercial group-plan PTG cost efficiency."""

from __future__ import annotations

from datetime import date
from decimal import Decimal

import pytest
import sanic

from api import provider_quality_commercial as commercial_api
from api.plan_release_serving import PlanReleaseServingSelection, PlanReleaseSnapshotBinding
from api.plan_release_serving_resolution import (
    PLAN_RELEASE_RESOLUTION_NOT_FOUND,
    PLAN_RELEASE_RESOLUTION_READY,
    PLAN_RELEASE_RESOLUTION_UNAVAILABLE,
    PlanReleaseServingResolution,
)
from process.plan_cost_efficiency_build import (
    AnchorCatalog,
    _assemble_provider_records,
    _build_benchmarks,
    _cleanup_failed_candidate,
    _HydrationAccumulator,
)
from process.provider_quality_parts.commercial_cost_scoring import (
    CONFIDENCE_CAP_ONE_CODE,
    CONFIDENCE_CAP_TWO_CODES,
    MIN_PEER_N,
    aggregate_commercial_basket,
    canonical_cpt_hcpcs_system,
    cap_normalized_weights,
    compute_commercial_cost_efficiency,
    compute_distinct_npi_median,
    parse_comparable_commercial_atom,
    parse_iso_date,
    release_month_as_of_date,
    resolve_canonical_billing_class,
    select_benchmark_stratum,
)
from process.provider_quality_parts.scoring_math import cost_level_from_rr, logistic_score_from_rr

_SYNTHETIC_RELEASE_ID = "hprelease_01ABCDEFGHJKMNPQRSTVWXYZ01"
_SYNTHETIC_SERVING_ID = "hpserve_01ABCDEFGHJKMNPQRSTVWXYZ01"
_SYNTHETIC_PLAN_ID = "hpplan_01ABCDEFGHJKMNPQRSTVWXYZ01"
_SYNTHETIC_VERSION_ID = "hpversion_01ABCDEFGHJKMNPQRSTVWXYZ01"
_SYNTHETIC_SNAPSHOT_ID = "ptg2:202609:000000000001"


def _make_selection(
    release_id: str = _SYNTHETIC_RELEASE_ID,
    serving_rev: str = _SYNTHETIC_SERVING_ID,
    digest: str = "a" * 64,
) -> PlanReleaseServingSelection:
    return PlanReleaseServingSelection(
        serving_revision_id=serving_rev,
        plan_release_id=release_id,
        healthporta_plan_id=_SYNTHETIC_PLAN_ID,
        plan_version_id=_SYNTHETIC_VERSION_ID,
        release_month="2026-09",
        release_status="published",
        binding_set_digest=digest,
        bindings=(
            PlanReleaseSnapshotBinding(
                binding_ordinal=0,
                snapshot_id=_SYNTHETIC_SNAPSHOT_ID,
                source_key="synthetic_payer",
                plan_id="100000001",
                plan_market_type="group",
                role="in_network",
                required=True,
            ),
        ),
    )


class _FakeResult:
    def __init__(self, rows: list[dict] | None = None, scalar_val=None):
        self._rows = rows or []
        self._scalar = scalar_val

    def mappings(self):
        return self

    def all(self):
        return list(self._rows)

    def one_or_none(self):
        return self._rows[0] if self._rows else None

    def first(self):
        return self._rows[0] if self._rows else None

    def fetchall(self):
        return list(self._rows)

    def scalar_one_or_none(self):
        return self._scalar

    def scalar(self):
        return self._scalar

    def __iter__(self):
        return iter(self._rows)


class _NestedCtx:
    def __init__(self, session: _StubSession | None = None):
        self._session = session

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        if self._session is not None:
            if exc_type is not None:
                self._session.nested_rollbacks += 1
            else:
                self._session.nested_commits += 1
        return False


class _StubSession:
    def __init__(self, handler):
        self._handler = handler
        self.calls: list[str] = []
        self.nested_commits = 0
        self.nested_rollbacks = 0

    def begin_nested(self):
        return _NestedCtx(self)

    async def execute(self, stmt, params=None):
        sql = str(stmt)
        self.calls.append(sql)
        return self._handler(sql, params or {})


def test_parse_comparable_commercial_atom_filters_strictly():
    as_of = date(2026, 9, 1)
    valid_atom_map = {
        "negotiated_rate": "123.45",
        "negotiated_type": "negotiated",
        "billing_class": "professional",
        "billing_code_modifier": [],
        "setting": "outpatient",
        "expiration_date": "9999-12-31",
    }
    parsed = parse_comparable_commercial_atom(valid_atom_map, arrangement="FFS", rates_as_of=as_of)
    assert parsed is not None
    assert parsed.rate_cents == 12345
    assert parsed.billing_class == "professional"
    assert parsed.negotiated_type == "negotiated"

    # Reject non-FFS, non-comparable types, modifiers, inpatient, expired, and sentinel overflows.
    assert parse_comparable_commercial_atom(valid_atom_map, arrangement="bundle", rates_as_of=as_of) is None
    for bad_patch in (
        {"negotiated_type": "percentage"},
        {"negotiated_type": "derived"},
        {"negotiated_type": "per diem"},
        {"billing_code_modifier": ["26"]},
        {"billing_code_modifier": "TC"},
        {"setting": "inpatient"},
        {"expiration_date": "2026-08-31"},
        {"expiration_date": ""},
        {"negotiated_rate": "0"},
        {"negotiated_rate": "-10"},
        {"negotiated_rate": "99999999.99"},
    ):
        mutated_atom_map = {**valid_atom_map, **bad_patch}
        assert parse_comparable_commercial_atom(mutated_atom_map, arrangement="FFS", rates_as_of=as_of) is None


def test_release_month_as_of_date_is_deterministic():
    assert release_month_as_of_date("2026-09") == date(2026, 9, 1)
    assert release_month_as_of_date(None, "2026-10-15T00:00:00Z") == date(2026, 10, 15)
    assert parse_iso_date("2026-09-01garbage") is None
    with pytest.raises(ValueError, match="rates_as_of"):
        release_month_as_of_date(None, None)


def test_weight_cap_distinct_median_and_pos_comparability():
    """Water-filling weight cap, distinct per-NPI medians, and professional POS separation hold."""
    capped = cap_normalized_weights([980.0, 19.0, 1.0])
    assert capped == pytest.approx([0.4, 0.4, 0.2], abs=1e-9)

    assert compute_distinct_npi_median([10_000, 10_000, 20_000, 999_999_999], billing_class="professional") == 15_000
    assert canonical_cpt_hcpcs_system("99213", "HCPCS") == "CPT"
    assert canonical_cpt_hcpcs_system("G0438", "CPT") == "HCPCS"

    as_of = date(2026, 9, 1)
    base_atom_map = {
        "negotiated_rate": "100.00",
        "negotiated_type": "negotiated",
        "billing_class": "professional",
        "billing_code_modifier": [],
        "setting": "both",
        "expiration_date": "9999-12-31",
    }
    office_atom = parse_comparable_commercial_atom(
        {**base_atom_map, "service_code": ["11", "22"]}, arrangement="ffs", rates_as_of=as_of
    )
    fac_atom = parse_comparable_commercial_atom(
        {**base_atom_map, "service_code": ["22"]}, arrangement="ffs", rates_as_of=as_of
    )
    ed_atom = parse_comparable_commercial_atom(
        {**base_atom_map, "service_code": ["23"]}, arrangement="ffs", rates_as_of=as_of
    )
    inp_atom = parse_comparable_commercial_atom(
        {**base_atom_map, "service_code": ["21", "31"]}, arrangement="ffs", rates_as_of=as_of
    )
    assert office_atom is not None and office_atom.pos_context == "office"
    assert fac_atom is not None and fac_atom.pos_context == "facility_outpatient"
    assert ed_atom is None and inp_atom is None


def test_select_benchmark_stratum_never_pools_negotiated_and_fee_schedule():
    # 35 negotiated NPIs around $100 and 50 fee-schedule NPIs around $300: must pick pure negotiated.
    neg_map = {1000 + i: 10_000 + i * 10 for i in range(35)}
    fs_map = {2000 + i: 30_000 for i in range(50)}
    stratum = select_benchmark_stratum(
        code_system="CPT",
        code="99213",
        billing_class="professional",
        npi_medians_by_type={"negotiated": neg_map, "fee schedule": fs_map},
        provider_sets_by_type={"negotiated": 4, "fee schedule": 2},
        medicare_ref_cents=6_000,
    )
    assert stratum is not None
    assert stratum.negotiated_type_used == "negotiated"
    assert stratum.is_eligible is True
    assert stratum.peer_n == 35
    assert 10_000 <= stratum.p50_cents <= 10_400

    # If negotiated < 30 and fee schedule >= 30: must pick pure fee schedule (zero pooling).
    small_neg_map = {1000 + i: 10_000 for i in range(10)}
    stratum_fs = select_benchmark_stratum(
        code_system="CPT",
        code="99213",
        billing_class="professional",
        npi_medians_by_type={"negotiated": small_neg_map, "fee schedule": fs_map},
        provider_sets_by_type={"negotiated": 1, "fee schedule": 3},
        medicare_ref_cents=6_000,
    )
    assert stratum_fs is not None
    assert stratum_fs.negotiated_type_used == "fee schedule"
    assert stratum_fs.is_eligible is True
    assert stratum_fs.peer_n == 50

    # If both < 30: preserve stratum with is_eligible=False for insufficient_comparators distinction.
    tiny = select_benchmark_stratum(
        code_system="CPT",
        code="99213",
        billing_class="professional",
        npi_medians_by_type={"negotiated": small_neg_map},
        provider_sets_by_type={"negotiated": 1},
        medicare_ref_cents=6_000,
    )
    assert tiny is not None
    assert tiny.is_eligible is False
    assert tiny.peer_n == 10


def test_institutional_two_pass_corridor_preserves_high_hopd_rates():
    # CPT 45378 colonoscopy PFS ~$186, HOPD facility fees legitimately $2,500-$4,500 (13x-24x PFS!).
    # Plus bogus $20 and $400,000 outliers that Pass 2 [0.2*m0, 5*m0] must trim.
    inst_map = {3000 + i: 300_000 + (i - 17) * 5_000 for i in range(35)}
    inst_map[9991] = 2_000  # $20 bogus
    inst_map[9992] = 40_000_000  # $400k bogus
    stratum = select_benchmark_stratum(
        code_system="CPT",
        code="45378",
        billing_class="institutional",
        npi_medians_by_type={"negotiated": inst_map},
        provider_sets_by_type={"negotiated": 12},
        medicare_ref_cents=18_600,
    )
    assert stratum is not None
    assert stratum.is_eligible is True
    assert stratum.peer_n == 35
    assert 9991 not in stratum.npi_rate_cents
    assert 9992 not in stratum.npi_rate_cents
    assert stratum.p50_cents == 300_000


def test_resolve_canonical_billing_class_enforces_nppes_first_policy():
    assert (
        resolve_canonical_billing_class(
            entity_type_code=1,
            provider_class="clinician",
            has_care_compare=False,
            available_classes=("professional", "institutional"),
        )
        == "professional"
    )
    assert (
        resolve_canonical_billing_class(
            entity_type_code=1,
            provider_class="clinician",
            has_care_compare=False,
            available_classes=("institutional",),
        )
        is None
    )
    # Type-2 hospital/facility NEVER falls back to professional clinic rows.
    assert (
        resolve_canonical_billing_class(
            entity_type_code=2,
            provider_class="facility",
            has_care_compare=True,
            available_classes=("professional",),
        )
        is None
    )
    assert (
        resolve_canonical_billing_class(
            entity_type_code=2,
            provider_class="facility",
            has_care_compare=True,
            available_classes=("professional", "institutional"),
        )
        == "institutional"
    )
    # Non-facility Type-2 physician group prefers professional.
    assert (
        resolve_canonical_billing_class(
            entity_type_code=2,
            provider_class="organization",
            has_care_compare=False,
            available_classes=("professional", "institutional"),
        )
        == "professional"
    )
    # Unknown entity_type_code fails closed for non-clinicians.
    assert (
        resolve_canonical_billing_class(
            entity_type_code=None,
            provider_class=None,
            has_care_compare=False,
            available_classes=("professional", "institutional"),
        )
        is None
    )


def test_commercial_scoring_matches_phase1_logistic_kernel_and_caps():
    medicare_ce_dict = {
        "model_version": "v3.2",
        "source": "medicare_claims",
        "score_0_100": 52.0,
        "cost_level": "$$$",
        "risk_ratio_point": 0.98,
        "confidence_0_100": 80.0,
        "medicare_baseline": {
            "source": "medicare_claims",
            "score_0_100": 52.0,
            "cost_level": "$$$",
            "risk_ratio_point": 0.98,
            "confidence_0_100": 80.0,
        },
    }
    # 1-code basket at exact 0.75x peer median -> exact Phase 1 K=3.75 score and cap <= 40.
    one_code = aggregate_commercial_basket(
        [(7_500, 10_000, 1.0, 250)],
        basket_kind="requested",
        billing_class="professional",
        codes_considered=1,
    )
    assert one_code is not None
    scored_one = compute_commercial_cost_efficiency(
        one_code,
        release_month="2026-09",
        medicare_cost_efficiency=medicare_ce_dict,
    )
    assert scored_one["source"] == "commercial_ptg"
    assert scored_one["benchmark_method"] == "same_plan_peer_median"
    assert scored_one["score_0_100"] == logistic_score_from_rr(0.75)
    assert scored_one["cost_level"] == cost_level_from_rr(0.75) == "$"
    assert scored_one["confidence_0_100"] <= CONFIDENCE_CAP_ONE_CODE
    assert scored_one["plan"]["status"] == "scored"
    assert scored_one["plan"]["basket_kind"] == "requested"
    assert scored_one["medicare_baseline"] == medicare_ce_dict["medicare_baseline"]
    assert "limited_commercial_code_basket" in scored_one["reasons"]

    # 2-code basket capped <= 55.
    two_code = aggregate_commercial_basket(
        [(12_000, 10_000, 1.0, 300), (12_000, 10_000, 1.0, 300)],
        basket_kind="provider_claims",
        billing_class="professional",
        codes_considered=4,
    )
    assert two_code is not None
    scored_two = compute_commercial_cost_efficiency(
        two_code,
        release_month="2026-09",
        medicare_cost_efficiency=medicare_ce_dict,
    )
    assert scored_two["confidence_0_100"] <= CONFIDENCE_CAP_TWO_CODES
    assert scored_two["cost_level"] == "$$$$"


def test_validate_score_plan_release_args_rejects_conflicts_and_code_overflow():
    rel = _SYNTHETIC_RELEASE_ID
    assert commercial_api.validate_score_plan_release_args({}) is None
    assert commercial_api.validate_score_plan_release_args({"plan_release_id": rel}) == rel
    with pytest.raises(sanic.exceptions.InvalidUsage):
        commercial_api.validate_score_plan_release_args({"plan_release_id": "bad_id"})
    for conflicting in ("snapshot_id", "source_key", "plan_id", "market_type", "plan_market_type"):
        with pytest.raises(sanic.exceptions.InvalidUsage):
            commercial_api.validate_score_plan_release_args({"plan_release_id": rel, conflicting: "x"})
    with pytest.raises(sanic.exceptions.InvalidUsage):
        commercial_api.normalize_requested_commercial_codes([f"99{i:03d}" for i in range(40)])


_COMMERCIAL_BENCHMARK_ROWS = [
    {
        "code_index": 0,
        "code_system": "CPT",
        "code": "99213",
        "billing_class": "professional",
        "is_eligible": True,
        "peer_n": 240,
        "p50": Decimal("100.00"),
    },
    {
        "code_index": 1,
        "code_system": "CPT",
        "code": "99214",
        "billing_class": "professional",
        "is_eligible": False,
        "peer_n": 12,
        "p50": Decimal("150.00"),
    },
]
_COMMERCIAL_PROVIDER_ROWS = [
    {
        "npi": 1234567890,
        "billing_class": "professional",
        "basket_kind": "provider_claims",
        "log_rr": -0.25,
        "log_rr_mad": 0.05,
        "effective_code_n": 8.0,
        "weight_coverage": 0.85,
        "codes_considered": 10,
        "codes_matched": 8,
        "min_peer_n": 240,
        "code_indices": [0, 1],
        "rate_cents": [8_000, 14_000],
    }
]


def _make_commercial_stub_session(
    selection: PlanReleaseServingSelection,
    *,
    valid_until: date | None = date(2099, 12, 31),
) -> _StubSession:
    """Build a stub SQL session serving pointer, benchmark, provider, and NPPES rows."""
    pointer_rows = [
        {
            "generation_id": "gen_test_001",
            "generation_schema": "plan_cost_gen_0123456789abcdef0123",
            "binding_set_digest": selection.binding_set_digest,
            "anchor_year": 2024,
            "rates_as_of": date(2026, 9, 1),
            "valid_until": valid_until,
        }
    ]

    def _db_handler(sql: str, _params: dict):
        if "current_setting('statement_timeout')" in sql:
            return _FakeResult(scalar_val="30s")
        if "plan_cost_efficiency_pointer" in sql:
            return _FakeResult(pointer_rows)
        if '."benchmark"' in sql:
            return _FakeResult(_COMMERCIAL_BENCHMARK_ROWS)
        if '."provider"' in sql:
            return _FakeResult(_COMMERCIAL_PROVIDER_ROWS)
        if '."npi"' in sql:
            return _FakeResult(scalar_val=1)
        if "code_crosswalk" in sql and "from_system" in sql and "to_system" in sql:
            return _FakeResult([{"source_code": "HP99213", "target_system": "CPT", "target_code": "99213"}])
        return _FakeResult()

    return _StubSession(_db_handler)


def _make_base_score_payload() -> dict:
    zip_ce_dict = {
        "model_version": "v3.2",
        "source": "medicare_claims",
        "score_0_100": 48.0,
        "cost_level": "$$$",
        "risk_ratio_point": 1.02,
        "confidence_0_100": 70.0,
        "medicare_baseline": {
            "source": "medicare_claims",
            "score_0_100": 48.0,
            "cost_level": "$$$",
            "risk_ratio_point": 1.02,
            "confidence_0_100": 70.0,
        },
        "reasons": [],
    }
    nat_ce_dict = {
        "model_version": "v3.2",
        "source": "medicare_claims",
        "score_0_100": 60.0,
        "cost_level": "$$",
        "risk_ratio_point": 0.90,
        "confidence_0_100": 85.0,
        "medicare_baseline": {
            "source": "medicare_claims",
            "score_0_100": 60.0,
            "cost_level": "$$",
            "risk_ratio_point": 0.90,
            "confidence_0_100": 85.0,
        },
        "reasons": [],
    }
    return {
        "npi": 1234567890,
        "provider_class": "clinician",
        "score_0_100": 71.0,
        "estimated_cost_level": "$$$",
        "cost_source": "medicare_claims",
        "clinical_quality": {"source": "clinician", "score_0_100": 76.0, "tier": "high"},
        "cost_efficiency": dict(zip_ce_dict),
        "scores_by_benchmark_mode": {
            "zip": {"cost_efficiency": dict(zip_ce_dict)},
            "state": None,
            "national": {"cost_efficiency": dict(nat_ce_dict)},
        },
        "variants_by_benchmark_mode": {
            "zip": [{"cost_efficiency": dict(zip_ce_dict)}],
            "state": [],
            "national": [],
        },
    }


@pytest.mark.asyncio
async def test_apply_commercial_overlay_default_and_requested_baskets(monkeypatch):
    """Default anchor basket and requested-code overlay preserve baselines and reuse cached benchmarks."""
    commercial_api.clear_benchmark_cache()
    selection = _make_selection()

    async def _ready_res(*_args, **_kwargs):
        return PlanReleaseServingResolution(state=PLAN_RELEASE_RESOLUTION_READY, selection=selection)

    monkeypatch.setattr(commercial_api, "resolve_plan_release_serving_resolution", _ready_res)
    session = _make_commercial_stub_session(selection)

    res_default = await commercial_api.apply_commercial_cost_overlay(
        session,
        _make_base_score_payload(),
        request=commercial_api.CommercialOverlayRequest(
            npi=1234567890,
            plan_release_id=selection.plan_release_id,
            requested_procedure_codes=(),
            schema="mrf",
        ),
    )
    assert res_default["resolved"] is True
    assert res_default["plan_release_id"] == selection.plan_release_id
    assert res_default["serving_revision_id"] == selection.serving_revision_id
    assert res_default["estimated_cost_level"] == "$$$"
    assert res_default["clinical_quality"]["score_0_100"] == 76.0
    assert res_default["cost_efficiency"]["source"] == "commercial_ptg"
    assert res_default["cost_efficiency"]["plan"]["status"] == "scored"
    assert res_default["cost_efficiency"]["plan"]["basket_kind"] == "provider_claims"
    assert res_default["cost_efficiency"]["medicare_baseline"]["score_0_100"] == 48.0
    assert res_default["scores_by_benchmark_mode"]["national"]["cost_efficiency"]["source"] == "commercial_ptg"
    assert (
        res_default["scores_by_benchmark_mode"]["national"]["cost_efficiency"]["medicare_baseline"]["score_0_100"]
        == 60.0
    )
    assert res_default["variants_by_benchmark_mode"]["zip"][0]["cost_efficiency"]["source"] == "commercial_ptg"
    # Default anchor basket skips benchmark table lookup completely and restores statement_timeout.
    assert sum(1 for sql_call in session.calls if '."benchmark"' in sql_call) == 0
    assert any("prev_timeout" in sql_call for sql_call in session.calls)


@pytest.mark.asyncio
async def test_apply_commercial_overlay_requested_code_uses_benchmark_cache(monkeypatch):
    """Explicit requested-code overlay loads benchmarks once and serves subsequent hits from cache."""
    commercial_api.clear_benchmark_cache()
    selection = _make_selection()

    async def _ready_res(*_args, **_kwargs):
        return PlanReleaseServingResolution(state=PLAN_RELEASE_RESOLUTION_READY, selection=selection)

    monkeypatch.setattr(commercial_api, "resolve_plan_release_serving_resolution", _ready_res)
    session = _make_commercial_stub_session(selection)
    req = commercial_api.CommercialOverlayRequest(
        npi=1234567890,
        plan_release_id=selection.plan_release_id,
        requested_procedure_codes=(("CPT", "99213"),),
        schema="mrf",
    )
    res_req = await commercial_api.apply_commercial_cost_overlay(session, _make_base_score_payload(), request=req)
    assert sum(1 for sql_call in session.calls if '."benchmark"' in sql_call) == 1
    assert res_req["cost_efficiency"]["source"] == "commercial_ptg"
    assert res_req["cost_efficiency"]["plan"]["basket_kind"] == "requested"
    assert res_req["cost_efficiency"]["risk_ratio_point"] == pytest.approx(0.80, abs=1e-4)

    await commercial_api.apply_commercial_cost_overlay(session, _make_base_score_payload(), request=req)
    assert sum(1 for sql_call in session.calls if '."benchmark"' in sql_call) == 1


@pytest.mark.asyncio
async def test_apply_commercial_overlay_insufficient_and_missing_codes(monkeypatch):
    """Ineligible and absent requested codes fall back cleanly to Medicare baseline."""
    commercial_api.clear_benchmark_cache()
    selection = _make_selection()

    async def _ready_res(*_args, **_kwargs):
        return PlanReleaseServingResolution(state=PLAN_RELEASE_RESOLUTION_READY, selection=selection)

    monkeypatch.setattr(commercial_api, "resolve_plan_release_serving_resolution", _ready_res)
    session = _make_commercial_stub_session(selection)

    res_insuff = await commercial_api.apply_commercial_cost_overlay(
        session,
        _make_base_score_payload(),
        request=commercial_api.CommercialOverlayRequest(
            npi=1234567890,
            plan_release_id=selection.plan_release_id,
            requested_procedure_codes=("99214",),
            schema="mrf",
        ),
    )
    assert res_insuff["cost_efficiency"]["source"] == "medicare_claims"
    assert res_insuff["cost_efficiency"]["plan"]["status"] == "insufficient_comparators"

    res_missing = await commercial_api.apply_commercial_cost_overlay(
        session,
        _make_base_score_payload(),
        request=commercial_api.CommercialOverlayRequest(
            npi=1234567890,
            plan_release_id=selection.plan_release_id,
            requested_procedure_codes=("99999",),
            schema="mrf",
        ),
    )
    assert res_missing["cost_efficiency"]["source"] == "medicare_claims"
    assert res_missing["cost_efficiency"]["plan"]["status"] == "no_requested_code_match"
    assert "requested_codes_not_in_commercial_catalog" in res_missing["cost_efficiency"]["reasons"]


@pytest.mark.asyncio
async def test_apply_commercial_overlay_release_errors(monkeypatch):
    """Missing and unavailable plan releases fail closed with 404 and 503."""
    commercial_api.clear_benchmark_cache()
    selection = _make_selection()

    async def _not_found(*_args, **_kwargs):
        return PlanReleaseServingResolution(state=PLAN_RELEASE_RESOLUTION_NOT_FOUND, selection=None)

    monkeypatch.setattr(commercial_api, "resolve_plan_release_serving_resolution", _not_found)
    with pytest.raises(sanic.exceptions.NotFound):
        await commercial_api.apply_commercial_cost_overlay(
            _StubSession(lambda *_: _FakeResult()),
            {"cost_efficiency": None},
            request=commercial_api.CommercialOverlayRequest(
                npi=1, plan_release_id=selection.plan_release_id, requested_procedure_codes=(), schema="mrf"
            ),
        )

    async def _unavail(*_args, **_kwargs):
        return PlanReleaseServingResolution(state=PLAN_RELEASE_RESOLUTION_UNAVAILABLE, selection=None)

    monkeypatch.setattr(commercial_api, "resolve_plan_release_serving_resolution", _unavail)
    with pytest.raises(sanic.exceptions.ServiceUnavailable):
        await commercial_api.apply_commercial_cost_overlay(
            _StubSession(lambda *_: _FakeResult()),
            {"cost_efficiency": None},
            request=commercial_api.CommercialOverlayRequest(
                npi=1, plan_release_id=selection.plan_release_id, requested_procedure_codes=(), schema="mrf"
            ),
        )


@pytest.mark.asyncio
async def test_apply_commercial_overlay_statement_timeout_falls_back(monkeypatch):
    """PostgreSQL 57014 statement_timeout degrades gracefully to Medicare baseline with timeout status."""
    commercial_api.clear_benchmark_cache()
    selection = _make_selection()

    async def _ready(*_args, **_kwargs):
        return PlanReleaseServingResolution(state=PLAN_RELEASE_RESOLUTION_READY, selection=selection)

    monkeypatch.setattr(commercial_api, "resolve_plan_release_serving_resolution", _ready)

    class _TimeoutErr(RuntimeError):
        pgcode = "57014"

    def _raise_timeout(sql: str, _params: dict):
        if "plan_cost_efficiency_pointer" in sql:
            raise _TimeoutErr("canceling statement due to statement timeout")
        return _FakeResult()

    out = await commercial_api.apply_commercial_cost_overlay(
        _StubSession(_raise_timeout),
        {
            "cost_efficiency": {
                "model_version": "v3.2",
                "source": "medicare_claims",
                "score_0_100": 55.0,
                "cost_level": "$$$",
                "reasons": [],
            }
        },
        request=commercial_api.CommercialOverlayRequest(
            npi=1234567890,
            plan_release_id=selection.plan_release_id,
            requested_procedure_codes=(),
            schema="mrf",
        ),
    )
    assert out["cost_efficiency"]["source"] == "medicare_claims"
    assert out["cost_efficiency"]["plan"]["status"] == "timeout"


def test_offline_builder_assembly_builds_dense_indices_and_baskets():
    """Offline builder assembles dense code indices, enforces truncation, and filters default baskets."""
    acc = _HydrationAccumulator(rates_by_key={}, psets_by_key={})
    for code in ("99213", "99214", "99215"):
        key = ("CPT", code, "professional", "negotiated", "office")
        acc.rates_by_key[key] = {1000000000 + i: [10_000 + i * 50] for i in range(MIN_PEER_N + 5)}
        acc.psets_by_key[key] = {(0, f"ps_{code}")}
    # Add a truncated code stratum that must be marked ineligible even with >= 30 peers.
    trunc_key = ("CPT", "99212", "professional", "negotiated", "office")
    acc.rates_by_key[trunc_key] = {1000000000 + i: [8_000 + i * 10] for i in range(MIN_PEER_N + 5)}
    acc.psets_by_key[trunc_key] = {(0, "ps_99212")}
    assert acc.truncated_keys is not None
    acc.truncated_keys.add(("CPT", "99212", "professional"))

    catalog = AnchorCatalog(
        anchor_year=2024,
        anchor_codes=("99212", "99213", "99214", "99215"),
        medicare_ref_cents={"99212": 4_500, "99213": 6_000, "99214": 8_500, "99215": 11_000},
        national_spend={"99212": 1e9, "99213": 5e9, "99214": 7e9, "99215": 2e9},
        specialty_top12={"internal_medicine": (("99213", 100.0), ("99214", 200.0), ("99215", 50.0))},
        global_core_top12=(("99214", 7e9), ("99213", 5e9)),
    )
    strata, provider_rates, _valid_until = _build_benchmarks(acc, catalog)
    assert len(strata) == 4
    by_code = {stratum.code: stratum for _, stratum in strata}
    assert by_code["99212"].is_eligible is False
    assert by_code["99213"].is_eligible is True
    provider_rows = _assemble_provider_records(
        strata=strata,
        provider_rates=provider_rates,
        specialty_by_npi={1000000000: "internal_medicine"},
        claims_top12_by_npi={1000000000: [("99213", 500.0), ("99214", 800.0), ("99215", 200.0)]},
        catalog=catalog,
    )
    assert len(provider_rows) == MIN_PEER_N + 5
    first_row = provider_rows[0]
    assert first_row[0] == 1000000000
    assert first_row[1] == "professional"
    assert first_row[2] == "provider_claims"
    assert first_row[8] == 3  # codes_matched (truncated 99212 excluded)
    assert first_row[10] == [0, 1, 2, 3]
    assert len(first_row[11]) == 4


@pytest.mark.asyncio
async def test_resolve_commercial_requested_codes_respects_code_system_and_crosswalk():
    """HP_PROCEDURE_CODE maps via code_crosswalk from_*/to_* columns while non-CPT systems stay isolated."""
    session = _make_commercial_stub_session(_make_selection())
    resolved_hp = await commercial_api.resolve_commercial_requested_codes(session, ["HP99213"], "HP_PROCEDURE_CODE")
    assert resolved_hp == (("CPT", "99213"),)
    xwalk_sqls = [sql for sql in session.calls if "code_crosswalk" in sql]
    assert len(xwalk_sqls) == 1
    assert "from_system" in xwalk_sqls[0] and "to_system" in xwalk_sqls[0]
    assert "claims_code_crosswalk" not in xwalk_sqls[0]
    resolved_drg = await commercial_api.resolve_commercial_requested_codes(session, ["470"], "MS-DRG")
    assert resolved_drg == (("MS-DRG", "470"),)


@pytest.mark.asyncio
async def test_exec_optional_savepoint_rollback_and_errors():
    """_exec_optional rolls back nested savepoint for 42P01/42703/3F000 and re-raises unexpected errors."""
    from sqlalchemy import text

    class _PgErr(RuntimeError):
        def __init__(self, pgcode: str, msg: str):
            super().__init__(msg)
            self.pgcode = pgcode

    for pgcode in ("42P01", "42703", "3F000"):
        missing_session = _StubSession(lambda *_args, _code=pgcode: (_ for _ in ()).throw(_PgErr(_code, "missing")))
        out = await commercial_api._exec_optional(missing_session, text("SELECT 1"))
        assert out is None
        assert missing_session.nested_rollbacks == 1
        assert missing_session.nested_commits == 0

    perm_session = _StubSession(lambda *_args: (_ for _ in ()).throw(_PgErr("42501", "permission denied")))
    with pytest.raises(_PgErr, match="permission denied"):
        await commercial_api._exec_optional(perm_session, text("SELECT 1"))
    assert perm_session.nested_rollbacks == 1
    assert perm_session.nested_commits == 0


@pytest.mark.asyncio
async def test_commercial_generation_expiry_serving_and_reuse(monkeypatch):
    """Expired generations are rejected on serving dates past valid_until and skipped by builder reuse."""
    commercial_api.clear_benchmark_cache()
    selection = _make_selection()

    async def _ready_res(*_args, **_kwargs):
        return PlanReleaseServingResolution(state=PLAN_RELEASE_RESOLUTION_READY, selection=selection)

    monkeypatch.setattr(commercial_api, "resolve_plan_release_serving_resolution", _ready_res)
    session = _make_commercial_stub_session(selection, valid_until=date(2026, 11, 30))

    res_valid = await commercial_api.apply_commercial_cost_overlay(
        session,
        _make_base_score_payload(),
        request=commercial_api.CommercialOverlayRequest(
            npi=1234567890,
            plan_release_id=selection.plan_release_id,
            requested_procedure_codes=(),
            schema="mrf",
            as_of_date=date(2026, 11, 30),
        ),
    )
    assert res_valid["cost_efficiency"]["source"] == "commercial_ptg"

    res_expired = await commercial_api.apply_commercial_cost_overlay(
        session,
        _make_base_score_payload(),
        request=commercial_api.CommercialOverlayRequest(
            npi=1234567890,
            plan_release_id=selection.plan_release_id,
            requested_procedure_codes=(),
            schema="mrf",
            as_of_date=date(2026, 12, 1),
        ),
    )
    assert res_expired["cost_efficiency"]["source"] == "medicare_claims"
    assert res_expired["cost_efficiency"]["plan"]["status"] == "not_ready"

    from process.plan_cost_efficiency_build import _find_reusable_generation

    captured_params: list[dict] = []

    def _capture_reuse(sql: str, params: dict):
        captured_params.append(dict(params))
        assert "valid_until >= :effective_as_of" in sql
        return _FakeResult()

    await _find_reusable_generation(
        _StubSession(_capture_reuse),
        schema="mrf",
        binding_set_digest=selection.binding_set_digest,
        anchor_year=2024,
        release_as_of=date(2026, 9, 1),
        effective_as_of=date(2026, 12, 18),
    )
    assert captured_params[0]["release_as_of"] == date(2026, 9, 1)
    assert captured_params[0]["effective_as_of"] == date(2026, 12, 18)


@pytest.mark.asyncio
async def test_cleanup_failed_candidate_never_drops_ready_generation(monkeypatch):
    """Candidate cleanup must not drop schema when generation is no longer building."""
    executed_sqls: list[str] = []

    class _CleanupSession:
        async def execute(self, stmt, _params=None):
            sql = str(stmt)
            executed_sqls.append(sql)
            return _FakeResult(scalar_val=None)

    class _TxCtx:
        async def __aenter__(self):
            return _CleanupSession()

        async def __aexit__(self, *_exc):
            return False

    from process import plan_cost_efficiency_build as build_mod

    monkeypatch.setattr(build_mod.db, "transaction", lambda: _TxCtx())
    await _cleanup_failed_candidate("mrf", "gen_live", "plan_cost_gen_0123456789abcdef0123")
    assert not any("DROP SCHEMA" in sql for sql in executed_sqls)


@pytest.mark.asyncio
async def test_get_pricing_provider_score_endpoint_routes_plan_release_id(monkeypatch):
    """Endpoint handler parses plan_release_id, applies overlay on fallback exit, and rejects conflicts."""
    import json as _json
    import types as _types

    from api.endpoint import pricing as pricing_module

    commercial_api.clear_benchmark_cache()
    pricing_module.clear_pricing_catalog_cache()
    selection = _make_selection()

    async def _ready_res(*_args, **_kwargs):
        return PlanReleaseServingResolution(state=PLAN_RELEASE_RESOLUTION_READY, selection=selection)

    monkeypatch.setattr(commercial_api, "resolve_plan_release_serving_resolution", _ready_res)
    session = _make_commercial_stub_session(selection)

    req_bad = _types.SimpleNamespace(
        args={"plan_release_id": selection.plan_release_id, "snapshot_id": "snap_1"},
        ctx=_types.SimpleNamespace(sa_session=session),
    )
    with pytest.raises(sanic.exceptions.InvalidUsage):
        await pricing_module.get_pricing_provider_score(req_bad, "1234567890")

    req_ok = _types.SimpleNamespace(
        args={"plan_release_id": selection.plan_release_id, "procedure_codes": "99213", "year": "2024"},
        ctx=_types.SimpleNamespace(sa_session=session),
    )
    resp = await pricing_module.get_pricing_provider_score(req_ok, "1234567890")
    assert resp.status == 200
    body_map = _json.loads(resp.body)
    assert body_map["resolved"] is True
    assert body_map["plan_release_id"] == selection.plan_release_id
    assert body_map["cost_efficiency"]["source"] == "commercial_ptg"
    assert body_map["cost_efficiency"]["plan"]["basket_kind"] == "requested"
    assert body_map["cost_efficiency"]["risk_ratio_point"] == pytest.approx(0.80, abs=1e-4)


def _make_streaming_selection():
    """Return a 2-binding synthetic PlanReleaseServingSelection for streaming builder parity tests."""
    from api.plan_release_serving import PlanReleaseSnapshotBinding

    binding_tuple = (
        PlanReleaseSnapshotBinding(
            binding_ordinal=0,
            snapshot_id="ptg2:202609:000000000001",
            source_key="synthetic_payer_0",
            plan_id="100000001",
            plan_market_type="group",
            role="in_network",
            required=True,
        ),
        PlanReleaseSnapshotBinding(
            binding_ordinal=1,
            snapshot_id="ptg2:202609:000000000002",
            source_key="synthetic_payer_1",
            plan_id="100000002",
            plan_market_type="group",
            role="in_network",
            required=True,
        ),
    )
    return PlanReleaseServingSelection(
        serving_revision_id=_SYNTHETIC_SERVING_ID,
        plan_release_id=_SYNTHETIC_RELEASE_ID,
        healthporta_plan_id=_SYNTHETIC_PLAN_ID,
        plan_version_id=_SYNTHETIC_VERSION_ID,
        release_month="2026-09",
        release_status="published",
        binding_set_digest="a" * 64,
        bindings=binding_tuple,
    )


def _multi_binding_stream_fixture():
    """Build a 2-binding fixture with CPT/HCPCS alias, institutional+prof classes, expiry, and truncation."""
    from types import SimpleNamespace

    from process import plan_cost_efficiency_build as build_mod

    primary_npis = [1000000000 + offset for offset in range(MIN_PEER_N + 5)]
    secondary_npis = [1000000000 + offset for offset in range(15, MIN_PEER_N + 20)]
    proj_by_ord = {
        0: SimpleNamespace(
            serving_tables=SimpleNamespace(network_names=["net_0"], ordinal=0),
            code_rows_by_identity={
                ("CPT", "99213"): [{"negotiation_arrangement": "ffs", "code": "99213", "geo": 2, "tag": "b0_99213"}],
                ("CPT", "99214"): [{"negotiation_arrangement": "ffs", "code": "99214", "geo": 1, "tag": "b0_99214"}],
                ("CPT", "99212"): [
                    {"negotiation_arrangement": "ffs", "code": "99212", "geo": build_mod.MAX_CODE_OCCURRENCES + 1}
                ],
                ("CPT", "99999"): [{"negotiation_arrangement": "ffs", "code": "99999", "geo": 1, "tag": "non_anchor"}],
            },
        ),
        1: SimpleNamespace(
            serving_tables=SimpleNamespace(network_names=["net_1"], ordinal=1),
            code_rows_by_identity={
                ("HCPCS", "99213"): [{"negotiation_arrangement": "ffs", "code": "99213", "geo": 1, "tag": "b1_99213"}],
                ("CPT", "99215"): [{"negotiation_arrangement": "ffs", "code": "99215", "geo": 1, "tag": "b1_99215"}],
            },
        ),
    }
    catalog = AnchorCatalog(
        anchor_year=2024,
        anchor_codes=("99212", "99213", "99214", "99215"),
        medicare_ref_cents={"99212": 4_500, "99213": 6_000, "99214": 8_500, "99215": 11_000},
        national_spend={"99212": 1e9, "99213": 5e9, "99214": 7e9, "99215": 2e9},
        specialty_top12={"internal_medicine": (("99213", 100.0), ("99214", 200.0), ("99215", 50.0))},
        global_core_top12=(("99214", 7e9), ("99213", 5e9)),
    )
    return _make_streaming_selection(), proj_by_ord, catalog, primary_npis, secondary_npis


def _streaming_stub_atoms():
    """Return synthetic FFS commercial rate atoms for multi-binding streaming parity tests."""

    def _atom(rate: str, bclass: str, exp: str) -> dict:
        return {
            "negotiated_rate": rate,
            "negotiated_type": "negotiated",
            "billing_class": bclass,
            "billing_code_modifier": [],
            "setting": "outpatient",
            "service_code": ["11"],
            "expiration_date": exp,
        }

    return {
        1: [_atom("100.00", "professional", "2026-12-31"), _atom("250.00", "institutional", "2026-11-15")],
        2: [_atom("140.00", "professional", "2026-10-31")],
        3: [_atom("150.00", "professional", "9999-12-31")],
        4: [_atom("180.00", "professional", "2026-12-15")],
    }


def _patch_streaming_ptg_stubs(monkeypatch, proj_by_ord, npis_a_tuple, npis_b_tuple):
    """Monkeypatch PTG2 manifest hydration hooks for multi-binding streaming builder tests."""
    from types import SimpleNamespace

    from process import plan_cost_efficiency_build as build_mod

    rows_by_tag = {
        "b0_99213": [{"price_key": 1, "provider_set_global_id_128": "ps_a", "negotiation_arrangement": "ffs"}],
        "b1_99213": [{"price_key": 2, "provider_set_global_id_128": "ps_b", "negotiation_arrangement": "ffs"}],
        "b0_99214": [{"price_key": 3, "provider_set_global_id_128": "ps_a", "negotiation_arrangement": "ffs"}],
        "b1_99215": [{"price_key": 4, "provider_set_global_id_128": "ps_b", "negotiation_arrangement": "ffs"}],
    }
    atoms_by_pk = _streaming_stub_atoms()
    pset_npis_by_id = {"ps_a": npis_a_tuple, "ps_b": npis_b_tuple}

    async def _bp(_session, bdict):
        return proj_by_ord[bdict["binding_ordinal"]]

    async def _merge(_session, _tables, *, code_rows, **_kwargs):
        return rows_by_tag.get(code_rows[0].get("tag", ""), [])

    async def _prices(_session, _tables, pkeys, **_kwargs):
        return {pk: atoms_by_pk[pk] for pk in pkeys if pk in atoms_by_pk}

    async def _ps_meta(_session, _tables, ps_ids):
        return {
            ps_id: SimpleNamespace(provider_count=len(pset_npis_by_id[ps_id]))
            for ps_id in ps_ids
            if ps_id in pset_npis_by_id
        }

    async def _ps_npis(_session, _tables, ps_ids, **_kwargs):
        return {ps_id: pset_npis_by_id[ps_id] for ps_id in ps_ids if ps_id in pset_npis_by_id}

    monkeypatch.setattr(build_mod, "binding_projection", _bp)
    monkeypatch.setattr(build_mod.serving, "_declared_geo_rate_count", lambda rows: sum(row["geo"] for row in rows))
    monkeypatch.setattr(build_mod.serving, "_merge_manifest_code_variant_rows", _merge)
    monkeypatch.setattr(build_mod.serving, "_version_three_bounded_prices_by_key", _prices)
    monkeypatch.setattr(build_mod.serving, "_provider_set_metadata_for_ids", _ps_meta)
    monkeypatch.setattr(build_mod.serving, "_provider_npis_for_sets", _ps_npis)
    monkeypatch.setattr(build_mod.serving, "_ptg2_manifest_id", lambda raw: str(raw or ""))


def _build_reference_accumulator(npis_a_tuple, npis_b_tuple) -> _HydrationAccumulator:
    """Build the reference in-memory accumulator matching the 2-binding streaming fixture."""
    from collections import defaultdict

    ref_acc = _HydrationAccumulator(rates_by_key=defaultdict(lambda: defaultdict(list)), psets_by_key=defaultdict(set))
    ref_acc.rates_by_key[("CPT", "99213", "professional", "negotiated", "office")] = {
        npi: ([10_000] if npi in npis_a_tuple else []) + ([14_000] if npi in npis_b_tuple else [])
        for npi in sorted(set(npis_a_tuple) | set(npis_b_tuple))
    }
    ref_acc.rates_by_key[("CPT", "99213", "institutional", "negotiated", "outpatient")] = {
        npi: [25_000] for npi in npis_a_tuple
    }
    ref_acc.rates_by_key[("CPT", "99214", "professional", "negotiated", "office")] = {
        npi: [15_000] for npi in npis_a_tuple
    }
    ref_acc.rates_by_key[("CPT", "99215", "professional", "negotiated", "office")] = {
        npi: [18_000] for npi in npis_b_tuple
    }
    ref_acc.psets_by_key[("CPT", "99213", "professional", "negotiated", "office")] = {(0, "ps_a"), (1, "ps_b")}
    ref_acc.psets_by_key[("CPT", "99213", "institutional", "negotiated", "outpatient")] = {(0, "ps_a")}
    ref_acc.psets_by_key[("CPT", "99214", "professional", "negotiated", "office")] = {(0, "ps_a")}
    ref_acc.psets_by_key[("CPT", "99215", "professional", "negotiated", "office")] = {(1, "ps_b")}
    assert ref_acc.expiry_by_key is not None
    ref_acc.expiry_by_key[("CPT", "99213", "professional", "negotiated", "office")] = date(2026, 10, 31)
    ref_acc.expiry_by_key[("CPT", "99213", "institutional", "negotiated", "outpatient")] = date(2026, 11, 15)
    ref_acc.expiry_by_key[("CPT", "99215", "professional", "negotiated", "office")] = date(2026, 12, 15)
    return ref_acc


@pytest.mark.asyncio
async def test_streaming_builder_matches_batch_reference_across_bindings(monkeypatch):
    """Streaming per-code builder merges CPT/HCPCS aliases across bindings with exact parity."""
    from collections import defaultdict

    from process import plan_cost_efficiency_build as build_mod

    selection, proj_by_ord, catalog, npis_a_tuple, npis_b_tuple = _multi_binding_stream_fixture()
    _patch_streaming_ptg_stubs(monkeypatch, proj_by_ord, npis_a_tuple, npis_b_tuple)

    stream_strata, stream_rates_by_key, stream_valid_until = await build_mod._stream_benchmarks_and_provider_rates(
        object(),
        selection=selection,
        catalog=catalog,
        rates_as_of=date(2026, 9, 1),
        max_cached_provider_set_npis=40,
    )
    assert stream_valid_until == date(2026, 10, 31)
    assert all(not stratum.npi_rate_cents for _, stratum in stream_strata)

    ref_strata, ref_rates, ref_valid_until = _build_benchmarks(
        _build_reference_accumulator(npis_a_tuple, npis_b_tuple), catalog
    )
    assert build_mod._benchmark_copy_records(stream_strata) == build_mod._benchmark_copy_records(ref_strata)
    assert stream_valid_until == ref_valid_until

    classes_by_npi: dict[int, list[str]] = defaultdict(list)
    for npi, bclass in stream_rates_by_key:
        classes_by_npi[npi].append(bclass)
    for bclasses in classes_by_npi.values():
        bclasses.sort()
    assembly_ctx = build_mod._make_assembly_context(stream_strata, catalog)
    spec_map = {npis_a_tuple[0]: "internal_medicine"}
    claims_map = {npis_a_tuple[0]: [("99213", 400.0), ("99214", 600.0), ("99215", 300.0)]}
    stream_rows = build_mod._assemble_provider_batch_from_arrays(
        assembly_ctx,
        batch_npis=sorted(classes_by_npi),
        classes_by_npi=classes_by_npi,
        provider_rates=stream_rates_by_key,
        specialty_by_npi=spec_map,
        claims_top12_by_npi=claims_map,
    )
    ref_rows = _assemble_provider_records(
        strata=ref_strata,
        provider_rates=ref_rates,
        specialty_by_npi=spec_map,
        claims_top12_by_npi=claims_map,
        catalog=catalog,
    )
    assert stream_rows == ref_rows
    assert not stream_rates_by_key


def test_provider_set_cache_enforces_strict_hard_npi_budget():
    """ProviderSetCache never exceeds max_total_npis, evicting LRU entries and skipping oversized sets."""
    from array import array

    from process.provider_quality_parts.commercial_cost_streaming import ProviderSetCache

    cache = ProviderSetCache(max_total_npis=4)
    cache.put(0, "ps_a", array("q", [1, 2, 3]))
    cache.put(0, "ps_b", array("q", [4, 5, 6]))
    assert cache.total_npis == 3 <= cache.max_total_npis
    assert cache.get(0, "ps_a") is None
    assert list(cache.get(0, "ps_b") or ()) == [4, 5, 6]
    cache.put(0, "ps_huge", array("q", [10, 11, 12, 13, 14]))
    assert cache.total_npis == 3 <= cache.max_total_npis
    assert cache.get(0, "ps_huge") is None


def _make_streaming_copy_prepared():
    """Return a minimal _PreparedGenerationData with 5 compact provider arrays for streaming COPY tests."""
    from array import array

    from process import plan_cost_efficiency_build as build_mod

    selection, _proj, catalog, _first, _second = _multi_binding_stream_fixture()
    stratum = build_mod.BenchmarkStratum(
        code_system="CPT",
        code="99213",
        billing_class="professional",
        negotiated_type_used="negotiated",
        is_eligible=True,
        peer_n=50,
        provider_set_n=2,
        p10_cents=8_000,
        p20_cents=9_000,
        p40_cents=9_500,
        p50_cents=10_000,
        p60_cents=10_500,
        p80_cents=11_000,
        p90_cents=12_000,
        medicare_ref_cents=6_000,
        sanity_low_cents=1_800,
        sanity_high_cents=60_000,
        commercial_to_medicare_median=1.67,
        npi_rate_cents={},
    )
    provider_rates_by_key = {
        (1000000000 + offset, "professional"): (array("h", [0]), array("q", [10_000 + offset])) for offset in range(5)
    }
    return build_mod._PreparedGenerationData(
        selection=selection,
        catalog=catalog,
        anchor_year=2024,
        rates_as_of=date(2026, 9, 1),
        valid_until=None,
        strata=[(0, stratum)],
        benchmark_records=build_mod._benchmark_copy_records([(0, stratum)]),
        provider_rates=provider_rates_by_key,
        eligible_benchmark_count=1,
        provider_count=5,
    )


@pytest.mark.asyncio
async def test_streaming_copy_uses_single_repeatable_read_connection(monkeypatch):
    """Streaming COPY uses one REPEATABLE READ connection, frees arrays, and sends list[int] to asyncpg."""
    from contextlib import asynccontextmanager

    from process import plan_cost_efficiency_build as build_mod

    prepared = _make_streaming_copy_prepared()
    copied_batches: list[list[tuple]] = []
    tx_isolations: list[str] = []

    class _FakeDriver:
        @asynccontextmanager
        async def transaction(self, *, isolation: str):
            tx_isolations.append(isolation)
            yield self

        async def copy_records_to_table(self, table_name, *, schema_name, columns, records):
            assert table_name == "provider" and schema_name == "plan_cost_gen_0123456789abcdef0123"
            assert list(columns) == list(build_mod._PROVIDER_COLUMNS)
            copied_batches.append(list(records))

    @asynccontextmanager
    async def _fake_acquire():
        yield type("_FakeConn", (), {"raw_connection": _FakeDriver()})()

    async def _fake_meta(_driver, *, schema, npis, anchor_year):
        assert schema == "mrf" and anchor_year == 2024 and len(npis) <= 2
        return {}, {}

    monkeypatch.setattr(build_mod, "COPY_BATCH_SIZE", 2)
    monkeypatch.setattr(build_mod.db, "acquire", _fake_acquire)
    monkeypatch.setattr(build_mod, "load_provider_metadata_on_driver", _fake_meta)

    await build_mod._copy_provider_batches_streaming(
        prepared, cfg=build_mod.BuildConfig(schema="mrf"), gen_schema="plan_cost_gen_0123456789abcdef0123"
    )
    assert tx_isolations == ["repeatable_read"]
    assert [len(batch) for batch in copied_batches] == [2, 2, 1]
    assert not prepared.provider_rates
    assert all(
        isinstance(copied_row[10], list) and isinstance(copied_row[11], list)
        for batch in copied_batches
        for copied_row in batch
    )


@pytest.mark.asyncio
async def test_provider_set_missing_metadata_and_expansion_cap(monkeypatch):
    """Missing provider-set metadata raises fail-closed and expansion overflow truncates cleanly."""
    from array import array
    from collections import defaultdict

    from process import plan_cost_efficiency_build as build_mod
    from process.provider_quality_parts.commercial_cost_scoring import ComparableRateAtom
    from process.provider_quality_parts.commercial_cost_streaming import ProviderSetCache

    async def _empty_meta(_session, _tables, _ids):
        return {}

    monkeypatch.setattr(build_mod.serving, "_provider_set_metadata_for_ids", _empty_meta)
    with pytest.raises(RuntimeError, match="Missing PTG2 provider-set metadata"):
        await build_mod._fetch_provider_set_batch(
            object(),
            object(),
            binding_ordinal=0,
            batch_pset_ids=["ps_missing"],
            cache=ProviderSetCache(100),
            oversized_ids=set(),
        )

    dup_atom = ComparableRateAtom("professional", "negotiated", "office", 10_000, date(2026, 12, 31))
    other_atom = ComparableRateAtom("professional", "negotiated", "office", 12_000, date(2026, 11, 30))
    acc = _HydrationAccumulator(rates_by_key=defaultdict(lambda: defaultdict(list)), psets_by_key=defaultdict(set))
    monkeypatch.setattr(build_mod, "MAX_CODE_RATE_EXPANSIONS", 3)
    build_mod._record_pset_atoms(
        canon_system="CPT",
        code="99213",
        binding_ordinal=0,
        ps_id="ps_dup",
        parsed_atoms=[dup_atom, dup_atom, dup_atom, other_atom],
        npis=array("q", [1001, 1002]),
        acc=acc,
    )
    assert acc.expansion_count == 4
    assert ("CPT", "99213", "professional") in (acc.truncated_keys or set())


def test_packed_atom_and_compact_collector():
    """Verify lossless 56-bit atom packing and compact median parity."""
    from process.provider_quality_parts.commercial_cost_scoring import (
        ComparableRateAtom,
        compute_distinct_npi_median,
    )
    from process.provider_quality_parts.commercial_cost_streaming import (
        CompactNpiRateCollector,
        pack_comparable_atom,
        unpack_comparable_atom,
    )

    samples = [
        ComparableRateAtom("professional", "negotiated", "office", 12_345, date(2026, 12, 31)),
        ComparableRateAtom("professional", "fee schedule", "facility_outpatient", 25_000_000, date(2027, 6, 30)),
        ComparableRateAtom("institutional", "negotiated", "outpatient", 50_000_000, date(9999, 12, 31)),
    ]
    for atom in samples:
        unpacked = unpack_comparable_atom(pack_comparable_atom(atom))
        assert unpacked == (
            atom.billing_class,
            atom.negotiated_type,
            atom.pos_context,
            atom.rate_cents,
            atom.expiration_date,
        )

    collector = CompactNpiRateCollector("professional")
    assert collector.add_rate(1001, 50) == 0  # below PROF_MIN_CENTS
    assert collector.add_rate(1001, 10_000) == 1
    assert collector.add_rate(1001, 10_000) == 0  # duplicate
    assert collector.add_rate(1001, 12_000) == 1
    assert collector.add_rate(1002, 9_500) == 1
    assert collector.finalize_medians() == {
        1001: compute_distinct_npi_median([50, 10_000, 10_000, 12_000], billing_class="professional"),
        1002: compute_distinct_npi_median([9_500], billing_class="professional"),
    }


def test_v4_group_and_pset_lru_caches():
    """Verify strictly bounded LRU eviction (including empty-group overhead) on V4 caches."""
    from array import array

    from process.provider_quality_parts.commercial_cost_streaming import GroupNpiCache, PsetGroupCache

    group_cache = GroupNpiCache(max_total_keys=5)
    group_cache.put("mrf", 10, 1, array("I", [0, 1, 2]), True)
    group_cache.put("mrf", 10, 2, array("I", [3, 4]), True)
    assert group_cache.total_keys == 5
    group_cache.put("mrf", 10, 99, array("I"), False)
    assert group_cache.get("mrf", 10, 1) is None
    assert group_cache.total_keys <= 5
    group_cache.put("mrf", 10, 3, array("I", [5, 6, 7]), True)
    assert group_cache.total_keys <= 5
    group_cache.put("mrf", 10, 4, array("I", [0, 1, 2, 3, 4, 5]), True)
    assert group_cache.get("mrf", 10, 4) is None

    pset_cache = PsetGroupCache(max_total_refs=3)
    pset_cache.put("mrf", 10, 1, (10, 20))
    pset_cache.put("mrf", 10, 2, (30,))
    pset_cache.put("mrf", 10, 3, (40, 50))
    assert pset_cache.get("mrf", 10, 1) is None
    assert pset_cache.total_refs <= 3


@pytest.mark.asyncio
async def test_npi_scope_lookup_dense_sparse_and_fail_closed():
    """Streamed NpiScopeLookup handles dense arrays, sparse dicts, and fails closed on missing keys."""
    from process.provider_quality_parts.commercial_cost_v4_reader import load_npi_scope_lookup

    class _FakeResult:
        def __init__(self, rows, mapping_row=None):
            self._rows = rows
            self._mapping_row = mapping_row

        def mappings(self):
            return self

        def first(self):
            return self._mapping_row

        def __iter__(self):
            return iter(self._rows)

    class _FakeSession:
        def __init__(self, bounds, chunks):
            self._bounds = bounds
            self._chunks = list(chunks)
            self._calls = 0

        async def execute(self, _stmt, _params):
            self._calls += 1
            if self._calls == 1:
                return _FakeResult([], self._bounds)
            return _FakeResult(self._chunks.pop(0))

    dense_session = _FakeSession(
        {"row_count": 3, "min_key": 0, "max_key": 2}, [[(0, 1000000001), (1, 1000000002), (2, 1000000003)]]
    )
    dense_lookup = await load_npi_scope_lookup(dense_session, schema_name="mrf", snapshot_key=9)
    assert dense_lookup.dense_npis is not None
    assert dense_lookup.npi_for_key(2) == 1000000003
    with pytest.raises(RuntimeError, match="out of dense dictionary range"):
        dense_lookup.npi_for_key(3)
    with pytest.raises(RuntimeError, match="Negative V4 npi_key"):
        dense_lookup.npi_for_key(-1)

    sparse_session = _FakeSession({"row_count": 2, "min_key": 5, "max_key": 10}, [[(5, 1000000005), (10, 1000000010)]])
    sparse_lookup = await load_npi_scope_lookup(sparse_session, schema_name="mrf", snapshot_key=9)
    assert sparse_lookup.dense_npis is None
    assert sparse_lookup.npi_for_key(10) == 1000000010
    with pytest.raises(RuntimeError, match="missing from sparse dictionary"):
        sparse_lookup.npi_for_key(6)

    mismatch_session = _FakeSession({"row_count": 3, "min_key": 0, "max_key": 2}, [[(0, 1000000001), (1, 1000000002)]])
    with pytest.raises(RuntimeError, match="row count mismatch"):
        await load_npi_scope_lookup(mismatch_session, schema_name="mrf", snapshot_key=9)


def _build_v4_fake_session(group_one_npis, group_two_npis):
    from types import SimpleNamespace

    ordered_npis = sorted(set(group_one_npis) | set(group_two_npis))
    key_by_npi = {npi_val: idx for idx, npi_val in enumerate(ordered_npis)}
    npi_keys_by_group = {
        1: tuple(key_by_npi[npi_val] for npi_val in group_one_npis),
        2: tuple(key_by_npi[npi_val] for npi_val in group_two_npis),
        3: (),
    }
    count_by_pset = {10: len(group_one_npis), 11: len(ordered_npis), 12: 5, 13: 300_000}

    class _FakeV4Session:
        async def execute(self, stmt, params):
            sql_text = str(stmt)
            if "provider_set_key" in sql_text:
                return [
                    (pset_key, count_by_pset[pset_key]) for pset_key in params["pset_keys"] if pset_key in count_by_pset
                ]
            if "COUNT(*) AS row_count" in sql_text:
                return SimpleNamespace(
                    mappings=lambda: SimpleNamespace(
                        first=lambda: {"row_count": len(ordered_npis), "min_key": 0, "max_key": len(ordered_npis) - 1}
                    )
                )
            return [(idx, npi_val) for idx, npi_val in enumerate(ordered_npis)]

    return _FakeV4Session(), npi_keys_by_group


def _build_v4_fake_projection():
    from types import SimpleNamespace

    serving_tables = SimpleNamespace(
        uses_v4_graph=True,
        shared_snapshot_key=77,
        source_count=1,
        price_dictionary_item_count=10,
        price_dictionary_block_bytes=1024,
        price_key_block_span=512,
        atom_key_block_span=512,
        price_atom_constant_values={},
        network_names=[],
        payload_schema="mrf",
    )
    return SimpleNamespace(
        serving_tables=serving_tables,
        code_rows_by_identity={
            ("CPT", "99213"): [{"code_key": 100, "negotiation_arrangement": "ffs", "rate_count": 3}],
            ("CPT", "99214"): [{"code_key": 101, "negotiation_arrangement": "ffs", "rate_count": 1}],
        },
    )


def _patch_v4_serving_helpers(monkeypatch, v4_mod):
    async def _fake_dict_vals(_session, _st, _atoms):
        return {}

    def _fake_payload(raw_atom, _dvals, _const):
        rate_map = {5010: ("100.00", "2026-12-31"), 5020: ("120.00", "2026-11-30"), 5030: ("90.00", "2026-07-01")}
        rate_str, exp_str = rate_map[raw_atom.atom_key]
        return {
            "negotiated_type": "negotiated",
            "billing_class": "professional",
            "setting": "outpatient",
            "service_code": ["11"],
            "negotiated_rate": rate_str,
            "expiration_date": exp_str,
        }

    monkeypatch.setattr(v4_mod.serving, "_version_three_dictionary_values", _fake_dict_vals)
    monkeypatch.setattr(v4_mod.serving, "_version_three_price_payload", _fake_payload)
    monkeypatch.setattr(v4_mod.serving, "_shared_v3_provider_set_table", lambda _st: '"mrf"."ptg2_v3_pset"')
    monkeypatch.setattr(v4_mod.serving, "_payload_schema", lambda _st: "mrf")
    monkeypatch.setattr(v4_mod.serving, "_version_three_atom_key_bits", lambda _st: 32)
    monkeypatch.setattr(v4_mod.serving, "_required_shared_snapshot_key", lambda _st: 77)
    monkeypatch.setattr(v4_mod.serving, "_required_source_count", lambda _st: 1)
    monkeypatch.setattr(
        v4_mod.serving,
        "_version_three_forward_lookup_hints",
        lambda _st: {"price_dictionary_item_count": 10, "price_dictionary_block_bytes": 1024},
    )


def _install_v4_streaming_fakes(monkeypatch, group_one_npis, group_two_npis):
    """Install lightweight V4 sidecar/graph fakes for direct-key streaming unit tests."""
    from types import SimpleNamespace

    from process import plan_cost_efficiency_build as build_mod
    from process.provider_quality_parts import commercial_cost_v4_reader as v4_mod

    fake_session, npi_keys_by_group = _build_v4_fake_session(group_one_npis, group_two_npis)
    group_keys_by_pset = {10: (1,), 11: (1, 2), 12: (3,), 13: (2,)}
    fake_proj = _build_v4_fake_projection()

    async def _fake_proj(_session, _binding_dict):
        return fake_proj

    async def _fake_occ(_session, code_key, **_kwargs):
        return [(10, 501, 0), (11, 502, 0), (12, 503, 0)] if code_key == 100 else [(13, 501, 0)]

    async def _fake_mem(_session, _sk, price_keys, **_kwargs):
        return {int(price_key): (int(price_key) * 10,) for price_key in price_keys}

    async def _fake_atoms(_session, _sk, atom_keys, **_kwargs):
        return {int(atom_key): SimpleNamespace(atom_key=int(atom_key)) for atom_key in atom_keys}

    async def _fake_pset_groups(_session, _st, *, owner_keys, **_kwargs):
        return {int(pset_key): group_keys_by_pset.get(int(pset_key), ()) for pset_key in owner_keys}

    async def _fake_group_npis(_session, *, owner_keys, **_kwargs):
        return {int(group_key): npi_keys_by_group.get(int(group_key), ()) for group_key in owner_keys}

    monkeypatch.setattr(build_mod, "binding_projection", _fake_proj)
    monkeypatch.setattr(v4_mod, "_MAX_GROUP_ATOM_PAIRS_PER_FLUSH", 2)
    monkeypatch.setattr(v4_mod, "lookup_code_prefix_occurrences_from_db", _fake_occ)
    monkeypatch.setattr(v4_mod, "lookup_price_atom_memberships_from_db", _fake_mem)
    monkeypatch.setattr(v4_mod, "lookup_shared_price_atoms_from_db", _fake_atoms)
    monkeypatch.setattr(v4_mod, "lookup_v4_relation_members", _fake_group_npis)
    monkeypatch.setattr(v4_mod.serving, "_v4_members_through_projection", _fake_pset_groups)
    _patch_v4_serving_helpers(monkeypatch, v4_mod)
    return fake_session


@pytest.mark.asyncio
async def test_v4_direct_streaming_exact_parity_empty_set_and_truncation(monkeypatch):
    """V4 direct-key path matches reference medians across shared groups and preserves empty-set/truncation rules."""
    from api.plan_release_serving import PlanReleaseServingSelection, PlanReleaseSnapshotBinding
    from process import plan_cost_efficiency_build as build_mod

    group_one_npis = tuple(1000000000 + offset for offset in range(MIN_PEER_N + 5))
    group_two_npis = tuple(1000000000 + offset for offset in range(5, MIN_PEER_N + 10))
    fake_session = _install_v4_streaming_fakes(monkeypatch, group_one_npis, group_two_npis)
    selection = PlanReleaseServingSelection(
        serving_revision_id="hpserve_01ABCDEFGHJKMNPQRSTVWXYZ01",
        plan_release_id="hprelease_01ABCDEFGHJKMNPQRSTVWXYZ01",
        healthporta_plan_id="hpplan_01ABCDEFGHJKMNPQRSTVWXYZ01",
        plan_version_id="hpversion_01ABCDEFGHJKMNPQRSTVWXYZ01",
        release_month="2026-09",
        release_status="published",
        binding_set_digest="b" * 64,
        bindings=(PlanReleaseSnapshotBinding(0, "ptg2:202609:000000000001", "syn", "1", "group", "in_network", True),),
    )
    catalog = AnchorCatalog(
        anchor_year=2024,
        anchor_codes=("99213", "99214"),
        medicare_ref_cents={"99213": 9_000, "99214": 12_000},
        national_spend={"99213": 1e9, "99214": 1e9},
        specialty_top12={},
        global_core_top12=(("99213", 1e9),),
    )
    strata, provider_rates, valid_until = await build_mod._stream_benchmarks_and_provider_rates(
        fake_session, selection=selection, catalog=catalog, rates_as_of=date(2026, 9, 1)
    )
    assert len(strata) == 1
    code_idx, stratum = strata[0]
    assert code_idx == 0 and stratum.code == "99213" and stratum.is_eligible is True
    assert stratum.provider_set_n == 2
    assert valid_until == date(2026, 11, 30)
    code_indices_arr, rate_cents_arr = provider_rates[(group_two_npis[0], "professional")]
    assert rate_cents_arr.typecode == "I"
    assert list(code_indices_arr) == [0] and list(rate_cents_arr) == [11_000]


@pytest.mark.asyncio
async def test_v4_price_integrity_and_per_raw_variant_admission(monkeypatch):
    """V4 price reads fail closed on missing memberships/atoms and cap occurrences per raw code variant."""
    from types import SimpleNamespace

    from process.provider_quality_parts import commercial_cost_v4_reader as v4_mod
    from process.ptg_parts.ptg2_manifest_artifacts import PTG2ManifestArtifactError

    serving_tables = SimpleNamespace(
        shared_snapshot_key=77,
        price_key_block_span=512,
        atom_key_block_span=512,
        price_atom_constant_values={},
        payload_schema="mrf",
    )
    monkeypatch.setattr(v4_mod.serving, "_required_shared_snapshot_key", lambda _st: 77)
    monkeypatch.setattr(v4_mod.serving, "_payload_schema", lambda _st: "mrf")
    monkeypatch.setattr(v4_mod.serving, "_version_three_atom_key_bits", lambda _st: 32)

    async def _missing_mem(_session, _sk, _keys, **_kwargs):
        return {}

    monkeypatch.setattr(v4_mod, "lookup_price_atom_memberships_from_db", _missing_mem)
    with pytest.raises(PTG2ManifestArtifactError, match="missing a referenced price key"):
        await v4_mod._hydrate_price_memberships_disjoint(
            object(), serving_tables=serving_tables, sorted_price_keys=[1], session_factory=None
        )

    async def _missing_atom(_session, _sk, _keys, **_kwargs):
        return {}

    monkeypatch.setattr(v4_mod, "lookup_shared_price_atoms_from_db", _missing_atom)
    with pytest.raises(PTG2ManifestArtifactError, match="missing a referenced atom key"):
        await v4_mod._hydrate_packed_atoms_disjoint(
            object(),
            serving_tables=serving_tables,
            sorted_atom_keys=[10],
            rates_as_of=date(2026, 9, 1),
            session_factory=None,
        )

    fake_binding = SimpleNamespace(
        ffs_rows_by_canonical={
            ("CPT", "99213"): [
                ("CPT", "99213", [{"code_key": 1, "rate_count": 2}]),
                ("HCPCS", "99213", [{"code_key": 2, "rate_count": 2}]),
            ]
        }
    )
    variants, truncated = v4_mod._collect_binding_code_keys(fake_binding, max_occurrences=3)
    assert len(variants) == 2 and not truncated

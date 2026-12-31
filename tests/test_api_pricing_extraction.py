# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for extracted api.pricing modules, GC guard hygiene, and sealed cursors."""

from __future__ import annotations

import dataclasses
import gc
import threading
from collections.abc import Generator
from typing import Any

import pytest
from sanic.exceptions import InvalidUsage, NotFound

from api import billing_search_cursor as cursor_module
from api.endpoint import pricing
from api.endpoint.pagination import PaginationParams
from api.pricing.group_plans import _GroupPlanAddressContext, _GroupPlanQuery, _plan_member_query_flags
from api.pricing.parsing import (
    annotate_ptg2_query_payload,
    annotate_ptg2_result_state,
    cost_level_from_percentile,
    cost_level_from_thresholds,
    distance_bucket,
    geography_candidates,
    has_no_ptg2_priced_items,
    parse_int,
    parse_zip_radius_miles,
    zip_ring_candidates,
)
from api.pricing.procedure_cost_level import ProcedureCostLevelDeps, execute_procedure_cost_level
from api.pricing.provider_scores import execute_pricing_provider_score
from api.pricing.providers_by_procedure import ProcedureSearchInput, _parse_procedure_query
from api.pricing.responses import (
    _SyncGCSuspensionGuard,
    json_response,
    projection_unavailable_response,
    state_scan_generation_expired_response,
    suspend_gc_for_ptg2_response,
)


@pytest.fixture(autouse=True)
def restore_gc_state() -> Generator[None]:
    """Ensure every test leaves process-wide GC enabled state unchanged."""
    is_originally_enabled = gc.isenabled()
    try:
        yield
    finally:
        if is_originally_enabled:
            gc.enable()
        else:
            gc.disable()


def test_sync_gc_guard_suspends_and_restores_when_enabled() -> None:
    gc.enable()
    assert gc.isenabled()
    with suspend_gc_for_ptg2_response():
        assert not gc.isenabled()
    assert gc.isenabled()


def test_sync_gc_guard_preserves_externally_disabled_gc() -> None:
    gc.disable()
    with suspend_gc_for_ptg2_response():
        assert not gc.isenabled()
    assert not gc.isenabled()


def test_sync_gc_guard_handles_external_enable_during_nested_suspension() -> None:
    gc.disable()
    with suspend_gc_for_ptg2_response():
        gc.enable()
        with suspend_gc_for_ptg2_response():
            assert not gc.isenabled()
        assert not gc.isenabled()
    assert gc.isenabled()


def test_sync_gc_guard_is_reentrant_and_exception_safe() -> None:
    gc.enable()
    with pytest.raises(RuntimeError, match="boom"):
        with suspend_gc_for_ptg2_response():
            assert not gc.isenabled()
            with suspend_gc_for_ptg2_response():
                assert not gc.isenabled()
            assert not gc.isenabled()
            raise RuntimeError("boom")
    assert gc.isenabled()


def test_sync_gc_guard_refcounts_overlapping_threads() -> None:
    gc.enable()
    guard = _SyncGCSuspensionGuard()
    entered_both = threading.Barrier(2)
    first_exited = threading.Event()
    second_observations: list[bool] = []
    worker_errors: list[BaseException] = []

    def _first_worker() -> None:
        try:
            with guard:
                entered_both.wait(timeout=5.0)
        except BaseException as exc:
            worker_errors.append(exc)
        finally:
            first_exited.set()

    def _second_worker() -> None:
        try:
            with guard:
                entered_both.wait(timeout=5.0)
                assert first_exited.wait(timeout=5.0)
                second_observations.append(gc.isenabled())
        except BaseException as exc:
            worker_errors.append(exc)

    worker_a = threading.Thread(target=_first_worker)
    worker_b = threading.Thread(target=_second_worker)
    worker_a.start()
    worker_b.start()
    worker_a.join(timeout=5.0)
    worker_b.join(timeout=5.0)

    assert not worker_a.is_alive()
    assert not worker_b.is_alive()
    assert not worker_errors
    assert second_observations == [False]
    assert gc.isenabled()


def test_json_response_restores_gc_on_encoder_failure() -> None:
    gc.enable()
    cyclic_map: dict[str, Any] = {}
    cyclic_map["self"] = cyclic_map
    with pytest.raises(TypeError):
        json_response(cyclic_map)
    assert gc.isenabled()


def test_pricing_response_helpers_encode_json_and_status() -> None:
    encoded = json_response({"ok": True, "count": 2}, status=201)
    assert encoded.status == 201
    assert encoded.content_type == "application/json"
    assert encoded.body == b'{"ok":true,"count":2}'

    class _DummyRequest:
        ctx = type("Ctx", (), {})()
        headers: dict[str, str] = {}

    expired = state_scan_generation_expired_response(_DummyRequest())
    assert expired.status == 409
    assert b"billing_search_cursor_generation_expired" in expired.body

    unavailable = projection_unavailable_response(_DummyRequest(), "unavailable")
    assert unavailable.status == 503
    assert b"pricing_projection_unavailable" in unavailable.body


def test_sealed_cursor_is_not_a_dataclass_and_rejects_introspection() -> None:
    sealed = cursor_module._mint_billing_search_sealed_page_cursor("bsc1_test_token", {"offset": 1})
    assert not dataclasses.is_dataclass(sealed)
    asdict_fn: Any = dataclasses.asdict
    with pytest.raises(TypeError):
        asdict_fn(sealed)


def test_extracted_parsing_helpers_preserve_contract() -> None:
    assert parse_int("2024", "year", minimum=2013) == 2024
    with pytest.raises(InvalidUsage):
        parse_int("42", "year", minimum=2013)
    assert parse_zip_radius_miles("250", param="zip_radius_miles", default=10.0) == 100.0
    assert distance_bucket(0.0) == "zip_exact"
    assert distance_bucket(8.0) == "within_10mi"
    assert cost_level_from_percentile(0.15) == "$"
    assert cost_level_from_thresholds(150.0, 100.0, 200.0, 300.0, 400.0) == "$$"
    assert geography_candidates(state_raw="fl", city_raw="Miami", zip5_raw="33101") == [
        ("zip5", "33101"),
        ("state_city", "FL|miami"),
        ("state", "FL"),
        ("national", "US"),
    ]
    ordered_zips, meta_by_zip = zip_ring_candidates(
        [{"zip5": "33102", "distance_miles": 4.2, "is_anchor": False}],
        anchor_zip5="33101",
        radius_miles=10.0,
    )
    assert ordered_zips == ["33101", "33102"]
    assert meta_by_zip["33102"]["distance_bucket"] == "within_10mi"


def test_ptg2_payload_annotations_and_pricing_reexports() -> None:
    document: dict[str, Any] = {"items": [], "pagination": {"total": 0}, "query": {}}
    assert has_no_ptg2_priced_items(document)
    annotate_ptg2_query_payload(document, plan_id_type="ein", year=2024, has_plan_scope=True)
    annotate_ptg2_result_state(document, has_plan_scope=True, has_location_filter=True)
    assert document["query"]["plan_id_type"] == "ein"
    assert document["query"]["ignored_params"] == ["year"]
    assert document["result_state"] == "no_match_in_radius"
    assert pricing._suspend_gc_for_ptg2_response is suspend_gc_for_ptg2_response
    assert pricing._json_response is json_response


_PROCEDURE_SEARCH_QUERY_KEYS = (
    "billing_code_modifier",
    "city",
    "classification",
    "code",
    "code_system",
    "cursor",
    "include_allowed_amounts",
    "include_code_details",
    "include_debug",
    "include_details",
    "include_evidence",
    "include_legacy_fields",
    "include_providers",
    "include_sources",
    "include_subspecialties",
    "include_unverified_addresses",
    "lat",
    "long",
    "market_type",
    "min_claims",
    "min_total_cost",
    "mode",
    "modifier",
    "modifiers",
    "negotiated_rate",
    "negotiated_rate_tolerance",
    "npi",
    "order",
    "order_by",
    "place_of_service",
    "plan_external_id",
    "plan_id",
    "plan_id_type",
    "plan_market_type",
    "plan_release_id",
    "pos",
    "primary_only",
    "provider_sex_code",
    "provider_type",
    "q",
    "radius",
    "radius_miles",
    "rate",
    "rate_tolerance",
    "service_code",
    "snapshot_id",
    "source_key",
    "specialty",
    "state",
    "taxonomy_classification",
    "taxonomy_code",
    "taxonomy_codes",
    "taxonomy_section",
    "taxonomy_specialization",
    "view",
    "year",
    "zip5",
    "zip_radius_miles",
)


@pytest.mark.parametrize(
    ("overrides", "expected_fragment"),
    [
        ({"year": "2012"}, "year"),
        ({"code": "99213", "year": "2012", "lat": "1"}, "year"),
        ({"code": "99213", "min_claims": "-1", "view": "invalid"}, "min_claims"),
        ({"zip_radius_miles": "-1", "order": "invalid"}, "zip_radius_miles"),
    ],
)
def test_procedure_search_preserves_validation_precedence(
    overrides: dict[str, Any],
    expected_fragment: str,
) -> None:
    raw_by_name = {key: overrides.get(key) for key in _PROCEDURE_SEARCH_QUERY_KEYS}
    search_input = ProcedureSearchInput(
        request=object(),
        session=object(),
        args=overrides,
        raw_query_by_name=raw_by_name,
        pagination=PaginationParams(limit=25, offset=0, page=1, source="default"),
        minimum_sources=None,
        canonical_network_clause=None,
        native_args=None,
        import_context=None,
        is_state_scan=False,
    )
    with pytest.raises(InvalidUsage, match=expected_fragment):
        _parse_procedure_query(search_input)


def test_group_plan_managed_address_flag_ignores_empty_policy_dict() -> None:
    parsed = _GroupPlanQuery(
        plan_release_id="",
        plan_id="123456789",
        market_type="group",
        limit=200,
        cursor_npi=0,
        include_enrichment=False,
        city="miami",
        state="FL",
        zip5="33101",
        zip_radius_miles=0.0,
        include_mail_addresses=False,
        provider_sex_code=None,
        requested_source_key="",
        minimum_sources=None,
        is_count_requested=True,
    )
    address_context = _GroupPlanAddressContext(
        address_table="mrf.entity_address_unified",
        uses_unified_addresses=True,
        supports_array_coverage=True,
        supports_plan_bridge=False,
        needs_address_scope=True,
        has_location_filter=True,
        has_managed_addresses=True,
        address_types=("practice", "site", "primary", "secondary"),
        state_expr="UPPER(COALESCE(addr.state_code, addr.state_name, ''))",
        zip_any_clause="addr.zip5 = ANY(:location_zips)",
        policy_params_by_name={},
    )
    inactive_specialty = type("SpecialtyFilter", (), {"is_active": False})()
    use_local, use_exact_zip_count, should_skip_exact = _plan_member_query_flags(
        parsed, address_context, inactive_specialty, ["33101"]
    )
    assert not use_local
    assert not use_exact_zip_count
    assert not should_skip_exact


@pytest.mark.asyncio
async def test_cost_level_returns_404_before_validating_bad_year_when_table_missing() -> None:
    class _FakeTable:
        name = "pricing_provider_procedure_cost_profile"

    async def _is_always_unavailable(_session: Any, _table_name: str) -> bool:
        return False

    async def _unused_async(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("Should not be called before table availability check")

    class _DummyRequest:
        args = {"year": "2012"}
        ctx = type("Ctx", (), {"sa_session": object()})()

    deps = ProcedureCostLevelDeps(
        provider_procedure_cost_profile_table=_FakeTable(),
        procedure_peer_stats_table=_FakeTable(),
        provider_procedure_table=_FakeTable(),
        is_table_available=_is_always_unavailable,
        lookup_zip_context=_unused_async,
        resolve_year=_unused_async,
        resolve_internal_codes_for_request=_unused_async,
        zip_radius_rows=_unused_async,
        build_dynamic_zip_peer_stats=_unused_async,
        geography_candidates=geography_candidates,
    )
    with pytest.raises(NotFound, match="Cost profile data is not available"):
        await execute_procedure_cost_level(_DummyRequest(), "1234567893", "99213", deps=deps)


@pytest.mark.asyncio
async def test_provider_score_validates_commercial_code_limit_before_missing_npi() -> None:
    codes_csv = ",".join(f"{99000 + idx}" for idx in range(33))

    class _DummyRequest:
        args = {
            "plan_release_id": "hprelease_01ARZ3NDEKTSV4RRFFQ69G5FAV",
            "procedure_codes": codes_csv,
            "procedure_code_system": "CPT",
        }
        ctx = type("Ctx", (), {"sa_session": object()})()

    raw_query_by_name = {
        "benchmark_mode": None,
        "plan_release_id": _DummyRequest.args["plan_release_id"],
        "procedure_code_system": _DummyRequest.args["procedure_code_system"],
        "procedure_codes": _DummyRequest.args["procedure_codes"],
        "procedure_match_threshold": None,
        "specialty": None,
        "taxonomy_code": None,
        "variants": None,
        "variants_scope": None,
        "year": None,
    }
    with pytest.raises(InvalidUsage, match="32"):
        await execute_pricing_provider_score(
            _DummyRequest(),
            "null",
            raw_query_by_name,
            deps=pricing._provider_score_deps(),
        )

# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for the decomposed api.npi subpackage and api.endpoint.npi delegation boundary."""

from __future__ import annotations

import importlib
import json
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest
import sanic.exceptions

from api.endpoint import npi as npi_endpoint
from api.npi import (
    directory_affiliation_sql,
    directory_evidence_fetch,
    directory_evidence_mapping,
    directory_role_sql,
    facility_and_pharmacy,
    match_candidates_query,
    match_candidates_ranking,
    near_providers,
    near_providers_query,
    profile_and_batch,
)
from api.npi import npi_endpoint as resolve_npi_endpoint
from tests.test_openapi_spec import _collect_code_routes


def test_npi_subpackage_reexports_are_bound_on_endpoint_module() -> None:
    """Every extracted helper module remains reachable through api.endpoint.npi."""
    assert resolve_npi_endpoint() is npi_endpoint
    expected_bindings = [
        (directory_role_sql, "_provider_directory_role_evidence_sql"),
        (directory_role_sql, "_provider_directory_plan_cap_ctes_sql"),
        (directory_affiliation_sql, "_provider_directory_affiliation_evidence_sql"),
        (directory_evidence_mapping, "_map_provider_directory_role_evidence"),
        (directory_evidence_mapping, "_provider_directory_endpoint_provenance"),
        (directory_evidence_fetch, "_attach_provider_directory_source_details"),
        (match_candidates_query, "_normalize_match_candidate_params"),
        (match_candidates_query, "_match_candidate_query"),
        (match_candidates_ranking, "_rank_match_candidate_outputs"),
        (match_candidates_ranking, "_match_candidate_output"),
        (near_providers, "_populate_near_provider_mapping"),
        (profile_and_batch, "_ProviderProfileQuery"),
        (profile_and_batch, "_provider_profile_query_from_args"),
        (profile_and_batch, "_build_npi_batch_payload"),
    ]
    for source_module, symbol_name in expected_bindings:
        assert getattr(npi_endpoint, symbol_name) is getattr(source_module, symbol_name)
    for compat_symbol in (
        "_normalize_match_candidate_limit",
        "PUBLIC_ADDRESS_SCORE_KEY",
        "PUBLIC_ADDRESS_SCORE_TIER_KEY",
        "_fetch_imported_geo_page",
        "MIN_PROVIDER_LIST_PHONE_CANDIDATES",
    ):
        assert hasattr(npi_endpoint, compat_symbol)


def test_npi_subpackage_modules_import_cleanly() -> None:
    """All extracted subpackage modules are importable without mutating live bindings."""
    for module_name in (
        "api.npi",
        "api.npi.directory_role_sql",
        "api.npi.directory_affiliation_sql",
        "api.npi.directory_evidence_mapping",
        "api.npi.directory_evidence_fetch",
        "api.npi.match_candidates_query",
        "api.npi.match_candidates_ranking",
        "api.npi.facility_and_pharmacy",
        "api.npi.profile_and_batch",
        "api.npi.near_providers_query",
        "api.npi.near_providers",
    ):
        assert importlib.import_module(module_name) is not None


def test_should_bypass_provider_geo_search_contract() -> None:
    """Layout 8 projections bypass geo search for unified tables without facility ownership."""
    legacy_search = SimpleNamespace(has_facility_ownership=False, has_telehealth_only=True)
    ownership_search = SimpleNamespace(has_facility_ownership=True, has_telehealth_only=True)
    pre_modality_search = SimpleNamespace(has_facility_ownership=True, has_telehealth_only=False)

    assert npi_endpoint._should_bypass_provider_geo_search(None, True, set(), 0) is False
    assert npi_endpoint._should_bypass_provider_geo_search(ownership_search, True, set(), 0) is False
    assert npi_endpoint._should_bypass_provider_geo_search(pre_modality_search, True, set(), 0) is True
    assert npi_endpoint._should_bypass_provider_geo_search(legacy_search, False, set(), 0) is False
    assert npi_endpoint._should_bypass_provider_geo_search(legacy_search, True, {"npi"}, 0) is True
    assert npi_endpoint._should_bypass_provider_geo_search(legacy_search, True, {"npi"}, 45) is False
    assert npi_endpoint._should_bypass_provider_geo_search(legacy_search, True, {"entity_type"}, 45) is True


def test_delegated_npi_routes_keep_declared_openapi_query_params() -> None:
    """Thin route wrappers declare all OpenAPI query parameters via @openapi_query_params."""
    routes_by_key = _collect_code_routes()
    assert routes_by_key[("get", "/npi/active_pharmacists")]["query_params"] == {"specialization", "state"}
    assert routes_by_key[("get", "/npi/pharmacists_in_pharmacies")]["query_params"] == {"name_like"}
    assert routes_by_key[("get", "/npi/pharmacists_per_pharmacy")]["query_params"] == {"detailed", "name_like", "state"}
    assert routes_by_key[("get", "/npi/facilities/providers")]["query_params"] == {
        "ccn",
        "city",
        "facility_type",
        "include_specialty_stats",
        "limit",
        "offset",
        "organization_name",
        "reporting_year",
        "state",
        "stats_limit",
    }
    assert {"lat", "long", "radius", "q", "cursor", "min_address_score", "plan_release_id"}.issubset(
        routes_by_key[("get", "/npi/near/")]["query_params"]
    )


def test_parse_near_request_args_preserves_empty_filters_and_validation_order() -> None:
    """Nearby parser preserves absent vs empty filter distinction and HEAD validation precedence."""
    parsed = near_providers_query._parse_near_request_args(
        SimpleNamespace(args={"codes": "", "plan_network": ""}),
        {"codes": "", "plan_network": ""},
        import_context=None,
    )
    assert parsed.codes == ""
    assert parsed.plan_network_ids == ""

    with pytest.raises(sanic.exceptions.InvalidUsage, match="lat and long must be numbers"):
        near_providers_query._parse_near_request_args(
            SimpleNamespace(args={"lat": "a", "plan_network": "xyz"}),
            {"lat": "a", "plan_network": "xyz"},
            import_context=None,
        )
    with pytest.raises(sanic.exceptions.InvalidUsage, match="view must be: card"):
        near_providers_query._parse_near_request_args(
            SimpleNamespace(args={"view": "invalid"}),
            {"view": "invalid"},
            import_context=None,
        )
    with pytest.raises(sanic.exceptions.InvalidUsage, match="provider_sex_code"):
        near_providers_query._parse_near_request_args(
            SimpleNamespace(args={"entity_type_code": "2", "provider_sex_code": "F"}),
            {"entity_type_code": "2", "provider_sex_code": "F"},
            import_context=None,
        )


def test_validation_precedence_for_facility_and_match_candidates() -> None:
    """Facility and match-candidate parsers report invalid limit before missing locator."""
    with pytest.raises(sanic.exceptions.InvalidUsage, match="Parameter 'facility_type'"):
        facility_and_pharmacy._parse_facility_provider_query(SimpleNamespace(args={"facility_type": "unknown_type"}))
    with pytest.raises(sanic.exceptions.InvalidUsage, match="limit"):
        facility_and_pharmacy._parse_facility_provider_query(SimpleNamespace(args={"limit": "0"}))


@pytest.mark.asyncio
async def test_match_candidates_reports_invalid_limit_before_missing_locator() -> None:
    """Invalid limit is raised before missing locator in _normalize_match_candidate_params."""
    with pytest.raises(sanic.exceptions.InvalidUsage, match="limit"):
        await match_candidates_query._normalize_match_candidate_params(SimpleNamespace(args={"limit": "abc"}))


def test_reexported_helpers_preserve_keyword_argument_names() -> None:
    """Compatibility helpers keep original keyword parameter names."""
    assert npi_endpoint._map_source_details(rows=[]) == {}
    assert npi_endpoint._normalize_match_candidate_term(raw_value="  Clinic ", param_name="specialty") == "Clinic"
    assert npi_endpoint._json_array_value(value='["a"]') == ["a"]
    assert npi_endpoint._match_candidate_source_count(item={"sources": {"fhir": {"source_count": 3}}}) == 3


@pytest.mark.asyncio
async def test_match_candidates_honors_endpoint_time_monkeypatch(monkeypatch: pytest.MonkeyPatch) -> None:
    """run_match_candidates reads monotonic clock and helpers through api.endpoint.npi."""
    clock_ticks = iter([10.0, 10.25])
    monkeypatch.setattr(npi_endpoint, "time", SimpleNamespace(monotonic=lambda: next(clock_ticks)))
    monkeypatch.setattr(
        npi_endpoint,
        "_normalize_match_candidate_params",
        AsyncMock(return_value={"limit": 5, "include_subspecialties": True}),
    )
    monkeypatch.setattr(
        npi_endpoint,
        "_fetch_enriched_match_candidate_rows_bounded",
        AsyncMock(return_value=([], {})),
    )
    monkeypatch.setattr(npi_endpoint, "_rank_match_candidate_outputs", lambda rows, params, enrichment: [])

    http_response = await match_candidates_ranking.run_match_candidates(SimpleNamespace(args={}, ctx=SimpleNamespace()))
    body = json.loads(http_response.body)
    assert body["candidates"] == []
    assert body["meta"]["elapsed_ms"] == 250.0


@pytest.mark.asyncio
async def test_profile_route_honors_endpoint_snapshot_and_projection_monkeypatches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """run_provider_profile resolves snapshot and composer hooks through api.endpoint.npi."""

    @asynccontextmanager
    async def fake_snapshot(_db: Any, _schema: Any) -> AsyncGenerator[Any]:
        yield SimpleNamespace()

    monkeypatch.setattr(npi_endpoint, "provider_profile_read_snapshot", fake_snapshot)
    monkeypatch.setattr(npi_endpoint, "warm_profile_specialty_cache", AsyncMock())
    monkeypatch.setattr(npi_endpoint, "fetch_provider_profile_projection", AsyncMock(return_value=None))
    monkeypatch.setattr(npi_endpoint, "_fetch_provider_directory_profile_map", AsyncMock(return_value={}))
    monkeypatch.setattr(npi_endpoint, "compose_provider_profile", lambda *_args, **_kwargs: None)

    route_handler: Any = npi_endpoint.get_provider_profile
    http_response = await route_handler(
        SimpleNamespace(args={}),
        "1234567893",
    )
    assert http_response.status == 404
    body = json.loads(http_response.body)
    assert body["error"] == "provider_profile_not_found"

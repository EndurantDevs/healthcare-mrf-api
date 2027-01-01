# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Focused unit tests for pricing and NPI endpoint helper extractions."""

from __future__ import annotations

from datetime import UTC, date, datetime
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
import sanic.exceptions

from api.endpoint import npi as npi_endpoint
from api.endpoint import pricing as pricing_endpoint
from api.npi import classification as npi_classification
from api.npi import directory_profiles as npi_directory_profiles
from api.npi import filter_values as npi_filter_values
from api.npi import location_status as npi_location_status
from api.pricing import cost_peers as pricing_cost_peers
from api.pricing import provider_catalog as pricing_provider_catalog
from api.pricing import terminology as pricing_terminology
from api.pricing import zip_radius as pricing_zip_radius


class _FailingSession:
    def __init__(self, exc: Exception) -> None:
        self._exc = exc

    async def execute(self, *_args, **_kwargs):
        raise self._exc


def _load_isolated_pricing_module():
    module_path = Path(__file__).resolve().parents[1] / "api" / "endpoint" / "pricing.py"
    module_spec = spec_from_file_location("pricing_endpoint_isolated_check", module_path)
    assert module_spec is not None and module_spec.loader is not None
    isolated_module = module_from_spec(module_spec)
    module_spec.loader.exec_module(isolated_module)
    return isolated_module


@pytest.mark.asyncio
async def test_zip_radius_query_returns_anchor_when_coordinates_missing():
    """Return the anchor entry unchanged when anchor coordinates are absent."""
    deps = pricing_endpoint._zip_radius_deps()
    anchor_entries = await pricing_zip_radius.query_zip_radius_rows(
        object(),
        normalized_zip="10001",
        radius_miles=10.0,
        state_filter="NY",
        anchor={"city_lower": "new york", "latitude": None, "longitude": None},
        limit=25,
        deps=deps,
    )
    assert anchor_entries == [
        {
            "zip5": "10001",
            "state": "NY",
            "city_lower": "new york",
            "distance_miles": 0.0,
            "is_anchor": True,
        }
    ]


def test_cost_peers_peer_key_handles_missing_and_valid_fields():
    """Validate normalized peer key extraction and null guards."""
    assert pricing_cost_peers.provider_cost_peer_key({"geography_scope": "zip5", "geography_value": "10001"}) is None
    assert pricing_cost_peers.provider_cost_peer_key(
        {
            "procedure_code": 99213,
            "year": 2024,
            "geography_scope": "zip5",
            "geography_value": "10001",
            "specialty_key": "Cardiology",
            "setting_key": "Office",
        }
    ) == (99213, 2024, "zip5", "10001", "cardiology", "office")


def test_pricing_terminology_and_catalog_exports_preserve_reexports():
    """Verify pricing endpoint delegates and re-exports resolve to extracted modules."""
    assert pricing_endpoint._normalize_term_key is pricing_terminology.normalize_term_key
    assert pricing_endpoint._parse_csv_terms is pricing_terminology.parse_csv_terms
    assert pricing_endpoint._terminology_item is pricing_terminology.terminology_item
    assert pricing_endpoint._pricing_provider_list_page is pricing_provider_catalog.pricing_provider_list_page
    assert pricing_endpoint._pricing_provider_list_document is pricing_provider_catalog.pricing_provider_list_document


@pytest.mark.asyncio
async def test_terminology_crosswalk_fallback_and_service_unavailable(monkeypatch):
    """Cover both ServiceUnavailable propagation and generic fallback logging in terminology expansion."""
    procedure_rows = [{"target_system": "CPT", "target_code": "99213"}]
    monkeypatch.setattr(
        pricing_endpoint,
        "_resolve_code_context",
        AsyncMock(side_effect=RuntimeError("crosswalk table unavailable")),
    )
    assert await pricing_endpoint._internal_procedure_codes_from_terminology(object(), procedure_rows) == []

    monkeypatch.setattr(
        pricing_endpoint,
        "_resolve_code_context",
        AsyncMock(side_effect=sanic.exceptions.ServiceUnavailable("reader busy")),
    )
    with pytest.raises(sanic.exceptions.ServiceUnavailable):
        await pricing_endpoint._internal_procedure_codes_from_terminology(object(), procedure_rows)

    rx_rows = [{"target_system": "NDC", "target_code": "00002-1433"}]
    assert (
        await pricing_endpoint._internal_rx_codes_from_terminology(
            _FailingSession(RuntimeError("crosswalk migrating")),
            rx_rows,
        )
        == []
    )
    with pytest.raises(sanic.exceptions.ServiceUnavailable):
        await pricing_endpoint._internal_rx_codes_from_terminology(
            _FailingSession(sanic.exceptions.ServiceUnavailable("reader busy")),
            rx_rows,
        )


@pytest.mark.asyncio
async def test_isolated_pricing_loader_preserves_monkeypatch_seams(monkeypatch):
    """Verify spec_from_file_location loads honor endpoint monkeypatches independently."""
    isolated = _load_isolated_pricing_module()
    assert isolated._candidate_audit_process_admission_for_limit is not (
        pricing_endpoint._candidate_audit_process_admission_for_limit
    )

    monkeypatch.setattr(isolated, "_geography_candidates", lambda **_kwargs: [("state", "FL")])
    geographies_by_npi, scopes_by_level = isolated._provider_cost_geography_scope(
        [{"npi": "1234567890"}], None, None, None
    )
    assert geographies_by_npi == {1234567890: [("state", "FL")]}
    assert scopes_by_level["state"] == {"FL"}

    monkeypatch.setattr(isolated, "_normalize_zip5", lambda _raw: None)
    assert await isolated._zip_radius_rows(object(), zip5="10001", radius_miles=5.0) == []

    monkeypatch.setattr(isolated, "_normalize_term_key", lambda _raw: "")
    assert await isolated._query_terminology(object(), domain="procedure", term="mri") == []

    seen_requests: list[object] = []
    monkeypatch.setattr(isolated, "_get_session", lambda req: seen_requests.append(req) or object())
    monkeypatch.setattr(isolated, "attach_candidate_audit_access", lambda _req, _arg_map: None)
    monkeypatch.setattr(isolated, "audit_occurrences_payload", AsyncMock(return_value={"items": []}))
    fake_request = SimpleNamespace(args={})
    await isolated.list_ptg2_audit_occurrences(fake_request)
    assert seen_requests == [fake_request]


@pytest.mark.asyncio
async def test_npi_filter_and_classification_monkeypatch_seams(monkeypatch):
    """Ensure extracted NPI filter and classification helpers honor endpoint monkeypatches."""
    assert npi_endpoint._normalize_ccn_filter is npi_filter_values._normalize_ccn_filter
    assert npi_endpoint._get_classification_npi_list is npi_classification._get_classification_npi_list

    monkeypatch.setattr(npi_endpoint, "_normalize_text_filter", lambda raw, **_kwargs: "12 34-ab")
    assert npi_endpoint._normalize_ccn_filter("ignored") == "1234-AB"

    clock_state = {"now": 100.0}
    monkeypatch.setattr(npi_endpoint, "time", SimpleNamespace(time=lambda: clock_state["now"]))
    monkeypatch.setattr(npi_endpoint, "_CLASSIFICATION_NPI_CACHE", {})
    monkeypatch.setattr(npi_endpoint, "_npi_canonical_publication_identity", AsyncMock(return_value="pub-1"))
    monkeypatch.setattr(npi_endpoint, "_get_taxonomy_codes_for_classification", AsyncMock(return_value=["207Q00000X"]))
    row_loader = AsyncMock(return_value=[(1234567890,)])
    monkeypatch.setattr(npi_endpoint, "_classification_npi_rows", row_loader)

    assert await npi_endpoint._get_classification_npi_list("Family Medicine") == [1234567890]
    assert row_loader.await_count == 1
    assert await npi_endpoint._get_classification_npi_list("Family Medicine") == [1234567890]
    assert row_loader.await_count == 1
    clock_state["now"] += npi_endpoint._CLASSIFICATION_NPI_CACHE_TTL_SECONDS + 1.0
    assert await npi_endpoint._get_classification_npi_list("Family Medicine") == [1234567890]
    assert row_loader.await_count == 2


@pytest.mark.asyncio
async def test_npi_directory_profiles_and_location_status_monkeypatch_seams(monkeypatch):
    """Ensure extracted directory profile and location status helpers honor endpoint patches."""
    assert npi_endpoint._fetch_provider_directory_profile_map is (
        npi_directory_profiles._fetch_provider_directory_profile_map
    )
    assert npi_endpoint._apply_location_statuses is npi_location_status._apply_location_statuses

    assert npi_endpoint._serialize_utc_rfc3339_datetime(datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)) == (
        "2026-01-02T03:04:05Z"
    )
    assert npi_endpoint._serialize_provider_directory_profile_as_of(date(2026, 1, 2)) == "2026-01-02"

    fallback_lookup = AsyncMock(return_value={"provider_directory_fhir:practitioner_role:r1": "active"})
    monkeypatch.setattr(npi_endpoint, "fetch_location_statuses_with_fallback", fallback_lookup)
    resolved_statuses = await npi_endpoint._fetch_location_status_by_record_id(
        ["provider_directory_fhir:practitioner_role:r1"]
    )
    assert resolved_statuses == {"provider_directory_fhir:practitioner_role:r1": "active"}
    fallback_lookup.assert_awaited_once()

    status_lookup = AsyncMock(return_value={"provider_directory_fhir:practitioner_role:r1": "inactive"})
    monkeypatch.setattr(npi_endpoint, "_fetch_location_status_by_record_id", status_lookup)
    address_rows = [
        {
            "source_record_ids": ["provider_directory_fhir:practitioner_role:r1"],
            "address_sources": ["provider_directory_fhir"],
        },
        {
            "source_record_ids": ["provider_directory_fhir:practitioner_role:r1"],
            "address_sources": ["provider_directory_fhir", "nppes"],
        },
    ]
    await npi_endpoint._apply_location_statuses(address_rows)
    assert address_rows[0]["location_status"] == "inactive"
    assert address_rows[1]["location_status"] == "unknown"
    status_lookup.assert_awaited_once()

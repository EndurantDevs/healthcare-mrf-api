# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Blue Cross and Blue Shield of Kansas City (Blue KC) public FHIR scope, cursor validation, and transport."""

from __future__ import annotations

import asyncio
import dataclasses
import importlib
import json
from datetime import date
from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit

import pytest

from api.provider_directory_sources import provider_directory_source_catalog
from process import provider_directory_blue_kc as blue_kc
from process import provider_directory_fhir_response as fhir_response
from process import provider_directory_generic_source_completion as completion
from process.network_fhir_typed_contract import uses_primary_organization_affiliation
from process.network_fhir_typed_source import _is_period_allowed, _raw_projection
from scripts.research.provider_directory_endpoint_acquisition_harness import load_manifest
from tests.test_process_provider_directory_fhir_unit import (
    _patch_resource_scan_storage,
    _resource_concurrency_options,
    _source_http_test_session,
)

directory = importlib.import_module("process.provider_directory_fhir")
source_storage = importlib.import_module("process.provider_directory_generic_source_storage")
BASE = blue_kc.API_BASE
EXPECTED_SOURCE_ID = blue_kc.SOURCE_ID
EXPECTED_RESOURCES = list(blue_kc.RESOURCES)


@pytest.fixture
def carrier_seed():
    return next(row for row in directory.source_selection.configured_seed_rows() if row["api_base"] == BASE)


@pytest.fixture
def carrier_source(carrier_seed):
    return directory._source_row_from_seed(carrier_seed)


def test_carrier_seed_and_catalog_match_m5_profile(carrier_seed, carrier_source):
    entry = next(row for row in provider_directory_source_catalog()["items"] if row["entry_id"] == "blue-kc")
    assert entry["source_ids"] == [carrier_source["source_id"]] == [EXPECTED_SOURCE_ID]
    assert entry["canonical_base"] == carrier_source["canonical_api_base"] == BASE
    assert entry["resource_profile"] == "M5"
    assert entry["resources"] == EXPECTED_RESOURCES
    assert entry["runnable"] and entry["profile_enabled"]
    assert carrier_source["auth_type"] == "none" and not carrier_source["requires_registration"]
    assert directory._source_seed_override(carrier_seed) is None
    assert carrier_source["plan_name"] is None
    assert not directory._is_manual_only_source(carrier_source)
    directory._assert_resource_acquisition_allowed(carrier_source, entry["resources"])
    assert (
        next(row for row in load_manifest()["entries"] if row["entry_id"] == "blue-kc")["resources"]
        == EXPECTED_RESOURCES
    )
    assert uses_primary_organization_affiliation(EXPECTED_SOURCE_ID) is True


def test_carrier_start_urls_cap_pages_at_50_and_probe_practitioner(carrier_source):
    assert directory._source_request_interval_seconds(carrier_source) == 0.0
    assert directory._source_resource_scan_concurrency(carrier_source) == 5
    assert directory.source_selection.declared_probe_target(directory, carrier_source) == ("Practitioner", BASE)
    assert directory._source_metadata(carrier_source)["provider_directory_confirmed_metadata_url"] == (
        f"{BASE}/metadata"
    )
    assert directory._expected_nonempty_resource_types(carrier_source) == set(EXPECTED_RESOURCES)
    for resource in EXPECTED_RESOURCES:
        url = directory._resource_start_url(carrier_source, resource, page_count=1000)
        assert urlsplit(url).path.endswith("/" + resource)
        assert parse_qs(urlsplit(url).query) == {"_count": ["50"]}
        assert directory._source_resource_timeout(carrier_source, resource, 15) == blue_kc.REQUEST_TIMEOUT_SECONDS
    assert directory._source_resource_fetch_order(carrier_source, list(EXPECTED_RESOURCES)) == [
        "PractitionerRole",
        "Location",
        "OrganizationAffiliation",
        "Organization",
        "Practitioner",
    ]
    assert fhir_response._request_slots_type(directory, carrier_source, f"{BASE}/Practitioner?_count=50") is (
        fhir_response._ProxiedAimdRequestSlots
    )


def test_cursor_mark_continuation_validation_and_untrusted_rejection(carrier_source):
    source_ids = [carrier_source["source_id"]]
    root = directory._pagination_checkpoint_context(
        carrier_source, source_ids, run_id="example-root", retry_of_run_id=None, allow_retained_pagination_reset=False
    )
    retry = directory._pagination_checkpoint_context(
        carrier_source,
        source_ids,
        run_id="example-retry",
        retry_of_run_id="example-root",
        pagination_root_run_id="example-root",
        allow_retained_pagination_reset=False,
    )
    assert root is not None and retry is not None
    assert root.canonical_api_base == retry.canonical_api_base == BASE
    assert root.source_ids == retry.source_ids == tuple(source_ids)
    assert root.source_scope_hash == retry.source_scope_hash
    assert retry.acquisition_root_run_id == root.owner_run_id == "example-root"

    current = f"{BASE}/PractitionerRole?_count=50"
    valid_next = f"{BASE}/PractitionerRole?_count=50&format=json&cursorMark=AoE%2FSyntheticCursor1"
    resolved = directory._resolved_fhir_next_url(carrier_source, current, valid_next)
    assert resolved == valid_next
    assert directory._has_fhir_continuation_query(resolved) is True

    for untrusted_link in (
        "http://bluekc.sapphirethreesixtyfive.com/fhir/PractitionerRole?_count=50&cursorMark=AoE%2FSynthetic",
        "https://bluekc.sapphirethreesixtyfive.com:8443/fhir/PractitionerRole?_count=50&cursorMark=AoE%2FSynthetic",
        "https://user@bluekc.sapphirethreesixtyfive.com/fhir/PractitionerRole?_count=50&cursorMark=AoE%2FSynthetic",
        "https://evil.example.test/fhir/PractitionerRole?_count=50&cursorMark=AoE%2FSynthetic",
        f"{BASE}/Location?_count=50&cursorMark=AoE%2FSynthetic",
        f"{BASE}/PractitionerRole/extra?_count=50&cursorMark=AoE%2FSynthetic",
        f"{BASE}/PractitionerRole?_count=50",
        f"{BASE}/PractitionerRole?_count=50&cursorMark=",
        f"{BASE}/PractitionerRole?_count=50&cursorMark=a&cursorMark=b",
        f"{BASE}/PractitionerRole?_count=50&cursorMark=AoE%2FSynthetic#frag",
        "/fhir/PractitionerRole?_count=50&cursorMark=AoE%2FSynthetic",
    ):
        with pytest.raises(ValueError, match="untrusted_blue_kc_pagination_link"):
            directory._resolved_fhir_next_url(carrier_source, current, untrusted_link)


@pytest.mark.parametrize(
    ("checkpointing", "lineage_verified", "expected"), [(True, True, 5), (False, True, 1), (True, False, 1)]
)
def test_five_resource_chains_require_a_bound_checkpoint(
    monkeypatch, carrier_source, checkpointing, lineage_verified, expected
):
    checkpoint = directory._pagination_checkpoint_context(
        carrier_source, [carrier_source["source_id"]], run_id="example-root", retry_of_run_id=None
    )
    assert checkpoint is not None
    carrier_source.update(
        _endpoint_id="example-endpoint",
        _endpoint_dataset_id="example-dataset",
        _pagination_checkpoint_context=dataclasses.replace(
            checkpoint,
            endpoint_id="example-endpoint",
            dataset_id="example-dataset",
            lineage_verified=lineage_verified,
        ),
    )
    _patch_resource_scan_storage(monkeypatch, True)
    options = _resource_concurrency_options(
        resource_types=tuple(EXPECTED_RESOURCES), requested_concurrency=8, checkpointing_enabled=checkpointing
    )
    with _source_http_test_session():
        assert directory._effective_resource_scan_concurrency(carrier_source, options) == expected


def test_direct_fetch_keeps_the_importer_user_agent_and_asks_for_gzip(monkeypatch, carrier_source):
    calls: list[dict[str, object]] = []

    async def fake_session_fetch(
        _session, url, *, timeout, allow_redirects=False, extra_headers=None, allow_gzip=False
    ):
        calls.append(
            {
                "mode": "session",
                "url": url,
                "timeout": timeout,
                "allow_redirects": allow_redirects,
                "extra_headers": extra_headers,
                "allow_gzip": allow_gzip,
            }
        )
        return 200, {"resourceType": "Bundle", "type": "searchset", "entry": []}, None, 12

    async def fake_options_fetch(url, *, timeout, extra_headers=None, allow_gzip=False, **_kwargs):
        calls.append(
            {
                "mode": "options",
                "url": url,
                "timeout": timeout,
                "extra_headers": extra_headers,
                "allow_gzip": allow_gzip,
            }
        )
        return 200, {"resourceType": "CapabilityStatement", "fhirVersion": "4.0.1"}, None, 15

    monkeypatch.setattr(directory, "_fetch_json_with_source_session", fake_session_fetch)
    monkeypatch.setattr(directory, "_fetch_json_with_options", fake_options_fetch)

    fallback = asyncio.run(directory._fetch_source_json_unpaced(carrier_source, f"{BASE}/metadata", timeout=20))
    with _source_http_test_session():
        session_result = asyncio.run(
            directory._fetch_source_json_unpaced(carrier_source, f"{BASE}/Practitioner?_count=50", timeout=25)
        )

    assert fallback[0] == 200 and session_result[0] == 200
    assert calls == [
        {
            "mode": "options",
            "url": f"{BASE}/metadata",
            "timeout": 20,
            "extra_headers": None,
            "allow_gzip": True,
        },
        {
            "mode": "session",
            "url": f"{BASE}/Practitioner?_count=50",
            "timeout": 25,
            "allow_redirects": True,
            "extra_headers": None,
            "allow_gzip": True,
        },
    ]


def test_source_matching_stays_scoped_to_blue_kc(carrier_source):
    assert blue_kc.is_source(directory, carrier_source)
    other_source_by_field = {"api_base": "https://example.test/fhir", "canonical_api_base": "https://example.test/fhir"}
    assert not blue_kc.is_source(directory, other_source_by_field)
    assert directory.source_selection.is_empty_self_cursor_base(BASE) is True
    assert directory.source_selection.is_empty_self_cursor_base("https://example.test/fhir") is False


def test_parse_synthetic_blue_kc_m5_shapes():
    """Verify synthetic Blue KC payer, role, and location shapes parse without error."""
    absent_system = "http://terminology.hl7.org/CodeSystem/data-absent-reason"
    absent_ext_url = "http://hl7.org/fhir/StructureDefinition/data-absent-reason"
    net_ext_url = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/network-reference"
    client_org_by_field = {
        "resourceType": "Organization",
        "id": "client-synthetic",
        "active": True,
        "type": [{"coding": [{"system": absent_system, "code": "unknown"}]}],
        "name": "synthetic-payer",
        "address": [{"extension": [{"url": absent_ext_url, "valueCode": "unknown"}]}],
    }
    role_by_field = {
        "resourceType": "PractitionerRole",
        "id": "synthetic-role-1",
        "active": True,
        "identifier": [{"system": "http://hl7.org/fhir/sid/us-npi", "value": "1234567893"}],
        "practitioner": {"reference": "Practitioner/synthetic-prac-1"},
        "location": [{"reference": "Location/synthetic-loc-1"}],
        "extension": [
            {"url": net_ext_url, "valueReference": {"reference": "Organization/network-5"}},
            {"url": net_ext_url, "valueReference": {"reference": "Organization/network-1005"}},
        ],
    }
    location_by_field = {
        "resourceType": "Location",
        "id": "synthetic-loc-1",
        "status": "active",
        "identifier": [{"value": "900000020"}],
        "address": {"line": ["100 Example Ave"], "city": "Sample City", "state": "MO", "postalCode": "64101"},
        "position": {"longitude": -94.5786, "latitude": 39.0997},
    }
    parsed_org = directory.parse_fhir_resource(EXPECTED_SOURCE_ID, client_org_by_field)
    parsed_role = directory.parse_fhir_resource(EXPECTED_SOURCE_ID, role_by_field)
    parsed_loc = directory.parse_fhir_resource(EXPECTED_SOURCE_ID, location_by_field)
    assert parsed_org is not None and parsed_org[1]["resource_id"] == "client-synthetic"
    assert parsed_role is not None and parsed_role[1]["npi"] == 1234567893
    assert parsed_role[1]["network_refs"] == ["Organization/network-5", "Organization/network-1005"]
    assert parsed_loc is not None and parsed_loc[1]["resource_id"] == "synthetic-loc-1"


@pytest.mark.parametrize("resource_type", ["PractitionerRole", "OrganizationAffiliation"])
@pytest.mark.parametrize(
    ("source_id", "raw_start", "expected_start", "is_member"),
    [
        (EXPECTED_SOURCE_ID, "20240315-01-01", "2024-03-15", True),
        (EXPECTED_SOURCE_ID, "2024-03-15", "2024-03-15", True),
        (EXPECTED_SOURCE_ID, "20241399-01-01", "20241399-01-01", False),
        ("pdfhir_other", "20240315-01-01", "20240315-01-01", False),
    ],
)
def test_compact_period_start_becomes_a_date_that_membership_accepts(
    resource_type, source_id, raw_start, expected_start, is_member
):
    resource_by_field = {
        "resourceType": resource_type,
        "id": "synthetic-1",
        "active": True,
        "period": {"start": raw_start, "end": "9999-09-09"},
    }
    _model, parsed_by_field = directory.parse_fhir_resource(source_id, resource_by_field)
    assert (parsed_by_field["period_start"], parsed_by_field["period_end"]) == (expected_start, "9999-09-09")
    assert resource_by_field["period"]["start"] == raw_start
    assert _is_period_allowed(expected_start, "9999-09-09", date(2026, 12, 6)) is is_member


def test_blue_kc_typed_affiliation_fallback_and_parallel_network_ids():
    assert uses_primary_organization_affiliation(EXPECTED_SOURCE_ID)
    assert not uses_primary_organization_affiliation("pdfhir_other")
    affiliation_by_field = {
        "resource_type": "OrganizationAffiliation",
        "resource_id": "synthetic-aff-1",
        "payload_hash": "a" * 64,
        "payload_json": json.dumps(
            {
                "active": True,
                "organization_ref": "Organization/synthetic-fac-1",
                "participating_organization_ref": None,
                "network_refs": ["Organization/network-5", "Organization/network-1005"],
                "location_refs": ["Location/synthetic-loc-1"],
            }
        ),
        "site_id": None,
    }
    strict_cells, strict_checks = _raw_projection(affiliation_by_field, BASE, date(2026, 12, 6))
    fallback_cells, fallback_checks = _raw_projection(
        affiliation_by_field, BASE, date(2026, 12, 6), use_primary_org_fallback=True
    )
    assert strict_cells[5] is None and strict_checks[3] is None
    assert fallback_cells[5] == "Organization/synthetic-fac-1" and fallback_checks[3] == "synthetic-fac-1"
    assert fallback_cells[6] == ["Organization/network-5", "Organization/network-1005"]


def test_blue_kc_completion_keeps_latest_observation_on_cursor_replay(monkeypatch):
    monkeypatch.setattr(completion, "is_role_repeat_source", lambda _sources: False)
    blue_kc_candidate = SimpleNamespace(
        source_ids=(EXPECTED_SOURCE_ID,),
        resource_hash_contract="semantic_content_v4",
        import_completion=None,
        checkpoint_context=SimpleNamespace(canonical_api_base=f"{BASE}/"),
    )
    assert completion._uses_latest_observation_merge(directory, blue_kc_candidate) is True
    _, merge = completion._resource_callbacks(directory, blue_kc_candidate)
    earlier_row_by_field = {
        "resource_type": "Location",
        "resource_id": "synthetic-loc-1",
        "payload_hash": "a" * 64,
        "payload_json": {"id": "synthetic-loc-1"},
    }
    later_row_by_field = {
        "resource_type": "Location",
        "resource_id": "synthetic-loc-1",
        "payload_hash": "b" * 64,
        "payload_json": {"id": "synthetic-loc-1"},
    }
    assert merge(earlier_row_by_field, later_row_by_field) is later_row_by_field


def test_named_storage_accepts_blue_kc_m5_scope(carrier_source):
    named_candidate_by_field = {
        "contract": source_storage.NAMED_COMPACT_CONTRACT,
        "payload_format": "provider-directory-compact-v2",
        "identity": {
            "metadata": {
                "source_ids": [carrier_source["source_id"]],
                "selected_resources": list(EXPECTED_RESOURCES),
                "source_release": None,
            }
        },
        "storage": {
            "catalog_schema": "catalog",
            "storage_schema": "source_candidate",
        },
        "phase": "loading",
        "auxiliary": None,
        "admission": None,
    }
    source_storage._validate_isolated_binding_storage(named_candidate_by_field, named_candidate_by_field["storage"])

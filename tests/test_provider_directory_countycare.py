# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""CountyCare Health Plan public 1upHealth FHIR Provider Directory tests."""

from __future__ import annotations

import contextlib
import copy
import dataclasses
from unittest.mock import AsyncMock

import pytest

from api.provider_directory_sources import provider_directory_source_catalog
from process import provider_directory_countycare as countycare
from tests.test_process_provider_directory_fhir_unit import (
    _parallel_resource_source,
    _patch_resource_scan_storage,
    _resource_concurrency_options,
    _source_http_test_session,
    importer,
)


def _countycare_source(monkeypatch) -> dict:
    monkeypatch.setattr(importer, "_remote_supplemental_catalogs", lambda **_kwargs: ([], {}))
    rows, _metrics = importer._seed_rows_from_supplemental_catalogs(source_query="CountyCare Health Plan")
    assert len(rows) == 1
    return importer._source_row_from_seed(rows[0])


def test_countycare_seed_identity_same_collection_contract_and_catalog_entry(monkeypatch):
    """Verify CountyCare catalog identity, R8 profile, page cap, checkpoints, and pacing."""
    carrier_source = _countycare_source(monkeypatch)
    catalog_entry = next(
        catalog_item
        for catalog_item in provider_directory_source_catalog()["items"]
        if catalog_item["entry_id"] == countycare.ENTRY_ID
    )

    assert carrier_source["source_id"] == countycare.SOURCE_ID
    assert catalog_entry["source_ids"] == [countycare.SOURCE_ID]
    assert carrier_source["plan_name"] is None
    assert carrier_source["canonical_api_base"] == countycare.API_BASE
    assert catalog_entry["canonical_base"] == countycare.API_BASE
    assert catalog_entry["runnable"] is True
    assert catalog_entry["profile_enabled"] is True
    assert set(catalog_entry["resources"]) == set(countycare.RESOURCES)
    assert importer._initial_resource_import_source_decision(carrier_source, list(countycare.RESOURCES)) is None
    assert importer._source_resource_fetch_order(carrier_source, catalog_entry["resources"]) == list(
        countycare.FETCH_ORDER
    )
    assert importer._expected_nonempty_resource_types(carrier_source) == set(countycare.EXPECTED_NONEMPTY_RESOURCES)
    assert importer._source_request_interval_seconds(carrier_source) == countycare.REQUEST_INTERVAL_SECONDS
    assert importer._source_resource_scan_concurrency(carrier_source) == countycare.RESOURCE_SCAN_CONCURRENCY
    assert importer._source_metadata(carrier_source)["provider_directory_probe_resource"] == "Organization"
    assert importer._source_metadata(carrier_source)["provider_directory_pagination_same_collection"] is True
    assert importer._is_source_bulk_export_requested(carrier_source, False) is False
    assert countycare.API_BASE in importer.PAGINATION_CHECKPOINT_API_BASES
    assert importer.source_selection.full_refresh_page_counts(importer)[countycare.API_BASE] == countycare.PAGE_COUNT

    scope = importer._pagination_checkpoint_scope_identity(carrier_source, [countycare.SOURCE_ID])
    assert scope is not None and scope[0] == countycare.API_BASE
    without_same_collection = copy.deepcopy(carrier_source)
    without_same_collection["metadata_json"].pop("provider_directory_pagination_same_collection")
    assert importer._pagination_checkpoint_scope_identity(without_same_collection, [countycare.SOURCE_ID]) != scope

    for resource in countycare.RESOURCES:
        assert (
            importer._resource_start_url(carrier_source, resource, page_count=1000)
            == f"{countycare.API_BASE}/{resource}?_count=100"
        )
        assert importer.source_selection.resource_timeout_mins(importer)[(countycare.API_BASE, resource)] == 60


def test_countycare_same_collection_cursor_validation_and_cross_route_rejection(monkeypatch):
    """Preserve exact 1upHealth cursor bytes and reject cross-collection or cross-route links."""
    carrier_source = _countycare_source(monkeypatch)
    start_url = f"{countycare.API_BASE}/PractitionerRole?_count=100"
    next_url = (
        f"{countycare.API_BASE}/PractitionerRole"
        "?_count=100&_after=1700000000000%20SyntheticCursorId0001x1up&_offset=100"
    )
    assert importer._resolved_fhir_next_url(carrier_source, start_url, next_url) == next_url

    for invalid_path in ("/r4/other-tenant/PractitionerRole", "/r4/publiccountycare/Practitioner", "/r4/Organization"):
        with pytest.raises(ValueError, match="untrusted_pagination_link"):
            importer._resolved_fhir_next_url(
                carrier_source,
                start_url,
                f"https://api.cookcountyhealthfhir.com{invalid_path}?_after=synthetic",
            )


@pytest.mark.parametrize(
    "overrides,expected",
    [({}, 5), ({"source_concurrency": 2}, 1), ({"checkpointing_enabled": False}, 1)],
)
def test_countycare_uses_shared_parallel_safety_gates(monkeypatch, overrides, expected):
    carrier_source = _parallel_resource_source()
    carrier_source.update(_countycare_source(monkeypatch))
    carrier_source["_partition_checkpoint_source_ids"] = (countycare.SOURCE_ID,)
    carrier_source["_pagination_checkpoint_context"] = dataclasses.replace(
        carrier_source["_pagination_checkpoint_context"],
        canonical_api_base=countycare.API_BASE,
        source_ids=(countycare.SOURCE_ID,),
    )
    _patch_resource_scan_storage(monkeypatch, True)
    options = _resource_concurrency_options(resource_types=countycare.RESOURCES, requested_concurrency=8, **overrides)
    with _source_http_test_session():
        assert importer._effective_resource_scan_concurrency(carrier_source, options) == expected


@pytest.mark.asyncio
async def test_countycare_transport_preserves_cursor_bytes_and_requires_verified_session(monkeypatch):
    carrier_source = _countycare_source(monkeypatch)
    fetch = AsyncMock(return_value=(200, {}, None, 1))
    monkeypatch.setattr(importer, "_fetch_json_with_source_session", fetch)
    url = f"{countycare.API_BASE}/Practitioner?_count=100&_after=1700000000000%20SyntheticId%2B%2F%3D&_offset=100"
    with _source_http_test_session():
        await importer._fetch_source_json_unpaced(carrier_source, url, timeout=60)
        assert fetch.call_args.args[1] == url
        options_by_name = fetch.call_args.kwargs
        assert options_by_name == {
            "timeout": 60,
            "allow_redirects": False,
            "preserve_url_bytes": True,
            "allow_gzip": True,
        }
    with pytest.raises(RuntimeError, match="anonymous_session_required"):
        await importer._fetch_source_json_unpaced(carrier_source, url, timeout=60)


@pytest.mark.asyncio
async def test_countycare_run_forces_shared_verified_session(monkeypatch):
    calls = []

    @contextlib.asynccontextmanager
    async def session(**kwargs):
        calls.append(kwargs)
        yield

    monkeypatch.setattr(importer, "_source_http_session_scope", session)
    monkeypatch.setattr(importer, "_import_resources", AsyncMock(return_value={}))
    carrier_source = _countycare_source(monkeypatch)
    await importer._import_resources_with_source_http_session([carrier_source], resource_scan_concurrency=5)
    assert calls == [{"force": True, "require_verified_tls": True, "request_concurrency": 5, "source_concurrency": 1}]


def test_countycare_practitioner_role_canonical_network_attachment_and_native_preservation():
    """Attach canonical network reference when absent while preserving existing network references."""
    role_by_field = {
        "resourceType": "PractitionerRole",
        "id": "SyntheticRole000000000001x1up",
        "active": True,
        "practitioner": {"reference": "Practitioner/SyntheticPrac000000000001x1up"},
        "organization": {"reference": "Organization/SyntheticOrg0000000000001x1up"},
        "extension": [
            {
                "url": "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/newpatients",
                "extension": [
                    {
                        "url": "acceptingPatients",
                        "valueCodeableConcept": {
                            "coding": [
                                {
                                    "code": "newpt",
                                    "system": "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/AcceptingPatientsCS",
                                }
                            ]
                        },
                    }
                ],
            }
        ],
    }
    _, parsed = importer.parse_fhir_resource(countycare.SOURCE_ID, role_by_field, run_id="run-cc")
    assert parsed["network_refs"] == [f"Organization/{countycare.CANONICAL_NETWORK_ID}"]
    assert parsed["accepting_patients"] == [{"code": "newpt"}]
    assert len(role_by_field["extension"]) == 1

    native_role_by_field = {
        **role_by_field,
        "extension": [
            *role_by_field["extension"],
            {
                "url": countycare.NETWORK_REFERENCE_EXTENSION_URL,
                "valueReference": {"reference": "Organization/SyntheticNativeNet000001x1up"},
            },
        ],
    }
    _, parsed_native = importer.parse_fhir_resource(countycare.SOURCE_ID, native_role_by_field, run_id="run-cc")
    assert parsed_native["network_refs"] == ["Organization/SyntheticNativeNet000001x1up"]

    _, other_source = importer.parse_fhir_resource("pdfhir_other", role_by_field, run_id="run-other")
    assert other_source["network_refs"] == []


def _closure_stored_rows_by_type() -> dict[str, list[dict]]:
    return {
        "Organization": [{"resource_id": "SyntheticOrg0000000000001x1up"}],
        "PractitionerRole": [
            {"resource_id": "r1", "network_refs": [f"Organization/{countycare.CANONICAL_NETWORK_ID}"]},
            {"resource_id": "r2", "network_refs": ["Organization/SyntheticLiveNet000000001x1up"]},
        ],
        "OrganizationAffiliation": [
            {
                "resource_id": "a1",
                "code_codes": [{"code": "pharmacy"}],
                "network_refs": ["Organization/SyntheticPharmNet00000001x1up"],
            }
        ],
    }


async def _fake_countycare_network_fetch(_source_record, url, *, timeout):
    assert timeout == 60
    if url.endswith("/Organization/SyntheticLiveNet000000001x1up"):
        return (
            200,
            {
                "resourceType": "Organization",
                "id": "SyntheticLiveNet000000001x1up",
                "active": True,
                "name": "CountyCare Live Network",
                "type": [{"coding": [{"code": "ntwk", "display": "Network", "system": countycare.ORG_TYPE_SYSTEM}]}],
            },
            None,
            5,
        )
    return 404, {"resourceType": "OperationOutcome"}, None, 5


@pytest.mark.asyncio
async def test_countycare_close_references_resolves_canonical_live_and_404_pharmacy_networks(monkeypatch):
    """Verify closure persists canonical, fetched, and 404-verified pharmacy network Organizations."""
    from process import provider_directory_uhc_scan as uhc_scan

    carrier_source = _countycare_source(monkeypatch)
    carrier_source["_endpoint_dataset_id"] = "dataset-countycare-1"
    monkeypatch.setattr(importer, "is_source_storage_required", lambda: True)
    stored_by_type = _closure_stored_rows_by_type()

    async def fake_stored_rows(_directory, _dataset_id, resource_type):
        for stored_record in stored_by_type.get(resource_type, ()):
            yield stored_record

    monkeypatch.setattr(uhc_scan, "_stored_rows", fake_stored_rows)
    monkeypatch.setattr(importer, "_fetch_source_json", _fake_countycare_network_fetch)

    persisted_rows: list[dict] = []

    async def fake_persist(model, rows):
        assert model is importer.ProviderDirectoryOrganization
        persisted_rows.extend(rows)
        return len(rows)

    diagnostics_by_type = {
        "Organization": {"complete": True, "error": None},
        "PractitionerRole": {"complete": True, "error": None},
        "OrganizationAffiliation": {"complete": True, "error": None},
    }
    count_by_type = {"Organization": 1, "PractitionerRole": 2, "OrganizationAffiliation": 1}

    await uhc_scan.close_references(
        importer, carrier_source, fake_persist, diagnostics_by_type, count_by_type, timeout=60, run_id="run-cc"
    )

    assert diagnostics_by_type["Organization"]["error"] is None
    assert diagnostics_by_type["Organization"]["countycare_networks"] == {
        "resolved_network_ids": [
            "SyntheticLiveNet000000001x1up",
            "SyntheticPharmNet00000001x1up",
            countycare.CANONICAL_NETWORK_ID,
        ],
        "fetched_network_ids": ["SyntheticLiveNet000000001x1up"],
        "synthesized_network_ids": ["SyntheticPharmNet00000001x1up", countycare.CANONICAL_NETWORK_ID],
        "rows_written": 3,
    }
    assert count_by_type["Organization"] == 4
    by_id = {org_record["resource_id"]: org_record for org_record in persisted_rows}
    assert by_id[countycare.CANONICAL_NETWORK_ID]["name"] == countycare.CANONICAL_NETWORK_NAME
    assert by_id["SyntheticPharmNet00000001x1up"]["name"] == countycare.PHARMACY_NETWORK_NAME
    assert by_id["SyntheticLiveNet000000001x1up"]["name"] == "CountyCare Live Network"


@pytest.mark.asyncio
async def test_countycare_close_references_fails_closed_on_transport_error_or_unknown_404(monkeypatch):
    """Fail closed when a non-canonical network read errors or an unexpected non-pharmacy ID 404s."""
    from process import provider_directory_uhc_scan as uhc_scan

    carrier_source = _countycare_source(monkeypatch)
    carrier_source["_endpoint_dataset_id"] = "dataset-countycare-2"
    monkeypatch.setattr(importer, "is_source_storage_required", lambda: True)

    async def fake_stored_rows(_directory, _dataset_id, resource_type):
        if resource_type == "Organization":
            yield {"resource_id": "SyntheticOrg0000000000001x1up"}
        elif resource_type == "PractitionerRole":
            yield {"resource_id": "r1", "network_refs": ["Organization/SyntheticUnknownNet000001x1up"]}

    monkeypatch.setattr(uhc_scan, "_stored_rows", fake_stored_rows)
    monkeypatch.setattr(importer, "_fetch_source_json", AsyncMock(return_value=(404, None, None, 5)))

    persist = AsyncMock()
    diagnostics_by_type = {
        "Organization": {"complete": True, "error": None},
        "PractitionerRole": {"complete": True, "error": None},
    }
    count_by_type = {"Organization": 1, "PractitionerRole": 1}

    await uhc_scan.close_references(
        importer, carrier_source, persist, diagnostics_by_type, count_by_type, timeout=60, run_id="run-cc"
    )
    assert (
        diagnostics_by_type["Organization"]["error"]
        == f"{countycare.NETWORK_ORG_FETCH_FAILED_ERROR}:SyntheticUnknownNet000001x1up"
    )
    persist.assert_not_awaited()

    async def fake_pharmacy_rows(_directory, _dataset_id, resource_type):
        if resource_type == "Organization":
            yield {"resource_id": "SyntheticOrg0000000000001x1up"}
        elif resource_type == "OrganizationAffiliation":
            yield {
                "resource_id": "a1",
                "code_codes": [{"code": "pharmacy"}],
                "network_refs": ["Organization/SyntheticPharmNet00000001x1up"],
            }

    monkeypatch.setattr(uhc_scan, "_stored_rows", fake_pharmacy_rows)
    monkeypatch.setattr(importer, "_fetch_source_json", AsyncMock(return_value=(503, None, None, 10)))
    retry_diagnostics_by_type = {
        "Organization": {"complete": True, "error": None},
        "OrganizationAffiliation": {"complete": True, "error": None},
    }
    await uhc_scan.close_references(
        importer, carrier_source, persist, retry_diagnostics_by_type, {"Organization": 1}, timeout=60, run_id="run-cc"
    )
    assert (
        retry_diagnostics_by_type["Organization"]["error"]
        == f"{countycare.NETWORK_ORG_FETCH_FAILED_ERROR}:SyntheticPharmNet00000001x1up"
    )
    persist.assert_not_awaited()

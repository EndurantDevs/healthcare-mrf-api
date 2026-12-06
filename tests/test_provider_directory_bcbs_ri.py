# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Blue Cross & Blue Shield of Rhode Island public FHIR Provider Directory tests."""

from __future__ import annotations

import dataclasses
from unittest.mock import AsyncMock

import pytest

from api.provider_directory_sources import provider_directory_source_catalog
from process import provider_directory_bcbs_ri as bcbs_ri
from tests.test_process_provider_directory_fhir_unit import (
    _parallel_resource_source,
    _patch_resource_scan_storage,
    _resource_concurrency_options,
    _source_http_test_session,
    importer,
)


def _bcbs_ri_source(monkeypatch) -> dict:
    monkeypatch.setattr(importer, "_remote_supplemental_catalogs", lambda **_kwargs: ([], {}))
    rows, _metrics = importer._seed_rows_from_supplemental_catalogs(
        source_query="Blue Cross & Blue Shield of Rhode Island"
    )
    assert len(rows) == 1
    return importer._source_row_from_seed(rows[0])


def _closure_stored_rows_by_type() -> dict[str, list[dict]]:
    return {
        "Organization": [{"resource_id": "organization-1", "part_of_ref": None}],
        "Location": [{"resource_id": "location-100", "managing_organization_ref": "Organization/organization-999"}],
        "Practitioner": [{"resource_id": "practitioner-100"}],
        "PractitionerRole": [
            {
                "resource_id": "practitionerrole-100-21861",
                "practitioner_ref": "Practitioner/practitioner-100",
                "organization_ref": "Organization/organization-999",
                "network_refs": ["Organization/organization-21861"],
                "location_refs": ["Location/location-100"],
            }
        ],
        "OrganizationAffiliation": [
            {
                "resource_id": "organizationaffiliation-200",
                "organization_ref": "Organization/organization-1",
                "participating_organization_ref": "Organization/organization-999",
                "network_refs": ["Organization/organization-21876"],
                "location_refs": ["Location/location-100"],
            }
        ],
        "InsurancePlan": [
            {
                "resource_id": "insuranceplan-1",
                "owned_by_ref": "Organization/organization-1",
                "administered_by_ref": "Organization/organization-1",
                "network_refs": ["Organization/organization-21861"],
                "coverage_area_refs": ["Location/location-2"],
            }
        ],
    }


def _closure_response_by_url() -> dict[str, tuple]:
    return {
        f"{bcbs_ri.API_BASE}/Organization/organization-21861": (
            200,
            {"resourceType": "Organization", "id": "organization-21861", "name": "MEDADVANTAGE", "active": True},
            None,
            10,
        ),
        f"{bcbs_ri.API_BASE}/Organization/organization-21876": (
            200,
            {"resourceType": "Organization", "id": "organization-21876", "name": "MEDICAREPPO", "active": True},
            None,
            10,
        ),
        f"{bcbs_ri.API_BASE}/Organization/organization-999": (
            200,
            {"resourceType": "Organization", "id": "organization-999", "name": "Example Clinic", "active": True},
            None,
            10,
        ),
        f"{bcbs_ri.API_BASE}/Location/location-2": (
            200,
            {"resourceType": "Location", "id": "location-2", "name": "Rhode Island", "status": "active"},
            None,
            10,
        ),
    }


def test_bcbs_ri_seed_identity_and_catalog_entry(monkeypatch):
    """Verify BCBSRI catalog identity, A6 resource profile, pacing, and durable checkpoint registration."""
    carrier_source = _bcbs_ri_source(monkeypatch)
    catalog_entry = next(
        catalog_item
        for catalog_item in provider_directory_source_catalog()["items"]
        if catalog_item["entry_id"] == bcbs_ri.ENTRY_ID
    )

    assert carrier_source["source_id"] == bcbs_ri.SOURCE_ID
    assert catalog_entry["source_ids"] == [bcbs_ri.SOURCE_ID]
    assert carrier_source["plan_name"] is None
    assert carrier_source["canonical_api_base"] == bcbs_ri.API_BASE
    assert catalog_entry["canonical_base"] == bcbs_ri.API_BASE
    assert catalog_entry["runnable"] is True
    assert catalog_entry["profile_enabled"] is True
    assert set(catalog_entry["resources"]) == set(bcbs_ri.RESOURCES)
    assert importer._initial_resource_import_source_decision(carrier_source, list(bcbs_ri.RESOURCES)) is None
    assert importer._source_resource_fetch_order(carrier_source, catalog_entry["resources"]) == list(bcbs_ri.RESOURCES)
    assert importer._expected_nonempty_resource_types(carrier_source) == set(bcbs_ri.EXPECTED_NONEMPTY_RESOURCES)
    assert importer._source_request_interval_seconds(carrier_source) == bcbs_ri.REQUEST_INTERVAL_SECONDS
    assert importer._source_resource_scan_concurrency(carrier_source) == bcbs_ri.RESOURCE_SCAN_CONCURRENCY
    assert bcbs_ri.API_BASE in importer.PAGINATION_CHECKPOINT_API_BASES
    assert importer.source_selection.full_refresh_page_counts(importer)[bcbs_ri.API_BASE] == bcbs_ri.PAGE_COUNT

    for resource in bcbs_ri.RESOURCES:
        assert (
            importer._resource_start_url(carrier_source, resource, page_count=1000)
            == f"{bcbs_ri.API_BASE}/{resource}?_count=1000"
        )
        assert (
            importer.source_selection.resource_timeout_mins(importer)[(bcbs_ri.API_BASE, resource)]
            == bcbs_ri.REQUEST_TIMEOUT_SECONDS
        )


def test_bcbs_ri_resolved_next_url_advances_skip_and_probes_oa_eof(monkeypatch):
    """Verify _count-stepped _skip progression across expanded pages and OrganizationAffiliation EOF probing."""
    carrier_source = _bcbs_ri_source(monkeypatch)
    role_p1 = f"{bcbs_ri.API_BASE}/PractitionerRole?_count=1000"
    role_p2 = f"{bcbs_ri.API_BASE}/PractitionerRole?_count=1000&_skip=1000"
    org_p1 = f"{bcbs_ri.API_BASE}/Organization?_count=1000"
    org_p2 = f"{bcbs_ri.API_BASE}/Organization?_count=1000&_skip=1000"
    oa_p1 = f"{bcbs_ri.API_BASE}/OrganizationAffiliation?_count=1000"
    oa_p2 = f"{bcbs_ri.API_BASE}/OrganizationAffiliation?_count=1000&_skip=1000"

    assert (
        importer._resolved_fhir_next_url(
            carrier_source, role_p1, role_p2, resource_type="PractitionerRole", page_entry_count=2834
        )
        == role_p2
    )
    assert (
        importer._resolved_fhir_next_url(
            carrier_source, role_p2, None, resource_type="PractitionerRole", page_entry_count=1492
        )
        is None
    )
    assert (
        importer._resolved_fhir_next_url(
            carrier_source, org_p1, org_p2, resource_type="Organization", page_entry_count=1001
        )
        == org_p2
    )
    assert (
        importer._resolved_fhir_next_url(
            carrier_source, org_p1, org_p2, resource_type="Organization", page_entry_count=0
        )
        == org_p2
    )
    assert (
        importer._resolved_fhir_next_url(
            carrier_source, oa_p1, None, resource_type="OrganizationAffiliation", page_entry_count=504
        )
        == oa_p2
    )
    assert (
        importer._resolved_fhir_next_url(
            carrier_source, oa_p2, None, resource_type="OrganizationAffiliation", page_entry_count=0
        )
        is None
    )


def test_bcbs_ri_resolved_next_url_rejects_untrusted_links(monkeypatch):
    """Reject pagination links with untrusted hosts, mismatched collections, wrong skip steps, or extra params."""
    carrier_source = _bcbs_ri_source(monkeypatch)
    org_p1 = f"{bcbs_ri.API_BASE}/Organization?_count=1000"
    for bad_next in (
        "https://evil.example/v2/bcbsri/Organization?_count=1000&_skip=1000",
        f"{bcbs_ri.API_BASE}/Location?_count=1000&_skip=1000",
        f"{bcbs_ri.API_BASE}/Organization?_count=1000&_skip=1001",
        f"{bcbs_ri.API_BASE}/Organization?_count=500&_skip=1000",
        f"{bcbs_ri.API_BASE}/Organization?_count=1000&_skip=1000&extra=1",
    ):
        with pytest.raises(ValueError, match=bcbs_ri.UNTRUSTED_PAGINATION_ERROR):
            importer._resolved_fhir_next_url(
                carrier_source, org_p1, bad_next, resource_type="Organization", page_entry_count=1000
            )


def test_bcbs_ri_affiliation_normalization_swaps_inverted_references():
    """Swap inverted BCBSRI payer/provider OrganizationAffiliation references while preserving standard shapes."""
    inverted_by_field = {
        "resourceType": "OrganizationAffiliation",
        "id": "organizationaffiliation-1001",
        "active": True,
        "organization": {"reference": "Organization/organization-1001", "display": "Example Medical Group"},
        "participatingOrganization": {
            "reference": "Organization/organization-1",
            "display": "Blue Cross & Blue Shield of RI",
        },
        "network": [{"reference": "Organization/organization-21861", "display": "MEDADVANTAGE"}],
        "location": [{"reference": "Location/location-1001"}],
    }
    _, parsed = importer.parse_fhir_resource(bcbs_ri.SOURCE_ID, inverted_by_field, run_id="run-bcbs-ri")
    assert parsed["participating_organization_ref"] == "Organization/organization-1001"
    assert parsed["organization_ref"] == "Organization/organization-1"
    assert parsed["network_refs"] == ["Organization/organization-21861"]

    standard_by_field = {
        **inverted_by_field,
        "organization": {"reference": "Organization/organization-1", "display": "BCBSRI"},
        "participatingOrganization": {
            "reference": "Organization/organization-1001",
            "display": "Example Medical Group",
        },
    }
    _, parsed_standard = importer.parse_fhir_resource(bcbs_ri.SOURCE_ID, standard_by_field, run_id="run-bcbs-ri")
    assert parsed_standard["participating_organization_ref"] == "Organization/organization-1001"
    assert parsed_standard["organization_ref"] == "Organization/organization-1"

    _, parsed_other = importer.parse_fhir_resource("pdfhir_other", inverted_by_field, run_id="run-other")
    assert parsed_other["participating_organization_ref"] == "Organization/organization-1"
    assert parsed_other["organization_ref"] == "Organization/organization-1001"


@pytest.mark.parametrize(
    "overrides,expected",
    [({}, 3), ({"source_concurrency": 2}, 1), ({"checkpointing_enabled": False}, 1)],
)
def test_bcbs_ri_uses_shared_parallel_safety_gates(monkeypatch, overrides, expected):
    """Verify BCBSRI honors its 3-way parallel scan concurrency under shared safety gates."""
    carrier_source = _parallel_resource_source()
    carrier_source.update(_bcbs_ri_source(monkeypatch))
    carrier_source["_partition_checkpoint_source_ids"] = (bcbs_ri.SOURCE_ID,)
    carrier_source["_pagination_checkpoint_context"] = dataclasses.replace(
        carrier_source["_pagination_checkpoint_context"],
        canonical_api_base=bcbs_ri.API_BASE,
        source_ids=(bcbs_ri.SOURCE_ID,),
    )
    _patch_resource_scan_storage(monkeypatch, True)
    options = _resource_concurrency_options(resource_types=bcbs_ri.RESOURCES, requested_concurrency=6, **overrides)
    with _source_http_test_session():
        assert importer._effective_resource_scan_concurrency(carrier_source, options) == expected


@pytest.mark.asyncio
async def test_bcbs_ri_close_references_fetches_missing_targets(monkeypatch):
    """Close missing plannet-Network Organizations, coverage Locations, and managing Organizations via direct GET."""
    from process import provider_directory_uhc_scan as uhc_scan

    carrier_source = _bcbs_ri_source(monkeypatch)
    carrier_source["_endpoint_dataset_id"] = "dataset-bcbs-ri"
    monkeypatch.setattr(importer, "is_source_storage_required", lambda: True)
    stored_by_type = _closure_stored_rows_by_type()
    response_by_url = _closure_response_by_url()

    async def fake_stored_rows(_directory, _dataset_id, resource_type):
        for stored_row in stored_by_type.get(resource_type, ()):
            yield stored_row

    async def fake_fetch(_source, url, *, timeout):
        assert timeout == bcbs_ri.REQUEST_TIMEOUT_SECONDS
        return response_by_url[url]

    monkeypatch.setattr(uhc_scan, "_stored_rows", fake_stored_rows)
    monkeypatch.setattr(importer, "_fetch_source_json", fake_fetch)

    persisted_batches: list[tuple[type, list[dict]]] = []

    async def fake_persist(model, rows_to_write):
        persisted_batches.append((model, rows_to_write))
        return len(rows_to_write)

    diagnostics_by_type = {rt: {"complete": True, "error": None} for rt in bcbs_ri.RESOURCES}
    count_by_type = {rt: len(stored_by_type[rt]) for rt in bcbs_ri.RESOURCES}

    await uhc_scan.close_references(
        importer, carrier_source, fake_persist, diagnostics_by_type, count_by_type, timeout=60, run_id="run-bcbs-ri"
    )

    assert count_by_type["Organization"] == 4
    assert count_by_type["Location"] == 2
    assert diagnostics_by_type["Organization"]["error"] is None
    assert diagnostics_by_type["Location"]["error"] is None
    assert diagnostics_by_type["Organization"]["bcbs_ri_reference_closure"] == {
        "missing_ids": ["organization-21861", "organization-21876", "organization-999"],
        "fetched_ids": ["organization-21861", "organization-21876", "organization-999"],
        "dangling_ids": [],
        "rows_written": 3,
    }
    assert diagnostics_by_type["Location"]["bcbs_ri_reference_closure"] == {
        "missing_ids": ["location-2"],
        "fetched_ids": ["location-2"],
        "dangling_ids": [],
        "rows_written": 1,
    }
    assert len(persisted_batches) == 2


def _dangling_ref_stored_by_type() -> dict[str, list[dict]]:
    return {
        "Organization": [{"resource_id": "organization-1"}],
        "PractitionerRole": [
            {
                "resource_id": "role-1",
                "organization_ref": "Organization/organization-dangling",
                "network_refs": ["Organization/organization-21861"],
            }
        ],
    }


@pytest.mark.asyncio
async def test_bcbs_ri_close_references_tolerates_dangling_provider_org(monkeypatch):
    """Tolerate HTTP 404 on a non-network provider Organization while closing the required network org."""
    from process import provider_directory_uhc_scan as uhc_scan

    carrier_source = _bcbs_ri_source(monkeypatch)
    carrier_source["_endpoint_dataset_id"] = "dataset-bcbs-ri"
    monkeypatch.setattr(importer, "is_source_storage_required", lambda: True)
    stored_by_type = _dangling_ref_stored_by_type()

    async def fake_stored_rows(_directory, _dataset_id, resource_type):
        for stored_row in stored_by_type.get(resource_type, ()):
            yield stored_row

    async def fetch_network_ok_provider_404(_source, url, *, timeout):
        if url.endswith("/organization-21861"):
            return (
                200,
                {"resourceType": "Organization", "id": "organization-21861", "name": "MEDADVANTAGE", "active": True},
                None,
                5,
            )
        return (404, None, None, 5)

    monkeypatch.setattr(uhc_scan, "_stored_rows", fake_stored_rows)
    monkeypatch.setattr(importer, "_fetch_source_json", fetch_network_ok_provider_404)
    diagnostics_by_type = {
        "Organization": {"complete": True, "error": None},
        "PractitionerRole": {"complete": True, "error": None},
    }
    count_by_type = {"Organization": 1, "PractitionerRole": 1}
    await uhc_scan.close_references(
        importer, carrier_source, AsyncMock(return_value=1), diagnostics_by_type, count_by_type, timeout=60, run_id="r"
    )
    assert diagnostics_by_type["Organization"]["error"] is None
    assert diagnostics_by_type["Organization"]["bcbs_ri_reference_closure"]["dangling_ids"] == ["organization-dangling"]
    assert count_by_type["Organization"] == 2


@pytest.mark.asyncio
async def test_bcbs_ri_close_references_fails_closed_on_network_or_storage(monkeypatch):
    """Fail closed when a required network Organization returns 404 or dataset storage binding is absent."""
    from process import provider_directory_uhc_scan as uhc_scan

    carrier_source = _bcbs_ri_source(monkeypatch)
    carrier_source["_endpoint_dataset_id"] = "dataset-bcbs-ri"
    monkeypatch.setattr(importer, "is_source_storage_required", lambda: True)
    stored_by_type = _dangling_ref_stored_by_type()

    async def fake_stored_rows(_directory, _dataset_id, resource_type):
        for stored_row in stored_by_type.get(resource_type, ()):
            yield stored_row

    monkeypatch.setattr(uhc_scan, "_stored_rows", fake_stored_rows)
    monkeypatch.setattr(importer, "_fetch_source_json", AsyncMock(return_value=(404, None, None, 5)))
    fail_diagnostics_by_type = {
        "Organization": {"complete": True, "error": None},
        "PractitionerRole": {"complete": True, "error": None},
    }
    await uhc_scan.close_references(
        importer,
        carrier_source,
        AsyncMock(return_value=0),
        fail_diagnostics_by_type,
        {"Organization": 1},
        timeout=60,
        run_id="r",
    )
    assert (
        fail_diagnostics_by_type["Organization"]["error"]
        == f"{bcbs_ri.REFERENCE_CLOSURE_FETCH_FAILED_ERROR}:Organization/organization-21861"
    )

    carrier_source.pop("_endpoint_dataset_id")
    missing_ds_by_type = {"Organization": {"complete": True, "error": None}}
    await uhc_scan.close_references(
        importer,
        carrier_source,
        AsyncMock(return_value=0),
        missing_ds_by_type,
        {"Organization": 1},
        timeout=60,
        run_id="r",
    )
    assert missing_ds_by_type["Organization"]["error"] == bcbs_ri.REFERENCE_CLOSURE_STORAGE_ERROR

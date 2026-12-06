# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Empower Healthcare Solutions public 1upHealth FHIR Provider Directory tests."""

from __future__ import annotations

from unittest.mock import AsyncMock

import pytest

from api.provider_directory_sources import provider_directory_source_catalog
from process import provider_directory_countycare as countycare
from process import provider_directory_empower as empower
from tests.test_process_provider_directory_fhir_unit import importer

ORG_ID = "SyntheticSiteOrg00000001x1up"
INACTIVE_ORG_ID = "SyntheticSiteOrg00000002x1up"
NO_ADDRESS_ORG_ID = "SyntheticSiteOrg00000003x1up"


def _empower_source(monkeypatch) -> dict:
    monkeypatch.setattr(importer, "_remote_supplemental_catalogs", lambda **_kwargs: ([], {}))
    rows, _metrics = importer._seed_rows_from_supplemental_catalogs(source_query="Empower Healthcare Solutions")
    assert len(rows) == 1
    return importer._source_row_from_seed(rows[0])


def _role(**overrides) -> dict:
    return {
        "resourceType": "PractitionerRole",
        "id": "SyntheticRole0000000001x1up",
        "active": True,
        "practitioner": {"reference": "Practitioner/SyntheticPract00000001x1up"},
        "organization": {"reference": f"Organization/{ORG_ID}"},
        **overrides,
    }


def test_empower_seed_identity_scanned_collections_and_catalog_entry(monkeypatch):
    """Scan only Organization, Practitioner and PractitionerRole under the G4 profile with 100-row cursors."""
    carrier_source = _empower_source(monkeypatch)
    catalog_entry = next(
        catalog_entry
        for catalog_entry in provider_directory_source_catalog()["items"]
        if catalog_entry["entry_id"] == empower.ENTRY_ID
    )

    assert carrier_source["source_id"] == empower.SOURCE_ID
    assert catalog_entry["source_ids"] == [empower.SOURCE_ID]
    assert carrier_source["canonical_api_base"] == empower.API_BASE
    assert catalog_entry["runnable"] is True
    assert catalog_entry["profile_enabled"] is True
    assert set(catalog_entry["resources"]) == set(empower.RESOURCES)
    assert importer._source_supported_resource_types(carrier_source) == set(empower.SCANNED_RESOURCES)
    assert importer._source_resource_fetch_order(carrier_source, list(empower.SCANNED_RESOURCES)) == list(
        empower.FETCH_ORDER
    )
    assert importer._expected_nonempty_resource_types(carrier_source) == set(empower.EXPECTED_NONEMPTY_RESOURCES)
    assert importer._source_request_interval_seconds(carrier_source) == empower.REQUEST_INTERVAL_SECONDS
    assert importer._source_resource_scan_concurrency(carrier_source) == empower.RESOURCE_SCAN_CONCURRENCY
    assert importer._source_metadata(carrier_source)["provider_directory_pagination_same_collection"] is True
    assert empower.API_BASE in importer.PAGINATION_CHECKPOINT_API_BASES
    assert importer._source_metadata(carrier_source)["provider_directory_pagination_gzip"] is True
    assert importer.source_selection.full_refresh_page_counts(importer)[empower.API_BASE] == 100
    for resource in empower.SCANNED_RESOURCES:
        assert (
            importer._resource_start_url(carrier_source, resource, page_count=1000)
            == f"{empower.API_BASE}/{resource}?_count=100"
        )
        assert importer.source_selection.resource_timeout_mins(importer)[(empower.API_BASE, resource)] == 60


def test_empower_same_collection_cursor_validation_and_cross_route_rejection(monkeypatch):
    """Keep gateway cursor bytes and reject links to another route or collection."""
    carrier_source = _empower_source(monkeypatch)
    start_url = f"{empower.API_BASE}/PractitionerRole?_count=100"
    next_url = f"{empower.API_BASE}/PractitionerRole?_count=100&_after=WzE3MDAwMDAwMDAwMDBd&_offset=100"
    assert importer._resolved_fhir_next_url(carrier_source, start_url, next_url) == next_url
    for invalid_path in ("/v1/other/r4/public/PractitionerRole", "/v1/empower/r4/public/Practitioner"):
        with pytest.raises(ValueError, match="untrusted_pagination_link"):
            importer._resolved_fhir_next_url(
                carrier_source, start_url, f"https://gateway.1up.health{invalid_path}?_after=synthetic"
            )


def test_empower_role_normalization_attaches_network_and_site_location():
    normalized, _ = empower.normalize_resource_and_url(empower.SOURCE_ID, _role(), None)
    assert normalized["location"] == [{"reference": f"Location/{ORG_ID}"}]
    assert countycare._existing_network_references(normalized) == {f"Organization/{empower.CANONICAL_NETWORK_ID}"}

    native = _role(
        location=[{"reference": "Location/native"}],
        extension=[
            {
                "url": countycare.NETWORK_REFERENCE_EXTENSION_URL,
                "valueReference": {"reference": "Organization/native-net"},
            }
        ],
    )
    kept, _ = empower.normalize_resource_and_url(empower.SOURCE_ID, native, None)
    assert kept == native
    assert (
        "location"
        not in empower.normalize_resource_and_url(
            empower.SOURCE_ID, _role(organization={"reference": "Organization/../x"}), None
        )[0]
    )
    assert empower.normalize_resource_and_url("pdfhir_other", _role(), None)[0] == _role()

    parsed = importer.parse_fhir_resource(
        empower.SOURCE_ID, _role(), resource_url=f"{empower.API_BASE}/PractitionerRole"
    )
    assert parsed is not None
    assert parsed[1]["location_refs"] == [f"Location/{ORG_ID}"]


def _stored_organizations() -> list[dict]:
    work_address_by_field = {
        "use": "work",
        "line": ["1 SYNTHETIC ST"],
        "city": "LITTLE ROCK",
        "state": "AR",
        "postalCode": "72201",
    }
    billing_address_by_field = {
        "use": "billing",
        "line": ["PO BOX 1"],
        "city": "CHICAGO",
        "state": "IL",
        "postalCode": "60601",
    }
    phone_telecoms = [{"system": "phone", "value": "5015550100"}]
    return [
        {
            "resource_id": ORG_ID,
            "name": "SYNTHETIC CLINIC",
            "active": True,
            "telecom": phone_telecoms,
            "address_json": [work_address_by_field, billing_address_by_field],
        },
        {
            "resource_id": INACTIVE_ORG_ID,
            "name": "CLOSED CLINIC",
            "active": False,
            "telecom": [],
            "address_json": [work_address_by_field],
        },
        {
            "resource_id": NO_ADDRESS_ORG_ID,
            "name": "NO SITE",
            "active": True,
            "telecom": [],
            "address_json": [billing_address_by_field],
        },
    ]


@pytest.mark.asyncio
async def test_empower_close_references_persists_network_and_site_locations(monkeypatch):
    from process import provider_directory_uhc_scan as uhc_scan

    carrier_source = _empower_source(monkeypatch)
    carrier_source["_endpoint_dataset_id"] = "dataset-empower-1"
    monkeypatch.setattr(importer, "is_source_storage_required", lambda: True)

    async def fake_stored_rows(_directory, _dataset_id, resource_type):
        assert resource_type == "Organization"
        for organization_row in _stored_organizations():
            yield organization_row

    monkeypatch.setattr(uhc_scan, "_stored_rows", fake_stored_rows)
    rows_by_model: dict[type, list[dict]] = {}

    async def fake_persist(model, parsed_rows):
        rows_by_model.setdefault(model, []).extend(parsed_rows)
        return len(parsed_rows)

    diagnostics_by_type = {resource: {"complete": True, "error": None} for resource in empower.SCANNED_RESOURCES}
    count_by_type = {"Organization": 3, "Practitioner": 1, "PractitionerRole": 1}
    await uhc_scan.close_references(
        importer, carrier_source, fake_persist, diagnostics_by_type, count_by_type, timeout=60, run_id="run-emp"
    )

    assert diagnostics_by_type["Organization"]["error"] is None
    assert diagnostics_by_type["Organization"]["empower_closure"] == {
        "network_rows_written": 1,
        "site_locations_written": 3,
        "organizations_without_work_address": 1,
    }
    assert count_by_type == {"Organization": 4, "Practitioner": 1, "PractitionerRole": 1, "Location": 3}
    (network,) = rows_by_model[importer.ProviderDirectoryOrganization]
    assert (network["resource_id"], network["name"]) == (empower.CANONICAL_NETWORK_ID, empower.CANONICAL_NETWORK_NAME)
    location_by_id = {
        location["resource_id"]: location for location in rows_by_model[importer.ProviderDirectoryLocation]
    }
    assert set(location_by_id) == {ORG_ID, INACTIVE_ORG_ID, NO_ADDRESS_ORG_ID}
    no_address_role, _ = empower.normalize_resource_and_url(
        empower.SOURCE_ID, _role(organization={"reference": f"Organization/{NO_ADDRESS_ORG_ID}"}), None
    )
    assert no_address_role["location"] == [{"reference": f"Location/{NO_ADDRESS_ORG_ID}"}]
    assert location_by_id[NO_ADDRESS_ORG_ID]["first_line"] is None
    assert location_by_id[ORG_ID]["status"] == "active"
    assert location_by_id[INACTIVE_ORG_ID]["status"] == "inactive"
    assert location_by_id[ORG_ID]["first_line"] == "1 SYNTHETIC ST"
    assert location_by_id[ORG_ID]["city_name"] == "LITTLE ROCK"
    assert all(location["source_id"] == empower.SOURCE_ID for location in location_by_id.values())


@pytest.mark.asyncio
async def test_empower_close_references_waits_for_scans_and_requires_storage(monkeypatch):
    from process import provider_directory_uhc_scan as uhc_scan

    carrier_source = _empower_source(monkeypatch)
    persist = AsyncMock()
    incomplete_by_type = {
        resource: {"complete": True, "error": None} for resource in ("Organization", "PractitionerRole")
    }
    await uhc_scan.close_references(importer, carrier_source, persist, incomplete_by_type, {}, timeout=60, run_id="r")
    persist.assert_not_awaited()

    monkeypatch.setattr(importer, "is_source_storage_required", lambda: True)
    complete_by_type = {resource: {"complete": True, "error": None} for resource in empower.SCANNED_RESOURCES}
    await uhc_scan.close_references(importer, carrier_source, persist, complete_by_type, {}, timeout=60, run_id="r")
    assert complete_by_type["Organization"]["error"] == empower.CLOSURE_STORAGE_ERROR
    persist.assert_not_awaited()


@pytest.mark.asyncio
async def test_empower_close_references_fails_closed_without_any_site_address(monkeypatch):
    from process import provider_directory_uhc_scan as uhc_scan

    carrier_source = _empower_source(monkeypatch)
    carrier_source["_endpoint_dataset_id"] = "dataset-empower-2"
    monkeypatch.setattr(importer, "is_source_storage_required", lambda: True)

    async def address_free_rows(_directory, _dataset_id, _resource_type):
        yield {"resource_id": ORG_ID, "name": "SYNTHETIC CLINIC", "active": True}

    monkeypatch.setattr(uhc_scan, "_stored_rows", address_free_rows)
    persist = AsyncMock()
    complete_by_type = {resource: {"complete": True, "error": None} for resource in empower.SCANNED_RESOURCES}
    await uhc_scan.close_references(importer, carrier_source, persist, complete_by_type, {}, timeout=60, run_id="r")
    assert complete_by_type["Organization"]["error"] == empower.SITE_LOCATIONS_MISSING_ERROR
    persist.assert_not_awaited()

# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Alliant Health Plans public 1upHealth FHIR Provider Directory tests."""

from __future__ import annotations

import pytest

from api.provider_directory_sources import provider_directory_source_catalog
from process import provider_directory_alliant as alliant
from tests.test_process_provider_directory_fhir_unit import importer

SYNTHETIC_NPI = "1234567893"
SYNTHETIC_LOCATION_ID = "1234567893-10001"


def _alliant_source(monkeypatch) -> dict:
    monkeypatch.setattr(importer, "_remote_supplemental_catalogs", lambda **_kwargs: ([], {}))
    rows, _metrics = importer._seed_rows_from_supplemental_catalogs(source_query="Alliant Health Plans")
    assert len(rows) == 1
    return importer._source_row_from_seed(rows[0])


def test_alliant_seed_identity_same_collection_contract_and_catalog_entry(monkeypatch):
    """Verify Alliant catalog identity, R8 profile, page cap, checkpoints, and pacing."""
    carrier_source = _alliant_source(monkeypatch)
    catalog_entry = next(
        catalog_item
        for catalog_item in provider_directory_source_catalog()["items"]
        if catalog_item["entry_id"] == alliant.ENTRY_ID
    )

    assert carrier_source["source_id"] == alliant.SOURCE_ID
    assert catalog_entry["source_ids"] == [alliant.SOURCE_ID]
    assert carrier_source["canonical_api_base"] == alliant.API_BASE
    assert catalog_entry["runnable"] is True
    assert catalog_entry["profile_enabled"] is True
    assert set(catalog_entry["resources"]) == set(alliant.RESOURCES)
    assert importer._source_resource_fetch_order(carrier_source, catalog_entry["resources"]) == list(
        alliant.FETCH_ORDER
    )
    assert importer._expected_nonempty_resource_types(carrier_source) == set(alliant.EXPECTED_NONEMPTY_RESOURCES)
    assert importer._source_request_interval_seconds(carrier_source) == alliant.REQUEST_INTERVAL_SECONDS
    assert importer._source_resource_scan_concurrency(carrier_source) == alliant.RESOURCE_SCAN_CONCURRENCY
    assert importer._source_metadata(carrier_source)["provider_directory_pagination_same_collection"] is True
    assert alliant.API_BASE in importer.PAGINATION_CHECKPOINT_API_BASES
    assert importer._source_metadata(carrier_source)["provider_directory_pagination_gzip"] is True
    assert importer.source_selection.full_refresh_page_counts(importer)[alliant.API_BASE] == alliant.PAGE_COUNT
    for resource_type in alliant.RESOURCES:
        assert (
            importer._resource_start_url(carrier_source, resource_type, page_count=1000)
            == f"{alliant.API_BASE}/{resource_type}?_count=100"
        )
        assert importer.source_selection.resource_timeout_mins(importer)[(alliant.API_BASE, resource_type)] == 60


def _role() -> dict:
    return {
        "resourceType": "PractitionerRole",
        "id": "SyntheticRole000000000001x1up",
        "active": True,
        "identifier": [{"value": f"{SYNTHETIC_LOCATION_ID}-1"}],
        "extension": [
            {"url": "status", "valueCode": "active"},
            {
                "url": "code",
                "valueCodeableConcept": {"coding": [{"system": alliant.NUCC_SYSTEM, "code": "207RC0000X"}]},
            },
        ],
        "practitioner": {"display": f"Practitioner/{SYNTHETIC_NPI}"},
        "location": [{"display": f"Location/{SYNTHETIC_LOCATION_ID}"}, {"display": "Location/not a business id"}],
        "healthcareService": [{"display": "HealthcareService/Cardiovascular Disease"}],
    }


def test_alliant_practitioner_role_display_links_taxonomy_and_canonical_network():
    """Promote business-id display strings to references and attach taxonomy and the canonical network."""
    role_by_field = _role()
    _, parsed = importer.parse_fhir_resource(alliant.SOURCE_ID, role_by_field, run_id="run-alliant")
    assert parsed["practitioner_ref"] == f"Practitioner/{SYNTHETIC_NPI}"
    assert parsed["location_refs"] == [f"Location/{SYNTHETIC_LOCATION_ID}"]
    assert parsed["healthcare_service_refs"] == []
    assert parsed["network_refs"] == [f"Organization/{alliant.CANONICAL_NETWORK_ID}"]
    assert [coding["code"] for coding in parsed["specialty_codes"]] == ["207RC0000X"]
    assert "reference" not in role_by_field["practitioner"]

    _, other_source = importer.parse_fhir_resource("pdfhir_other", role_by_field, run_id="run-other")
    assert other_source["practitioner_ref"] is None
    assert other_source["network_refs"] == []


def test_alliant_practitioner_role_keeps_native_links():
    role_by_field = {
        **_role(),
        "practitioner": {"reference": "Practitioner/SyntheticPrac000000000001x1up", "display": "Practitioner/1"},
        "specialty": [{"coding": [{"system": alliant.NUCC_SYSTEM, "code": "208D00000X"}]}],
        "network": [{"reference": "Organization/SyntheticNet000000000001x1up"}],
    }
    normalized_by_field, _ = alliant.normalize_resource_and_url(alliant.SOURCE_ID, role_by_field, None)
    assert normalized_by_field["practitioner"]["reference"] == "Practitioner/SyntheticPrac000000000001x1up"
    assert normalized_by_field["specialty"] == role_by_field["specialty"]
    assert normalized_by_field["extension"] == role_by_field["extension"]


@pytest.mark.parametrize(
    "resource_type,identifier_system,business_id",
    [
        ("Practitioner", alliant.NPI_SYSTEM, SYNTHETIC_NPI),
        ("Location", alliant.LOCATION_IDENTIFIER_SYSTEM, SYNTHETIC_LOCATION_ID),
    ],
)
def test_alliant_rekeys_practitioner_and_location_by_single_business_identifier(
    resource_type, identifier_system, business_id
):
    resource_by_field = {
        "resourceType": resource_type,
        "id": "SyntheticOpaque0000000001x1up",
        "identifier": [{"system": identifier_system, "value": business_id}, {"value": "unrelated"}],
    }
    upstream_url = f"{alliant.API_BASE}/{resource_type}/SyntheticOpaque0000000001x1up"
    normalized_by_field, url = alliant.normalize_resource_and_url(alliant.SOURCE_ID, resource_by_field, upstream_url)
    assert normalized_by_field["id"] == business_id
    assert url == f"{alliant.API_BASE}/{resource_type}/{business_id}"
    assert resource_by_field["id"] == "SyntheticOpaque0000000001x1up"

    ambiguous_by_field = {
        **resource_by_field,
        "identifier": [
            {"system": identifier_system, "value": business_id},
            {"system": identifier_system, "value": "x"},
        ],
    }
    assert alliant.normalize_resource_and_url(alliant.SOURCE_ID, ambiguous_by_field, upstream_url) == (
        ambiguous_by_field,
        upstream_url,
    )
    assert alliant.normalize_resource_and_url("pdfhir_other", resource_by_field, upstream_url) == (
        resource_by_field,
        upstream_url,
    )


@pytest.mark.asyncio
async def test_alliant_close_references_persists_canonical_network_after_complete_scans(monkeypatch):
    from process import provider_directory_uhc_scan as uhc_scan

    carrier_source = _alliant_source(monkeypatch)
    carrier_source["_endpoint_dataset_id"] = "dataset-alliant-1"
    monkeypatch.setattr(importer, "is_source_storage_required", lambda: True)
    persisted_rows: list[dict] = []

    async def fake_persist(model, rows):
        assert model is importer.ProviderDirectoryOrganization
        persisted_rows.extend(rows)
        return len(rows)

    incomplete_by_type = {"Organization": {"complete": True, "error": None}, "PractitionerRole": {"complete": False}}
    await uhc_scan.close_references(
        importer, carrier_source, fake_persist, incomplete_by_type, {}, timeout=60, run_id="r"
    )
    assert persisted_rows == []

    diagnostics_by_type = {
        "Organization": {"complete": True, "error": None},
        "PractitionerRole": {"complete": True, "error": None},
    }
    count_by_type = {"Organization": 2}
    await uhc_scan.close_references(
        importer, carrier_source, fake_persist, diagnostics_by_type, count_by_type, timeout=60, run_id="run-alliant"
    )
    assert count_by_type["Organization"] == 3
    assert diagnostics_by_type["Organization"]["error"] is None
    assert [persisted_org["resource_id"] for persisted_org in persisted_rows] == [alliant.CANONICAL_NETWORK_ID]
    assert persisted_rows[0]["name"] == alliant.CANONICAL_NETWORK_NAME

    carrier_source.pop("_endpoint_dataset_id")
    await uhc_scan.close_references(
        importer, carrier_source, fake_persist, diagnostics_by_type, count_by_type, timeout=60, run_id="run-alliant"
    )
    assert diagnostics_by_type["Organization"]["error"] == alliant.NETWORK_CLOSURE_STORAGE_ERROR

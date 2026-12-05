# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""CommunityCare of Oklahoma public 1upHealth FHIR Provider Directory tests."""

from __future__ import annotations

from unittest.mock import AsyncMock

import pytest

from api.provider_directory_sources import provider_directory_source_catalog
from process import provider_directory_communitycare_ok as communitycare_ok
from tests.test_process_provider_directory_fhir_unit import importer

MEDICARE_BASE = f"{communitycare_ok.HOST_BASE}/public-prod-ma"


def _sources(monkeypatch) -> dict[str, dict]:
    monkeypatch.setattr(importer, "_remote_supplemental_catalogs", lambda **_kwargs: ([], {}))
    rows, _metrics = importer._seed_rows_from_supplemental_catalogs(source_query="CommunityCare of Oklahoma")
    assert len(rows) == 3
    return {source["canonical_api_base"]: source for source in map(importer._source_row_from_seed, rows)}


def test_communitycare_ok_seed_contracts(monkeypatch):
    """Each product route is its own A6 source with checkpointed 100-row same-collection scans."""
    sources_by_base = _sources(monkeypatch)
    catalog_by_entry = {item["entry_id"]: item for item in provider_directory_source_catalog()["items"]}

    assert set(sources_by_base) == set(communitycare_ok.API_BASES)
    for entry_id, (route, source_id, _label) in communitycare_ok.PRODUCTS.items():
        base = f"{communitycare_ok.HOST_BASE}/{route}"
        carrier_source = sources_by_base[base]
        catalog_entry = catalog_by_entry[entry_id]
        assert carrier_source["source_id"] == source_id
        assert catalog_entry["source_ids"] == [source_id]
        assert catalog_entry["canonical_base"] == base
        assert catalog_entry["runnable"] is True
        assert catalog_entry["profile_enabled"] is True
        assert set(catalog_entry["resources"]) == set(communitycare_ok.RESOURCES)
        assert importer._source_resource_scan_concurrency(carrier_source) == 6
        source_metadata = importer._source_metadata(carrier_source)
        assert source_metadata["provider_directory_pagination_same_collection"] is True
        assert source_metadata["provider_directory_pagination_gzip"] is True
        assert base in importer.PAGINATION_CHECKPOINT_API_BASES
        assert importer.source_selection.full_refresh_page_counts(importer)[base] == 100
        assert communitycare_ok.is_source(importer, carrier_source)
        for resource in communitycare_ok.RESOURCES:
            assert (
                importer._resource_start_url(carrier_source, resource, page_count=1000)
                == f"{base}/{resource}?_count=100"
            )
            assert importer.source_selection.resource_timeout_mins(importer)[(base, resource)] == 60


def _stored_rows(rows_by_type):
    async def fake_stored_rows(_directory, _dataset_id, resource_type):
        for stored_record in rows_by_type.get(resource_type, ()):
            yield stored_record

    return fake_stored_rows


def _complete(*resource_types):
    return {resource_type: {"complete": True, "error": None} for resource_type in resource_types}


@pytest.mark.asyncio
async def test_communitycare_ok_closure_synthesizes_networks(monkeypatch):
    from process import provider_directory_uhc_scan as uhc_scan

    carrier_source = _sources(monkeypatch)[MEDICARE_BASE]
    carrier_source["_endpoint_dataset_id"] = "dataset-ccok-ma"
    monkeypatch.setattr(importer, "is_source_storage_required", lambda: True)
    monkeypatch.setattr(
        uhc_scan,
        "_stored_rows",
        _stored_rows(
            {
                "Organization": [{"resource_id": "SyntheticFacility0000001x1up"}],
                "InsurancePlan": [
                    {"name": "SILVER PLUS", "network_refs": ["Organization/SyntheticMissingNet00001x1up"]},
                    {"name": "PLATINUM", "network_refs": ["Organization/SyntheticMissingNet00001x1up"]},
                ],
                "PractitionerRole": [{"network_refs": ["Organization/SyntheticMissingNet00001x1up"]}],
                "OrganizationAffiliation": [{"network_refs": ["Organization/SyntheticLiveNet000000001x1up"]}],
            }
        ),
    )

    async def fetch(_source_record, url, *, timeout):
        assert timeout == 60
        if url == f"{MEDICARE_BASE}/Organization/SyntheticLiveNet000000001x1up":
            return 200, {"resourceType": "Organization", "id": "SyntheticLiveNet000000001x1up", "name": "Live"}, None, 1
        assert url == f"{MEDICARE_BASE}/Organization/SyntheticMissingNet00001x1up"
        return 404, {"resourceType": "OperationOutcome"}, None, 1

    monkeypatch.setattr(importer, "_fetch_source_json", fetch)
    persisted_rows: list[dict] = []

    async def persist(model, org_rows):
        assert model is importer.ProviderDirectoryOrganization
        persisted_rows.extend(org_rows)
        return len(org_rows)

    diagnostics_by_type = _complete("Organization", "InsurancePlan", "PractitionerRole", "OrganizationAffiliation")
    count_by_type = {"Organization": 1}
    await uhc_scan.close_references(
        importer, carrier_source, persist, diagnostics_by_type, count_by_type, timeout=60, run_id="run-ccok"
    )

    assert diagnostics_by_type["Organization"]["error"] is None
    assert diagnostics_by_type["Organization"]["communitycare_ok_networks"] == {
        "resolved_network_ids": ["SyntheticLiveNet000000001x1up", "SyntheticMissingNet00001x1up"],
        "synthesized_network_ids": ["SyntheticMissingNet00001x1up"],
        "rows_written": 2,
    }
    assert count_by_type["Organization"] == 3
    by_id = {org_row["resource_id"]: org_row for org_row in persisted_rows}
    assert by_id["SyntheticLiveNet000000001x1up"]["name"] == "Live"
    assert (
        by_id["SyntheticMissingNet00001x1up"]["name"]
        == "CommunityCare Medicare Advantage Network (Platinum, Silver Plus)"
    )
    assert {org_row["source_id"] for org_row in persisted_rows} == {"pdfhir_eb2c57e06146a8b4b3ed4edd"}


@pytest.mark.parametrize("status", [404, 503])
@pytest.mark.asyncio
async def test_communitycare_ok_closure_fails_closed(monkeypatch, status):
    from process import provider_directory_uhc_scan as uhc_scan

    carrier_source = _sources(monkeypatch)[MEDICARE_BASE]
    carrier_source["_endpoint_dataset_id"] = "dataset-ccok-ma"
    monkeypatch.setattr(importer, "is_source_storage_required", lambda: True)
    monkeypatch.setattr(
        uhc_scan,
        "_stored_rows",
        _stored_rows(
            {
                "Organization": [],
                "InsurancePlan": [{"name": "PLATINUM", "network_refs": ["Organization/SyntheticOtherNet000001x1up"]}],
                "PractitionerRole": [{"network_refs": ["Organization/SyntheticUnknownNet00001x1up"]}],
            }
        ),
    )
    monkeypatch.setattr(importer, "_fetch_source_json", AsyncMock(return_value=(status, None, None, 1)))
    persist = AsyncMock()
    diagnostics_by_type = _complete("Organization", "InsurancePlan", "PractitionerRole")

    await uhc_scan.close_references(
        importer, carrier_source, persist, diagnostics_by_type, {"Organization": 0}, timeout=60, run_id="run-ccok"
    )

    assert diagnostics_by_type["Organization"]["error"] == (
        f"{communitycare_ok.NETWORK_ORG_FETCH_FAILED_ERROR}:SyntheticUnknownNet00001x1up"
    )
    persist.assert_not_awaited()

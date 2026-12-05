# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Cascade Health Alliance public 1upHealth FHIR Provider Directory tests."""

from __future__ import annotations

from unittest.mock import AsyncMock

import pytest

from api.provider_directory_sources import provider_directory_source_catalog
from process import provider_directory_cascade as cascade
from process import provider_directory_uhc_scan as uhc_scan
from tests.test_process_provider_directory_fhir_unit import importer

CANONICAL_REF = f"Organization/{cascade.CANONICAL_NETWORK_ID}"


def _cascade_source(monkeypatch) -> dict:
    monkeypatch.setattr(importer, "_remote_supplemental_catalogs", lambda **_kwargs: ([], {}))
    rows, _metrics = importer._seed_rows_from_supplemental_catalogs(source_query="Cascade Health Alliance")
    assert len(rows) == 1
    return importer._source_row_from_seed(rows[0])


def test_cascade_seed_and_catalog_contract(monkeypatch):
    """Verify catalog identity, R8 profile, page cap, checkpoints, pacing, and cursor scope."""
    carrier_source = _cascade_source(monkeypatch)
    catalog_entry = next(
        catalog_item
        for catalog_item in provider_directory_source_catalog()["items"]
        if catalog_item["entry_id"] == cascade.ENTRY_ID
    )

    assert carrier_source["source_id"] == cascade.SOURCE_ID
    assert catalog_entry["source_ids"] == [cascade.SOURCE_ID]
    assert carrier_source["canonical_api_base"] == catalog_entry["canonical_base"] == cascade.API_BASE
    assert catalog_entry["runnable"] is True
    assert catalog_entry["profile_enabled"] is True
    assert set(catalog_entry["resources"]) == set(cascade.RESOURCES)
    assert importer._initial_resource_import_source_decision(carrier_source, list(cascade.RESOURCES)) is None
    assert importer._source_resource_fetch_order(carrier_source, catalog_entry["resources"])[:4] == [
        "PractitionerRole",
        "Practitioner",
        "Location",
        "Organization",
    ]
    assert importer._expected_nonempty_resource_types(carrier_source) == set(cascade.EXPECTED_NONEMPTY_RESOURCES)
    assert importer._source_resource_scan_concurrency(carrier_source) == 8
    assert importer._source_metadata(carrier_source)["provider_directory_pagination_same_collection"] is True
    assert cascade.API_BASE in importer.PAGINATION_CHECKPOINT_API_BASES
    assert importer.source_selection.full_refresh_page_counts(importer)[cascade.API_BASE] == 100
    for resource in cascade.RESOURCES:
        assert (
            importer._resource_start_url(carrier_source, resource, page_count=1000)
            == f"{cascade.API_BASE}/{resource}?_count=100"
        )
        assert importer.source_selection.resource_timeout_mins(importer)[(cascade.API_BASE, resource)] == 60

    start_url = f"{cascade.API_BASE}/PractitionerRole?_count=100"
    next_url = f"{start_url}&_after=WzE3MDAwMDAwMDAwMDAsIlN5bnRoZXRpYyJd&_offset=100"
    assert importer._resolved_fhir_next_url(carrier_source, start_url, next_url) == next_url
    for invalid_path in ("/v1/other/r4/public/PractitionerRole", "/v1/cascade/r4/public/Practitioner"):
        with pytest.raises(ValueError, match="untrusted_pagination_link"):
            importer._resolved_fhir_next_url(
                carrier_source, start_url, f"https://gateway.1up.health{invalid_path}?_after=synthetic"
            )


def test_cascade_role_canonical_network():
    role_by_field = {
        "resourceType": "PractitionerRole",
        "id": "SyntheticRole000000000001x1up",
        "active": True,
        "practitioner": {"reference": "Practitioner/SyntheticPrac000000000001x1up"},
        "location": [{"reference": "Location/SyntheticLoc0000000000001x1up"}],
        "organization": {"identifier": {"system": "urn:oid:2.16.840.1.113883.4.4", "value": "00-0000000"}},
    }
    _, parsed = importer.parse_fhir_resource(cascade.SOURCE_ID, role_by_field, run_id="run-cascade")
    assert parsed["network_refs"] == [CANONICAL_REF]
    assert parsed["organization_ref"] is None
    assert "extension" not in role_by_field

    native_role_by_field = {
        **role_by_field,
        "extension": [
            {
                "url": cascade.countycare.NETWORK_REFERENCE_EXTENSION_URL,
                "valueReference": {"reference": "Organization/SyntheticNativeNet000001x1up"},
            }
        ],
    }
    _, parsed_native = importer.parse_fhir_resource(cascade.SOURCE_ID, native_role_by_field, run_id="run-cascade")
    assert parsed_native["network_refs"] == ["Organization/SyntheticNativeNet000001x1up"]

    _, other_source_by_field = importer.parse_fhir_resource("pdfhir_other", role_by_field, run_id="run-other")
    assert other_source_by_field["network_refs"] == []


def _patch_stored(monkeypatch, stored_by_type):
    async def fake_stored_rows(_directory, _dataset_id, resource_type):
        for row in stored_by_type.get(resource_type, ()):
            yield row

    monkeypatch.setattr(uhc_scan, "_stored_rows", fake_stored_rows)


def _complete_diagnostics():
    return {resource: {"complete": True, "error": None} for resource in ("Organization", "PractitionerRole")}


@pytest.mark.asyncio
async def test_cascade_closure_persists_network_once(monkeypatch):
    carrier_source = _cascade_source(monkeypatch)
    carrier_source["_endpoint_dataset_id"] = "dataset-cascade-1"
    monkeypatch.setattr(importer, "is_source_storage_required", lambda: True)
    monkeypatch.setattr(importer, "_fetch_source_json", AsyncMock(side_effect=AssertionError("no fetch")))
    _patch_stored(
        monkeypatch,
        {
            "Organization": [{"resource_id": "SyntheticOrg0000000000001x1up"}],
            "PractitionerRole": [{"resource_id": f"r{i}", "network_refs": [CANONICAL_REF]} for i in range(3)],
        },
    )
    persisted_rows: list[dict] = []

    async def persist(model, org_rows):
        assert model is importer.ProviderDirectoryOrganization
        persisted_rows.extend(org_rows)
        return len(org_rows)

    diagnostics_by_type = _complete_diagnostics()
    count_by_type = {"Organization": 1, "PractitionerRole": 3}
    await uhc_scan.close_references(
        importer, carrier_source, persist, diagnostics_by_type, count_by_type, timeout=60, run_id="r"
    )

    assert diagnostics_by_type["Organization"]["error"] is None
    assert diagnostics_by_type["Organization"]["cascade_networks"] == {
        "synthesized_network_ids": [cascade.CANONICAL_NETWORK_ID],
        "rows_written": 1,
    }
    assert count_by_type["Organization"] == 2
    assert [(org_row["resource_id"], org_row["name"]) for org_row in persisted_rows] == [
        (cascade.CANONICAL_NETWORK_ID, cascade.CANONICAL_NETWORK_NAME)
    ]

    # A resumed closure that already stored the network writes nothing.
    _patch_stored(
        monkeypatch,
        {
            "Organization": [{"resource_id": cascade.CANONICAL_NETWORK_ID}],
            "PractitionerRole": [{"resource_id": "r0", "network_refs": [CANONICAL_REF]}],
        },
    )
    repeat = AsyncMock()
    await uhc_scan.close_references(
        importer, carrier_source, repeat, _complete_diagnostics(), {}, timeout=60, run_id="r"
    )
    repeat.assert_not_awaited()


@pytest.mark.asyncio
async def test_cascade_closure_fails_closed(monkeypatch):
    carrier_source = _cascade_source(monkeypatch)
    carrier_source["_endpoint_dataset_id"] = "dataset-cascade-2"
    monkeypatch.setattr(importer, "is_source_storage_required", lambda: True)
    _patch_stored(
        monkeypatch,
        {"PractitionerRole": [{"resource_id": "r1", "network_refs": ["Organization/SyntheticUnknownNet000001x1up"]}]},
    )
    persist = AsyncMock()
    diagnostics_by_type = _complete_diagnostics()
    await uhc_scan.close_references(importer, carrier_source, persist, diagnostics_by_type, {}, timeout=60, run_id="r")
    assert (
        diagnostics_by_type["Organization"]["error"]
        == f"{cascade.UNEXPECTED_NETWORK_ERROR}:SyntheticUnknownNet000001x1up"
    )
    persist.assert_not_awaited()

    carrier_source.pop("_endpoint_dataset_id")
    missing_dataset_by_type = _complete_diagnostics()
    await uhc_scan.close_references(
        importer, carrier_source, persist, missing_dataset_by_type, {}, timeout=60, run_id="r"
    )
    assert missing_dataset_by_type["Organization"]["error"] == cascade.NETWORK_CLOSURE_STORAGE_ERROR

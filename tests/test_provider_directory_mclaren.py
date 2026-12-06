# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""McLaren Health Plan public 1upHealth FHIR Provider Directory tests."""

from __future__ import annotations

import pytest

from api.provider_directory_sources import provider_directory_source_catalog
from process import provider_directory_mclaren as mclaren
from process import provider_directory_uhc_scan as uhc_scan
from tests.test_process_provider_directory_fhir_unit import importer


def _mclaren_source(monkeypatch) -> dict:
    monkeypatch.setattr(importer, "_remote_supplemental_catalogs", lambda **_kwargs: ([], {}))
    rows, _metrics = importer._seed_rows_from_supplemental_catalogs(source_query="McLaren Health Plan")
    assert len(rows) == 1
    return importer._source_row_from_seed(rows[0])


def test_mclaren_seed_identity_profile_and_catalog_entry(monkeypatch):
    """Verify McLaren catalog identity, M5 profile, page cap, checkpoints, and timeouts."""
    carrier_source = _mclaren_source(monkeypatch)
    catalog_entry = next(
        item for item in provider_directory_source_catalog()["items"] if item["entry_id"] == mclaren.ENTRY_ID
    )

    assert carrier_source["source_id"] == mclaren.SOURCE_ID
    assert catalog_entry["source_ids"] == [mclaren.SOURCE_ID]
    assert carrier_source["canonical_api_base"] == catalog_entry["canonical_base"] == mclaren.API_BASE
    assert catalog_entry["runnable"] is True
    assert catalog_entry["profile_enabled"] is True
    assert set(catalog_entry["resources"]) == set(mclaren.RESOURCES)
    assert importer._source_resource_fetch_order(carrier_source, catalog_entry["resources"]) == list(
        mclaren.FETCH_ORDER
    )
    assert importer._expected_nonempty_resource_types(carrier_source) == set(mclaren.POPULATED_RESOURCES)
    assert importer._source_metadata(carrier_source)["provider_directory_pagination_same_collection"] is True
    assert importer._source_metadata(carrier_source)["provider_directory_pagination_gzip"] is True
    assert mclaren.API_BASE in importer.PAGINATION_CHECKPOINT_API_BASES
    assert importer.source_selection.full_refresh_page_counts(importer)[mclaren.API_BASE] == mclaren.PAGE_COUNT
    for resource in mclaren.RESOURCES:
        assert (
            importer._resource_start_url(carrier_source, resource, page_count=1000)
            == f"{mclaren.API_BASE}/{resource}?_count=100"
        )
        assert importer.source_selection.resource_timeout_mins(importer)[(mclaren.API_BASE, resource)] == 60


def test_mclaren_practitioner_role_gets_canonical_network_and_native_is_preserved():
    """Attach the McLaren Medicare network once; leave native network references and other sources alone."""
    role_by_field = {
        "resourceType": "PractitionerRole",
        "id": "SyntheticRole0000000000001x1up",
        "practitioner": {"reference": "Practitioner/SyntheticPrac0000000000001x1up"},
        "extension": [{"url": "http://example.test/other", "valueString": "kept"}],
    }
    normalized, url = importer.source_selection.normalize_resource_and_url(mclaren.SOURCE_ID, role_by_field, "u")
    assert url == "u"
    assert normalized["extension"][0] == role_by_field["extension"][0]
    assert normalized["extension"][1]["valueReference"] == {"reference": f"Organization/{mclaren.CANONICAL_NETWORK_ID}"}
    assert len(role_by_field["extension"]) == 1

    _, parsed = importer.parse_fhir_resource(mclaren.SOURCE_ID, role_by_field, run_id="run-mclaren")
    assert parsed["network_refs"] == [f"Organization/{mclaren.CANONICAL_NETWORK_ID}"]

    native_by_field = {
        **role_by_field,
        "extension": [normalized["extension"][1] | {"valueReference": {"reference": "Organization/N1"}}],
    }
    assert mclaren.normalize_resource_and_url(mclaren.SOURCE_ID, native_by_field, None)[0] is native_by_field
    assert mclaren.normalize_resource_and_url("pdfhir_other", role_by_field, None)[0] is role_by_field


def test_mclaren_practitioner_npi_published_in_identifier_id_is_restored():
    """Search pages carry most NPIs in identifier.id; the parsed Practitioner must still get its NPI."""
    npi_system = "http://hl7.org/fhir/sid/us-npi"
    searched_by_field = {
        "resourceType": "Practitioner",
        "id": "SyntheticPrac0000000000001x1up",
        "identifier": [
            {"system": npi_system, "id": "1234567893", "type": {"coding": [{"code": "NPI"}]}},
            {"system": mclaren.IDENTIFIER_SYSTEM, "use": "usual", "value": "P00000001"},
        ],
    }
    normalized, _ = importer.source_selection.normalize_resource_and_url(mclaren.SOURCE_ID, searched_by_field, None)
    assert normalized["identifier"][0] == {**searched_by_field["identifier"][0], "value": "1234567893"}
    assert normalized["identifier"][1] is searched_by_field["identifier"][1]
    assert "value" not in searched_by_field["identifier"][0]
    _, parsed = importer.parse_fhir_resource(mclaren.SOURCE_ID, searched_by_field, run_id="run-mclaren")
    assert parsed["npi"] == 1234567893

    for untouched in (
        {**searched_by_field, "identifier": [{"system": npi_system, "value": "1234567893", "id": "0000000000"}]},
        {**searched_by_field, "identifier": [{"system": npi_system, "id": "not-an-npi"}]},
        {**searched_by_field, "identifier": [{"system": mclaren.IDENTIFIER_SYSTEM, "id": "1234567893"}]},
        {"resourceType": "Practitioner", "id": "p"},
    ):
        assert mclaren.normalize_resource_and_url(mclaren.SOURCE_ID, untouched, None)[0] is untouched
    assert mclaren.normalize_resource_and_url("pdfhir_other", searched_by_field, None)[0] is searched_by_field


def _closure_setup(monkeypatch, fetch):
    carrier_source = _mclaren_source(monkeypatch)
    carrier_source["_endpoint_dataset_id"] = "dataset-mclaren-1"
    monkeypatch.setattr(importer, "is_source_storage_required", lambda: True)
    stored_by_type = {
        "Location": [{"resource_id": "SyntheticLocScanned00001x1up"}],
        "Organization": [{"resource_id": "SyntheticOrgScanned00001x1up"}],
        "Practitioner": [{"resource_id": "SyntheticPracScanned0001x1up"}],
        "PractitionerRole": [
            {
                "resource_id": "r1",
                "practitioner_ref": "Practitioner/SyntheticPracScanned0001x1up",
                "organization_ref": "Organization/SyntheticOrgScanned00001x1up",
                "network_refs": [f"Organization/{mclaren.CANONICAL_NETWORK_ID}"],
                "location_refs": ["Location/SyntheticLocScanned00001x1up", "Location/SyntheticLocUnlisted0001x1up"],
            },
            {
                "resource_id": "r2",
                "practitioner_ref": "Practitioner/SyntheticPracScanned0001x1up",
                "organization_ref": "Organization/SyntheticOrgUnlisted0001x1up",
                "network_refs": [f"Organization/{mclaren.CANONICAL_NETWORK_ID}"],
                "location_refs": ["Location/SyntheticLocGone0000001x1up"],
            },
        ],
    }

    async def fake_stored_rows(_directory, _dataset_id, resource_type):
        for stored_record in stored_by_type.get(resource_type, ()):
            yield stored_record

    monkeypatch.setattr(uhc_scan, "_stored_rows", fake_stored_rows)
    requested_urls = []

    async def recording_fetch(_source_record, url, *, timeout):
        requested_urls.append(url)
        return fetch(url)

    monkeypatch.setattr(importer, "_fetch_source_json", recording_fetch)
    persisted_by_key = {}

    async def fake_persist(model, rows):
        for row in rows:
            persisted_by_key[(importer.RESOURCE_TYPES_BY_MODEL[model], row["resource_id"])] = row
        return len(rows)

    diagnostics_by_type = {
        resource_type: {"complete": True, "error": None}
        for resource_type in ("PractitionerRole", "Practitioner", "Organization", "Location")
    }
    counts = dict.fromkeys(diagnostics_by_type, 1)
    return carrier_source, fake_persist, persisted_by_key, requested_urls, diagnostics_by_type, counts


def _read_payload(url):
    resource_type, resource_id = url.rsplit("/", 2)[-2:]
    if resource_id == "SyntheticLocGone0000001x1up":
        return 404, {"resourceType": "OperationOutcome"}, None, 5
    payload = {"resourceType": resource_type, "id": resource_id, "name": f"Synthetic {resource_type}"}
    if resource_type == "Location":
        payload["address"] = {"line": ["1 Main St"], "city": "Lansing", "state": "MI", "postalCode": "48933"}
    return 200, payload, None, 5


@pytest.mark.asyncio
async def test_mclaren_close_references_reads_unlisted_rows_by_id_and_persists_network(monkeypatch):
    """Read only references the scans missed, count 404 as dangling, and persist the canonical network."""
    source, persist, persisted, requested, diagnostics, counts = _closure_setup(monkeypatch, _read_payload)

    await uhc_scan.close_references(importer, source, persist, diagnostics, counts, timeout=60, run_id="run-mclaren")

    assert sorted(requested) == sorted(
        f"{mclaren.API_BASE}/{key}"
        for key in (
            "Location/SyntheticLocUnlisted0001x1up",
            "Location/SyntheticLocGone0000001x1up",
            "Organization/SyntheticOrgUnlisted0001x1up",
        )
    )
    assert set(persisted) == {
        ("Location", "SyntheticLocUnlisted0001x1up"),
        ("Organization", "SyntheticOrgUnlisted0001x1up"),
        ("Organization", mclaren.CANONICAL_NETWORK_ID),
    }
    assert persisted[("Organization", mclaren.CANONICAL_NETWORK_ID)]["name"] == mclaren.CANONICAL_NETWORK_NAME
    assert diagnostics["Location"]["reference_closure"] == {"fetched": 1, "missing": 1, "failed": 0}
    assert diagnostics["Organization"]["mclaren_network"]["rows_written"] == 1
    assert all(diagnostic["error"] is None for diagnostic in diagnostics.values())
    assert counts == {"PractitionerRole": 1, "Practitioner": 1, "Organization": 3, "Location": 2}


@pytest.mark.asyncio
async def test_mclaren_close_references_stops_on_first_vendor_refusal(monkeypatch):
    """A 403 fails the closure after one request instead of retrying every remaining reference."""
    source, persist, persisted, requested, diagnostics, counts = _closure_setup(
        monkeypatch, lambda _url: (403, {"message": "Forbidden"}, None, 5)
    )
    monkeypatch.setattr(mclaren, "CLOSURE_CONCURRENCY", 1)

    await uhc_scan.close_references(importer, source, persist, diagnostics, counts, timeout=60, run_id="run-mclaren")

    assert len(requested) == 1
    assert diagnostics["Location"]["error"] == f"{mclaren.SOURCE_BLOCKED_ERROR}:403"
    assert diagnostics["Organization"]["error"] == f"{mclaren.SOURCE_BLOCKED_ERROR}:403"

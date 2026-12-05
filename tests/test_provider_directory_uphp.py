# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Upper Peninsula Health Plan D-SNP public 1upHealth FHIR Provider Directory tests."""

from __future__ import annotations

from unittest.mock import AsyncMock

from api.provider_directory_sources import provider_directory_source_catalog
from process import provider_directory_uphp as uphp
from tests.test_process_provider_directory_fhir_unit import _source_http_test_session, importer

NEWPATIENTS_URL = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/newpatients"


def _uphp_source(monkeypatch) -> dict:
    monkeypatch.setattr(importer, "_remote_supplemental_catalogs", lambda **_kwargs: ([], {}))
    rows, _metrics = importer._seed_rows_from_supplemental_catalogs(source_query="Upper Peninsula Health Plan")
    assert len(rows) == 1
    return importer._source_row_from_seed(rows[0])


def test_uphp_seed_identity_and_catalog_entry(monkeypatch):
    carrier_source = _uphp_source(monkeypatch)
    catalog_entry = next(
        item for item in provider_directory_source_catalog()["items"] if item["entry_id"] == uphp.ENTRY_ID
    )

    assert carrier_source["source_id"] == uphp.SOURCE_ID
    assert catalog_entry["source_ids"] == [uphp.SOURCE_ID]
    assert catalog_entry["canonical_base"] == uphp.API_BASE
    assert catalog_entry["runnable"] is True
    assert set(catalog_entry["resources"]) == set(uphp.RESOURCES)
    assert importer._source_metadata(carrier_source)["provider_directory_pagination_gzip"] is True
    assert importer._source_metadata(carrier_source)["provider_directory_pagination_same_collection"] is True
    assert uphp.API_BASE in importer.PAGINATION_CHECKPOINT_API_BASES
    assert importer.source_selection.full_refresh_page_counts(importer)[uphp.API_BASE] == 100
    for resource in uphp.RESOURCES:
        assert importer._resource_start_url(carrier_source, resource, page_count=1000) == (
            f"{uphp.API_BASE}/{resource}?_count=100"
        )
        assert importer.source_selection.resource_timeout_mins(importer)[(uphp.API_BASE, resource)] == 60


async def test_uphp_transport_requests_gzip_and_preserves_cursor_bytes(monkeypatch):
    carrier_source = _uphp_source(monkeypatch)
    fetch = AsyncMock(return_value=(200, {}, None, 1))
    monkeypatch.setattr(importer, "_fetch_json_with_source_session", fetch)
    url = f"{uphp.API_BASE}/Location?_count=100&_after=WzE3MDAwMDAwMDAwMDAsIlN5bnRoZXRpYyJd&_offset=100"
    with _source_http_test_session():
        await importer._fetch_source_json_unpaced(carrier_source, url, timeout=60)
    assert fetch.call_args.args[1] == url
    assert fetch.call_args.kwargs == {
        "timeout": 60,
        "allow_redirects": False,
        "preserve_url_bytes": True,
        "allow_gzip": True,
    }


def _role(*network_refs: str) -> dict:
    return {
        "resourceType": "PractitionerRole",
        "id": "SyntheticRole0001x1up",
        "extension": [
            {"url": NEWPATIENTS_URL},
            *(
                {"url": uphp.NETWORK_REFERENCE_EXTENSION_URL, "valueReference": {"reference": ref}}
                for ref in network_refs
            ),
        ],
    }


def test_uphp_roles_point_at_the_route_network():
    for role in (
        _role("Organization/SyntheticMissingNetx1up"),
        _role(),
        _role(uphp.NETWORK_REFERENCE, "Organization/SyntheticOtherNetx1up"),
    ):
        normalized, url = importer.source_selection.normalize_resource_and_url(uphp.SOURCE_ID, role, "u")
        assert url == "u"
        assert normalized["extension"] == [
            {"url": NEWPATIENTS_URL},
            {"url": uphp.NETWORK_REFERENCE_EXTENSION_URL, "valueReference": {"reference": uphp.NETWORK_REFERENCE}},
        ]
    location_by_field = {"resourceType": "Location", "id": "x"}
    assert (
        importer.source_selection.normalize_resource_and_url(uphp.SOURCE_ID, location_by_field, None)[0]
        is location_by_field
    )
    other_role = _role("Organization/SyntheticMissingNetx1up")
    assert importer.source_selection.normalize_resource_and_url("pdfhir_other", other_role, None)[0] is other_role

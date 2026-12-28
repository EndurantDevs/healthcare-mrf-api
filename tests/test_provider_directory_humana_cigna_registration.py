# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Keep baked Humana and Cigna directory seeds bound to their exact source and endpoint identities."""

from __future__ import annotations

import importlib
from unittest.mock import Mock

import pytest

from api.provider_directory_sources import provider_directory_source_catalog

importer = importlib.import_module("process.provider_directory_fhir")


@pytest.mark.parametrize(
    ("entry_id", "expected_source_id", "expected_base", "expected_endpoint_id"),
    [
        (
            "humana",
            "pdfhir_00a3d35311756763d420b0d6",
            "https://apis.humana.com/v1/provider-directory-fhir",
            "051560ea376fac2e933c5322293f643cff253be51dd04b23e785db191050f451",
        ),
        (
            "cigna",
            "pdfhir_46bcb068e81b0bc844e327e9",
            "https://fhir.cigna.com/ProviderDirectory/v1",
            "7765200c431a92ace4b64f46270bc1f6ec9e9f0c11e7c1d5128bcbcbd50a18ac",
        ),
    ],
)
def test_baked_seeds_resolve_humana_and_cigna_without_remote_io(
    monkeypatch, entry_id, expected_source_id, expected_base, expected_endpoint_id
):
    """Baked Humana and Cigna seeds resolve their exact identities without remote catalog calls."""
    unavailable = Mock(side_effect=AssertionError("remote catalog must not resolve baked sources"))
    monkeypatch.setattr(importer, "_remote_supplemental_catalogs", unavailable)
    monkeypatch.setattr(importer, "_reviewed_provider_directory_candidate_seed_rows", unavailable)
    monkeypatch.setattr(importer.urllib.request, "urlopen", unavailable)

    catalog_entry = next(
        catalog_row
        for catalog_row in provider_directory_source_catalog()["items"]
        if catalog_row["entry_id"] == entry_id
    )
    assert catalog_entry["source_ids"] == [expected_source_id]
    assert catalog_entry["canonical_base"] == expected_base

    seeds, _ = importer.source_selection.baked_seed_rows(importer)
    source_records = [importer._source_row_from_seed(seed) for seed in seeds]
    matches = [candidate for candidate in source_records if candidate["source_id"] == expected_source_id]
    assert len(matches) == 1
    source_record = matches[0]

    assert source_record["canonical_api_base"] == expected_base
    is_keyed = entry_id == "humana"
    assert source_record["requires_registration"] is is_keyed
    assert source_record["requires_api_key"] is is_keyed
    assert source_record["auth_type"] == ("api_key" if is_keyed else "none")
    if is_keyed:
        monkeypatch.setattr(
            importer, "_credential_spec_for_source", lambda row: {"api_key": {"header": "X-APIKEY", "value": "example"}}
        )
        assert catalog_entry["resources"] == list(importer.humana.RESOURCES)
    assert importer._resource_acquisition_blocked_reason(source_record) is None

    endpoint = importer._provider_directory_api_endpoint_row(source_record)
    assert endpoint is not None
    assert endpoint["canonical_api_base"] == expected_base
    assert endpoint["endpoint_id"] == expected_endpoint_id

    selected, metrics = importer._select_resource_import_sources(
        [source_record],
        valid_source_ids={expected_source_id},
        open_only=not is_keyed,
        include_auth_required=is_keyed,
        requested_resource_types=catalog_entry["resources"],
    )
    assert selected == [source_record]
    assert metrics["source_import_sources_selected"] == 1
    unavailable.assert_not_called()


@pytest.mark.parametrize("resource", importer.humana.RESOURCES)
def test_humana_preserves_opaque_query_for_same_collection(resource):
    collection = f"{importer.humana.API_BASE}/{resource}"
    query = "?_total=estimate&_count=100&_continuationToken=a%2Bb%2f%3D+%25"
    for prefix in (f"{importer.humana.LEGACY_BASE}/{resource}", collection, ""):
        assert importer.humana.next_url(collection + "?_count=100", prefix + query) == collection + query


@pytest.mark.parametrize(
    "link",
    [
        "https://fhir.humana.com/api/Location?_continuationToken=a",
        "https://fhir.humana.com/api/Organization/../Organization?_continuationToken=a",
        "https://fhir.humana.com/api/Organization?_continuationToken=a#other",
        "https://fhir.humana.com/api/Organization?_continuationToken=a&_continuationToken=b",
        "https://fhir.humana.com/api/Organization?_continuationToken=",
        "https://fhir.humana.com/api/Organization?_count=1",
        "https://fhir.humana.com.example.org/api/Organization?_continuationToken=a",
        "https://example.org@fhir.humana.com/api/Organization?_continuationToken=a",
        "//fhir.humana.com/api/Organization?_continuationToken=a",
        "http://fhir.humana.com/api/Organization?_continuationToken=a",
    ],
)
def test_humana_rejects_untrusted_continuations(link):
    with pytest.raises(ValueError, match="untrusted_pagination_link"):
        importer.humana.next_url(f"{importer.humana.API_BASE}/Organization", link)


@pytest.mark.asyncio
async def test_humana_requires_named_header_and_restricts_its_destination(monkeypatch):
    base = importer.humana.API_BASE
    source_by_field = {"api_base": base}
    send = Mock(side_effect=AssertionError("request must not be sent"))
    fetch = importer.source_selection.fetch_credentialed_rest_json
    for spec in ({}, {"api_key": {"header": "X-Other", "value": "example"}}):
        monkeypatch.setattr(importer, "_credential_spec_for_source", lambda row: spec)
        result = await fetch(importer, source_by_field, f"{base}/Organization", timeout=1, send=send)
        assert result[2] == "provider_directory_credentials_unavailable"
    monkeypatch.setattr(importer, "_credential_spec_for_source", send)
    for url in (
        f"{importer.humana.LEGACY_BASE}/Organization",
        f"{base}/Endpoint",
        f"{base}/OrganizationAffiliation",
        f"{base}/../Organization",
        f"{base}/Organization#other",
    ):
        with pytest.raises(ValueError, match="outside_scope"):
            await fetch(importer, source_by_field, url, timeout=1, send=send)
    send.assert_not_called()

# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Capital Health Plan public 1upHealth FHIR Provider Directory tests."""

from __future__ import annotations

from unittest.mock import AsyncMock

import pytest

from api.provider_directory_sources import provider_directory_source_catalog
from process import provider_directory_capital_health_plan as chp
from tests.test_process_provider_directory_fhir_unit import _source_http_test_session, importer

COMMERCIAL, MEDICARE, INDIVIDUAL = chp.PRODUCTS


def _sources_by_base(monkeypatch) -> dict[str, dict]:
    monkeypatch.setattr(importer, "_remote_supplemental_catalogs", lambda **_kwargs: ([], {}))
    seed_rows, _metrics = importer._seed_rows_from_supplemental_catalogs(source_query="Capital Health Plan")
    source_rows = [importer._source_row_from_seed(seed_row) for seed_row in seed_rows]
    return {source_row["canonical_api_base"]: source_row for source_row in source_rows}


def test_products_have_distinct_identity_contract_and_catalog_entries(monkeypatch):
    sources_by_base = _sources_by_base(monkeypatch)
    catalog_by_entry = {item["entry_id"]: item for item in provider_directory_source_catalog()["items"]}

    assert set(sources_by_base) == set(chp.API_BASES)
    for product in chp.PRODUCTS:
        source_row = sources_by_base[product.api_base]
        entry = catalog_by_entry[product.entry_id]
        assert source_row["source_id"] == product.source_id
        assert entry["source_ids"] == [product.source_id]
        assert entry["canonical_base"] == product.api_base
        assert entry["runnable"] is True and entry["profile_enabled"] is True
        assert set(entry["resources"]) == set(chp.RESOURCES)
        assert importer._source_resource_fetch_order(source_row, entry["resources"]) == list(chp.FETCH_ORDER)
        assert importer._expected_nonempty_resource_types(source_row) == set(chp.EXPECTED_NONEMPTY_RESOURCES)
        assert importer._source_resource_scan_concurrency(source_row) == chp.RESOURCE_SCAN_CONCURRENCY
        assert importer._source_metadata(source_row)["provider_directory_pagination_same_collection"] is True
        assert product.api_base in importer.PAGINATION_CHECKPOINT_API_BASES
        assert importer.source_selection.full_refresh_page_counts(importer)[product.api_base] == 100
        assert importer._pagination_checkpoint_scope_identity(source_row, [product.source_id])[0] == product.api_base
        for resource in chp.RESOURCES:
            assert importer._resource_start_url(source_row, resource, page_count=1000) == (
                f"{product.api_base}/{resource}?_count=100"
            )
            assert importer.source_selection.resource_timeout_mins(importer)[(product.api_base, resource)] == 60


def test_cursor_stays_on_its_product_route(monkeypatch):
    source_row = _sources_by_base(monkeypatch)[MEDICARE.api_base]
    start_url = f"{MEDICARE.api_base}/PractitionerRole?_count=100"
    next_url = f"{start_url}&_after=1700000000000%20SyntheticCursorId0001x1up"
    assert importer._resolved_fhir_next_url(source_row, start_url, next_url) == next_url
    for invalid_path in ("/v1/chp/r4/public-comm/PractitionerRole", "/v1/chp/r4/public-ma/Practitioner"):
        with pytest.raises(ValueError, match="untrusted_pagination_link"):
            importer._resolved_fhir_next_url(
                source_row, start_url, f"https://gateway.1up.health{invalid_path}?_after=x"
            )


@pytest.mark.asyncio
async def test_transport_asks_for_gzip_and_keeps_cursor_bytes(monkeypatch):
    source_row = _sources_by_base(monkeypatch)[COMMERCIAL.api_base]
    fetch = AsyncMock(return_value=(200, {}, None, 1))
    monkeypatch.setattr(importer, "_fetch_json_with_source_session", fetch)
    url = f"{COMMERCIAL.api_base}/Practitioner?_count=100&_after=1700000000000%20SyntheticId%2B%2F%3D"
    with _source_http_test_session():
        await importer._fetch_source_json_unpaced(source_row, url, timeout=60)
    assert fetch.call_args.args[1] == url
    assert fetch.call_args.kwargs == {
        "timeout": 60,
        "allow_redirects": False,
        "preserve_url_bytes": True,
        "allow_gzip": True,
    }


def _role(extensions: list[dict]) -> dict:
    return {
        "resourceType": "PractitionerRole",
        "id": "SyntheticRole000000000001x1up",
        "active": True,
        "practitioner": {"reference": "Practitioner/SyntheticPrac000000000001x1up"},
        "extension": extensions,
    }


@pytest.mark.parametrize("product", chp.PRODUCTS, ids=lambda product: product.route)
def test_role_without_network_gets_product_network_and_native_reference_is_kept(product):
    _, parsed = importer.parse_fhir_resource(product.source_id, _role([]), run_id="run-chp")
    assert parsed["network_refs"] == [f"Organization/{product.role_network_id}"]

    native_by_field = {
        "url": chp.countycare.NETWORK_REFERENCE_EXTENSION_URL,
        "valueReference": {"reference": "Organization/SyntheticNativeNet000001x1up"},
    }
    _, parsed_native = importer.parse_fhir_resource(product.source_id, _role([native_by_field]), run_id="run-chp")
    assert parsed_native["network_refs"] == ["Organization/SyntheticNativeNet000001x1up"]

    _, other_source = importer.parse_fhir_resource("pdfhir_other", _role([]), run_id="run-other")
    assert other_source["network_refs"] == []


def _patch_stored_rows(monkeypatch, stored_by_type):
    from process import provider_directory_uhc_scan as uhc_scan

    async def fake_stored_rows(_directory, _dataset_id, resource_type):
        for stored_record in stored_by_type.get(resource_type, ()):
            yield stored_record

    monkeypatch.setattr(uhc_scan, "_stored_rows", fake_stored_rows)


def _complete(*resource_types):
    return {resource_type: {"complete": True, "error": None} for resource_type in resource_types}


@pytest.mark.asyncio
async def test_closure_persists_live_and_404_networks(monkeypatch):
    from process import provider_directory_uhc_scan as uhc_scan

    source_row = _sources_by_base(monkeypatch)[INDIVIDUAL.api_base]
    source_row["_endpoint_dataset_id"] = "dataset-chp-1"
    monkeypatch.setattr(importer, "is_source_storage_required", lambda: True)
    _patch_stored_rows(
        monkeypatch,
        {
            "Organization": [{"resource_id": INDIVIDUAL.role_network_id}],
            "PractitionerRole": [{"resource_id": "r1", "network_refs": [f"Organization/{INDIVIDUAL.role_network_id}"]}],
            "OrganizationAffiliation": [
                {"resource_id": "a1", "network_refs": [f"Organization/{chp.COMMERCIAL_NETWORK_ID}"]},
                {"resource_id": "a2", "network_refs": ["Organization/SyntheticLiveNet000000001x1up"]},
                {"resource_id": "a3", "network_refs": ["Organization/SyntheticGoneNet000000001x1up"]},
            ],
        },
    )

    async def fake_fetch(_source_record, url, *, timeout):
        assert timeout == 60 and url.startswith(f"{INDIVIDUAL.api_base}/Organization/")
        if url.endswith("/SyntheticLiveNet000000001x1up"):
            live = chp.network_organization_resource("SyntheticLiveNet000000001x1up", "Live Network")
            return 200, live, None, 5
        return 404, {"resourceType": "OperationOutcome"}, None, 5

    monkeypatch.setattr(importer, "_fetch_source_json", fake_fetch)
    persisted_rows: list[dict] = []

    async def fake_persist(model, org_rows):
        assert model is importer.ProviderDirectoryOrganization
        persisted_rows.extend(org_rows)
        return len(org_rows)

    diagnostics_by_type = _complete("Organization", "PractitionerRole", "OrganizationAffiliation")
    count_by_type = {"Organization": 1}
    await uhc_scan.close_references(
        importer, source_row, fake_persist, diagnostics_by_type, count_by_type, timeout=60, run_id="run-chp"
    )

    assert diagnostics_by_type["Organization"]["error"] is None
    assert diagnostics_by_type["Organization"]["capital_health_plan_networks"] == {
        "resolved_network_ids": [
            "SyntheticGoneNet000000001x1up",
            "SyntheticLiveNet000000001x1up",
            chp.COMMERCIAL_NETWORK_ID,
        ],
        "fetched_network_ids": ["SyntheticLiveNet000000001x1up"],
        "synthesized_network_ids": ["SyntheticGoneNet000000001x1up", chp.COMMERCIAL_NETWORK_ID],
        "rows_written": 3,
    }
    assert count_by_type["Organization"] == 4
    name_by_id = {org_row["resource_id"]: org_row["name"] for org_row in persisted_rows}
    assert name_by_id == {
        "SyntheticGoneNet000000001x1up": INDIVIDUAL.missing_network_name,
        "SyntheticLiveNet000000001x1up": "Live Network",
        chp.COMMERCIAL_NETWORK_ID: "Capital Health Plan Commercial",
    }


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "fetch_result,network_id",
    [((503, None, None, 5), "SyntheticNet0000000000001x1up"), ((404, None, None, 5), "not-a-source-id")],
)
async def test_closure_fails_closed_on_errors_and_foreign_ids(monkeypatch, fetch_result, network_id):
    from process import provider_directory_uhc_scan as uhc_scan

    source_row = _sources_by_base(monkeypatch)[MEDICARE.api_base]
    source_row["_endpoint_dataset_id"] = "dataset-chp-2"
    monkeypatch.setattr(importer, "is_source_storage_required", lambda: True)
    _patch_stored_rows(
        monkeypatch,
        {
            "Organization": [],
            "PractitionerRole": [{"resource_id": "r1", "network_refs": [f"Organization/{network_id}"]}],
        },
    )
    monkeypatch.setattr(importer, "_fetch_source_json", AsyncMock(return_value=fetch_result))
    persist = AsyncMock()
    diagnostics_by_type = _complete("Organization", "PractitionerRole")
    await uhc_scan.close_references(
        importer, source_row, persist, diagnostics_by_type, {"Organization": 0}, timeout=60, run_id="run-chp"
    )
    assert diagnostics_by_type["Organization"]["error"] == f"{chp.NETWORK_ORG_FETCH_FAILED_ERROR}:{network_id}"
    persist.assert_not_awaited()

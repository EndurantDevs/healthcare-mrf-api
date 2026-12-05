# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Sentara Health Plans / Optima Health / AvMed public FHIR Provider Directory tests."""

from __future__ import annotations

import contextlib
import dataclasses
from unittest.mock import AsyncMock

import pytest

from api.provider_directory_sources import provider_directory_source_catalog
from process import provider_directory_sentara_avmed as sentara_avmed
from process import provider_directory_source_proxy as source_proxy
from tests.test_process_provider_directory_fhir_unit import (
    _parallel_resource_source,
    _patch_resource_scan_storage,
    _resource_concurrency_options,
    _source_http_test_session,
    importer,
)


def _sentara_source(monkeypatch) -> dict:
    monkeypatch.setattr(importer, "_remote_supplemental_catalogs", lambda **_kwargs: ([], {}))
    rows, _metrics = importer._seed_rows_from_supplemental_catalogs(source_query="Sentara Health Plans")
    assert len(rows) == 1
    return importer._source_row_from_seed(rows[0])


def test_sentara_avmed_seed_identity_catalog_caps_and_probe_contract(monkeypatch):
    """Verify catalog identity, A7 profile, per-resource page caps, pacing, and InsurancePlan probe."""
    carrier_source = _sentara_source(monkeypatch)
    catalog_entry = next(
        catalog_item
        for catalog_item in provider_directory_source_catalog()["items"]
        if catalog_item["entry_id"] == sentara_avmed.ENTRY_ID
    )

    assert carrier_source["source_id"] == sentara_avmed.SOURCE_ID
    assert catalog_entry["source_ids"] == [sentara_avmed.SOURCE_ID]
    assert carrier_source["plan_name"] is None
    assert carrier_source["canonical_api_base"] == sentara_avmed.API_BASE
    assert catalog_entry["canonical_base"] == sentara_avmed.API_BASE
    assert catalog_entry["runnable"] is True
    assert catalog_entry["profile_enabled"] is True
    assert set(catalog_entry["resources"]) == set(sentara_avmed.RESOURCES)
    assert "Endpoint" not in catalog_entry["resources"]
    assert importer._initial_resource_import_source_decision(carrier_source, list(sentara_avmed.RESOURCES)) is None
    assert importer._source_resource_fetch_order(carrier_source, catalog_entry["resources"]) == list(
        sentara_avmed.FETCH_ORDER
    )
    assert importer._expected_nonempty_resource_types(carrier_source) == set(sentara_avmed.EXPECTED_NONEMPTY_RESOURCES)
    assert importer._source_request_interval_seconds(carrier_source) == sentara_avmed.REQUEST_INTERVAL_SECONDS
    assert importer._source_resource_scan_concurrency(carrier_source) == sentara_avmed.RESOURCE_SCAN_CONCURRENCY
    assert importer._source_metadata(carrier_source)["provider_directory_probe_resource"] == "InsurancePlan"
    assert "provider_directory_confirmed_metadata_url" not in importer._source_metadata(carrier_source)
    assert sentara_avmed.API_BASE in importer.PAGINATION_CHECKPOINT_API_BASES
    assert (
        importer.source_selection.full_refresh_page_counts(importer)[sentara_avmed.API_BASE] == sentara_avmed.PAGE_COUNT
    )
    assert importer.source_selection.requires_verified_session(importer, carrier_source) is True

    for resource, expected_cap in sentara_avmed.PAGE_COUNT_CAPS.items():
        assert (
            importer._resource_start_url(carrier_source, resource, page_count=1000)
            == f"{sentara_avmed.API_BASE}/{resource}?_count={expected_cap}"
        )
        assert (
            importer.source_selection.resource_timeout_mins(importer)[(sentara_avmed.API_BASE, resource)]
            == sentara_avmed.REQUEST_TIMEOUT_SECONDS
        )


@pytest.mark.asyncio
async def test_sentara_avmed_probe_bypasses_missing_metadata_via_insurance_plan(monkeypatch):
    """Qualification probes InsurancePlan directly without contacting /metadata."""
    carrier_source = _sentara_source(monkeypatch)
    requested_urls: list[str] = []

    async def fake_fetch(_source_record, url, *, timeout):
        requested_urls.append(url)
        assert timeout == sentara_avmed.REQUEST_TIMEOUT_SECONDS
        return (
            200,
            {
                "resourceType": "Bundle",
                "type": "searchset",
                "entry": [{"resource": {"resourceType": "InsurancePlan", "id": "PLAN-1", "name": "Medicare_Circle"}}],
            },
            None,
            12,
        )

    monkeypatch.setattr(importer, "_fetch_source_json", fake_fetch)
    probe, capability = await importer._probe_source(carrier_source, timeout=30, run_id="run-sentara")
    assert capability is None
    assert probe["status"] == "valid"
    assert requested_urls == [f"{sentara_avmed.API_BASE}/InsurancePlan?_count=1"]


@pytest.mark.parametrize(
    "current_url,next_link,expected",
    [
        (
            f"{sentara_avmed.API_BASE}/Organization?_count=250",
            f"{sentara_avmed.API_BASE}/Organization?_count=250&page=2",
            f"{sentara_avmed.API_BASE}/Organization?_count=250&page=2",
        ),
        (
            f"{sentara_avmed.API_BASE}/PractitionerRole?_count=1000&page=4",
            "/shpp/api/plannet/PractitionerRole?_count=1000&page=5",
            f"{sentara_avmed.API_BASE}/PractitionerRole?_count=1000&page=5",
        ),
    ],
)
def test_sentara_avmed_resolved_next_url_accepts_advancing_links(monkeypatch, current_url, next_link, expected):
    carrier_source = _sentara_source(monkeypatch)
    assert importer._resolved_fhir_next_url(carrier_source, current_url, next_link) == expected


@pytest.mark.parametrize(
    "current_url,bad_link",
    [
        (
            f"{sentara_avmed.API_BASE}/Organization?_count=250&page=2",
            f"{sentara_avmed.API_BASE}/Organization?_count=250&page=2",
        ),
        (
            f"{sentara_avmed.API_BASE}/Organization?_count=250&page=2",
            f"{sentara_avmed.API_BASE}/Organization?_count=250&page=4",
        ),
        (
            f"{sentara_avmed.API_BASE}/Organization?_count=250&page=2",
            f"{sentara_avmed.API_BASE}/Location?_count=250&page=3",
        ),
        (
            f"{sentara_avmed.API_BASE}/Organization?_count=250&page=2",
            "https://avmp.interop.avmed.com/avmp/api/plannet/Organization?_count=250&page=3",
        ),
        (
            f"{sentara_avmed.API_BASE}/Organization?_count=250&page=2",
            f"{sentara_avmed.API_BASE}/Organization?_count=500&page=3",
        ),
        (
            f"{sentara_avmed.API_BASE}/Organization?_count=250&page=2",
            f"{sentara_avmed.API_BASE}/Organization?_count=250&page=3&extra=1",
        ),
        (
            f"{sentara_avmed.API_BASE}/Organization?_count=250&page=2",
            f"{sentara_avmed.API_BASE}/Organization?page=3",
        ),
    ],
)
def test_sentara_avmed_resolved_next_url_rejects_untrusted_links(monkeypatch, current_url, bad_link):
    carrier_source = _sentara_source(monkeypatch)
    with pytest.raises(ValueError, match="untrusted_sentara_avmed_pagination_link"):
        importer._resolved_fhir_next_url(carrier_source, current_url, bad_link)


@pytest.mark.asyncio
async def test_sentara_avmed_fetch_confirms_past_end_404(monkeypatch):
    """Confirmed HiPaaS past-end 404 on page>=2 terminates cleanly; transient 404 returns the recovered page."""
    carrier_source = _sentara_source(monkeypatch)
    monkeypatch.setattr(sentara_avmed.asyncio, "sleep", AsyncMock())

    fetch = AsyncMock(
        side_effect=[
            (404, {"message": "OrganizationAffiliation not found"}, None, 10),
            (404, {"message": "OrganizationAffiliation not found"}, None, 12),
        ]
    )
    monkeypatch.setattr(importer, "_fetch_json_with_source_session", fetch)
    url = f"{sentara_avmed.API_BASE}/OrganizationAffiliation?_count=250&page=2"
    with _source_http_test_session():
        status, response_bundle, error, elapsed = await importer._fetch_source_json_unpaced(
            carrier_source, url, timeout=90
        )
    assert status == 200
    assert error is None
    assert elapsed == 22
    assert response_bundle == {
        "resourceType": "Bundle",
        "type": "searchset",
        "entry": [],
        "link": [{"relation": "self", "url": url}],
    }
    assert fetch.await_count == 2
    assert fetch.call_args.kwargs == {
        "timeout": 90,
        "allow_redirects": False,
        "preserve_url_bytes": True,
        "extra_headers": sentara_avmed.request_headers(),
        "allow_gzip": True,
    }

    recovered_bundle_by_field = {"resourceType": "Bundle", "type": "searchset", "entry": [{"resource": {"id": "1"}}]}
    fetch_recover = AsyncMock(
        side_effect=[
            (404, {"message": "Location not found"}, None, 8),
            (200, recovered_bundle_by_field, None, 15),
        ]
    )
    monkeypatch.setattr(importer, "_fetch_json_with_source_session", fetch_recover)
    with _source_http_test_session():
        status, response_bundle, error, elapsed = await importer._fetch_source_json_unpaced(
            carrier_source, f"{sentara_avmed.API_BASE}/Location?_count=1000&page=2", timeout=90
        )
    assert (status, response_bundle, error, elapsed) == (200, recovered_bundle_by_field, None, 23)


@pytest.mark.asyncio
async def test_sentara_avmed_fetch_preserves_direct_and_gateway_404s(monkeypatch):
    """Direct reads, page-1 searches, and gateway 404 bodies are never converted into empty bundles."""
    carrier_source = _sentara_source(monkeypatch)
    for preserved_url, body in (
        (
            f"{sentara_avmed.API_BASE}/Organization/1D2B6C6C-2605-4060-A940-CA0BF6ACF944",
            {"message": "Organization not found"},
        ),
        (f"{sentara_avmed.API_BASE}/Organization?_count=250", {"message": "Organization not found"}),
        (
            f"{sentara_avmed.API_BASE}/Organization?_count=250&page=2",
            {"statusCode": 404, "message": "Resource not found"},
        ),
    ):
        fetch_keep = AsyncMock(return_value=(404, body, None, 7))
        monkeypatch.setattr(importer, "_fetch_json_with_source_session", fetch_keep)
        with _source_http_test_session():
            status, response_body, error, elapsed = await importer._fetch_source_json_unpaced(
                carrier_source, preserved_url, timeout=90
            )
        assert (status, response_body, error, elapsed) == (404, body, None, 7)
        assert fetch_keep.await_count == 1


@pytest.mark.parametrize(
    "overrides,expected",
    [({}, 4), ({"source_concurrency": 2}, 1), ({"checkpointing_enabled": False}, 1)],
)
def test_sentara_avmed_uses_shared_parallel_safety_gates(monkeypatch, overrides, expected):
    carrier_source = _parallel_resource_source()
    carrier_source.update(_sentara_source(monkeypatch))
    carrier_source["_partition_checkpoint_source_ids"] = (sentara_avmed.SOURCE_ID,)
    carrier_source["_pagination_checkpoint_context"] = dataclasses.replace(
        carrier_source["_pagination_checkpoint_context"],
        canonical_api_base=sentara_avmed.API_BASE,
        source_ids=(sentara_avmed.SOURCE_ID,),
    )
    _patch_resource_scan_storage(monkeypatch, True)
    options = _resource_concurrency_options(
        resource_types=sentara_avmed.RESOURCES, requested_concurrency=8, **overrides
    )
    with _source_http_test_session():
        assert importer._effective_resource_scan_concurrency(carrier_source, options) == expected


@pytest.mark.asyncio
async def test_sentara_avmed_run_forces_verified_session(monkeypatch):
    calls = []

    @contextlib.asynccontextmanager
    async def session(**kwargs):
        calls.append(kwargs)
        yield

    monkeypatch.setattr(importer, "_source_http_session_scope", session)
    monkeypatch.setattr(importer, "_import_resources", AsyncMock(return_value={}))
    carrier_source = _sentara_source(monkeypatch)
    await importer._import_resources_with_source_http_session([carrier_source], resource_scan_concurrency=4)
    assert calls == [{"force": True, "require_verified_tls": True, "request_concurrency": 4, "source_concurrency": 1}]


def test_sentara_avmed_normalizes_valueless_identifiers_and_quarantines_invalid_npis():
    location_by_field = {
        "resourceType": "Location",
        "id": "07C52746-7059-4BA3-84C4-00007E19872B",
        "status": "active",
        "managingOrganization": {},
        "identifier": [{"system": "http://hl7.org/fhir/sid/us-tin"}],
        "address": {"line": ["100 MAIN ST"], "city": "MIAMI", "state": "FL", "postalCode": "33131"},
    }
    _, loc_row = importer.parse_fhir_resource(sentara_avmed.SOURCE_ID, location_by_field, run_id="run-sentara")
    assert loc_row["managing_organization_ref"] is None

    invalid_role_by_field = {
        "resourceType": "PractitionerRole",
        "id": "0F17BF70-6E25-42C5-B001-9ACCB905F256",
        "active": True,
        "organization": {},
        "practitioner": {},
        "identifier": [{"system": sentara_avmed.US_NPI_SYSTEM, "value": "8894550205"}],
    }
    _, invalid_row = importer.parse_fhir_resource(sentara_avmed.SOURCE_ID, invalid_role_by_field, run_id="run-sentara")
    assert invalid_row["npi"] is None
    assert invalid_row["identifiers"] == [{"system": sentara_avmed.NON_NPI_IDENTIFIER_SYSTEM, "value": "8894550205"}]

    valid_role_by_field = {
        "resourceType": "PractitionerRole",
        "id": "5827CA78-9A9A-46ED-8962-31B8B4527DD4",
        "active": True,
        "practitioner": {"reference": "Practitioner/B162B1A3-53AF-4014-AF33-457A5ECAD3A5"},
        "identifier": [{"system": sentara_avmed.US_NPI_SYSTEM, "value": "1447719141"}],
    }
    _, valid_row = importer.parse_fhir_resource(sentara_avmed.SOURCE_ID, valid_role_by_field, run_id="run-sentara")
    assert valid_row["npi"] == 1447719141
    assert valid_row["identifiers"] == [{"system": sentara_avmed.US_NPI_SYSTEM, "value": "1447719141"}]

    _, other_row = importer.parse_fhir_resource("pdfhir_other", invalid_role_by_field, run_id="run-other")
    assert other_row["npi"] == 8894550205


def _closure_stored_rows_by_type() -> dict[str, list[dict]]:
    return {
        "Organization": [{"resource_id": "4C6ED4D9-4CED-4243-8E20-B348E81B827C"}],
        "InsurancePlan": [
            {
                "resource_id": "PLAN-1",
                "name": "Medicare_Circle",
                "owned_by_ref": "Organization/1D2B6C6C-2605-4060-A940-CA0BF6ACF944",
                "administered_by_ref": "Organization/1D2B6C6C-2605-4060-A940-CA0BF6ACF944",
                "network_refs": ["Organization/DCBCBFFE-7820-4389-8832-15BDE827B424"],
            },
            {
                "resource_id": "PLAN-2",
                "name": "PPO",
                "owned_by_ref": "Organization/1D2B6C6C-2605-4060-A940-CA0BF6ACF944",
                "administered_by_ref": "Organization/1D2B6C6C-2605-4060-A940-CA0BF6ACF944",
                "network_refs": ["Organization/D492AC63-4950-4FFB-90E2-3985AF22D50D"],
            },
        ],
    }


async def _fake_sentara_org_fetch(_source_record, url, *, timeout):
    assert timeout == 90
    if url.endswith("/Organization/D492AC63-4950-4FFB-90E2-3985AF22D50D"):
        return (
            200,
            {
                "resourceType": "Organization",
                "id": "D492AC63-4950-4FFB-90E2-3985AF22D50D",
                "active": True,
                "name": "Sentara PPO Network",
                "type": [{"coding": [{"code": "ntwk", "display": "Network", "system": sentara_avmed.ORG_TYPE_SYSTEM}]}],
            },
            None,
            5,
        )
    return 404, {"message": "Organization not found"}, None, 5


@pytest.mark.asyncio
async def test_sentara_avmed_close_references_resolves_insurance_plan_networks_and_payer(monkeypatch):
    """Post-scan closure resolves missing InsurancePlan network and payer Organizations."""
    from process import provider_directory_uhc_scan as uhc_scan

    carrier_source = _sentara_source(monkeypatch)
    carrier_source["_endpoint_dataset_id"] = "dataset-sentara-1"
    monkeypatch.setattr(importer, "is_source_storage_required", lambda: True)
    stored_by_type = _closure_stored_rows_by_type()

    async def fake_stored_rows(_directory, _dataset_id, resource_type):
        for stored_record in stored_by_type.get(resource_type, ()):
            yield stored_record

    monkeypatch.setattr(uhc_scan, "_stored_rows", fake_stored_rows)
    monkeypatch.setattr(importer, "_fetch_source_json", _fake_sentara_org_fetch)

    persisted_rows: list[dict] = []

    async def fake_persist(model, rows):
        assert model is importer.ProviderDirectoryOrganization
        persisted_rows.extend(rows)
        return len(rows)

    diagnostics_by_type = {
        "Organization": {"complete": True, "error": None},
        "InsurancePlan": {"complete": True, "error": None},
    }
    count_by_type = {"Organization": 1, "InsurancePlan": 2}

    await uhc_scan.close_references(
        importer, carrier_source, fake_persist, diagnostics_by_type, count_by_type, timeout=90, run_id="run-sentara"
    )

    assert diagnostics_by_type["Organization"]["error"] is None
    assert diagnostics_by_type["Organization"]["sentara_avmed_organizations"] == {
        "resolved_network_ids": [
            "D492AC63-4950-4FFB-90E2-3985AF22D50D",
            "DCBCBFFE-7820-4389-8832-15BDE827B424",
        ],
        "resolved_payer_ids": ["1D2B6C6C-2605-4060-A940-CA0BF6ACF944"],
        "fetched_network_ids": ["D492AC63-4950-4FFB-90E2-3985AF22D50D"],
        "synthesized_network_ids": ["DCBCBFFE-7820-4389-8832-15BDE827B424"],
        "fetched_payer_ids": [],
        "synthesized_payer_ids": ["1D2B6C6C-2605-4060-A940-CA0BF6ACF944"],
        "rows_written": 3,
    }
    assert count_by_type["Organization"] == 4
    by_id = {org_record["resource_id"]: org_record for org_record in persisted_rows}
    assert by_id["1D2B6C6C-2605-4060-A940-CA0BF6ACF944"]["name"] == sentara_avmed.PAYER_ORGANIZATION_NAME
    assert by_id["DCBCBFFE-7820-4389-8832-15BDE827B424"]["name"] == "Medicare_Circle"
    assert (
        by_id["DCBCBFFE-7820-4389-8832-15BDE827B424"]["part_of_ref"]
        == "Organization/1D2B6C6C-2605-4060-A940-CA0BF6ACF944"
    )
    assert by_id["D492AC63-4950-4FFB-90E2-3985AF22D50D"]["name"] == "Sentara PPO Network"


@pytest.mark.asyncio
async def test_sentara_avmed_close_references_keeps_networks_of_nameless_plans(monkeypatch):
    from process import provider_directory_uhc_scan as uhc_scan

    carrier_source = _sentara_source(monkeypatch)
    carrier_source["_endpoint_dataset_id"] = "dataset-sentara-3"
    monkeypatch.setattr(importer, "is_source_storage_required", lambda: True)

    async def fake_stored_rows(_directory, _dataset_id, resource_type):
        if resource_type == "InsurancePlan":
            yield {"resource_id": "PLAN-1", "network_refs": ["Organization/NAMELESS-NETWORK"]}

    monkeypatch.setattr(uhc_scan, "_stored_rows", fake_stored_rows)
    monkeypatch.setattr(importer, "_fetch_source_json", _fake_sentara_org_fetch)
    persisted_rows: list[dict] = []

    async def fake_persist(_model, rows):
        persisted_rows.extend(rows)
        return len(rows)

    diagnostics_by_type = {
        "Organization": {"complete": True, "error": None},
        "InsurancePlan": {"complete": True, "error": None},
    }
    count_by_type = {"Organization": 0, "InsurancePlan": 1}

    await uhc_scan.close_references(
        importer, carrier_source, fake_persist, diagnostics_by_type, count_by_type, timeout=90, run_id="run-sentara"
    )
    assert diagnostics_by_type["Organization"]["error"] is None
    assert [(org_record["resource_id"], org_record["name"]) for org_record in persisted_rows] == [
        ("NAMELESS-NETWORK", f"{sentara_avmed.PAYER_ORGANIZATION_NAME} network NAMELESS-NETWORK")
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "fetch_result",
    [(502, None, None, 10), (404, {"statusCode": 404, "message": "Resource not found"}, None, 10)],
)
async def test_sentara_avmed_close_references_fails_closed_on_unconfirmed_fetch(monkeypatch, fetch_result):
    from process import provider_directory_uhc_scan as uhc_scan

    carrier_source = _sentara_source(monkeypatch)
    carrier_source["_endpoint_dataset_id"] = "dataset-sentara-2"
    monkeypatch.setattr(importer, "is_source_storage_required", lambda: True)

    async def fake_stored_rows(_directory, _dataset_id, resource_type):
        if resource_type == "Organization":
            yield {"resource_id": "4C6ED4D9-4CED-4243-8E20-B348E81B827C"}
        elif resource_type == "InsurancePlan":
            yield {
                "resource_id": "PLAN-1",
                "name": "Medicare_Circle",
                "network_refs": ["Organization/DCBCBFFE-7820-4389-8832-15BDE827B424"],
            }

    monkeypatch.setattr(uhc_scan, "_stored_rows", fake_stored_rows)
    monkeypatch.setattr(importer, "_fetch_source_json", AsyncMock(return_value=fetch_result))

    persist = AsyncMock()
    diagnostics_by_type = {
        "Organization": {"complete": True, "error": None},
        "InsurancePlan": {"complete": True, "error": None},
    }
    count_by_type = {"Organization": 1, "InsurancePlan": 1}

    await uhc_scan.close_references(
        importer, carrier_source, persist, diagnostics_by_type, count_by_type, timeout=90, run_id="run-sentara"
    )
    assert (
        diagnostics_by_type["Organization"]["error"]
        == f"{sentara_avmed.ORGANIZATION_FETCH_FAILED_ERROR}:DCBCBFFE-7820-4389-8832-15BDE827B424"
    )
    persist.assert_not_awaited()


def test_sentara_avmed_alias_base_is_not_a_separate_source():
    """AvMed's documented alias serves the same backend, so only the canonical base is registered."""
    assert not sentara_avmed.is_api_base(sentara_avmed.AVMED_ALIAS_API_BASE)
    catalog_bases = {item.get("canonical_base") for item in provider_directory_source_catalog()["items"]}
    assert sentara_avmed.API_BASE in catalog_bases
    assert sentara_avmed.AVMED_ALIAS_API_BASE not in catalog_bases


def test_sentara_avmed_source_proxy_rules(monkeypatch):
    carrier_source = _sentara_source(monkeypatch)
    assert source_proxy._source_request_headers(importer, sentara_avmed.API_BASE) == sentara_avmed.request_headers()
    cont_url = f"{sentara_avmed.API_BASE}/PractitionerRole?_count=1000&page=2"
    start_url = f"{sentara_avmed.API_BASE}/PractitionerRole?_count=1000"
    assert source_proxy._is_proxy_403_block(importer, sentara_avmed.API_BASE, cont_url) is True
    assert source_proxy._is_proxy_403_block(importer, sentara_avmed.API_BASE, start_url) is False
    kind, boundary = source_proxy._proxy_deferral(
        importer, carrier_source, sentara_avmed.API_BASE, cont_url, (429, {}, None, 10)
    )
    assert kind == "rate_limit"
    assert boundary is not None

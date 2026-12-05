# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""UCare public FHIR Provider Directory tests."""

from __future__ import annotations

import copy
import ssl
from urllib.parse import urlsplit

import pytest
from aiohttp import web

from api.provider_directory_sources import provider_directory_source_catalog
from process import provider_directory_rooted_graph_references as rooted_refs
from process import provider_directory_ucare as ucare
from process import provider_directory_uhc_scan as uhc_scan
from tests.test_process_provider_directory_fhir_unit import importer

_SYNTHETIC_NEXT = (
    f"{ucare.API_BASE}/Location?_count=100&_after=1700000000000%20synthetic%2Bcursor%2Fvalue%3D&_offset=100"
)


def _ucare_source(monkeypatch) -> dict:
    monkeypatch.setattr(importer, "_remote_supplemental_catalogs", lambda **_kwargs: ([], {}))
    seed_rows, _metrics = importer._seed_rows_from_supplemental_catalogs(source_query="UCare")
    assert len(seed_rows) == 1
    return importer._source_row_from_seed(seed_rows[0])


def _complete_diagnostics() -> dict[str, dict]:
    return {
        resource_type: {
            "status": "complete",
            "complete": True,
            "acquired": True,
            "error": None,
            "bounded": False,
        }
        for resource_type in ("Organization", "PractitionerRole", "Practitioner", "Location", "OrganizationAffiliation")
    }


def _patch_closure_runtime(monkeypatch, stored_by_type, fetch_handler) -> dict[type, list[dict]]:
    persisted_by_model: dict[type, list[dict]] = {}

    async def fake_stored_rows(_directory, _dataset_id, resource_type):
        for stored_row in stored_by_type.get(resource_type, ()):
            yield stored_row

    async def fake_persist(model, resource_rows):
        persisted_by_model.setdefault(model, []).extend(resource_rows)
        return len(resource_rows)

    monkeypatch.setattr(uhc_scan, "_stored_rows", fake_stored_rows)
    monkeypatch.setattr(importer, "_fetch_source_json", fetch_handler)
    monkeypatch.setattr(importer, "is_source_storage_required", lambda: True)
    monkeypatch.setattr(importer, "_is_resource_diagnostic_acquisition_complete", lambda _diag: True)
    return persisted_by_model, fake_persist


def test_ucare_seed_identity_same_collection_contract_and_catalog_entry(monkeypatch):
    """Verify UCare catalog identity, R8 profile, pacing, and 1upHealth checkpoint contract."""
    carrier_source = _ucare_source(monkeypatch)
    catalog_entry = next(
        catalog_item
        for catalog_item in provider_directory_source_catalog()["items"]
        if catalog_item["entry_id"] == ucare.ENTRY_ID
    )

    assert carrier_source["source_id"] == ucare.SOURCE_ID
    assert catalog_entry["source_ids"] == [ucare.SOURCE_ID]
    assert carrier_source["plan_name"] is None
    assert carrier_source["canonical_api_base"] == ucare.API_BASE
    assert catalog_entry["canonical_base"] == ucare.API_BASE
    assert catalog_entry["runnable"] is True
    assert catalog_entry["profile_enabled"] is True
    assert set(catalog_entry["resources"]) == set(ucare.RESOURCES)
    assert importer._resource_acquisition_blocked_reason(carrier_source) is None
    assert importer._is_source_bulk_export_requested(carrier_source, False) is False
    assert importer._source_resource_fetch_order(carrier_source, catalog_entry["resources"]) == list(ucare.RESOURCES)
    assert importer._expected_nonempty_resource_types(carrier_source) == set(ucare.EXPECTED_NONEMPTY_RESOURCES)
    assert importer._source_request_interval_seconds(carrier_source) == ucare.REQUEST_INTERVAL_SECONDS
    assert importer._source_resource_scan_concurrency(carrier_source) == ucare.RESOURCE_SCAN_CONCURRENCY
    assert importer.source_selection.full_refresh_page_counts(importer)[ucare.API_BASE] == ucare.PAGE_COUNT

    scope = importer._pagination_checkpoint_scope_identity(carrier_source, [ucare.SOURCE_ID])
    assert scope is not None and scope[0] == ucare.API_BASE
    changed = copy.deepcopy(carrier_source)
    changed["metadata_json"].pop("provider_directory_pagination_same_collection")
    assert importer._pagination_checkpoint_scope_identity(changed, [ucare.SOURCE_ID]) != scope
    assert importer._source_contract_metadata_keys(
        carrier_source["metadata_json"], artifact=True
    ) != importer._source_contract_metadata_keys(changed["metadata_json"], artifact=True)

    for resource in ucare.RESOURCES:
        assert (
            importer._resource_start_url(carrier_source, resource, page_count=1000)
            == f"{ucare.API_BASE}/{resource}?_count=100"
        )
        assert importer.source_selection.resource_timeout_mins(importer)[(ucare.API_BASE, resource)] == 60


def test_ucare_same_collection_cursor_accepts_opaque_bytes_and_blocks_cross_paths(monkeypatch):
    """Preserve byte-exact 1upHealth _after/_offset cursors and block path escapes."""
    carrier_source = _ucare_source(monkeypatch)
    start_url = f"{ucare.API_BASE}/Location?_count=100"
    assert importer._resolved_fhir_next_url(carrier_source, start_url, _SYNTHETIC_NEXT) == _SYNTHETIC_NEXT

    for bad_path in ("/r4/public/Practitioner", "/r4/Location", "/Patient"):
        with pytest.raises(ValueError, match="untrusted_pagination_link"):
            importer._resolved_fhir_next_url(
                carrier_source,
                start_url,
                f"https://api.ucarefhir.com{bad_path}?_after=synthetic",
            )


@pytest.mark.asyncio
async def test_ucare_verified_session_preserves_query_bytes_and_refuses_redirects(monkeypatch):
    """Send byte-exact issued 1upHealth cursors on verified TLS session without redirects."""
    observed_paths: list[str] = []

    async def observe(request):
        observed_paths.append(request.raw_path)
        if "redirect" in request.query:
            return web.Response(status=302, headers={"Location": "/r4/Location"})
        return web.json_response({"resourceType": "Bundle", "type": "searchset", "total": 0})

    application = web.Application()
    application.router.add_get("/{path:.*}", observe)
    runner = web.AppRunner(application)
    await runner.setup()
    try:
        site = web.TCPSite(runner, "127.0.0.1", 0)
        await site.start()
        port = site._server.sockets[0].getsockname()[1]
        carrier_source = _ucare_source(monkeypatch)
        request_url = _SYNTHETIC_NEXT.replace("https://api.ucarefhir.com", f"http://127.0.0.1:{port}")
        monkeypatch.setattr(importer, "_credential_spec_for_source", lambda _source: {})
        async with importer._source_http_session_scope(force=True, require_verified_tls=True):
            session = importer._SOURCE_HTTP_SESSION.get()
            assert session.connector._ssl.check_hostname is True
            assert session.connector._ssl.verify_mode == ssl.CERT_REQUIRED
            response = await importer._fetch_source_json_unpaced(carrier_source, request_url, timeout=5)
            redirected = await importer._fetch_source_json_unpaced(
                carrier_source, request_url + "&redirect=1", timeout=5
            )
        assert response[0] == 200 and response[2] is None
        parsed = urlsplit(request_url)
        assert observed_paths == [parsed.path + "?" + parsed.query, parsed.path + "?" + parsed.query + "&redirect=1"]
        assert redirected[0] == 302
    finally:
        await runner.cleanup()


def test_ucare_practitioner_role_display_network_normalization():
    """Normalize display-only PractitionerRole network extensions into deterministic Organization refs."""
    ucare._OBSERVED_NETWORK_NAME_BY_ID.clear()
    connect_id = ucare.canonical_network_id("2026 Connect")
    fairview_id = ucare.canonical_network_id("2026 Individual & Family Plans with M Health Fairview")
    assert len(connect_id) <= 64 and len(fairview_id) <= 64 and connect_id != fairview_id

    role_by_field = {
        "resourceType": "PractitionerRole",
        "id": "syn-role-1",
        "active": True,
        "practitioner": {"reference": "Practitioner/syn-prac-1"},
        "organization": {"reference": "Organization/syn-org-1"},
        "location": [{"reference": "Location/syn-loc-1"}],
        "extension": [
            {"url": ucare.PLANNET_NETWORK_REFERENCE_URL, "valueReference": {"display": "2026  Connect"}},
            {"url": ucare.PLANNET_NETWORK_REFERENCE_URL, "valueReference": {"display": "2026 Connect"}},
            {
                "url": ucare.PLANNET_NETWORK_REFERENCE_URL,
                "valueReference": {"display": "2026 Individual & Family Plans with M Health Fairview"},
            },
            {
                "url": "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/newpatients",
                "extension": [
                    {
                        "url": "acceptingPatients",
                        "valueCodeableConcept": {
                            "coding": [
                                {
                                    "code": "newpt",
                                    "system": "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/AcceptingPatientsCS",
                                }
                            ]
                        },
                    }
                ],
            },
        ],
    }
    role_copy_by_field = copy.deepcopy(role_by_field)
    normalized_role, _ = ucare.normalize_resource_and_url(ucare.SOURCE_ID, role_by_field, None)
    assert role_by_field == role_copy_by_field
    assert rooted_refs.provider_directory_rooted_graph_resource_references(normalized_role)

    _, parsed_role = importer.parse_fhir_resource(ucare.SOURCE_ID, role_by_field, run_id="run-ucare")
    assert parsed_role["network_refs"] == [f"Organization/{connect_id}", f"Organization/{fairview_id}"]
    assert parsed_role["accepting_patients"] == [{"code": "newpt"}]
    assert ucare._OBSERVED_NETWORK_NAME_BY_ID[connect_id] == "2026 Connect"

    other_role, _ = ucare.normalize_resource_and_url("pdfhir_other", role_by_field, None)
    assert other_role == role_by_field


def test_ucare_organization_affiliation_display_network_normalization():
    """Normalize display-only OrganizationAffiliation network entries into canonical Organization refs."""
    ucare._OBSERVED_NETWORK_NAME_BY_ID.clear()
    connect_id = ucare.canonical_network_id("2026 Connect")
    state_id = ucare.canonical_network_id("State and Public Programs")
    affiliation_by_field = {
        "resourceType": "OrganizationAffiliation",
        "id": "syn-oa-1",
        "active": True,
        "organization": {"display": "Example Hospital System"},
        "participatingOrganization": {"reference": "Organization/syn-org-1"},
        "location": [{"reference": "Location/syn-loc-1"}],
        "network": [
            {"display": "2026 Connect"},
            {"display": "State and Public Programs"},
            {"display": "2026 Connect"},
        ],
    }
    normalized_oa, _ = ucare.normalize_resource_and_url(ucare.SOURCE_ID, affiliation_by_field, None)
    assert rooted_refs.provider_directory_rooted_graph_resource_references(normalized_oa)
    _, parsed_oa = importer.parse_fhir_resource(ucare.SOURCE_ID, affiliation_by_field, run_id="run-ucare")
    assert parsed_oa["network_refs"] == [f"Organization/{connect_id}", f"Organization/{state_id}"]
    assert parsed_oa["organization_ref"] is None
    assert parsed_oa["participating_organization_ref"] == "Organization/syn-org-1"


async def _ucare_closure_fetch(fetched_urls, _source_record, url, *, timeout):
    del timeout
    fetched_urls.append(url)
    if url == f"{ucare.API_BASE}/Location/syn-loc-missing":
        return (
            200,
            {
                "resourceType": "Location",
                "id": "syn-loc-missing",
                "status": "active",
                "name": "Example Missing Clinic",
                "address": {"line": ["100 Main St"], "city": "Minneapolis", "state": "MN", "postalCode": "55401"},
            },
            None,
            10,
        )
    if url == f"{ucare.API_BASE}/Location/syn-loc-404":
        return 404, {"resourceType": "OperationOutcome"}, None, 10
    if url == f"{ucare.API_BASE}/OrganizationAffiliation/syn-oa-1":
        return (
            200,
            {
                "resourceType": "OrganizationAffiliation",
                "id": "syn-oa-1",
                "network": [{"display": "2025 Minnesota Senior Health Options (MSHO)"}],
            },
            None,
            10,
        )
    raise AssertionError(f"Unexpected remote fetch URL: {url}")


def _closure_stored_rows(connect_id: str, msho_id: str) -> dict[str, list[dict]]:
    return {
        "Organization": [{"resource_id": "syn-org-1"}],
        "Practitioner": [{"resource_id": "syn-prac-1"}],
        "Location": [{"resource_id": "syn-loc-1"}],
        "PractitionerRole": [
            {
                "resource_id": "syn-role-1",
                "practitioner_ref": "Practitioner/syn-prac-1",
                "organization_ref": "Organization/syn-org-1",
                "location_refs": ["Location/syn-loc-1", "Location/syn-loc-missing", "Location/syn-loc-404"],
                "network_refs": [f"Organization/{connect_id}"],
            }
        ],
        "OrganizationAffiliation": [
            {
                "resource_id": "syn-oa-1",
                "participating_organization_ref": "Organization/syn-org-1",
                "location_refs": ["Location/syn-loc-missing"],
                "network_refs": [f"Organization/{msho_id}"],
            }
        ],
    }


@pytest.mark.asyncio
async def test_ucare_close_references_fetches_missing_locations_and_closes_networks(monkeypatch):
    """Close missing remote Locations via direct GET and persist canonical payer + network Organizations."""
    ucare._OBSERVED_NETWORK_NAME_BY_ID.clear()
    carrier_source = _ucare_source(monkeypatch)
    carrier_source["_endpoint_dataset_id"] = "dataset-ucare-1"

    connect_id = ucare.canonical_network_id("2026 Connect")
    msho_id = ucare.canonical_network_id("2025 Minnesota Senior Health Options (MSHO)")
    ucare._OBSERVED_NETWORK_NAME_BY_ID[connect_id] = "2026 Connect"
    stored_by_type = _closure_stored_rows(connect_id, msho_id)
    fetched_urls: list[str] = []

    async def fake_fetch(source_record, url, *, timeout):
        return await _ucare_closure_fetch(fetched_urls, source_record, url, timeout=timeout)

    persisted_by_model, fake_persist = _patch_closure_runtime(monkeypatch, stored_by_type, fake_fetch)
    diagnostics_by_type = _complete_diagnostics()
    count_by_type = {resource_type: len(resource_rows) for resource_type, resource_rows in stored_by_type.items()}

    await uhc_scan.close_references(
        importer, carrier_source, fake_persist, diagnostics_by_type, count_by_type, timeout=60, run_id="run-ucare-1"
    )

    assert not any(url.startswith(f"{ucare.API_BASE}/Organization/ucare-") for url in fetched_urls)
    assert diagnostics_by_type["Location"]["error"] is None
    assert diagnostics_by_type["Location"]["ucare_reference_closure"] == {"fetched": 1, "missing": 1, "failed": 0}
    assert count_by_type["Location"] == 2
    assert [loc_row["resource_id"] for loc_row in persisted_by_model[importer.ProviderDirectoryLocation]] == [
        "syn-loc-missing"
    ]

    assert diagnostics_by_type["Organization"]["error"] is None
    org_by_id = {
        org_row["resource_id"]: org_row for org_row in persisted_by_model[importer.ProviderDirectoryOrganization]
    }
    assert set(org_by_id) == {ucare.PAYER_ORGANIZATION_ID, connect_id, msho_id}
    assert org_by_id[ucare.PAYER_ORGANIZATION_ID]["name"] == "UCare"
    assert org_by_id[connect_id]["name"] == "2026 Connect"
    assert org_by_id[connect_id]["part_of_ref"] == ucare.PAYER_ORGANIZATION_REF
    assert org_by_id[msho_id]["name"] == "2025 Minnesota Senior Health Options (MSHO)"
    assert count_by_type["Organization"] == 4


@pytest.mark.asyncio
async def test_ucare_close_references_fails_closed_on_transport_error(monkeypatch):
    """Fail closed when direct-GET remote target closure fails with a transport error."""
    ucare._OBSERVED_NETWORK_NAME_BY_ID.clear()
    carrier_source = _ucare_source(monkeypatch)
    carrier_source["_endpoint_dataset_id"] = "dataset-ucare-2"
    stored_by_type = {
        "Organization": [{"resource_id": "syn-org-1"}],
        "Practitioner": [{"resource_id": "syn-prac-1"}],
        "Location": [],
        "PractitionerRole": [
            {
                "resource_id": "syn-role-1",
                "practitioner_ref": "Practitioner/syn-prac-1",
                "organization_ref": "Organization/syn-org-1",
                "location_refs": ["Location/syn-loc-err"],
                "network_refs": [],
            }
        ],
        "OrganizationAffiliation": [],
    }

    async def fake_fetch(_source_record, _url, *, timeout):
        del timeout
        return 503, None, "http_503", 10

    _persisted_by_model, fake_persist = _patch_closure_runtime(monkeypatch, stored_by_type, fake_fetch)
    monkeypatch.setattr(uhc_scan, "RETRY_ROUNDS", 0)
    diagnostics_by_type = _complete_diagnostics()
    count_by_type = {resource_type: len(resource_rows) for resource_type, resource_rows in stored_by_type.items()}

    await uhc_scan.close_references(
        importer, carrier_source, fake_persist, diagnostics_by_type, count_by_type, timeout=60, run_id="run-ucare-2"
    )
    assert diagnostics_by_type["Location"]["error"] == ucare.CLOSURE_FETCH_FAILED_ERROR


@pytest.mark.asyncio
async def test_ucare_close_references_crash_resume_404_uses_fallback_name(monkeypatch):
    """Fall back to readable slug label when a crash-resume sample role returns 404."""
    ucare._OBSERVED_NETWORK_NAME_BY_ID.clear()
    carrier_source = _ucare_source(monkeypatch)
    carrier_source["_endpoint_dataset_id"] = "dataset-ucare-3"
    net_id = ucare.canonical_network_id("2026 AEP State and Public Programs")
    stored_by_type = {
        "Organization": [],
        "Practitioner": [],
        "Location": [],
        "PractitionerRole": [{"resource_id": "syn-role-gone", "network_refs": [f"Organization/{net_id}"]}],
        "OrganizationAffiliation": [],
    }

    async def fake_fetch(_source_record, _url, *, timeout):
        del timeout
        return 404, {"resourceType": "OperationOutcome"}, None, 10

    persisted_by_model, fake_persist = _patch_closure_runtime(monkeypatch, stored_by_type, fake_fetch)
    diagnostics_by_type = _complete_diagnostics()
    count_by_type = {resource_type: len(resource_rows) for resource_type, resource_rows in stored_by_type.items()}

    await uhc_scan.close_references(
        importer, carrier_source, fake_persist, diagnostics_by_type, count_by_type, timeout=60, run_id="run-ucare-3"
    )
    assert diagnostics_by_type["Organization"]["error"] is None
    org_by_id = {
        org_row["resource_id"]: org_row for org_row in persisted_by_model[importer.ProviderDirectoryOrganization]
    }
    assert org_by_id[net_id]["name"] == "2026 AEP State And Public Programs"


def test_ucare_edge_case_normalization_and_network_id_helpers():
    """Cover non-matching ids, empty displays, already-referenced networks, and non-list fields."""
    with pytest.raises(ValueError, match="empty_ucare_network_display_name"):
        ucare.canonical_network_id("   ")
    assert ucare.fallback_network_name_from_id("custom-org-id") == "custom-org-id"

    role_by_field = {
        "resourceType": "PractitionerRole",
        "id": "syn-role-ref",
        "extension": [
            "ignored-non-dict",
            {"url": ucare.PLANNET_NETWORK_REFERENCE_URL, "valueReference": {"reference": "Organization/existing-net"}},
            {"url": ucare.PLANNET_NETWORK_REFERENCE_URL, "valueReference": {"display": "   "}},
        ],
    }
    assert ucare.normalize_resource_and_url(ucare.SOURCE_ID, role_by_field, None)[0] is role_by_field
    empty_role_by_field = {"resourceType": "PractitionerRole", "id": "syn-role-no-ext"}
    assert ucare.normalize_resource_and_url(ucare.SOURCE_ID, empty_role_by_field, None)[0] is empty_role_by_field

    oa_by_field = {
        "resourceType": "OrganizationAffiliation",
        "id": "syn-oa-ref",
        "network": ["ignored-non-dict", {"reference": "Organization/existing-net"}],
    }
    assert ucare.normalize_resource_and_url(ucare.SOURCE_ID, oa_by_field, None)[0] is oa_by_field
    empty_oa_by_field = {"resourceType": "OrganizationAffiliation", "id": "syn-oa-no-net"}
    assert ucare.normalize_resource_and_url(ucare.SOURCE_ID, empty_oa_by_field, None)[0] is empty_oa_by_field
    org_by_field = {"resourceType": "Organization", "id": "syn-org-pass"}
    assert ucare.normalize_resource_and_url(ucare.SOURCE_ID, org_by_field, None)[0] is org_by_field


@pytest.mark.asyncio
async def test_ucare_close_references_early_guards(monkeypatch):
    """Verify non-UCare, storage-optional, incomplete-scan, and missing-dataset guards."""
    carrier_source = _ucare_source(monkeypatch)
    count_by_type = {"Organization": 0, "Location": 0}

    async def noop_persist(_model, resource_rows):
        return len(resource_rows)

    monkeypatch.setattr(importer, "is_source_storage_required", lambda: True)
    monkeypatch.setattr(importer, "_is_resource_diagnostic_acquisition_complete", lambda _diag: True)
    missing_ds_by_type = _complete_diagnostics()
    await ucare.close_references(
        importer, carrier_source, noop_persist, missing_ds_by_type, count_by_type, timeout=60, run_id="run-g1"
    )
    assert missing_ds_by_type["Organization"]["error"] == ucare.CLOSURE_STORAGE_ERROR

    monkeypatch.setattr(importer, "is_source_storage_required", lambda: False)
    clean_by_type = _complete_diagnostics()
    await ucare.close_references(
        importer, carrier_source, noop_persist, clean_by_type, count_by_type, timeout=60, run_id="run-g2"
    )
    assert clean_by_type["Organization"]["error"] is None
    await ucare.close_references(
        importer,
        {"api_base": "https://other.example/r4"},
        noop_persist,
        clean_by_type,
        count_by_type,
        timeout=60,
        run_id=None,
    )


@pytest.mark.asyncio
async def test_ucare_close_references_role_display_recovery_and_fetch_error(monkeypatch):
    """Recover display names from PractitionerRole GET on resume and fail closed on 503."""
    ucare._OBSERVED_NETWORK_NAME_BY_ID.clear()
    carrier_source = _ucare_source(monkeypatch)
    carrier_source["_endpoint_dataset_id"] = "dataset-ucare-rec"
    net_ok_id = ucare.canonical_network_id("2026 AEP EssentiaCare")
    net_err_id = ucare.canonical_network_id("2026 Connect + Medicare")
    stored_by_type = {
        "Organization": [],
        "Practitioner": [],
        "Location": [],
        "PractitionerRole": [
            {"resource_id": "syn-role-ok", "network_refs": [f"Organization/{net_ok_id}"]},
            {"resource_id": "syn-role-err", "network_refs": [f"Organization/{net_err_id}"]},
        ],
        "OrganizationAffiliation": [],
    }

    async def fake_fetch(_source_record, url, *, timeout):
        del timeout
        if url.endswith("/PractitionerRole/syn-role-ok"):
            return (
                200,
                {
                    "resourceType": "PractitionerRole",
                    "id": "syn-role-ok",
                    "extension": [
                        "non-dict",
                        {
                            "url": ucare.PLANNET_NETWORK_REFERENCE_URL,
                            "valueReference": {"display": "2026 AEP EssentiaCare"},
                        },
                    ],
                },
                None,
                10,
            )
        return 503, None, "http_503", 10

    _persisted_by_model, fake_persist = _patch_closure_runtime(monkeypatch, stored_by_type, fake_fetch)
    rec_by_type = _complete_diagnostics()
    count_by_type = {"Organization": 0, "Location": 0}
    await ucare.close_references(
        importer, carrier_source, fake_persist, rec_by_type, count_by_type, timeout=60, run_id="run-rec"
    )
    assert ucare._OBSERVED_NETWORK_NAME_BY_ID[net_ok_id] == "2026 AEP EssentiaCare"
    assert rec_by_type["Organization"]["error"] == f"{ucare.NETWORK_DISPLAY_FETCH_FAILED_ERROR}:{net_err_id}"

# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""SummaCare public FHIR Provider Directory unit tests."""

from __future__ import annotations

from unittest.mock import AsyncMock

import pytest

from api.provider_directory_sources import provider_directory_source_catalog
from process import provider_directory_compact_v2 as compact_v2
from process import provider_directory_source_proxy as source_proxy
from process import provider_directory_summacare as summacare
from tests.test_process_provider_directory_fhir_unit import importer


def _summacare_source(monkeypatch) -> dict:
    monkeypatch.setattr(importer, "_remote_supplemental_catalogs", lambda **_kwargs: ([], {}))
    seeded_entries, _metrics = importer._seed_rows_from_supplemental_catalogs(source_query="SummaCare")
    assert len(seeded_entries) == 1
    return importer._source_row_from_seed(seeded_entries[0])


def test_summacare_seed_identity_pagination_and_catalog_entry(monkeypatch):
    """Verify SummaCare identity, A7 resource profile, probe opt-in, and pagination registration."""
    carrier_source = _summacare_source(monkeypatch)
    catalog_entry = next(
        catalog_item
        for catalog_item in provider_directory_source_catalog()["items"]
        if catalog_item["entry_id"] == summacare.ENTRY_ID
    )

    assert carrier_source["source_id"] == summacare.SOURCE_ID
    assert catalog_entry["source_ids"] == [summacare.SOURCE_ID]
    assert carrier_source["plan_name"] is None
    assert carrier_source["canonical_api_base"] == summacare.API_BASE
    assert catalog_entry["canonical_base"] == summacare.API_BASE
    assert catalog_entry["runnable"] is True
    assert catalog_entry["profile_enabled"] is True
    assert catalog_entry["resource_profile"] == "A7"
    assert set(catalog_entry["resources"]) == set(summacare.RESOURCES)
    assert "Endpoint" not in catalog_entry["resources"]
    assert importer._initial_resource_import_source_decision(carrier_source, list(summacare.RESOURCES)) is None
    assert importer._source_resource_fetch_order(carrier_source, catalog_entry["resources"]) == list(
        summacare.RESOURCES
    )
    assert importer._expected_nonempty_resource_types(carrier_source) == set(summacare.EXPECTED_NONEMPTY_RESOURCES)
    assert importer._source_request_interval_seconds(carrier_source) == summacare.REQUEST_INTERVAL_SECONDS
    assert importer._source_resource_scan_concurrency(carrier_source) == summacare.RESOURCE_SCAN_CONCURRENCY
    assert importer._source_metadata(carrier_source)["provider_directory_probe_resource"] == summacare.PROBE_RESOURCE
    assert "provider_directory_confirmed_metadata_url" not in importer._source_metadata(carrier_source)
    assert importer.source_selection.full_refresh_page_counts(importer)[summacare.API_BASE] == summacare.PAGE_COUNT
    assert summacare.API_BASE in importer.FHIR_SYNTHETIC_ROW_OFFSET_PAGINATION_BASES
    assert summacare.API_BASE in importer.PAGINATION_CHECKPOINT_API_BASES
    assert summacare.API_BASE in importer.REST_PAGE_PREFETCH_DETERMINISTIC_API_BASES
    assert importer.source_selection.requires_verified_session(importer, carrier_source)
    assert importer.source_selection._uses_gzip_source_transport(importer, carrier_source)
    assert (
        importer._pagination_checkpoint_strategy_version(summacare.API_BASE, {})
        == importer.SYNTHETIC_ROW_OFFSET_PAGINATION_STRATEGY_VERSION
    )

    for resource_type in summacare.RESOURCES:
        assert (
            importer._resource_start_url(carrier_source, resource_type, page_count=1000)
            == f"{summacare.API_BASE}/{resource_type}?_count=200&_sort=_id&_offset=0"
        )
        assert (
            importer.source_selection.resource_timeout_mins(importer)[(summacare.API_BASE, resource_type)]
            == summacare.REQUEST_TIMEOUT_SECONDS
        )


@pytest.mark.asyncio
async def test_summacare_probe_skips_metadata_and_probes_organization_with_strict_accept(monkeypatch):
    """Qualification probes Organization directly with strict application/fhir+json headers."""
    carrier_source = _summacare_source(monkeypatch)
    bundle_by_field = {
        "resourceType": "Bundle",
        "type": "searchset",
        "entry": [{"resource": {"resourceType": "Organization", "id": "org-1", "name": "Example Org"}}],
    }
    captured_calls: list[tuple[str, dict[str, str], bool]] = []

    async def fake_fetch_with_options(url, *, timeout, extra_headers=None, allow_gzip=False, **_kwargs):
        captured_calls.append((url, dict(extra_headers or {}), allow_gzip))
        return 200, bundle_by_field, None, 12

    monkeypatch.setattr(importer, "_fetch_json_with_options", fake_fetch_with_options)
    probe_by_field, capability_by_field = await importer._probe_source(carrier_source, timeout=15, run_id="run-probe")

    assert probe_by_field["status"] == "valid"
    assert capability_by_field is None
    assert probe_by_field["resource_probe"]["resource_type"] == "Organization"
    assert captured_calls == [
        (
            f"{summacare.API_BASE}/Organization?_count=1&_sort=_id&_offset=0",
            {"Accept": "application/fhir+json"},
            True,
        )
    ]


def test_summacare_synthetic_row_offset_next_page_url_and_guards(monkeypatch):
    """Advance _offset by exact entry count, terminate on short pages, and reject tampered URLs."""
    carrier_source = _summacare_source(monkeypatch)
    page_zero = f"{summacare.API_BASE}/Location?_count=200&_sort=_id&_offset=0"

    assert (
        summacare.next_page_url(importer, carrier_source, page_zero, 200)
        == f"{summacare.API_BASE}/Location?_count=200&_sort=_id&_offset=200"
    )
    page_one = f"{summacare.API_BASE}/Location?_count=200&_sort=_id&_offset=200"
    assert (
        summacare.next_page_url(importer, carrier_source, page_one, 200)
        == f"{summacare.API_BASE}/Location?_count=200&_sort=_id&_offset=400"
    )
    assert summacare.next_page_url(importer, carrier_source, page_one, 199) is None
    assert summacare.next_page_url(importer, carrier_source, page_one, 0) is None

    with pytest.raises(ValueError, match="invalid synthetic row offset pagination URL"):
        summacare.next_page_url(
            importer,
            carrier_source,
            f"{summacare.API_BASE}/Endpoint?_count=200&_sort=_id&_offset=0",
            200,
        )
    with pytest.raises(ValueError, match="invalid synthetic row offset pagination URL"):
        summacare.next_page_url(
            importer,
            carrier_source,
            "http://interop.prod.ssnc-corp.cloud/api/summa/fhir/R4/Location?_count=200&_sort=_id&_offset=0",
            200,
        )
    with pytest.raises(ValueError, match="invalid synthetic row offset pagination URL"):
        summacare.next_page_url(
            importer,
            carrier_source,
            f"{summacare.API_BASE}/Location?_count=200&_offset=0",
            200,
        )

    page_entries = [{"resource": {"resourceType": "Location", "id": "loc-1"}}]
    page_identity = importer._synthetic_position_page_identity(carrier_source, page_entries)
    assert page_identity is not None
    assert page_identity[0] == ("Location/loc-1",)
    assert importer._synthetic_position_page_guard_error(page_identity, (), ()) is None
    assert (
        importer._synthetic_position_page_guard_error(page_identity, ("Location/loc-1",), ())
        == "pagination_page_repeated"
    )


def _page_org_entry(org_id: str, name: str, *, alias_list: list[str] | None = None) -> dict:
    resource_by_field: dict = {"resourceType": "Organization", "id": org_id, "active": True, "name": name}
    if alias_list is not None:
        resource_by_field["alias"] = alias_list
    return {
        "fullUrl": f"http://interop.prod.ssnc-corp.cloud/api/summa/fhir/R4/Organization/{org_id}",
        "resource": resource_by_field,
    }


def _two_page_org_bundles() -> dict[str, dict]:
    return {
        "_offset=0": {
            "resourceType": "Bundle",
            "type": "searchset",
            "link": [
                {
                    "relation": "next",
                    "url": "http://interop.prod.ssnc-corp.cloud/api/summa/fhir/R4?_getpages=abc&_getpagesoffset=2",
                }
            ],
            "entry": [
                _page_org_entry("org-1", "Example Clinic 1", alias_list=["      pharmacy"]),
                _page_org_entry("org-2", "Example Clinic 2"),
            ],
        },
        "_offset=2": {
            "resourceType": "Bundle",
            "type": "searchset",
            "entry": [_page_org_entry("org-3", "Example Clinic 3")],
        },
    }


@pytest.mark.asyncio
async def test_summacare_fetch_resource_rows_ignores_leaked_internal_next_link(monkeypatch):
    """Multi-page traversal ignores internal _getpages next links and advances row offsets cleanly."""
    carrier_source = _summacare_source(monkeypatch)
    bundles_by_marker = _two_page_org_bundles()
    requested_urls: list[str] = []

    async def fake_fetch_source_json(_source_record, url, *, timeout):
        """Return synthetic offset-keyed organization bundles for traversal testing."""
        requested_urls.append(url)
        for marker, bundle_by_field in bundles_by_marker.items():
            if marker in url:
                return 200, bundle_by_field, None, 5
        raise AssertionError(f"unexpected URL requested: {url}")

    monkeypatch.setattr(importer, "_fetch_source_json", fake_fetch_source_json)
    carrier_source["metadata_json"] = {
        **carrier_source["metadata_json"],
        "provider_directory_resource_page_count_caps": {"Organization": 2},
    }
    fetch_outcome = await importer._fetch_resource_rows(
        carrier_source,
        "Organization",
        per_resource_limit=0,
        page_limit=0,
        page_count=2,
        timeout=15,
        run_id="run-summa",
        retain_rows=True,
    )

    assert fetch_outcome is not None and fetch_outcome.complete is True and fetch_outcome.error is None
    assert fetch_outcome.rows_fetched == 3
    assert requested_urls == [
        f"{summacare.API_BASE}/Organization?_count=2&_sort=_id&_offset=0",
        f"{summacare.API_BASE}/Organization?_count=2&_sort=_id&_offset=2",
    ]
    assert [entry["resource_id"] for entry in fetch_outcome.rows] == ["org-1", "org-2", "org-3"]
    assert fetch_outcome.rows[0]["aliases"] == ["pharmacy"]
    assert fetch_outcome.rows[0]["resource_url"] == f"{summacare.API_BASE}/Organization/org-1"
    assert fetch_outcome.rows[0]["fhir_self_url"] == f"{summacare.API_BASE}/Organization/org-1"


@pytest.mark.asyncio
async def test_summacare_empty_practitioner_completes_while_empty_organization_fails_closed(monkeypatch):
    """Empty Practitioner/PractitionerRole complete cleanly, whereas empty Organization fails closed."""
    carrier_source = _summacare_source(monkeypatch)
    empty_bundle_by_field = {"resourceType": "Bundle", "type": "searchset", "total": 0}
    monkeypatch.setattr(
        importer,
        "_fetch_source_json",
        AsyncMock(return_value=(200, empty_bundle_by_field, None, 5)),
    )

    practitioner_outcome = await importer._fetch_resource_rows(
        carrier_source,
        "Practitioner",
        per_resource_limit=0,
        page_limit=0,
        page_count=200,
        timeout=15,
        run_id="run-summa",
        retain_rows=True,
    )
    role_outcome = await importer._fetch_resource_rows(
        carrier_source,
        "PractitionerRole",
        per_resource_limit=0,
        page_limit=0,
        page_count=200,
        timeout=15,
        run_id="run-summa",
        retain_rows=True,
    )
    org_outcome = await importer._fetch_resource_rows(
        carrier_source,
        "Organization",
        per_resource_limit=0,
        page_limit=0,
        page_count=200,
        timeout=15,
        run_id="run-summa",
        retain_rows=True,
    )

    assert practitioner_outcome is not None
    assert role_outcome is not None
    assert org_outcome is not None
    checked_practitioner = importer._fail_closed_on_unexpected_empty_resource(
        carrier_source, "Practitioner", practitioner_outcome
    )
    checked_role = importer._fail_closed_on_unexpected_empty_resource(carrier_source, "PractitionerRole", role_outcome)
    checked_org = importer._fail_closed_on_unexpected_empty_resource(carrier_source, "Organization", org_outcome)
    assert checked_practitioner.complete is True and checked_practitioner.error is None
    assert checked_role.complete is True and checked_role.error is None
    assert checked_org.complete is False
    assert checked_org.error == importer.EXPECTED_NONEMPTY_RESOURCE_ERROR


def test_summacare_normalization_and_compact_v2_url_prefix_and_nul_compatibility():
    """Rewritten internal URLs compress with url_restore_mask=3 and NUL values are stripped cleanly."""
    leaked_full_url = "http://interop.prod.ssnc-corp.cloud/api/summa/fhir/R4/Organization/org-npi-1"
    raw_org_by_field = {
        "resourceType": "Organization",
        "id": "org-npi-1",
        "active": True,
        "name": "Example\x00 Pharmacy",
        "alias": ["      pharmacy", "   ", "retail\x00"],
        "identifier": [{"system": "http://hl7.org/fhir/sid/us-npi", "value": "1124045224"}],
        "partOf": {"display": "undefined"},
    }
    acquisition = importer._rest_bundle_acquisition(
        {"fullUrl": leaked_full_url, "resource": raw_org_by_field},
        f"{summacare.API_BASE}/Organization?_count=200&_sort=_id&_offset=0",
    )
    parsed = importer.parse_fhir_resource(
        summacare.SOURCE_ID,
        raw_org_by_field,
        resource_url=leaked_full_url,
        acquisition=acquisition,
    )
    assert parsed is not None
    model, parsed_entry = parsed
    assert model is importer.ProviderDirectoryOrganization
    assert parsed_entry["resource_url"] == f"{summacare.API_BASE}/Organization/org-npi-1"
    assert parsed_entry["fhir_self_url"] == f"{summacare.API_BASE}/Organization/org-npi-1"
    assert parsed_entry["aliases"] == ["pharmacy", "retail\x00"]
    assert parsed_entry["part_of_ref"] is None

    canonical_by_field = importer._canonical_resource_payload(parsed_entry)
    assert "\x00" not in canonical_by_field["name"]
    assert canonical_by_field["aliases"] == ["pharmacy", "retail"]

    split_tuple = compact_v2._split_v2_row(
        {
            "resource_type": "Organization",
            "resource_id": "org-npi-1",
            "payload_json": canonical_by_field,
        },
        has_float=False,
    )
    assert split_tuple[8] == summacare.API_BASE
    assert split_tuple[9] == 3


def _closure_stored_by_type() -> dict[str, list[dict]]:
    return {
        "Organization": [{"resource_id": "org-present"}],
        "Location": [{"resource_id": "loc-present"}],
        "OrganizationAffiliation": [
            {
                "resource_id": "oa-1",
                "participating_organization_ref": "Organization/org-missing",
                "network_refs": ["Organization/org-present"],
            }
        ],
        "HealthcareService": [
            {
                "resource_id": "hs-1",
                "provided_by_ref": "Organization/org-present",
                "location_refs": ["Location/loc-missing", "Location/loc-present"],
            }
        ],
        "InsurancePlan": [{"resource_id": "ip-1", "network_refs": ["Organization/org-present"]}],
    }


@pytest.mark.asyncio
async def test_summacare_close_references_resolves_missing_org_and_location(monkeypatch):
    """Post-scan reference closure fetches missing Organization and Location references via direct GET."""
    carrier_source = _summacare_source(monkeypatch)
    carrier_source["_endpoint_dataset_id"] = "dataset-summa"
    stored_by_type = _closure_stored_by_type()
    direct_by_url = {
        f"{summacare.API_BASE}/Organization/org-missing": {
            "resourceType": "Organization",
            "id": "org-missing",
            "name": "Missing Org",
        },
        f"{summacare.API_BASE}/Location/loc-missing": {
            "resourceType": "Location",
            "id": "loc-missing",
            "name": "Location",
        },
    }

    async def fake_stored_rows(_directory, _dataset_id, resource_type):
        for stored_entry in stored_by_type.get(resource_type, []):
            yield stored_entry

    async def fake_fetch_source_json(_source_record, url, *, timeout):
        return 200, direct_by_url[url], None, 4

    persisted_by_model: dict[type, list[dict]] = {}

    async def fake_persist(model, entries):
        persisted_by_model.setdefault(model, []).extend(entries)
        return len(entries)

    monkeypatch.setattr(importer, "is_source_storage_required", lambda: True)
    monkeypatch.setattr(importer.uhc_scan, "_stored_rows", fake_stored_rows)
    monkeypatch.setattr(importer, "_fetch_source_json", fake_fetch_source_json)
    diagnostics_by_type = {rt: {"complete": True, "error": None, "bounded": False} for rt in summacare.RESOURCES}
    count_by_type = {"Organization": 1, "Location": 1}

    await importer.uhc_scan.close_references(
        importer, carrier_source, fake_persist, diagnostics_by_type, count_by_type, timeout=15, run_id="run-close"
    )

    assert count_by_type == {"Organization": 2, "Location": 2}
    assert diagnostics_by_type["Organization"]["summacare_reference_closure"] == {
        "resolved_ids": ["org-missing"],
        "rows_written": 1,
    }
    assert diagnostics_by_type["Location"]["summacare_reference_closure"] == {
        "resolved_ids": ["loc-missing"],
        "rows_written": 1,
    }
    assert persisted_by_model[importer.ProviderDirectoryOrganization][0]["resource_id"] == "org-missing"
    assert persisted_by_model[importer.ProviderDirectoryLocation][0]["resource_id"] == "loc-missing"


def test_summacare_source_proxy_headers_and_deferrals(monkeypatch):
    """Proxy helpers carry strict Accept headers and defer 429 and continuation 403 responses."""
    carrier_source = _summacare_source(monkeypatch)
    assert source_proxy._source_request_headers(importer, summacare.API_BASE) == {"Accept": "application/fhir+json"}
    continuation_url = f"{summacare.API_BASE}/Location?_count=200&_sort=_id&_offset=200"
    assert source_proxy._is_proxy_403_block(importer, summacare.API_BASE, continuation_url) is True
    defer_kind_429, _boundary = source_proxy._proxy_deferral(
        importer, carrier_source, summacare.API_BASE, continuation_url, (429, {}, None, 10)
    )
    assert defer_kind_429 == "rate_limit"
    defer_kind_403, _boundary_403 = source_proxy._proxy_deferral(
        importer, carrier_source, summacare.API_BASE, continuation_url, (403, {}, None, 10)
    )
    assert defer_kind_403 == "rate_limit"

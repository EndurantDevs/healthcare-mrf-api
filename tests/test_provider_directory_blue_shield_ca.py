# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for the Blue Shield of California & Promise Health Plan FHIR R4 directory."""

from __future__ import annotations

import contextlib
import importlib
import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from process import provider_directory_blue_shield_ca as bsca
from process import provider_directory_blue_shield_ca_partition as bsca_partition
from process import provider_directory_source_selection as source_selection
from process import provider_directory_uhc_scan as uhc_scan

importer = importlib.import_module("process.provider_directory_fhir")
REPO_ROOT = Path(__file__).resolve().parents[1]


def _bsca_source_record(*, dataset_id: str | None = None) -> dict[str, Any]:
    source_by_field: dict[str, Any] = {
        "source_id": bsca.SOURCE_ID,
        "api_base": bsca.API_BASE,
        "canonical_api_base": bsca.API_BASE,
        "auth_type": "none",
        "metadata_json": {
            "provider_directory_supported_resources": list(bsca.RESOURCES),
            "provider_directory_fully_enumerable_resources": list(bsca.RESOURCES),
        },
    }
    if dataset_id is not None:
        source_by_field["_endpoint_dataset_id"] = dataset_id
    return source_by_field


@contextlib.asynccontextmanager
async def _noop_checkpoint_tx(_db: Any, *, schema: Any = None):
    del schema
    yield


def _location_bundle(
    resource_id: str, latitude: float, longitude: float, next_url: str | None = None
) -> dict[str, Any]:
    links = [{"relation": "next", "url": next_url}] if next_url else []
    location_by_field = {
        "resourceType": "Location",
        "id": resource_id,
        "status": "active",
        "name": f"Clinic {resource_id}",
        "position": {"latitude": latitude, "longitude": longitude},
    }
    return {
        "resourceType": "Bundle",
        "type": "searchset",
        "total": 1,
        "link": links,
        "entry": [{"resource": location_by_field, "fullUrl": f"{bsca.API_BASE}/Location/{resource_id}"}],
    }


def _empty_bundle() -> dict[str, Any]:
    return {"resourceType": "Bundle", "type": "searchset", "total": 0}


def test_supplemental_and_manifest_specs_match_canonical_identity() -> None:
    """Supplemental catalog, manifest, and source selection stay aligned with canonical BSCA IDs."""
    supplemental_rows = json.loads(
        (REPO_ROOT / "specs/provider_directory_supplemental_sources.json").read_text(encoding="utf-8")
    )
    bsca_row = next(row for row in supplemental_rows if row["id"] == "blue-shield-ca-public-provider-directory")
    assert importer._stable_source_id(bsca_row) == bsca.SOURCE_ID
    admitted = importer._attach_provider_directory_endpoint_ids([bsca_row])[0]
    assert admitted["endpoint_id"] == bsca.ENDPOINT_ID
    assert bsca_row["api_base"] == bsca.API_BASE
    assert bsca_row["source"] == bsca.DOC_URL

    manifest = json.loads(
        (REPO_ROOT / "specs/provider_directory_endpoint_acquisition_manifest.json").read_text(encoding="utf-8")
    )
    entry = next(item for item in manifest["entries"] if item["entry_id"] == bsca.ENTRY_ID)
    assert entry["source_ids"] == [bsca.SOURCE_ID]
    assert entry["canonical_base"] == bsca.API_BASE
    assert entry["resource_profile"] == "R8"
    assert set(entry["resources"]) == set(bsca.RESOURCES)
    assert bsca.ENTRY_ID in manifest["support_documentation"]["entry_support"]

    assert bsca.API_BASE in source_selection.BCBS_CHECKPOINT_API_BASES
    assert source_selection.full_refresh_page_counts(importer)[bsca.API_BASE] == bsca.PAGE_COUNT
    assert source_selection.requires_verified_session(importer, _bsca_source_record()) is True
    assert source_selection._uses_gzip_source_transport(importer, _bsca_source_record()) is True


def test_start_url_attaches_indexed_predicates_and_avoids_unfiltered_probes() -> None:
    """Collection probes and bare start URLs receive fast indexed BSCA predicates."""
    source_by_field = _bsca_source_record()
    assert (
        importer._resource_start_url(source_by_field, "Organization", page_count=1)
        == f"{bsca.API_BASE}/Organization?type=payer&_count=1"
    )
    assert (
        importer._resource_start_url(source_by_field, "Organization", page_count=100)
        == f"{bsca.API_BASE}/Organization?endpoint=Endpoint%2FBSCA-ENDPOINT&_count=100"
    )
    assert (
        importer._resource_start_url(source_by_field, "Endpoint", page_count=1)
        == f"{bsca.API_BASE}/Endpoint?status=active&_count=1"
    )
    assert (
        importer._resource_start_url(source_by_field, "Practitioner", page_count=1)
        == f"{bsca.API_BASE}/Practitioner?gender=male&_count=1"
    )
    assert (
        importer._resource_start_url(source_by_field, "PractitionerRole", page_count=100)
        == f"{bsca.API_BASE}/PractitionerRole?endpoint=Endpoint%2FBSCA-ENDPOINT&_count=100"
    )
    filtered = f"{bsca.API_BASE}/Organization?type=ntwk&_count=100"
    assert bsca.start_url(importer, filtered) == filtered


def test_resolved_next_url_preserves_mandatory_trailing_slash_and_rejects_untrusted() -> None:
    """Smile CDR JWE continuation URLs keep their mandatory trailing slash and reject unsafe targets."""
    current = f"{bsca.API_BASE}/Location?endpoint=Endpoint%2FBSCA-ENDPOINT&_count=100"
    valid_cursor = (
        f"{bsca.API_BASE}/?_getpages=searchingRouteA&_pageId=eyJhbGciOiJkaXIifQ.abc&_pretty=true&_bundletype=searchset"
    )
    assert bsca.resolved_next_url(bsca.API_BASE, current, valid_cursor) == valid_cursor
    assert source_selection.resolved_source_next_url(bsca.API_BASE, current, valid_cursor) == valid_cursor

    missing_slash = (
        f"{bsca.API_BASE}?_getpages=searchingRouteA&_pageId=eyJhbGciOiJkaXIifQ.abc&_pretty=true&_bundletype=searchset"
    )
    assert bsca.resolved_next_url(bsca.API_BASE, current, missing_slash) is None
    assert bsca.resolved_next_url(bsca.API_BASE, current, f"{bsca.API_BASE}/?_getpages=searchingRouteA") is None
    assert (
        bsca.resolved_next_url(
            bsca.API_BASE,
            current,
            "https://evil.example.org/bsc/fhir/fhir-server/api/v4/cloud/provider-directory/?_getpages=a&_pageId=b",
        )
        is None
    )
    assert bsca.resolved_next_url(bsca.API_BASE, current, f"{valid_cursor}#frag") is None
    assert (
        bsca.resolved_next_url(
            bsca.API_BASE,
            current,
            "https://user:pass@api.blueshieldca.com/bsc/fhir/fhir-server/api/v4/cloud/provider-directory/?_getpages=a&_pageId=b",
        )
        is None
    )


def test_normalize_location_repairs_positive_us_longitude_in_position_and_geolocation() -> None:
    """Positive Western-hemisphere US longitudes are negated while eastern US territories stay intact."""
    location_by_field = {
        "resourceType": "Location",
        "id": "96d6ed48-6fc6-46e9-9173-110cba5b40bf",
        "status": "active",
        "name": "Example Clinic",
        "address": {
            "line": ["123 Main St"],
            "city": "Los Angeles",
            "state": "CA",
            "postalCode": "90001",
            "country": "USA",
            "extension": [
                {
                    "url": bsca.GEOLOCATION_EXT_URL,
                    "extension": [
                        {"url": "latitude", "valueDecimal": 34.0176},
                        {"url": "longitude", "valueDecimal": 117.6902},
                    ],
                }
            ],
        },
        "position": {"latitude": 34.0176, "longitude": 117.6902},
    }
    normalized_by_field, _url = source_selection.normalize_resource_and_url(bsca.SOURCE_ID, location_by_field, None)
    assert normalized_by_field["position"] == {"latitude": 34.0176, "longitude": -117.6902}
    geo_subs = normalized_by_field["address"]["extension"][0]["extension"]
    assert geo_subs[1]["valueDecimal"] == -117.6902

    parsed = importer.parse_fhir_resource(bsca.SOURCE_ID, location_by_field)
    assert parsed is not None
    assert float(parsed[1]["latitude"]) == pytest.approx(34.0176)
    assert float(parsed[1]["longitude"]) == pytest.approx(-117.6902)

    guam_by_field = {
        "resourceType": "Location",
        "id": "guam-loc-1",
        "status": "active",
        "position": {"latitude": 13.4443, "longitude": 144.7937},
    }
    guam_normalized_by_field, _ = bsca.normalize_resource_and_url(bsca.SOURCE_ID, guam_by_field, None)
    assert guam_normalized_by_field is guam_by_field


def test_normalize_organization_promotes_valid_bsca_npi_and_ignores_placeholder() -> None:
    """Checksum-valid BSCA ?NPI values are promoted to standard US NPI identifiers."""
    organization_by_field = {
        "resourceType": "Organization",
        "id": "f5342ed8-5ba1-3bc1-ac6a-32a0222d52e0",
        "active": True,
        "name": "Example IPA",
        "identifier": [
            {"system": bsca.US_NPI_SYSTEM, "value": "0000000000"},
            {"system": bsca.BSCA_NPI_SYSTEM, "value": "1225172984"},
        ],
    }
    normalized_by_field, _ = source_selection.normalize_resource_and_url(bsca.SOURCE_ID, organization_by_field, None)
    assert {"system": bsca.US_NPI_SYSTEM, "value": "1225172984"} in normalized_by_field["identifier"]

    parsed = importer.parse_fhir_resource(bsca.SOURCE_ID, organization_by_field)
    assert parsed is not None
    assert parsed[1]["npi"] == 1225172984

    placeholder_org_by_field = {
        "resourceType": "Organization",
        "id": "org-invalid-npi",
        "active": True,
        "name": "Placeholder Org",
        "identifier": [{"system": bsca.BSCA_NPI_SYSTEM, "value": "0000000000"}],
    }
    unchanged_by_field, _ = bsca.normalize_resource_and_url(bsca.SOURCE_ID, placeholder_org_by_field, None)
    assert unchanged_by_field is placeholder_org_by_field


def test_initial_partition_plan_covers_all_eight_r8_collections() -> None:
    """Every R8 resource family builds deterministic indexed partitions."""
    ep_plan = bsca_partition.build_initial_plan("Endpoint", 100)
    assert [part["k"] for part in ep_plan["partitions"]] == [f"status:{status}" for status in bsca.ENDPOINT_STATUSES]

    ip_plan = bsca_partition.build_initial_plan("InsurancePlan", 100)
    assert [part["k"] for part in ip_plan["partitions"]] == [
        f"status:{status}" for status in bsca.INSURANCE_PLAN_STATUSES
    ]

    org_plan = bsca_partition.build_initial_plan("Organization", 100)
    assert [part["k"] for part in org_plan["partitions"]] == [
        "type:payer",
        "type:ntwk",
        "partof:payer",
        "endpoint:bsca",
    ]

    prac_plan = bsca_partition.build_initial_plan("Practitioner", 100)
    assert [part["k"] for part in prac_plan["partitions"]] == [
        f"gender:{gender}" for gender in bsca.PRACTITIONER_GENDERS
    ]

    for resource_type in ("Location", "HealthcareService", "OrganizationAffiliation", "PractitionerRole"):
        plan = bsca_partition.build_initial_plan(resource_type, 100)
        assert [part["k"] for part in plan["partitions"]] == ["endpoint:bsca"]
        assert "endpoint=Endpoint%2FBSCA-ENDPOINT" in plan["partitions"][0]["u"]


async def _run_bsca_partition_scan(
    resource_type: str,
    model: type,
    *,
    start_url: str,
    resume_state: Any,
    row_batch_handler: Any,
    run_id: str,
    cancel_ctx: Any = None,
) -> Any:
    return await bsca_partition.maybe_fetch_resource_rows(
        importer,
        source_record=_bsca_source_record(),
        resource_type=resource_type,
        model=model,
        checkpoint_context=SimpleNamespace(acquisition_root_run_id=f"root-{run_id}"),
        checkpoint_start_url=start_url,
        resume_state=resume_state,
        page_count=100,
        timeout=30,
        deadline_at=None,
        run_id=run_id,
        row_batch_handler=row_batch_handler,
        row_batch_size=10,
        retain_rows=False,
        cancel_ctx=cancel_ctx,
        cancel_task=None,
        timing_progress_callback=None,
    )


def _saved_location_resume_state(page1_url: str, page2_url: str) -> SimpleNamespace:
    saved_plan_by_field = {
        "kind": "bsca_indexed_partitions_v1",
        "resource_type": "Location",
        "partitions": [{"k": "endpoint:bsca", "u": page1_url, "nu": page2_url, "s": "a", "p": 1, "r": 1}],
    }
    return SimpleNamespace(
        pages_processed=1, rows_processed=1, completeness={bsca.PARTITION_PLAN_KEY: saved_plan_by_field}
    )


@pytest.mark.asyncio
async def test_partition_runner_resumes_jwe_cursors_and_dict_cancel_ctx(monkeypatch: pytest.MonkeyPatch) -> None:
    """Partition runner resumes saved JWE cursors, rechecks empty continuations, and checks dict cancel_ctx."""
    bsca_partition.clear_runtimes()
    page1_url = bsca.build_filtered_search_url("Location", "endpoint", bsca.ENDPOINT_REF, count=100)
    page2_url = f"{bsca.API_BASE}/?_getpages=searchingRouteA&_pageId=cursor-page-2&_pretty=true&_bundletype=searchset"
    page3_url = f"{bsca.API_BASE}/?_getpages=searchingRouteA&_pageId=cursor-page-3&_pretty=true&_bundletype=searchset"
    responses_by_url = {
        page2_url: [(200, _location_bundle("loc-2", 37.77, 122.41, page3_url), None, 12)],
        page3_url: [(200, _empty_bundle(), None, 10)] * 3,
    }
    requested_urls: list[str] = []
    saved_checkpoints: list[dict[str, Any]] = []
    persisted_rows: list[dict[str, Any]] = []
    cancel_check_events: list[int] = []

    async def fake_fetch(_source: dict[str, Any], url: str, *, timeout: int):
        del timeout
        requested_urls.append(url)
        return responses_by_url[url].pop(0)

    async def fake_save(_ctx: Any, _rt: str, **checkpoint_fields: Any) -> None:
        saved_checkpoints.append(checkpoint_fields)

    async def fake_cancel(cancel_ctx: dict[str, Any], cancel_task: Any) -> None:
        assert isinstance(cancel_ctx, dict) and cancel_task is None
        cancel_check_events.append(1)

    async def fake_batch(_model: type, batch_rows: list[dict[str, Any]]) -> int:
        persisted_rows.extend(batch_rows)
        return len(batch_rows)

    monkeypatch.setattr(importer, "_fetch_source_json", fake_fetch)
    monkeypatch.setattr(importer, "_save_pagination_checkpoint", fake_save)
    monkeypatch.setattr(importer, "_raise_if_resource_import_cancelled", fake_cancel)
    monkeypatch.setattr(importer, "source_checkpoint_transaction", _noop_checkpoint_tx)
    monkeypatch.setattr(bsca_partition, "_FALSE_EMPTY_RETRY_DELAYS", (0.0, 0.0))

    fetch_outcome = await _run_bsca_partition_scan(
        "Location",
        importer.ProviderDirectoryLocation,
        start_url=page1_url,
        resume_state=_saved_location_resume_state(page1_url, page2_url),
        row_batch_handler=fake_batch,
        run_id="run-1",
        cancel_ctx={"run_id": "run-1"},
    )
    assert fetch_outcome is not None and fetch_outcome.complete is True and fetch_outcome.error is None
    assert (fetch_outcome.pages_fetched, fetch_outcome.rows_fetched, fetch_outcome.rows_written) == (3, 2, 1)
    assert [persisted_row["resource_id"] for persisted_row in persisted_rows] == ["loc-2"]
    assert float(persisted_rows[0]["longitude"]) == pytest.approx(-122.41)
    assert requested_urls == [page2_url, page3_url, page3_url, page3_url]
    assert saved_checkpoints[-1]["next_url"] is None and saved_checkpoints[-1]["recent_url_hashes"] == []
    assert len(cancel_check_events) > 0


@pytest.mark.asyncio
async def test_partition_runner_recovers_from_transient_500_via_cooldown_probe(monkeypatch: pytest.MonkeyPatch) -> None:
    """Transient HTTP 500 responses trigger shared cooldown and single-probe recovery."""
    bsca_partition.clear_runtimes()
    start_url = bsca.build_filtered_search_url("Endpoint", "status", "active", count=100)
    call_count_by_url: dict[str, int] = {}
    endpoint_bundle_by_field = {
        "resourceType": "Bundle",
        "type": "searchset",
        "total": 1,
        "entry": [
            {
                "resource": {
                    "resourceType": "Endpoint",
                    "id": bsca.ENDPOINT_RESOURCE_ID,
                    "status": "active",
                    "address": bsca.API_BASE,
                },
                "fullUrl": f"{bsca.API_BASE}/Endpoint/{bsca.ENDPOINT_RESOURCE_ID}",
            }
        ],
    }

    async def fake_fetch(_source: dict[str, Any], url: str, *, timeout: int):
        del timeout
        call_count_by_url[url] = call_count_by_url.get(url, 0) + 1
        if url == start_url and call_count_by_url[url] == 1:
            return 500, {"httpCode": "500", "httpMessage": "URL Open error"}, None, 25
        return (200, endpoint_bundle_by_field if url == start_url else _empty_bundle(), None, 10)

    async def noop_save(*_args: Any, **_kwargs: Any) -> None:
        return None

    persisted_rows: list[dict[str, Any]] = []

    async def fake_batch(_model: type, batch_rows: list[dict[str, Any]]) -> int:
        persisted_rows.extend(batch_rows)
        return len(batch_rows)

    monkeypatch.setattr(importer, "_fetch_source_json", fake_fetch)
    monkeypatch.setattr(importer, "_save_pagination_checkpoint", noop_save)
    monkeypatch.setattr(importer, "source_checkpoint_transaction", _noop_checkpoint_tx)
    monkeypatch.setattr(bsca_partition, "_TRANSIENT_COOLDOWN_DELAYS", (0.0, 0.0))

    fetch_outcome = await _run_bsca_partition_scan(
        "Endpoint",
        importer.ProviderDirectoryEndpoint,
        start_url=start_url,
        resume_state=None,
        row_batch_handler=fake_batch,
        run_id="run-2",
    )
    assert fetch_outcome is not None and fetch_outcome.complete is True and fetch_outcome.error is None
    assert call_count_by_url[start_url] == 2
    assert [persisted_row["resource_id"] for persisted_row in persisted_rows] == [bsca.ENDPOINT_RESOURCE_ID]


def _closure_stored_rows_by_type() -> dict[str, list[dict[str, Any]]]:
    return {
        "Endpoint": [{"resource_id": bsca.ENDPOINT_RESOURCE_ID}],
        "InsurancePlan": [
            {
                "resource_id": "plan-1",
                "owned_by_ref": f"Organization/{bsca.PAYER_ORG_ID}",
                "administered_by_ref": None,
                "network_refs": ["Organization/net-present", "Organization/D00000000001"],
                "coverage_area_refs": [],
            }
        ],
        "Organization": [{"resource_id": bsca.PAYER_ORG_ID}],
        "Location": [],
        "HealthcareService": [],
        "OrganizationAffiliation": [],
        "Practitioner": [],
        "PractitionerRole": [
            {
                "resource_id": "role-1",
                "practitioner_ref": "Practitioner/prac-missing-1",
                "organization_ref": f"Organization/{bsca.PAYER_ORG_ID}",
                "network_refs": ["Organization/net-present"],
                "location_refs": [],
                "healthcare_service_refs": [],
                "insurance_plan_refs": ["InsurancePlan/plan-1"],
                "endpoint_refs": [bsca.ENDPOINT_REF],
            }
        ],
    }


def _closure_fake_response(url: str) -> tuple[int, dict[str, Any], str | None, int]:
    if "_id=" in url and "/Organization?" in url:
        return (
            200,
            {
                "resourceType": "Bundle",
                "type": "searchset",
                "total": 1,
                "entry": [
                    {
                        "resource": {
                            "resourceType": "Organization",
                            "id": "net-present",
                            "active": True,
                            "name": "Active Network",
                        },
                        "fullUrl": f"{bsca.API_BASE}/Organization/net-present",
                    }
                ],
            },
            None,
            10,
        )
    if url.endswith("/Practitioner/prac-missing-1"):
        return (
            200,
            {
                "resourceType": "Practitioner",
                "id": "prac-missing-1",
                "active": True,
                "name": [{"family": "Doe", "given": ["Jane"]}],
            },
            None,
            8,
        )
    return 404, {"resourceType": "OperationOutcome", "issue": [{"severity": "error", "code": "not-found"}]}, None, 6


@pytest.mark.asyncio
async def test_close_references_batches_at_50_and_confirms_retired_404_networks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Reference closure caps _id batches at 50 and accepts confirmed HTTP 404 retired networks."""
    bsca_partition.clear_runtimes()
    stored_by_type = _closure_stored_rows_by_type()
    fetched_urls: list[str] = []
    persisted_by_model: dict[type, list[dict[str, Any]]] = {}
    type_by_model = {
        importer.ProviderDirectoryOrganization: "Organization",
        importer.ProviderDirectoryPractitioner: "Practitioner",
    }

    async def fake_stored_rows(_directory: Any, _dataset_id: str, resource_type: str):
        for stored_row in list(stored_by_type.get(resource_type, [])):
            yield stored_row

    async def fake_fetch(_source: dict[str, Any], url: str, *, timeout: int):
        del timeout
        fetched_urls.append(url)
        return _closure_fake_response(url)

    async def fake_persist(model: type, batch_rows: list[dict[str, Any]]) -> int:
        persisted_by_model.setdefault(model, []).extend(batch_rows)
        stored_by_type[type_by_model[model]].extend(batch_rows)
        return len(batch_rows)

    monkeypatch.setattr(uhc_scan, "_stored_rows", fake_stored_rows)
    monkeypatch.setattr(importer, "is_source_storage_required", lambda: True)
    monkeypatch.setattr(importer, "_fetch_source_json", fake_fetch)

    diagnostics_by_type = {rt: {"complete": True, "error": None} for rt in bsca.FETCH_ORDER}
    count_by_type = {rt: len(stored_by_type[rt]) for rt in bsca.FETCH_ORDER}
    await uhc_scan.close_references(
        importer,
        _bsca_source_record(dataset_id="ds-bsca-1"),
        fake_persist,
        diagnostics_by_type,
        count_by_type,
        timeout=30,
        run_id="run-close-1",
    )

    assert all(diag["error"] is None for diag in diagnostics_by_type.values())
    assert [org_row["resource_id"] for org_row in persisted_by_model[importer.ProviderDirectoryOrganization]] == [
        "net-present"
    ]
    assert [prac_row["resource_id"] for prac_row in persisted_by_model[importer.ProviderDirectoryPractitioner]] == [
        "prac-missing-1"
    ]
    acq_by_field = diagnostics_by_type["Organization"]["blue_shield_ca_acquisition"]
    assert acq_by_field["confirmed_not_found"] == 1 and acq_by_field["unresolved_references"] == 0
    assert count_by_type["Organization"] == 2 and count_by_type["Practitioner"] == 1
    assert any("/Organization?_id=" in url for url in fetched_urls)
    assert any(url.endswith("/Organization/D00000000001") for url in fetched_urls)

    many_keys = [("Practitioner", f"p-{idx:03d}") for idx in range(125)]
    assert [len(ids) for _rt, ids, _use_batch in bsca._partition_repair_batches(many_keys)] == [50, 50, 25]

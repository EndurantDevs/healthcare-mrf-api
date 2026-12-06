# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for UPMC Health Plan public Bulk FHIR R4 Provider Directory helpers."""

from __future__ import annotations

import contextlib
import importlib
import json
from types import SimpleNamespace
from typing import Any

import pytest

from process import provider_directory_source_selection as source_selection
from process import provider_directory_uhc_scan as uhc_scan
from process import provider_directory_upmc as upmc
from process import provider_directory_upmc_bulk as upmc_bulk

importer = importlib.import_module("process.provider_directory_fhir")


def _upmc_source_record() -> dict[str, Any]:
    return {
        "source_id": upmc.SOURCE_ID,
        "org_name": "UPMC Health Plan",
        "plan_name": None,
        "api_base": upmc.API_BASE,
        "canonical_api_base": upmc.API_BASE,
        "_endpoint_dataset_id": "ds_upmc_test",
    }


def _manifest_payload() -> dict[str, Any]:
    return {
        "transactionTime": "2026-12-05T06:27:29.2980482+00:00",
        "request": "https://apis.upmchp.com/fhir/R4/Group/ProviderDirectory/$export",
        "requiresAccessToken": False,
        "output": [
            {"type": "Organization", "url": "https://content.upmchp.com/fhir/ProviderDirectory/Organization.ndjson"},
            {
                "type": "OrganizationAffiliation",
                "url": "https://content.upmchp.com/fhir/ProviderDirectory/OrganizationAffiliation.ndjson",
            },
            {"type": "Practitioner", "url": "https://content.upmchp.com/fhir/ProviderDirectory/Practitioner.ndjson"},
            {
                "type": "PractitionerRole",
                "url": "https://content.upmchp.com/fhir/ProviderDirectory/PractitionerRole.ndjson",
            },
            {"type": "Location", "url": "https://content.upmchp.com/fhir/ProviderDirectory/Location.ndjson"},
            {
                "type": "HealthcareService",
                "url": "https://content.upmchp.com/fhir/ProviderDirectory/HealthcareService.ndjson",
            },
            {"type": "InsurancePlan", "url": "https://content.upmchp.com/fhir/ProviderDirectory/InsurancePlan.ndjson"},
        ],
        "error": [],
    }


class _FakeStreamContent:
    def __init__(self, body: bytes, *, chunk_size: int = 19, fail_after_chunks: int | None = None) -> None:
        self._body = body
        self._chunk_size = chunk_size
        self._fail_after_chunks = fail_after_chunks

    async def iter_chunked(self, _n: int):
        chunk_count = 0
        for offset in range(0, len(self._body), self._chunk_size):
            if self._fail_after_chunks is not None and chunk_count >= self._fail_after_chunks:
                raise OSError("simulated_mid_stream_disconnect")
            chunk_count += 1
            yield self._body[offset : offset + self._chunk_size]


class _FakeResponse:
    def __init__(
        self,
        status: int,
        *,
        body: bytes = b"",
        headers: dict[str, str] | None = None,
        chunk_size: int = 19,
        fail_after_chunks: int | None = None,
    ) -> None:
        self.status = status
        self._body = body
        self.headers = headers or {}
        self.content = _FakeStreamContent(body, chunk_size=chunk_size, fail_after_chunks=fail_after_chunks)

    async def read(self) -> bytes:
        return self._body

    async def __aenter__(self) -> _FakeResponse:
        return self

    async def __aexit__(self, *_exc: Any) -> None:
        return None


class _FakeBulkSession:
    def __init__(self, responder: Any) -> None:
        self._responder = responder
        self.requests: list[tuple[str, dict[str, str]]] = []

    def get(self, url: str, *, headers: dict[str, str] | None = None, **_kwargs: Any) -> _FakeResponse:
        header_map = dict(headers or {})
        self.requests.append((url, header_map))
        return self._responder(url, header_map)

    async def close(self) -> None:
        return None

    async def __aenter__(self) -> _FakeBulkSession:
        return self

    async def __aexit__(self, *_exc: Any) -> None:
        return None


def _empty_resume_state() -> SimpleNamespace:
    return SimpleNamespace(complete=False, rows_processed=0, pages_processed=0, completeness={})


def _make_practitioner_ndjson(count: int) -> bytes:
    ndjson_lines = [
        json.dumps(
            {
                "resourceType": "Practitioner",
                "id": f"P-{idx}",
                "active": True,
                "identifier": [{"system": "http://hl7.org/fhir/sid/us-npi", "value": f"148773515{idx}"}],
                "name": [{"family": f"Doctor{idx}", "given": ["Alex"]}],
            }
        )
        for idx in range(count)
    ]
    return ("\r\n".join(ndjson_lines) + "\r\n").encode("utf-8")


def _make_range_resume_responder(
    manifest_bytes: bytes,
    ndjson_body: bytes,
    *,
    etag: str,
    last_modified: str,
    stream_calls: list[int],
):
    def _responder(url: str, header_map: dict[str, str]) -> _FakeResponse:
        if url == upmc.GROUP_EXPORT_URL:
            return _FakeResponse(202, headers={"Content-Location": upmc.EXPORT_STATUS_URL})
        if url == upmc.EXPORT_STATUS_URL:
            return _FakeResponse(200, body=manifest_bytes)
        if not url.endswith("/Practitioner.ndjson"):
            raise AssertionError(f"Unexpected URL: {url}")
        byte_range = header_map.get("Range")
        if byte_range == "bytes=0-0":
            return _FakeResponse(
                206,
                body=ndjson_body[:1],
                headers={
                    "ETag": etag,
                    "Last-Modified": last_modified,
                    "Content-Length": "1",
                    "Content-Range": f"bytes 0-0/{len(ndjson_body)}",
                },
            )
        stream_calls[0] += 1
        assert header_map.get("If-Match") == etag
        if byte_range is None:
            return _FakeResponse(
                200,
                body=ndjson_body,
                headers={"ETag": etag, "Last-Modified": last_modified, "Content-Length": str(len(ndjson_body))},
                chunk_size=120,
                fail_after_chunks=4,
            )
        start = int(byte_range.removeprefix("bytes=").rstrip("-"))
        slice_body = ndjson_body[start:]
        return _FakeResponse(
            206,
            body=slice_body,
            headers={
                "ETag": etag,
                "Last-Modified": last_modified,
                "Content-Length": str(len(slice_body)),
                "Content-Range": f"bytes {start}-{len(ndjson_body) - 1}/{len(ndjson_body)}",
            },
            chunk_size=120,
        )

    return _responder


def test_upmc_identity_and_catalog_registration():
    configured = source_selection.configured_seed_rows()
    upmc_rows = [row for row in configured if row.get("id") == "upmc-public-provider-directory"]
    assert len(upmc_rows) == 1
    row = upmc_rows[0]
    assert importer._stable_source_id(row) == upmc.SOURCE_ID
    assert row["api_base"] == upmc.API_BASE
    assert upmc.API_BASE in importer.PAGINATION_CHECKPOINT_API_BASES
    assert source_selection.full_refresh_page_counts(importer)[upmc.API_BASE] == upmc.PAGE_COUNT
    timeouts = source_selection.resource_timeout_mins(importer)
    for resource_type in upmc.RESOURCES:
        assert timeouts[(upmc.API_BASE, resource_type)] == upmc.REQUEST_TIMEOUT_SECONDS
    assert upmc.is_source(importer, _upmc_source_record()) is True
    assert upmc.is_source(importer, {"api_base": "https://example.org/fhir"}) is False


def test_upmc_normalization_repairs_location_coords_and_affiliation_payer_ref():
    swapped_location_dict = {
        "resourceType": "Location",
        "id": "LOC-1",
        "name": "Pittsburgh Clinic",
        "position": {"longitude": 40.4406, "latitude": -79.9959},
    }
    norm_loc, _ = source_selection.normalize_resource_and_url(upmc.SOURCE_ID, swapped_location_dict, None)
    assert norm_loc["position"]["latitude"] == 40.4406
    assert norm_loc["position"]["longitude"] == -79.9959

    valid_location_dict = {
        "resourceType": "Location",
        "id": "LOC-2",
        "position": {"latitude": 40.4406, "longitude": -79.9959},
    }
    unchanged_loc, _ = source_selection.normalize_resource_and_url(upmc.SOURCE_ID, valid_location_dict, None)
    assert unchanged_loc is valid_location_dict

    affiliation_dict = {
        "resourceType": "OrganizationAffiliation",
        "id": "OA-1",
        "active": True,
        "organization": {"reference": "Organization/--1", "display": "UPMC Health Plan"},
        "network": [{"reference": "Organization/Network-0000010000010001100006-2"}],
    }
    norm_oa, _ = source_selection.normalize_resource_and_url(upmc.SOURCE_ID, affiliation_dict, None)
    assert norm_oa["organization"]["reference"] == "Organization/----1"
    assert norm_oa["network"][0]["reference"] == "Organization/Network-0000010000010001100006-2"


def test_upmc_normalization_rewrites_practitioner_role_network_reference():
    role_dict = {
        "resourceType": "PractitionerRole",
        "id": "PR-1",
        "active": True,
        "extension": [
            {
                "url": "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/newpatients",
                "extension": [
                    {
                        "url": "acceptingPatients",
                        "valueCodeableConcept": {
                            "coding": [
                                {
                                    "system": "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/AcceptingPatientsCS",
                                    "code": "newpt",
                                    "display": "Accepting",
                                }
                            ]
                        },
                    }
                ],
            },
            {
                "url": "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/network-reference",
                "valueReference": {"reference": "Network/0000010000010001100007"},
            },
        ],
        "practitioner": {"reference": "Practitioner/P-1"},
    }
    parsed = importer.parse_fhir_resource(
        upmc.SOURCE_ID,
        role_dict,
        resource_url=f"{upmc.API_BASE}/PractitionerRole/PR-1",
    )
    assert parsed is not None
    assert parsed[0] is importer.ProviderDirectoryPractitionerRole
    assert parsed[1]["network_refs"] == ["Organization/Network-0000010000010001100007"]
    assert parsed[1]["accepting_patients"] == [{"code": "newpt"}]


@pytest.mark.asyncio
async def test_upmc_probe_accepts_metadata_and_bulk_manifest(monkeypatch):
    upmc_bulk.clear_manifest_cache()
    manifest_bytes = json.dumps(_manifest_payload()).encode("utf-8")

    async def _fake_fetch_source_json(_source, url, *, timeout):
        del timeout
        assert url == f"{upmc.API_BASE}/metadata"
        return 200, {"resourceType": "CapabilityStatement", "fhirVersion": "4.0.1"}, None, 12

    def _responder(url: str, header_map: dict[str, str]) -> _FakeResponse:
        if url == upmc.GROUP_EXPORT_URL:
            assert header_map.get("Prefer") == "respond-async"
            return _FakeResponse(202, headers={"Content-Location": upmc.EXPORT_STATUS_URL})
        if url == upmc.EXPORT_STATUS_URL:
            return _FakeResponse(200, body=manifest_bytes, headers={"Content-Type": "application/json"})
        raise AssertionError(f"Unexpected URL: {url}")

    monkeypatch.setattr(importer, "_fetch_source_json", _fake_fetch_source_json)
    monkeypatch.setattr(importer, "_bulk_client_session", lambda: _FakeBulkSession(_responder))

    probe_map, capability = await source_selection.probe_source(
        importer,
        _upmc_source_record(),
        timeout=30,
        run_id="run_probe_1",
    )
    assert probe_map["status"] == "valid"
    assert probe_map["api_base"] == upmc.API_BASE
    assert capability is not None and capability["resourceType"] == "CapabilityStatement"
    assert "Practitioner" in probe_map["bulk_export_manifest"]["output_types"]


@contextlib.asynccontextmanager
async def _noop_checkpoint_tx(*_args: Any, **_kwargs: Any):
    yield


async def _noop_sleep(_delay: float) -> None:
    return None


@pytest.mark.asyncio
async def test_upmc_bulk_streams_checkpoints_and_resumes_with_range_etag(monkeypatch):
    """Verify chunked streaming commits checkpoints and resumes cleanly via Range/If-Match."""
    upmc_bulk.clear_manifest_cache()
    manifest_bytes = json.dumps(_manifest_payload()).encode("utf-8")
    etag = "0x8DD3511D50AC955"
    last_modified = "Wed, 15 Jan 2025 03:08:06 GMT"
    ndjson_body = _make_practitioner_ndjson(5)
    stream_calls = [0]
    responder = _make_range_resume_responder(
        manifest_bytes, ndjson_body, etag=etag, last_modified=last_modified, stream_calls=stream_calls
    )
    saved_checkpoints: list[dict[str, Any]] = []
    written_ids: list[str] = []

    async def _fake_save_checkpoint(_ctx, _rt, **kwargs: Any) -> None:
        saved_checkpoints.append(dict(kwargs))

    async def _fake_row_handler(model: type, batch_rows: list[dict[str, Any]]) -> int:
        assert model is importer.ProviderDirectoryPractitioner
        written_ids.extend(entry["resource_id"] for entry in batch_rows)
        return len(batch_rows)

    monkeypatch.setattr(importer, "_bulk_client_session", lambda: _FakeBulkSession(responder))
    monkeypatch.setattr(importer, "source_checkpoint_transaction", _noop_checkpoint_tx)
    monkeypatch.setattr(importer, "_save_pagination_checkpoint", _fake_save_checkpoint)
    monkeypatch.setattr(upmc_bulk.asyncio, "sleep", _noop_sleep)

    ctx = SimpleNamespace(dataset_id="ds_1", acquisition_root_run_id="run_root_1")
    scan_result = await source_selection.dispatch_resource_scan(
        importer,
        is_anthem_source=False,
        source_record=_upmc_source_record(),
        resource_type="Practitioner",
        model=importer.ProviderDirectoryPractitioner,
        checkpoint_context=ctx,
        checkpoint_start_url=f"{upmc.API_BASE}/Practitioner?_count=100",
        resume_state=_empty_resume_state(),
        page_count=100,
        timeout=30,
        deadline_at=None,
        run_id="run_root_1",
        row_batch_handler=_fake_row_handler,
        row_batch_size=2,
        retain_rows=False,
    )

    assert scan_result.complete is True and scan_result.error is None and scan_result.fetch_mode == "bulk_export"
    assert (scan_result.rows_fetched, scan_result.rows_written, stream_calls[0]) == (5, 5, 2)
    assert written_ids == ["P-0", "P-1", "P-2", "P-3", "P-4"]
    assert scan_result.fetch_diagnostic["last_modified"] == last_modified
    assert scan_result.fetch_diagnostic["etag"] == etag
    assert scan_result.fetch_diagnostic["committed_bytes"] == len(ndjson_body)
    assert saved_checkpoints[-1]["next_url"] is None and saved_checkpoints[-1]["rows_processed"] == 5


@pytest.mark.asyncio
async def test_upmc_optional_insurance_plan_404_completes_while_required_404_fails(monkeypatch):
    """Optional InsurancePlan 404 completes with 0 rows while required Location 404 fails."""
    upmc_bulk.clear_manifest_cache()
    manifest_bytes = json.dumps(_manifest_payload()).encode("utf-8")

    def _responder(url: str, _header_map: dict[str, str]) -> _FakeResponse:
        if url == upmc.GROUP_EXPORT_URL:
            return _FakeResponse(202, headers={"Content-Location": upmc.EXPORT_STATUS_URL})
        if url == upmc.EXPORT_STATUS_URL:
            return _FakeResponse(200, body=manifest_bytes)
        if url.endswith("/InsurancePlan.ndjson") or url.endswith("/Location.ndjson"):
            return _FakeResponse(404)
        raise AssertionError(f"Unexpected URL: {url}")

    saved_checkpoints: list[dict[str, Any]] = []

    async def _fake_save_checkpoint(_ctx, resource_type: str, **kwargs: Any) -> None:
        saved_checkpoints.append({"resource_type": resource_type, **kwargs})

    monkeypatch.setattr(importer, "_bulk_client_session", lambda: _FakeBulkSession(_responder))
    monkeypatch.setattr(importer, "_save_pagination_checkpoint", _fake_save_checkpoint)

    ctx = SimpleNamespace(dataset_id="ds_1", acquisition_root_run_id="run_root_2")
    ip_result = await upmc_bulk.maybe_fetch_resource_rows(
        importer,
        source_record=_upmc_source_record(),
        resource_type="InsurancePlan",
        model=importer.ProviderDirectoryInsurancePlan,
        checkpoint_context=ctx,
        checkpoint_start_url=f"{upmc.API_BASE}/InsurancePlan?_count=100",
        resume_state=_empty_resume_state(),
        page_count=100,
        timeout=30,
        deadline_at=None,
        run_id="run_root_2",
        row_batch_handler=None,
    )
    assert ip_result is not None and ip_result.complete is True and ip_result.error is None
    assert ip_result.rows_fetched == 0 and ip_result.fetch_diagnostic["optional_missing_http_404"] is True
    assert saved_checkpoints[-1]["next_url"] is None

    loc_result = await upmc_bulk.maybe_fetch_resource_rows(
        importer,
        source_record=_upmc_source_record(),
        resource_type="Location",
        model=importer.ProviderDirectoryLocation,
        checkpoint_context=ctx,
        checkpoint_start_url=f"{upmc.API_BASE}/Location?_count=100",
        resume_state=_empty_resume_state(),
        page_count=100,
        timeout=30,
        deadline_at=None,
        run_id="run_root_2",
        row_batch_handler=None,
    )
    assert loc_result is not None and loc_result.complete is False
    assert loc_result.error == "upmc_bulk_output_http_404:Location"


@pytest.mark.asyncio
async def test_upmc_bulk_fails_closed_on_validator_change(monkeypatch):
    upmc_bulk.clear_manifest_cache()
    manifest_bytes = json.dumps(_manifest_payload()).encode("utf-8")
    body = (json.dumps({"resourceType": "Organization", "id": "----1", "name": "UPMC Health Plan"}) + "\r\n").encode(
        "utf-8"
    )

    def _changed_responder(url: str, header_map: dict[str, str]) -> _FakeResponse:
        if url == upmc.GROUP_EXPORT_URL:
            return _FakeResponse(202, headers={"Content-Location": upmc.EXPORT_STATUS_URL})
        if url == upmc.EXPORT_STATUS_URL:
            return _FakeResponse(200, body=manifest_bytes)
        if url.endswith("/Organization.ndjson") and header_map.get("Range") == "bytes=0-0":
            return _FakeResponse(412)
        raise AssertionError(f"Unexpected URL: {url}")

    monkeypatch.setattr(importer, "_bulk_client_session", lambda: _FakeBulkSession(_changed_responder))
    ctx = SimpleNamespace(dataset_id="ds_1", acquisition_root_run_id="run_root_3")
    changed_result = await upmc_bulk.maybe_fetch_resource_rows(
        importer,
        source_record=_upmc_source_record(),
        resource_type="Organization",
        model=importer.ProviderDirectoryOrganization,
        checkpoint_context=ctx,
        checkpoint_start_url=f"{upmc.API_BASE}/Organization?_count=100",
        resume_state=SimpleNamespace(
            complete=False,
            rows_processed=1,
            pages_processed=1,
            completeness={
                upmc.CHECKPOINT_STATE_KEY: {
                    "etag": "0xOLD",
                    "content_length_bytes": len(body),
                    "committed_bytes": 10,
                }
            },
        ),
        page_count=100,
        timeout=30,
        deadline_at=None,
        run_id="run_root_3",
        row_batch_handler=None,
    )
    assert changed_result is not None and changed_result.complete is False
    assert changed_result.error == "upmc_bulk_output_changed"


@pytest.mark.asyncio
async def test_upmc_bulk_fails_closed_on_truncated_stream(monkeypatch):
    upmc_bulk.clear_manifest_cache()
    manifest_bytes = json.dumps(_manifest_payload()).encode("utf-8")
    body = (json.dumps({"resourceType": "Organization", "id": "----1", "name": "UPMC Health Plan"}) + "\r\n").encode(
        "utf-8"
    )

    def _truncated_responder(url: str, header_map: dict[str, str]) -> _FakeResponse:
        if url == upmc.GROUP_EXPORT_URL:
            return _FakeResponse(202, headers={"Content-Location": upmc.EXPORT_STATUS_URL})
        if url == upmc.EXPORT_STATUS_URL:
            return _FakeResponse(200, body=manifest_bytes)
        if url.endswith("/Organization.ndjson"):
            if header_map.get("Range") == "bytes=0-0":
                return _FakeResponse(
                    206,
                    body=body[:1],
                    headers={"ETag": "0xABC", "Content-Length": "1", "Content-Range": f"bytes 0-0/{len(body) + 50}"},
                )
            return _FakeResponse(200, body=body, headers={"ETag": "0xABC", "Content-Length": str(len(body) + 50)})
        raise AssertionError(f"Unexpected URL: {url}")

    monkeypatch.setattr(importer, "_bulk_client_session", lambda: _FakeBulkSession(_truncated_responder))
    ctx = SimpleNamespace(dataset_id="ds_1", acquisition_root_run_id="run_root_4")
    trunc_result = await upmc_bulk.maybe_fetch_resource_rows(
        importer,
        source_record=_upmc_source_record(),
        resource_type="Organization",
        model=importer.ProviderDirectoryOrganization,
        checkpoint_context=ctx,
        checkpoint_start_url=f"{upmc.API_BASE}/Organization?_count=100",
        resume_state=_empty_resume_state(),
        page_count=100,
        timeout=30,
        deadline_at=None,
        run_id="run_root_4",
        row_batch_handler=None,
    )
    assert trunc_result is not None and trunc_result.complete is False
    assert trunc_result.error == "upmc_bulk_output_length_mismatch"


@pytest.mark.asyncio
async def test_upmc_close_references_synthesizes_missing_network_organizations(monkeypatch):
    stored_by_type = {
        "Organization": [{"resource_id": "----1"}],
        "PractitionerRole": [
            {"network_refs": ["Organization/Network-0000010000010001100007"]},
            {"network_refs": ["Organization/Network-0000010000010001300001"]},
        ],
        "OrganizationAffiliation": [
            {"network_refs": ["Organization/Network-0000010000010001100006-2"]},
            {"network_refs": ["Organization/Network-0000010000010001100007"]},
        ],
    }

    async def _fake_stored_rows(_directory, _dataset_id, resource_type: str):
        for stored_entry in stored_by_type.get(resource_type, ()):
            yield stored_entry

    persisted_batches: list[tuple[type, list[dict[str, Any]]]] = []

    async def _fake_persist(model: type, batch_rows: list[dict[str, Any]]) -> int:
        persisted_batches.append((model, batch_rows))
        return len(batch_rows)

    monkeypatch.setattr(uhc_scan, "_stored_rows", _fake_stored_rows)
    monkeypatch.setattr(importer, "is_source_storage_required", lambda: True)

    diagnostics_by_type = {
        rt: {"complete": True, "collection_complete": True, "error": None, "bounded": False} for rt in upmc.RESOURCES
    }
    count_by_type = {"Organization": 1, "PractitionerRole": 2, "OrganizationAffiliation": 2}
    await uhc_scan.close_references(
        importer,
        _upmc_source_record(),
        _fake_persist,
        diagnostics_by_type,
        count_by_type,
        timeout=30,
        run_id="run_close_1",
    )

    assert len(persisted_batches) == 1
    model, network_rows = persisted_batches[0]
    assert model is importer.ProviderDirectoryOrganization
    assert [network_row["resource_id"] for network_row in network_rows] == [
        "Network-0000010000010001100006-2",
        "Network-0000010000010001100007",
        "Network-0000010000010001300001",
    ]
    assert all(network_row["part_of_ref"] == "Organization/----1" for network_row in network_rows)
    assert network_rows[0]["name"] == "UPMC Health Plan Network 0000010000010001100006-2"
    assert count_by_type["Organization"] == 4
    assert diagnostics_by_type["Organization"]["upmc_networks"]["rows_written"] == 3


_OUTPUT_DIR = "https://content.upmchp.com/fhir/ProviderDirectory"


def _make_scanner(
    resource_type: str = "Organization", *, deadline_at: float | None = None
) -> upmc_bulk.UpmcBulkScanner:
    return upmc_bulk.UpmcBulkScanner(
        importer,
        upmc_bulk.UpmcBulkRequest(
            source_record=_upmc_source_record(),
            resource_type=resource_type,
            model=importer.ProviderDirectoryOrganization,
            checkpoint_context=None,
            checkpoint_start_url=f"{upmc.API_BASE}/{resource_type}",
            resume_state=_empty_resume_state(),
            page_count=100,
            timeout=10,
            deadline_at=deadline_at,
            run_id="r_err",
            row_batch_handler=None,
        ),
    )


def test_upmc_normalization_edge_cases_and_url_allowlists():
    assert upmc.is_allowed_export_url("https://apis.upmchp.com/FHIR/R4/Group/ProviderDirectory/$export") is True
    assert upmc.is_allowed_export_url("http://apis.upmchp.com/FHIR/R4/Group/ProviderDirectory/$export") is False
    assert upmc.is_allowed_export_url("https://evil.example/FHIR/R4/Group/ProviderDirectory/$export") is False
    assert upmc.is_allowed_output_url(f"{_OUTPUT_DIR}/Location.ndjson") is True
    assert upmc.is_allowed_output_url("https://evil.example/fhir/ProviderDirectory/Location.ndjson") is False

    assert upmc.canonical_network_name("not-a-network") is None
    assert upmc._safe_network_organization_id(importer, "Practitioner/1") is None
    assert upmc._safe_network_organization_id(importer, "Organization/----1") is None

    other_dict = {"resourceType": "Location", "position": {"latitude": -79.9, "longitude": 40.4}}
    assert upmc.normalize_resource_and_url("other_source", other_dict, "u") == (other_dict, "u")
    no_pos_dict = {"resourceType": "Location", "id": "L1"}
    assert upmc.normalize_resource_and_url(upmc.SOURCE_ID, no_pos_dict, None)[0] is no_pos_dict
    bad_coords_dict = {"resourceType": "Location", "position": {"latitude": True, "longitude": "abc"}}
    assert upmc.normalize_resource_and_url(upmc.SOURCE_ID, bad_coords_dict, None)[0] is bad_coords_dict
    no_org_dict = {"resourceType": "OrganizationAffiliation", "id": "OA1"}
    assert upmc.normalize_resource_and_url(upmc.SOURCE_ID, no_org_dict, None)[0] is no_org_dict
    same_org_dict = {"resourceType": "OrganizationAffiliation", "organization": {"reference": "Organization/----1"}}
    assert upmc.normalize_resource_and_url(upmc.SOURCE_ID, same_org_dict, None)[0] is same_org_dict
    no_ext_dict = {"resourceType": "PractitionerRole", "id": "PR1"}
    assert upmc.normalize_resource_and_url(upmc.SOURCE_ID, no_ext_dict, None)[0] is no_ext_dict
    unchanged_ext_dict = {
        "resourceType": "PractitionerRole",
        "extension": [
            "non-dict",
            {"url": upmc.PLANNET_NETWORK_REF_URL, "valueReference": {"reference": "Organization/Network-1"}},
            {"url": upmc.PLANNET_NETWORK_REF_URL, "valueReference": {"reference": 123}},
        ],
    }
    assert upmc.normalize_resource_and_url(upmc.SOURCE_ID, unchanged_ext_dict, None)[0] is unchanged_ext_dict


@pytest.mark.asyncio
async def test_upmc_probe_failure_paths(monkeypatch):
    async def _unreachable(_source, _url, *, timeout):
        del timeout
        return 503, None, "http_503", 10

    monkeypatch.setattr(importer, "_fetch_source_json", _unreachable)
    probe_map, cap = await upmc.probe(importer, _upmc_source_record(), timeout=10, run_id="r1")
    assert probe_map["status"] == "unreachable" and cap is None

    async def _bad_meta(_source, _url, *, timeout):
        del timeout
        return 200, {"resourceType": "OperationOutcome"}, None, 10

    monkeypatch.setattr(importer, "_fetch_source_json", _bad_meta)
    probe_map, cap = await upmc.probe(importer, _upmc_source_record(), timeout=10, run_id="r2")
    assert probe_map["status"] == "metadata_error" and cap == {"resourceType": "OperationOutcome"}

    async def _ok_meta(_source, _url, *, timeout):
        del timeout
        return 200, {"resourceType": "CapabilityStatement"}, None, 10

    monkeypatch.setattr(importer, "_fetch_source_json", _ok_meta)
    monkeypatch.setattr(importer, "_bulk_client_session", lambda: _FakeBulkSession(lambda _u, _h: _FakeResponse(500)))
    probe_map, cap = await upmc.probe(importer, _upmc_source_record(), timeout=10, run_id="r3")
    assert probe_map["status"] == "resource_error" and probe_map["error"] == "upmc_bulk_start_http_500"
    assert cap == {"resourceType": "CapabilityStatement"}


@pytest.mark.asyncio
async def test_upmc_close_references_early_exits_and_missing_dataset(monkeypatch):
    async def _never_persist(_model, _rows):
        raise AssertionError("persist should not be called")

    await upmc.close_references(
        importer, {"api_base": "https://other.invalid"}, _never_persist, {}, {}, timeout=5, run_id="r"
    )
    incomplete_by_type = {"Organization": {"complete": False, "error": "boom"}}
    await upmc.close_references(
        importer, _upmc_source_record(), _never_persist, incomplete_by_type, {}, timeout=5, run_id="r"
    )

    monkeypatch.setattr(importer, "is_source_storage_required", lambda: False)
    ok_by_type = {"Organization": {"complete": True, "collection_complete": True, "error": None, "bounded": False}}
    await upmc.close_references(importer, _upmc_source_record(), _never_persist, ok_by_type, {}, timeout=5, run_id="r")

    monkeypatch.setattr(importer, "is_source_storage_required", lambda: True)
    await upmc.close_references(importer, _upmc_source_record(), _never_persist, ok_by_type, {}, timeout=5, run_id="r")

    with_role_by_type = {**ok_by_type, "PractitionerRole": dict(ok_by_type["Organization"])}
    no_ds_dict = {**_upmc_source_record(), "_endpoint_dataset_id": None}
    await upmc.close_references(importer, no_ds_dict, _never_persist, with_role_by_type, {}, timeout=5, run_id="r")
    assert with_role_by_type["Organization"]["error"] == upmc.NETWORK_CLOSURE_STORAGE_ERROR

    async def _empty_rows(_dir, _ds, _rt):
        if False:
            yield {}

    monkeypatch.setattr(uhc_scan, "_stored_rows", _empty_rows)
    clean_by_type = {
        "Organization": {"complete": True, "collection_complete": True, "error": None, "bounded": False},
        "PractitionerRole": {"complete": True, "collection_complete": True, "error": None, "bounded": False},
    }
    await upmc.close_references(
        importer, _upmc_source_record(), _never_persist, clean_by_type, {}, timeout=5, run_id="r"
    )
    assert "upmc_networks" not in clean_by_type["Organization"]


def test_upmc_manifest_validation_rejects_malformed_payloads():
    for bad_ts in ("", "not-a-date", "2026-12-05T06:00:00"):
        with pytest.raises(ValueError):
            upmc_bulk._valid_iso_timestamp(bad_ts)

    base_manifest = _manifest_payload()
    bad_manifests = [
        "not-a-dict",
        {**base_manifest, "requiresAccessToken": True},
        {**base_manifest, "error": ["boom"]},
        {**base_manifest, "request": "https://evil.example/$export"},
        {**base_manifest, "output": []},
        {**base_manifest, "output": ["bad"]},
        {**base_manifest, "output": [{"type": "Location", "url": "https://evil.example/a.ndjson"}]},
    ]
    for candidate in bad_manifests:
        with pytest.raises(ValueError):
            upmc_bulk._validate_manifest_payload(candidate, status_url=upmc.EXPORT_STATUS_URL)


def test_upmc_probe_validator_and_stream_response_error_contracts():
    url = f"{_OUTPUT_DIR}/Location.ndjson"
    bad_probe_headers = [
        {"content-encoding": "gzip", "etag": "0x1", "content-range": "bytes 0-0/10", "content-length": "1"},
        {"etag": 'W/"weak"', "content-range": "bytes 0-0/10", "content-length": "1"},
        {"etag": "0x1", "content-range": "bytes 0-0/0", "content-length": "1"},
        {"etag": "0x1", "content-range": "bytes 0-0/10", "content-length": "2"},
    ]
    for hdrs in bad_probe_headers:
        with pytest.raises(ValueError):
            upmc_bulk._parse_probe_validator(url, hdrs)

    validator = upmc_bulk.UpmcOutputValidator(url=url, etag="0x1", content_length_bytes=100, last_modified=None)
    assert (
        upmc_bulk._stream_response_error(206, {}, validator, resume_offset=0)
        == "upmc_bulk_output_range_response_invalid"
    )
    assert upmc_bulk._stream_response_error(500, {}, validator, resume_offset=0) == "upmc_bulk_output_http_500"
    assert (
        upmc_bulk._stream_response_error(200, {"content-encoding": "gzip"}, validator, resume_offset=0)
        == "upmc_bulk_output_encoding_unsupported"
    )
    assert (
        upmc_bulk._stream_response_error(200, {"etag": "0x2"}, validator, resume_offset=0)
        == "upmc_bulk_output_etag_mismatch"
    )
    assert (
        upmc_bulk._stream_response_error(200, {"etag": "0x1", "content-length": "x"}, validator, resume_offset=0)
        == "upmc_bulk_output_length_invalid"
    )
    assert (
        upmc_bulk._stream_response_error(
            206, {"etag": "0x1", "content-length": "50", "content-range": "bad"}, validator, resume_offset=50
        )
        == "upmc_bulk_output_content_range_invalid"
    )
    assert (
        upmc_bulk._stream_response_error(
            206,
            {"etag": "0x1", "content-length": "49", "content-range": "bytes 50-99/100"},
            validator,
            resume_offset=50,
        )
        == "upmc_bulk_output_content_range_invalid"
    )
    assert upmc_bulk._retry_after_seconds({"retry-after": "5"}) == 5.0
    assert upmc_bulk._retry_after_seconds({"retry-after": "invalid"}) == upmc_bulk.DEFAULT_POLL_DELAY_SECONDS


@pytest.mark.asyncio
async def test_upmc_discover_export_manifest_polling_and_error_modes(monkeypatch):
    monkeypatch.setattr(upmc_bulk.asyncio, "sleep", _noop_sleep)
    manifest_bytes = json.dumps(_manifest_payload()).encode("utf-8")

    manifest, err = await upmc_bulk.discover_export_manifest(
        importer, timeout=10, session=_FakeBulkSession(lambda _u, _h: _FakeResponse(200, body=manifest_bytes))
    )
    assert manifest is not None and err is None
    _, err = await upmc_bulk.discover_export_manifest(
        importer, timeout=10, session=_FakeBulkSession(lambda _u, _h: _FakeResponse(200, body=b"{}"))
    )
    assert err == "upmc_bulk_manifest_requires_access_token"
    _, err = await upmc_bulk.discover_export_manifest(
        importer, timeout=10, session=_FakeBulkSession(lambda _u, _h: _FakeResponse(202, headers={}))
    )
    assert err == "upmc_bulk_missing_status_url"
    _, err = await upmc_bulk.discover_export_manifest(
        importer,
        timeout=10,
        session=_FakeBulkSession(
            lambda _u, _h: _FakeResponse(202, headers={"Content-Location": "https://evil.example/s"})
        ),
    )
    assert err == "upmc_bulk_untrusted_status_url"

    poll_counts = [0]

    def _polling_responder(url: str, _hdrs: dict[str, str]) -> _FakeResponse:
        if url == upmc.GROUP_EXPORT_URL:
            return _FakeResponse(202, headers={"Content-Location": upmc.EXPORT_STATUS_URL})
        poll_counts[0] += 1
        return (
            _FakeResponse(202, headers={"Retry-After": "1"})
            if poll_counts[0] == 1
            else _FakeResponse(200, body=manifest_bytes)
        )

    manifest, err = await upmc_bulk.discover_export_manifest(
        importer, timeout=10, session=_FakeBulkSession(_polling_responder)
    )
    assert manifest is not None and err is None and poll_counts[0] == 2

    def _boom(_u: str, _h: dict[str, str]) -> _FakeResponse:
        raise TimeoutError("timed out")

    _, err = await upmc_bulk.discover_export_manifest(importer, timeout=10, session=_FakeBulkSession(_boom))
    assert err == "upmc_bulk_transport_timeouterror"


@pytest.mark.asyncio
async def test_upmc_bulk_scanner_bypass_and_completed_checkpoint(monkeypatch):
    upmc_bulk.clear_manifest_cache()
    monkeypatch.setattr(importer, "source_checkpoint_transaction", _noop_checkpoint_tx)
    non_upmc = await upmc_bulk.maybe_fetch_resource_rows(
        importer,
        source_record={"source_id": "other", "api_base": "https://example.org/fhir"},
        resource_type="Location",
        model=importer.ProviderDirectoryLocation,
        checkpoint_context=None,
        checkpoint_start_url="https://example.org/fhir/Location",
        resume_state=None,
        page_count=100,
        timeout=10,
        deadline_at=None,
        run_id="r",
        row_batch_handler=None,
    )
    assert non_upmc is None

    done_state = SimpleNamespace(
        complete=True,
        rows_processed=3,
        pages_processed=1,
        completeness={upmc.CHECKPOINT_STATE_KEY: {"complete": True, "etag": "0x1"}},
    )
    done_res = await upmc_bulk.maybe_fetch_resource_rows(
        importer,
        source_record=_upmc_source_record(),
        resource_type="Organization",
        model=importer.ProviderDirectoryOrganization,
        checkpoint_context=None,
        checkpoint_start_url=f"{upmc.API_BASE}/Organization",
        resume_state=done_state,
        page_count=100,
        timeout=10,
        deadline_at=None,
        run_id="r",
        row_batch_handler=None,
    )
    assert done_res is not None and done_res.complete is True and done_res.rows_fetched == 3


@pytest.mark.asyncio
async def test_upmc_bulk_scanner_trailing_line_retain_and_progress_callback(monkeypatch):
    upmc_bulk.clear_manifest_cache()
    monkeypatch.setattr(importer, "source_checkpoint_transaction", _noop_checkpoint_tx)
    body = b"\r\n" + json.dumps({"resourceType": "Organization", "id": "----1", "name": "UPMC"}).encode("utf-8")
    manifest_bytes = json.dumps(_manifest_payload()).encode("utf-8")
    progress_events: list[dict[str, Any]] = []

    def _trailing_responder(url: str, hdrs: dict[str, str]) -> _FakeResponse:
        if url == upmc.GROUP_EXPORT_URL:
            return _FakeResponse(200, body=manifest_bytes)
        if hdrs.get("Range") == "bytes=0-0":
            return _FakeResponse(
                206,
                body=body[:1],
                headers={"ETag": "0x1", "Content-Length": "1", "Content-Range": f"bytes 0-0/{len(body)}"},
            )
        return _FakeResponse(200, body=body, headers={"ETag": "0x1", "Content-Length": str(len(body))})

    monkeypatch.setattr(importer, "_bulk_client_session", lambda: _FakeBulkSession(_trailing_responder))
    retained_res = await upmc_bulk.maybe_fetch_resource_rows(
        importer,
        source_record=_upmc_source_record(),
        resource_type="Organization",
        model=importer.ProviderDirectoryOrganization,
        checkpoint_context=None,
        checkpoint_start_url=f"{upmc.API_BASE}/Organization",
        resume_state=_empty_resume_state(),
        page_count=100,
        timeout=10,
        deadline_at=None,
        run_id="r_trail",
        row_batch_handler=None,
        retain_rows=True,
        timing_progress_callback=progress_events.append,
    )
    assert retained_res is not None and retained_res.complete is True
    assert len(retained_res.rows) == 1 and len(progress_events) == 1


@pytest.mark.asyncio
async def test_upmc_bulk_scanner_parse_and_manifest_error_branches():
    scanner = _make_scanner("Organization")
    assert scanner._parse_ndjson_line(b"   ", "u") == (None, None)
    assert scanner._parse_ndjson_line(b"{bad", "u") == (None, "invalid_ndjson")
    assert scanner._parse_ndjson_line(b"[1,2]", "u") == (None, "invalid_ndjson")
    assert scanner._parse_ndjson_line(b'{"resourceType":"Organization","id":"\xff"}', "u") == (None, "invalid_ndjson")
    assert scanner._parse_ndjson_line(b'{"resourceType":"Location","id":"1"}', "u") == (
        None,
        "upmc_bulk_output_resource_type_mismatch",
    )

    empty_manifest = upmc_bulk.UpmcBulkManifest(
        export_request_url=upmc.GROUP_EXPORT_URL,
        status_url=upmc.EXPORT_STATUS_URL,
        transaction_time="2026-12-05T06:27:29+00:00",
        outputs_by_type={},
    )
    _, missing_res = await scanner._resolve_output_and_validator(
        _FakeBulkSession(lambda _u, _h: _FakeResponse(200)), empty_manifest, {}
    )
    assert missing_res is not None and missing_res.error == "upmc_bulk_output_missing:Organization"

    dup_manifest = upmc_bulk.UpmcBulkManifest(
        export_request_url=upmc.GROUP_EXPORT_URL,
        status_url=upmc.EXPORT_STATUS_URL,
        transaction_time="2026-12-05T06:27:29+00:00",
        outputs_by_type={"Organization": (f"{_OUTPUT_DIR}/a.ndjson", f"{_OUTPUT_DIR}/b.ndjson")},
    )
    _, dup_res = await scanner._resolve_output_and_validator(
        _FakeBulkSession(lambda _u, _h: _FakeResponse(200)), dup_manifest, {}
    )
    assert dup_res is not None and dup_res.error == "upmc_bulk_unexpected_output_count:2"


@pytest.mark.asyncio
async def test_upmc_bulk_scanner_probe_offset_and_deadline_branches(monkeypatch):
    monkeypatch.setattr(importer, "source_checkpoint_transaction", _noop_checkpoint_tx)
    scanner = _make_scanner("Organization", deadline_at=0.0)
    url = f"{_OUTPUT_DIR}/a.ndjson"
    _, _, err_200 = await scanner._probe_output(
        _FakeBulkSession(lambda _u, _h: _FakeResponse(200)), url, expected_etag=None
    )
    assert err_200 == "upmc_bulk_output_range_response_invalid"
    _, _, err_500 = await scanner._probe_output(
        _FakeBulkSession(lambda _u, _h: _FakeResponse(500)), url, expected_etag=None
    )
    assert err_500 == "upmc_bulk_output_http_500"
    _, _, err_hdr = await scanner._probe_output(
        _FakeBulkSession(lambda _u, _h: _FakeResponse(206, headers={})), url, expected_etag=None
    )
    assert err_hdr == "upmc_bulk_output_strong_etag_required"

    def _boom(_u: str, _h: dict[str, str]) -> _FakeResponse:
        raise TimeoutError("probe timeout")

    _, _, err_net = await scanner._probe_output(_FakeBulkSession(_boom), url, expected_etag=None)
    assert err_net == "upmc_bulk_transport_timeouterror"

    empty_manifest = upmc_bulk.UpmcBulkManifest(
        export_request_url=upmc.GROUP_EXPORT_URL,
        status_url=upmc.EXPORT_STATUS_URL,
        transaction_time="2026-12-05T06:27:29+00:00",
        outputs_by_type={},
    )
    validator = upmc_bulk.UpmcOutputValidator(url=url, etag="0x1", content_length_bytes=10, last_modified=None)
    bad_offset_res = await scanner._stream_validated_output(
        _FakeBulkSession(lambda _u, _h: _FakeResponse(200)), empty_manifest, validator, {"committed_bytes": 99}
    )
    assert bad_offset_res.error == "upmc_bulk_checkpoint_offset_invalid"

    done_offset_res = await scanner._stream_validated_output(
        _FakeBulkSession(lambda _u, _h: _FakeResponse(200)), empty_manifest, validator, {"committed_bytes": 10}
    )
    assert done_offset_res.complete is True and done_offset_res.error is None

    deadline_res = await scanner._stream_validated_output(
        _FakeBulkSession(
            lambda _u, _h: _FakeResponse(200, body=b"0123456789", headers={"ETag": "0x1", "Content-Length": "10"})
        ),
        empty_manifest,
        validator,
        {"committed_bytes": 0},
    )
    assert deadline_res.deadline_reached is True and deadline_res.error is None


def _make_duplicate_practitioner_ndjson() -> tuple[bytes, int]:
    """P-0 repeats with only a random extension element id changed; P-1 repeats with a different name."""
    practitioner_lines = [json.loads(line) for line in _make_practitioner_ndjson(5).decode("utf-8").splitlines()]
    for practitioner, element_id in zip(practitioner_lines, ("ext-a", "ext-b", "ext-c", "ext-d", "ext-e")):
        practitioner["extension"] = [{"id": element_id, "url": "u"}]
    repeated_same_by_field = {
        **practitioner_lines[0],
        "extension": [{**practitioner_lines[0]["extension"][0], "id": "ext-z"}],
    }
    repeated_changed_by_field = {**practitioner_lines[1], "name": [{"family": "Renamed", "given": ["Alex"]}]}
    ordered_practitioners = [
        practitioner_lines[0],
        practitioner_lines[1],
        repeated_same_by_field,
        practitioner_lines[2],
    ]
    ordered_practitioners += [repeated_changed_by_field, practitioner_lines[3], practitioner_lines[4]]
    encoded_lines = [(json.dumps(entry) + "\r\n").encode("utf-8") for entry in ordered_practitioners]
    return b"".join(encoded_lines), len(encoded_lines[0]) + len(encoded_lines[1])


async def _scan_duplicate_practitioners(monkeypatch, resume_state: SimpleNamespace) -> tuple[Any, list[str], int]:
    upmc_bulk.clear_manifest_cache()
    ndjson_body, _first_two_bytes = _make_duplicate_practitioner_ndjson()
    stream_calls = [0]
    responder = _make_range_resume_responder(
        json.dumps(_manifest_payload()).encode("utf-8"),
        ndjson_body,
        etag="0xDUP",
        last_modified="Wed, 15 Jan 2025 03:08:06 GMT",
        stream_calls=stream_calls,
    )
    written_ids: list[str] = []

    async def _fake_row_handler(_model: type, batch_rows: list[dict[str, Any]]) -> int:
        written_ids.extend(entry["resource_id"] for entry in batch_rows)
        return len(batch_rows)

    async def _fake_save_checkpoint(*_args: Any, **_kwargs: Any) -> None:
        return None

    monkeypatch.setattr(importer, "_bulk_client_session", lambda: _FakeBulkSession(responder))
    monkeypatch.setattr(importer, "source_checkpoint_transaction", _noop_checkpoint_tx)
    monkeypatch.setattr(importer, "_save_pagination_checkpoint", _fake_save_checkpoint)
    monkeypatch.setattr(upmc_bulk.asyncio, "sleep", _noop_sleep)
    scan_result = await upmc_bulk.maybe_fetch_resource_rows(
        importer,
        source_record=_upmc_source_record(),
        resource_type="Practitioner",
        model=importer.ProviderDirectoryPractitioner,
        checkpoint_context=SimpleNamespace(dataset_id="ds_dup", acquisition_root_run_id="run_dup"),
        checkpoint_start_url=f"{upmc.API_BASE}/Practitioner?_count=100",
        resume_state=resume_state,
        page_count=100,
        timeout=30,
        deadline_at=None,
        run_id="run_dup",
        row_batch_handler=_fake_row_handler,
        row_batch_size=1,
    )
    return scan_result, written_ids, stream_calls[0]


@pytest.mark.asyncio
async def test_upmc_bulk_keeps_first_copy_of_repeated_ids_across_retries(monkeypatch):
    """Repeated ids, equal or not, are skipped and counted, also after a mid-stream retry rewinds."""
    scan_result, written_ids, stream_calls = await _scan_duplicate_practitioners(monkeypatch, _empty_resume_state())

    assert scan_result.complete is True and scan_result.error is None and stream_calls == 2
    assert written_ids == ["P-0", "P-1", "P-2", "P-3", "P-4"]
    assert scan_result.rows_fetched == 5
    assert scan_result.fetch_diagnostic["duplicate_rows_skipped"] == 2


@pytest.mark.asyncio
async def test_upmc_bulk_resume_reseeds_ids_from_stored_rows(monkeypatch):
    """A resumed scan learns earlier ids from the dataset, so a repeat after the checkpoint is skipped."""
    ndjson_body, first_two_bytes = _make_duplicate_practitioner_ndjson()
    stored_by_dataset: dict[tuple[str, str], list[str]] = {("ds_dup", "Practitioner"): ["P-0", "P-1"]}

    async def _fake_stored_rows(_directory, dataset_id, resource_type):
        for resource_id in stored_by_dataset[(dataset_id, resource_type)]:
            yield {"resource_id": resource_id}

    monkeypatch.setattr(uhc_scan, "_stored_rows", _fake_stored_rows)
    checkpoint_state_by_field = {
        "etag": "0xDUP",
        "content_length_bytes": len(ndjson_body),
        "committed_bytes": first_two_bytes,
    }
    resume_state = SimpleNamespace(
        complete=False,
        rows_processed=2,
        pages_processed=1,
        completeness={upmc.CHECKPOINT_STATE_KEY: checkpoint_state_by_field},
    )
    scan_result, written_ids, _stream_calls = await _scan_duplicate_practitioners(monkeypatch, resume_state)

    assert scan_result.complete is True and scan_result.error is None
    assert written_ids == ["P-2", "P-3", "P-4"]
    assert scan_result.rows_fetched == 5
    assert scan_result.fetch_diagnostic["duplicate_rows_skipped"] == 2

# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for Health Payment Systems (HPS) capture, retained replay, and integration."""

from __future__ import annotations

import dataclasses
import importlib
import json
from types import SimpleNamespace

import pytest

from api.provider_directory_sources import provider_directory_source_catalog
from process import hps_directory_capture as capture
from process import hps_directory_contract as contract
from process import hps_directory_integration as integration

directory = importlib.import_module("process.provider_directory_fhir")


def _stub_provider_page() -> dict:
    return {
        "totalElements": 1,
        "totalPages": 1,
        "content": [
            {
                "provider": {
                    "providerId": 1001,
                    "providerFirstName": "Alice",
                    "providerLastName": "Example",
                    "providerNpi": "1619598539",
                    "specialties": [{"specialty": "Family Medicine"}],
                    "providerOffices": [
                        {
                            "officeName": "Example Clinic",
                            "officeAddress1": "100 Main St",
                            "officeCity": "Milwaukee",
                            "officeState": "WI",
                            "officeZip": "53202",
                            "payerIds": [1],
                        }
                    ],
                },
                "officeProviders": None,
            }
        ],
    }


def _stub_hospital_page() -> dict:
    return {
        "totalElements": 1,
        "totalPages": 1,
        "content": [
            {
                "provider": None,
                "officeProviders": {
                    "madaketId": 2002,
                    "officeName": "Example Hospital",
                    "officeAddress1": "200 Oak Ave",
                    "officeCity": "Madison",
                    "officeState": "WI",
                    "officeZip": "53703",
                    "officeType": "Hospital",
                    "payerIds": [4],
                },
            }
        ],
    }


class _StubHpsHTTPClient:
    def __init__(self) -> None:
        self.calls: list[tuple[str, str]] = []

    async def request_json(self, method: str, url: str, *, body=None, cancel_check=None):
        """Return deterministic stub responses for the HPS PDX endpoints."""
        self.calls.append((method, url))
        if url == contract.NETWORKS_URL:
            return [
                {"networkName": "HPS PPO", "payerIds": [1]},
                {"networkName": "HPS Integrated with WPS", "payerIds": [1, 3]},
                {"networkName": "HPS Integrated with Trilogy", "payerIds": [1, 4]},
            ]
        if url == contract.SPECIALTY_MASTER_URL:
            return [{"label": "Family Medicine", "value": "Family Medicine"}]
        if url.startswith(contract.OFFICE_TYPE_SEARCH_URL):
            return {"content": [{"officeType": "Hospital"}], "totalElements": 1, "totalPages": 1}
        if url.startswith(contract.FETCH_URL):
            payer_id = body["payerIds"][0]
            if body.get("speciality") == "Family Medicine" and payer_id == 1:
                return _stub_provider_page()
            if body.get("officeType") == "Hospital" and payer_id == 4:
                return _stub_hospital_page()
            return {"totalElements": 0, "totalPages": 0, "content": []}
        raise AssertionError(f"Unexpected URL: {url}")


@pytest.mark.asyncio
async def test_capture_and_zero_fetch_retained_replay(tmp_path):
    artifact_root = tmp_path / "artifacts"

    client = _StubHpsHTTPClient()
    first = await capture.capture_hps_directory(
        root_run_id="run_hps_1", http_client=client, artifact_root=artifact_root
    )
    assert first.resource_counts == {
        "Location": 2,
        "Organization": 6,
        "OrganizationAffiliation": 2,
        "Practitioner": 1,
        "PractitionerRole": 1,
    }
    resources = list(first.iter_resources())
    assert len(resources) == 12
    assert len(client.calls) > 0

    class _FailClient:
        async def request_json(self, *_args, **_kwargs):
            raise AssertionError("Retained replay must perform zero HTTP requests")

    replayed = await capture.capture_hps_directory(
        root_run_id="run_hps_1",
        require_retained=True,
        http_client=_FailClient(),
        artifact_root=artifact_root,
    )
    assert replayed.capture_id == first.capture_id
    assert replayed.resource_counts == first.resource_counts


def test_catalog_and_integration_registration(monkeypatch):
    monkeypatch.setenv(
        "HLTHPRT_PROVIDER_DIRECTORY_SOURCE_WORKER_ROUTES_JSON",
        json.dumps(
            [
                {
                    "root_run_id": None,
                    "source_id": contract.SOURCE_ID,
                    "endpoint_scope": contract.ENDPOINT_SCOPE,
                    "image": "ghcr.io/example/worker@sha256:" + "a" * 64,
                    "secret_name": "provider-directory-source-hps-v1",
                    "allow_retained_retries": True,
                }
            ]
        ),
    )
    entry = next(item for item in provider_directory_source_catalog()["items"] if item["entry_id"] == contract.ENTRY_ID)
    assert entry["source_ids"] == [contract.SOURCE_ID]
    assert entry["canonical_base"] == contract.ENDPOINT_SCOPE
    assert entry["resource_profile"] == "M5"
    assert entry["runnable"] is True
    assert entry["profile_enabled"] is False
    assert integration.endpoint_contract()["adapter"] == contract.ADAPTER_ID


@pytest.mark.asyncio
async def test_import_group_persists_normalized_m5_families(monkeypatch, tmp_path):
    artifact_root = tmp_path / "artifacts"

    completed = await capture.capture_hps_directory(
        root_run_id="run_hps_2", http_client=_StubHpsHTTPClient(), artifact_root=artifact_root
    )

    async def _fake_capture(**_kwargs):
        return completed

    monkeypatch.setattr(capture, "capture_hps_directory", _fake_capture)

    scope = SimpleNamespace(enabled=lambda _rec: False, credentials={}, expected_binding=None, bindings={})
    fake_source_proxy = SimpleNamespace(current_run=lambda: scope, frozen_credentials=lambda _rec: None)
    monkeypatch.setattr(directory, "source_proxy", fake_source_proxy)

    source_record = integration.source_row("2026-12-08T00:00:00Z")
    checkpoint = SimpleNamespace(acquisition_root_run_id="run_hps_2", dataset_id="pdds_hps", retry_of_run_id=None)
    source_record.update(
        _pagination_checkpoint_context=checkpoint,
        _endpoint_dataset_id="pdds_hps",
        _resource_hash_contract=directory.DEFAULT_RESOURCE_HASH_CONTRACT,
        _semantic_projection_as_of="2026-12-08",
    )

    persisted_batches: list[tuple[object, int]] = []

    async def _persist(model, rows):
        persisted_batches.append((model, len(rows)))
        return len(rows)

    async def _noop(*_args, **_kwargs):
        return None

    summary = await integration.import_group(
        directory,
        source_record,
        run_id="run_hps_2",
        persist=_persist,
        progress_callback=_noop,
        cancel_check=_noop,
    )
    assert sum(count for _model, count in persisted_batches) == 12
    assert summary[0] == [contract.SOURCE_ID]
    assert summary[2] == completed.resource_counts
    assert dataclasses.is_dataclass(completed)


def _provider_page(
    first_name: str,
    last_name: str,
    npi: str,
    *,
    total_elements: int = 11,
    total_pages: int = 2,
    row_count: int = 10,
) -> dict:
    entry_by_field = {
        "provider": {
            "providerId": int(npi[-4:]),
            "providerFirstName": first_name,
            "providerLastName": last_name,
            "providerNpi": npi,
            "specialties": [{"specialty": "Family Medicine"}],
            "providerOffices": [
                {
                    "officeName": "Example Clinic",
                    "officeAddress1": "100 Main St",
                    "officeCity": "Milwaukee",
                    "officeState": "WI",
                    "officeZip": "53202",
                    "payerIds": [1],
                }
            ],
        },
        "officeProviders": None,
    }
    return {
        "totalElements": total_elements,
        "totalPages": total_pages,
        "content": [entry_by_field for _ in range(row_count)],
    }


class _ShiftingResumeHpsClient:
    def __init__(self, *, is_first_attempt: bool) -> None:
        self.is_first_attempt = is_first_attempt

    async def request_json(self, _method: str, url: str, *, body=None, cancel_check=None):
        """Fail on page 1 during attempt 1, then serve updated page 0 and page 1 on resume."""
        if url == contract.NETWORKS_URL:
            return [
                {"networkName": "HPS PPO", "payerIds": [1]},
                {"networkName": "HPS Integrated with WPS", "payerIds": [1, 3]},
                {"networkName": "HPS Integrated with Trilogy", "payerIds": [1, 4]},
            ]
        if url == contract.SPECIALTY_MASTER_URL:
            return [{"label": "Family Medicine", "value": "Family Medicine"}]
        if url.startswith(contract.OFFICE_TYPE_SEARCH_URL):
            return {"content": [], "totalElements": 0, "totalPages": 0}
        if url.startswith(contract.FETCH_URL) and body["payerIds"][0] == 1:
            if "page=0" in url:
                if self.is_first_attempt:
                    return _provider_page(
                        "Alice", "Stale", "1619598539", total_elements=11, total_pages=2, row_count=10
                    )
                return _provider_page("Carol", "Fresh", "1245319599", total_elements=11, total_pages=2, row_count=10)
            if "page=1" in url:
                if self.is_first_attempt:
                    raise contract.HpsDirectoryError("hps_directory_http_failed")
                return _provider_page("Dave", "Fresh", "1912553314", total_elements=11, total_pages=2, row_count=1)
        return {"totalElements": 0, "totalPages": 0, "content": []}


@pytest.mark.asyncio
async def test_incomplete_slice_invalidates_stale_pages_on_resume(tmp_path):
    """Recapture an incomplete slice from page 0 and allow verified retry to resume."""
    artifact_root = tmp_path / "artifacts"
    with pytest.raises(contract.HpsDirectoryError, match="hps_directory_http_failed"):
        await capture.capture_hps_directory(
            root_run_id="run_hps_resume",
            http_client=_ShiftingResumeHpsClient(is_first_attempt=True),
            artifact_root=artifact_root,
        )

    store = capture.HpsCaptureStore(artifact_root / "run_hps_resume" / "capture.sqlite3")
    try:
        assert store.persisted_pages("1|specialty|Family Medicine") == {0}
        assert not store.is_slice_completed("1|specialty|Family Medicine")
    finally:
        store.close()

    with pytest.raises(contract.HpsDirectoryError, match="hps_directory_retained_capture_required"):
        await capture.capture_hps_directory(
            root_run_id="run_hps_missing_checkpoint",
            require_retained=True,
            allow_incomplete_resume=True,
            http_client=_ShiftingResumeHpsClient(is_first_attempt=False),
            artifact_root=artifact_root,
        )

    completed = await capture.capture_hps_directory(
        root_run_id="run_hps_resume",
        require_retained=True,
        allow_incomplete_resume=True,
        http_client=_ShiftingResumeHpsClient(is_first_attempt=False),
        artifact_root=artifact_root,
    )
    practitioner_ids = [
        resource["id"] for resource in completed.iter_resources() if resource["resourceType"] == "Practitioner"
    ]
    assert practitioner_ids == ["hps-npi-1245319599", "hps-npi-1912553314"]


@pytest.mark.asyncio
async def test_tampered_capture_sha256_rejected_on_replay(tmp_path):
    artifact_root = tmp_path / "artifacts"
    await capture.capture_hps_directory(
        root_run_id="run_hps_tamper", http_client=_StubHpsHTTPClient(), artifact_root=artifact_root
    )
    manifest_path = artifact_root / "run_hps_tamper" / "complete.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    original = manifest["capture_sha256"]
    manifest["capture_sha256"] = ("0" if original[0] != "0" else "1") + original[1:]
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")

    with pytest.raises(contract.HpsDirectoryError, match="hps_directory_manifest_invalid"):
        await capture.capture_hps_directory(
            root_run_id="run_hps_tamper",
            require_retained=True,
            http_client=_StubHpsHTTPClient(),
            artifact_root=artifact_root,
        )


def test_http_client_uses_production_bound_source_proxy_contract(monkeypatch):
    from process.ext import source_http_proxy

    policy_by_field = {
        "version": 1,
        "revision": "rev-1",
        "sources": [
            {
                "source_id": contract.SOURCE_ID,
                "endpoint_scope": contract.ENDPOINT_SCOPE,
                "use_proxy": True,
            }
        ],
    }
    pool_by_field = {
        "version": 1,
        "revision": "pool-1",
        "proxies": [
            {"id": "proxy-a", "url": "http://user:pass@198.51.100.10:8080"},
            {"id": "proxy-b", "url": "http://user:pass@198.51.100.11:8080"},
        ],
    }
    monkeypatch.setenv(source_http_proxy.POLICY_ENV, json.dumps(policy_by_field))
    monkeypatch.setenv(source_http_proxy.POOL_ENV, json.dumps(pool_by_field))
    cfg = source_http_proxy.SourceProxyConfig.from_environment()
    binding = cfg.bind(contract.SOURCE_ID, contract.ENDPOINT_SCOPE)
    client = capture.HpsHTTPClient(proxy_binding=binding)
    proxy_id, request_options = client._select_proxy(contract.NETWORKS_URL, set())
    assert proxy_id in {"proxy-a", "proxy-b"}
    assert "proxy" in request_options and "proxy_auth" in request_options and "ssl" in request_options
    client._defer_proxy(proxy_id)
    next_id, _next_opts = client._select_proxy(contract.NETWORKS_URL, {proxy_id})
    assert next_id != proxy_id


@pytest.mark.asyncio
async def test_page_bounds_and_consistency_guards_fail_closed(tmp_path):
    class _ShiftingTotalsClient(_StubHpsHTTPClient):
        async def request_json(self, method: str, url: str, *, body=None, cancel_check=None):
            if url.startswith(contract.FETCH_URL) and body["payerIds"][0] == 1 and body.get("speciality"):
                if "page=0" in url:
                    return _provider_page("Alice", "One", "1619598539", total_elements=11, total_pages=2, row_count=10)
                return {"totalElements": 10, "totalPages": 1, "content": []}
            return await super().request_json(method, url, body=body, cancel_check=cancel_check)

    with pytest.raises(contract.HpsDirectoryError, match="hps_directory_page_consistency_failed"):
        await capture.capture_hps_directory(
            root_run_id="run_hps_shift",
            http_client=_ShiftingTotalsClient(),
            artifact_root=tmp_path / "artifacts",
        )

    with pytest.raises(contract.HpsDirectoryError, match="hps_directory_page_bounds_invalid"):
        capture._validate_slice_page_bounds(9999, 1001, [{}] * 10)
    with pytest.raises(contract.HpsDirectoryError, match="hps_directory_slice_exceeds_window"):
        capture._validate_slice_page_bounds(10001, 1001, [{}] * 10)
    capture._validate_slice_page_bounds(10000, 1000, [{}] * 10)


@pytest.mark.asyncio
async def test_fetch_office_types_enforces_bounds_and_consistency():
    class _UnboundedOfficeTypesClient:
        async def request_json(self, _method: str, _url: str, *, body=None, cancel_check=None):
            return {"content": [{"officeType": "Clinic"}] * 10, "totalElements": 9999, "totalPages": 1001}

    with pytest.raises(contract.HpsDirectoryError, match="hps_directory_page_bounds_invalid"):
        await capture._fetch_office_types(_UnboundedOfficeTypesClient(), 1, None)

    class _ShiftingOfficeTypesClient:
        async def request_json(self, _method: str, url: str, *, body=None, cancel_check=None):
            if "page=0" in url:
                return {
                    "content": [{"officeType": f"Type{i}"} for i in range(10)],
                    "totalElements": 11,
                    "totalPages": 2,
                }
            return {"content": [], "totalElements": 10, "totalPages": 1}

    with pytest.raises(contract.HpsDirectoryError, match="hps_directory_page_consistency_failed"):
        await capture._fetch_office_types(_ShiftingOfficeTypesClient(), 1, None)

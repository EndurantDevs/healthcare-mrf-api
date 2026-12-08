# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""End-to-end capture, retry reuse, HTTP error handling, and integration tests for CEC Vision."""

from __future__ import annotations

import importlib
import json
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace

import aiohttp
import pytest

from api.provider_directory_sources import provider_directory_source_catalog
from process import cec_vision_directory_capture as cec_capture
from process import cec_vision_directory_integration as cec_directory
from process import provider_directory_source_failure_control as failure_control
from process import provider_directory_source_selection as source_selection
from process.cec_vision_directory_capture import (
    CecVisionCaptureOptions,
    CecVisionHTTPClient,
    capture_cec_vision_directory,
)
from process.cec_vision_directory_contract import (
    ADAPTER_ID,
    ENDPOINT_SCOPE,
    ENTRY_ID,
    RESOURCE_TYPES,
    SOURCE_ID,
    TRANSPORT,
    CecVisionDirectoryError,
)
from tests.test_cec_vision_directory_normalization import _sample_cec_payload

directory = importlib.import_module("process.provider_directory_fhir")


class _StubCecHTTP:
    def __init__(self, raw_bytes: bytes):
        self._raw_bytes = raw_bytes
        self.origin_requests = 0

    async def fetch_national_directory(self) -> bytes:
        self.origin_requests += 1
        return self._raw_bytes


def _forbid_http(*_args, **_kwargs):
    raise AssertionError("retry must not construct HTTP client when retained capture exists")


async def _stub_npi_resolver(_offices_by_id, clinician_entries):
    return [
        (
            office_id,
            provider_id,
            "1234567893" if cmap["LastName"] == "Vision" else None,
            "tier_1a_address_key" if cmap["LastName"] == "Vision" else "unmatched",
        )
        for office_id, provider_id, _state, cmap in clinician_entries
    ]


class _FakeChunkedContent:
    def __init__(self, chunks: list[bytes]):
        self._chunks = chunks

    async def iter_chunked(self, _size: int):
        for chunk in self._chunks:
            yield chunk


class _FakeResponse:
    def __init__(self, status: int, body: bytes = b"[]", content_type: str = "application/json"):
        self.status = status
        self.headers = {"Content-Type": content_type}
        self.content = _FakeChunkedContent([body])

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_exc):
        return False


class _FakeSession:
    def __init__(self, responses: list[_FakeResponse | Exception]):
        self._responses = list(responses)
        self.calls: list[dict[str, object]] = []

    def post(self, url, **kwargs):
        self.calls.append({"url": url, **kwargs})
        next_response = self._responses.pop(0)
        if isinstance(next_response, Exception):
            raise next_response
        return next_response


@pytest.mark.asyncio
async def test_http_client_single_post_retries_transient_and_holds_on_403(monkeypatch):
    async def _no_sleep(_seconds):
        return None

    monkeypatch.setattr(cec_capture.asyncio, "sleep", _no_sleep)
    sample_bytes = _sample_cec_payload()

    session_retry = _FakeSession([_FakeResponse(503, b"busy", "text/plain"), _FakeResponse(200, sample_bytes)])
    client = CecVisionHTTPClient(session_retry)
    fetched = await client.fetch_national_directory()
    assert fetched == sample_bytes
    assert client.origin_requests == 2
    assert session_retry.calls[0]["data"] == b""
    assert session_retry.calls[0]["allow_redirects"] is False

    session_hold = _FakeSession([_FakeResponse(403, b"forbidden", "text/html")])
    with pytest.raises(CecVisionDirectoryError, match="cec_vision_directory_publisher_hold:http_403"):
        await CecVisionHTTPClient(session_hold).fetch_national_directory()
    assert len(session_hold.calls) == 1

    session_html = _FakeSession([_FakeResponse(200, b"<html>404</html>", "text/html")])
    with pytest.raises(CecVisionDirectoryError, match="cec_vision_directory_response_not_json"):
        await CecVisionHTTPClient(session_html).fetch_national_directory()

    session_err = _FakeSession([aiohttp.ClientError("boom"), aiohttp.ClientError("boom"), aiohttp.ClientError("boom")])
    with pytest.raises(CecVisionDirectoryError, match="cec_vision_directory_transport_failed"):
        await CecVisionHTTPClient(session_err).fetch_national_directory()


@pytest.mark.asyncio
async def test_http_client_rejects_oversized_response(monkeypatch):
    monkeypatch.setattr(cec_capture, "MAX_RESPONSE_BYTES", 32)
    session = _FakeSession([_FakeResponse(200, b"[" + b"x" * 64 + b"]")])
    with pytest.raises(CecVisionDirectoryError, match="cec_vision_directory_response_too_large"):
        await CecVisionHTTPClient(session).fetch_national_directory()


@pytest.mark.asyncio
async def test_capture_retry_reuses_complete_and_retained_raw_zero_http(tmp_path):
    artifact_root = tmp_path / "artifacts"
    sample_bytes = _sample_cec_payload()
    stub_http = _StubCecHTTP(sample_bytes)
    progress_events: list[dict[str, object]] = []

    completed = await capture_cec_vision_directory(
        directory=SimpleNamespace(db=None),
        root_run_id="root-cec-1",
        progress_callback=progress_events.append,
        options=CecVisionCaptureOptions(
            artifact_root=artifact_root,
            http_client_factory=lambda *_a, **_kw: stub_http,
            min_jurisdictions=2,
            npi_resolver=_stub_npi_resolver,
        ),
    )
    assert stub_http.origin_requests == 1
    assert completed.proof["origin_requests"] == 1
    assert completed.proof["retained_raw_reused"] is False
    assert completed.resource_counts["Practitioner"] == 2
    assert len(list(completed.iter_resources())) == sum(completed.resource_counts.values())
    assert any(event.get("phase") == "fetch_national_directory" for event in progress_events)

    # Retry 1: reuses complete.json directly with zero HTTP and zero NPI resolution calls.
    reused_complete = await capture_cec_vision_directory(
        directory=SimpleNamespace(db=None),
        root_run_id="root-cec-1",
        require_retained=True,
        options=CecVisionCaptureOptions(
            artifact_root=artifact_root,
            http_client_factory=_forbid_http,
            min_jurisdictions=2,
            npi_resolver=_forbid_http,
        ),
    )
    assert reused_complete.proof == completed.proof

    # Retry 2: remove complete.json; must reuse raw/providersearch.json.gz with zero HTTP.
    (completed.path / "complete.json").unlink()
    reused_raw = await capture_cec_vision_directory(
        directory=SimpleNamespace(db=None),
        root_run_id="root-cec-1",
        require_retained=True,
        options=CecVisionCaptureOptions(
            artifact_root=artifact_root,
            http_client_factory=_forbid_http,
            min_jurisdictions=2,
            npi_resolver=_stub_npi_resolver,
        ),
    )
    assert reused_raw.proof["retained_raw_reused"] is True
    assert reused_raw.proof["origin_requests"] == 0
    assert reused_raw.proof["capture_sha256"] == completed.proof["capture_sha256"]


@pytest.mark.asyncio
async def test_capture_fails_closed_when_retained_missing_or_corrupted(tmp_path):
    artifact_root = tmp_path / "artifacts"
    with pytest.raises(CecVisionDirectoryError, match="cec_vision_directory_retained_capture_required"):
        await capture_cec_vision_directory(
            directory=SimpleNamespace(db=None),
            root_run_id="missing-root",
            require_retained=True,
            options=CecVisionCaptureOptions(
                artifact_root=artifact_root,
                http_client_factory=_forbid_http,
                min_jurisdictions=2,
            ),
        )

    sample_bytes = _sample_cec_payload()
    completed = await capture_cec_vision_directory(
        directory=SimpleNamespace(db=None),
        root_run_id="tamper-root",
        options=CecVisionCaptureOptions(
            artifact_root=artifact_root,
            http_client_factory=lambda *_a, **_kw: _StubCecHTTP(sample_bytes),
            min_jurisdictions=2,
            npi_resolver=_stub_npi_resolver,
        ),
    )
    (completed.path / "complete.json").unlink()
    (completed.path / "raw" / "providersearch.json.gz").write_bytes(b"\x1f\x8b" + b"corrupt")
    with pytest.raises(CecVisionDirectoryError, match="cec_vision_directory_raw_corrupted"):
        await capture_cec_vision_directory(
            directory=SimpleNamespace(db=None),
            root_run_id="tamper-root",
            require_retained=True,
            options=CecVisionCaptureOptions(
                artifact_root=artifact_root,
                http_client_factory=_forbid_http,
                min_jurisdictions=2,
                npi_resolver=_stub_npi_resolver,
            ),
        )


def test_configured_root_rejects_missing_or_temp_root(monkeypatch, tmp_path):
    monkeypatch.delenv("HLTHPRT_PROVIDER_DIRECTORY_ARTIFACT_ROOT", raising=False)
    with pytest.raises(CecVisionDirectoryError, match="cec_vision_directory_artifact_root_required"):
        cec_capture.configured_root()

    monkeypatch.setenv("HLTHPRT_PROVIDER_DIRECTORY_ARTIFACT_ROOT", str(tmp_path))
    with pytest.raises(CecVisionDirectoryError, match="cec_vision_directory_artifact_root_invalid"):
        cec_capture.configured_root()


def test_registration_selection_catalog_and_retry_locator(monkeypatch):
    source_record = cec_directory.source_row("2026-12-08T00:00:00Z")
    assert cec_directory.is_explicit_selection([SOURCE_ID]) is True
    assert cec_directory.is_explicit_selection(["other"]) is False
    with pytest.raises(ValueError, match="cec_vision_directory_single_source_required"):
        cec_directory.is_explicit_selection([SOURCE_ID, "other"])

    assert cec_directory.is_source(source_record) is True
    assert source_selection.search_directory_adapter(source_record) is cec_directory
    assert source_selection.requires_verified_session(directory, source_record) is True
    assert cec_directory.endpoint_contract() == {
        "adapter": ADAPTER_ID,
        "transport": TRANSPORT,
        "resources": list(RESOURCE_TYPES),
    }

    cec_directory.require_task(
        {"provider_directory_endpoint_scope": ENDPOINT_SCOPE, "probe": False, "import_resources": True},
        test_mode=False,
    )
    with pytest.raises(ValueError, match="cec_vision_directory_acquisition_mode_invalid"):
        cec_directory.require_task(
            {"provider_directory_endpoint_scope": ENDPOINT_SCOPE, "probe": True, "import_resources": True},
            test_mode=False,
        )

    retry_checkpoint = SimpleNamespace(
        source_ids=(SOURCE_ID,),
        canonical_api_base=ENDPOINT_SCOPE,
        retry_of_run_id="prior-run",
    )
    assert failure_control.retry_locator(retry_checkpoint) is cec_capture

    monkeypatch.setenv(
        "HLTHPRT_PROVIDER_DIRECTORY_SOURCE_WORKER_ROUTES_JSON",
        json.dumps(
            [
                {
                    "root_run_id": None,
                    "source_id": SOURCE_ID,
                    "endpoint_scope": ENDPOINT_SCOPE,
                    "image": "ghcr.io/example/worker@sha256:" + "a" * 64,
                    "secret_name": "provider-directory-source-cec-vision-v1",
                    "allow_retained_retries": True,
                }
            ]
        ),
    )
    catalog_entries = provider_directory_source_catalog()["items"]
    matching_entries = [entry for entry in catalog_entries if entry.get("entry_id") == ENTRY_ID]
    assert len(matching_entries) == 1
    assert matching_entries[0]["source_ids"] == [SOURCE_ID]
    assert matching_entries[0]["owner_id"] == "cec-vision"
    assert matching_entries[0]["resource_profile"] == "M5"
    assert matching_entries[0]["runnable"] is True
    assert matching_entries[0]["profile_enabled"] is False


def _stage_source_record_map() -> dict[str, object]:
    return {
        **cec_directory.source_row("2026-12-08T00:00:00Z"),
        "_endpoint_dataset_id": "ds-1",
        "_resource_hash_contract": "v2",
        "_semantic_projection_as_of": "2026-12-08",
        "_pagination_checkpoint_context": SimpleNamespace(
            acquisition_root_run_id="root-stage-1",
            dataset_id="ds-1",
            retry_of_run_id=None,
        ),
    }


@pytest.mark.asyncio
async def test_import_group_stages_m5_resources(monkeypatch, tmp_path):
    """Stage completed CEC Vision M5 resources over direct HTTPS without proxy bindings."""
    completed = await capture_cec_vision_directory(
        directory=SimpleNamespace(db=None),
        root_run_id="root-stage-1",
        options=CecVisionCaptureOptions(
            artifact_root=tmp_path / "artifacts",
            http_client_factory=lambda *_a, **_kw: _StubCecHTTP(_sample_cec_payload()),
            min_jurisdictions=2,
            npi_resolver=_stub_npi_resolver,
        ),
    )

    async def _fake_capture(**_kwargs):
        return completed

    @asynccontextmanager
    async def _fake_write_scope(_db):
        yield

    monkeypatch.setattr(cec_directory.capture, "capture_cec_vision_directory", _fake_capture)
    monkeypatch.setattr(cec_directory.capture, "candidate_write_scope", _fake_write_scope)
    proxy_scope = SimpleNamespace(enabled=lambda _rec: False, credentials={}, expected_binding=None, bindings={})
    monkeypatch.setattr(directory.source_proxy, "current_run", lambda: proxy_scope)
    monkeypatch.setattr(directory, "_credential_spec_for_source", lambda _rec: None)

    persisted_by_model: dict[str, int] = {}

    async def _fake_persist(model, entries):
        name = getattr(model, "__name__", str(model))
        persisted_by_model[name] = persisted_by_model.get(name, 0) + len(entries)
        return len(entries)

    async def _cancel_check():
        return None

    summary = await cec_directory.import_group(
        directory,
        _stage_source_record_map(),
        run_id="run-1",
        persist=_fake_persist,
        progress_callback=None,
        cancel_check=_cancel_check,
    )
    assert summary[0] == [SOURCE_ID]
    assert summary[2] == completed.resource_counts
    assert sum(persisted_by_model.values()) == sum(completed.resource_counts.values())


@pytest.mark.asyncio
async def test_import_group_rejects_stray_proxy_binding(monkeypatch):
    """Fail closed when a stray proxy binding is attached to direct-egress CEC Vision runs."""
    bad_scope = SimpleNamespace(
        enabled=lambda _rec: False,
        credentials={},
        expected_binding=object(),
        bindings={SOURCE_ID: object()},
    )
    monkeypatch.setattr(directory.source_proxy, "current_run", lambda: bad_scope)
    monkeypatch.setattr(directory, "_credential_spec_for_source", lambda _rec: None)

    async def _noop(*_args, **_kwargs):
        return 0

    with pytest.raises(CecVisionDirectoryError, match="cec_vision_directory_binding_changed"):
        await cec_directory.import_group(
            directory,
            _stage_source_record_map(),
            run_id="run-2",
            persist=_noop,
            progress_callback=None,
            cancel_check=_noop,
        )

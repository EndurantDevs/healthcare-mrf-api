# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""End-to-end capture, retry reuse, HTTP error handling, and integration tests for Parkview Signature Care."""

from __future__ import annotations

import importlib
import tempfile
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace

import aiohttp
import pytest

from process import parkview_signature_care_directory_capture as parkview_capture
from process import parkview_signature_care_directory_integration as parkview_directory
from process.parkview_signature_care_directory_capture import (
    ParkviewCaptureOptions,
    ParkviewHTTPClient,
    capture_parkview_signature_care_directory,
)
from process.parkview_signature_care_directory_contract import (
    ADAPTER_ID,
    DEFAULT_PDF_URL,
    ENDPOINT_SCOPE,
    RESOURCE_TYPES,
    SOURCE_ID,
    TRANSPORT,
    ParkviewSignatureCareDirectoryError,
)
from tests.test_parkview_signature_care_directory_contract import sample_parkview_pdf_bytes

directory = importlib.import_module("process.provider_directory_fhir")


class _StubParkviewHTTP:
    def __init__(self, pdf_bytes: bytes):
        self._pdf_bytes = pdf_bytes
        self.origin_requests = 0

    async def fetch_directory_pdf(self) -> tuple[bytes, str]:
        self.origin_requests += 2
        return self._pdf_bytes, DEFAULT_PDF_URL


def _forbid_call(*_args, **_kwargs):
    raise AssertionError("retry must not issue upstream HTTP or redundant NPI calls when retained capture exists")


async def _stub_npi_resolver(_offices_by_id, clinician_entries):
    return [
        (
            office_id,
            provider_id,
            "1234567893" if cmap["FamilyName"] == "Smith" else None,
            "tier_1a_address_key" if cmap["FamilyName"] == "Smith" else "unmatched",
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
    def __init__(self, status: int, body: bytes = b"", headers: dict[str, str] | None = None):
        self.status = status
        self.headers = dict(headers or {})
        self.content = _FakeChunkedContent([body])

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_exc):
        return False


class _FakeSession:
    def __init__(self, responses: list[_FakeResponse | Exception]):
        self._responses = list(responses)
        self.calls: list[dict[str, object]] = []

    def get(self, url, **kwargs):
        self.calls.append({"url": url, **kwargs})
        next_response = self._responses.pop(0)
        if isinstance(next_response, Exception):
            raise next_response
        return next_response


@pytest.mark.asyncio
async def test_http_client_discovers_pdf_retries_transient_and_holds_on_403(monkeypatch):
    async def _no_sleep(_seconds):
        return None

    monkeypatch.setattr(parkview_capture.asyncio, "sleep", _no_sleep)
    sample_pdf = sample_parkview_pdf_bytes()
    html_body = f'<a href="{DEFAULT_PDF_URL}">Directory PDF</a>'.encode("utf-8")

    session_ok = _FakeSession(
        [
            _FakeResponse(503, b"busy"),
            _FakeResponse(200, html_body),
            _FakeResponse(200, sample_pdf),
        ]
    )
    client = ParkviewHTTPClient(session_ok)
    pdf_bytes, pdf_url = await client.fetch_directory_pdf()
    assert pdf_bytes == sample_pdf
    assert pdf_url == DEFAULT_PDF_URL
    assert client.origin_requests == 3
    assert session_ok.calls[0]["allow_redirects"] is False

    session_hold = _FakeSession([_FakeResponse(403, b"forbidden")])
    with pytest.raises(
        ParkviewSignatureCareDirectoryError, match="parkview_signature_care_directory_publisher_hold:http_403"
    ):
        await ParkviewHTTPClient(session_hold).fetch_directory_pdf()
    assert len(session_hold.calls) == 1

    session_bad_redirect = _FakeSession([_FakeResponse(302, b"", {"Location": "https://evil.example.com/file.pdf"})])
    with pytest.raises(ParkviewSignatureCareDirectoryError, match="parkview_signature_care_directory_url_invalid"):
        await ParkviewHTTPClient(session_bad_redirect).fetch_directory_pdf()

    session_not_pdf = _FakeSession([_FakeResponse(200, html_body), _FakeResponse(200, b"<html>not pdf</html>")])
    with pytest.raises(ParkviewSignatureCareDirectoryError, match="parkview_signature_care_directory_pdf_invalid"):
        await ParkviewHTTPClient(session_not_pdf).fetch_directory_pdf()

    session_err = _FakeSession([aiohttp.ClientError("boom")] * 3)
    with pytest.raises(ParkviewSignatureCareDirectoryError, match="parkview_signature_care_directory_transport_failed"):
        await ParkviewHTTPClient(session_err).fetch_directory_pdf()


@pytest.mark.asyncio
async def test_capture_retry_reuses_complete_and_retained_raw_zero_http(tmp_path):
    artifact_root = tmp_path / "artifacts"
    sample_pdf = sample_parkview_pdf_bytes()
    stub_http = _StubParkviewHTTP(sample_pdf)
    progress_events: list[dict[str, object]] = []

    completed = await capture_parkview_signature_care_directory(
        directory=SimpleNamespace(db=None),
        root_run_id="root-parkview-1",
        progress_callback=progress_events.append,
        options=ParkviewCaptureOptions(
            artifact_root=artifact_root,
            http_client_factory=lambda *_a, **_kw: stub_http,
            min_states=2,
            npi_resolver=_stub_npi_resolver,
        ),
    )
    assert stub_http.origin_requests == 2
    assert completed.proof["origin_requests"] == 2
    assert completed.proof["retained_raw_reused"] is False
    assert completed.resource_counts["Practitioner"] == 2
    assert len(list(completed.iter_resources())) == sum(completed.resource_counts.values())
    assert any(event.get("phase") == "fetch_directory_pdf" for event in progress_events)

    reused_complete = await capture_parkview_signature_care_directory(
        directory=SimpleNamespace(db=None),
        root_run_id="root-parkview-1",
        require_retained=True,
        options=ParkviewCaptureOptions(
            artifact_root=artifact_root,
            http_client_factory=_forbid_call,
            min_states=2,
            npi_resolver=_forbid_call,
        ),
    )
    assert reused_complete.proof == completed.proof

    (completed.path / "complete.json").unlink()
    reused_raw = await capture_parkview_signature_care_directory(
        directory=SimpleNamespace(db=None),
        root_run_id="root-parkview-1",
        require_retained=True,
        options=ParkviewCaptureOptions(
            artifact_root=artifact_root,
            http_client_factory=_forbid_call,
            min_states=2,
            npi_resolver=_stub_npi_resolver,
        ),
    )
    assert reused_raw.proof["retained_raw_reused"] is True
    assert reused_raw.proof["origin_requests"] == 0
    assert reused_raw.proof["capture_sha256"] == completed.proof["capture_sha256"]


@pytest.mark.asyncio
async def test_capture_fails_closed_when_retained_missing_or_tampered(tmp_path):
    artifact_root = tmp_path / "artifacts"
    with pytest.raises(
        ParkviewSignatureCareDirectoryError, match="parkview_signature_care_directory_retained_capture_required"
    ):
        await capture_parkview_signature_care_directory(
            directory=SimpleNamespace(db=None),
            root_run_id="missing-root",
            require_retained=True,
            options=ParkviewCaptureOptions(
                artifact_root=artifact_root,
                http_client_factory=_forbid_call,
                min_states=2,
            ),
        )

    completed = await capture_parkview_signature_care_directory(
        directory=SimpleNamespace(db=None),
        root_run_id="tamper-root",
        options=ParkviewCaptureOptions(
            artifact_root=artifact_root,
            http_client_factory=lambda *_a, **_kw: _StubParkviewHTTP(sample_parkview_pdf_bytes()),
            min_states=2,
            npi_resolver=_stub_npi_resolver,
        ),
    )
    (completed.path / "complete.json").unlink()
    (completed.path / "raw" / "directory.pdf").write_bytes(b"%PDF-1.4 tampered")
    with pytest.raises(
        ParkviewSignatureCareDirectoryError, match="parkview_signature_care_directory_raw_digest_mismatch"
    ):
        await capture_parkview_signature_care_directory(
            directory=SimpleNamespace(db=None),
            root_run_id="tamper-root",
            require_retained=True,
            options=ParkviewCaptureOptions(
                artifact_root=artifact_root,
                http_client_factory=_forbid_call,
                min_states=2,
                npi_resolver=_stub_npi_resolver,
            ),
        )


def test_configured_root_and_integration_contract(monkeypatch):
    monkeypatch.delenv("HLTHPRT_PROVIDER_DIRECTORY_ARTIFACT_ROOT", raising=False)
    with pytest.raises(
        ParkviewSignatureCareDirectoryError, match="parkview_signature_care_directory_artifact_root_required"
    ):
        parkview_capture.configured_root()

    temp_root = Path(tempfile.gettempdir()).resolve() / "parkview-sigcare-temp-root-check"
    monkeypatch.setenv("HLTHPRT_PROVIDER_DIRECTORY_ARTIFACT_ROOT", str(temp_root))
    with pytest.raises(
        ParkviewSignatureCareDirectoryError, match="parkview_signature_care_directory_artifact_root_invalid"
    ):
        parkview_capture.configured_root()

    source_record = parkview_directory.source_row("2026-12-08T00:00:00Z")
    assert parkview_directory.is_explicit_selection([SOURCE_ID]) is True
    assert parkview_directory.is_explicit_selection(["other"]) is False
    with pytest.raises(ValueError, match="parkview_signature_care_directory_single_source_required"):
        parkview_directory.is_explicit_selection([SOURCE_ID, "other"])
    assert parkview_directory.is_source(source_record) is True
    assert parkview_directory.REQUIRES_PROXY is False
    assert parkview_directory.endpoint_contract() == {
        "adapter": ADAPTER_ID,
        "transport": TRANSPORT,
        "resources": list(RESOURCE_TYPES),
    }
    parkview_directory.require_task(
        {"provider_directory_endpoint_scope": ENDPOINT_SCOPE, "probe": False, "import_resources": True},
        test_mode=False,
    )
    with pytest.raises(ValueError, match="parkview_signature_care_directory_acquisition_mode_invalid"):
        parkview_directory.require_task(
            {"provider_directory_endpoint_scope": ENDPOINT_SCOPE, "probe": True, "import_resources": True},
            test_mode=False,
        )


def _stage_source_record_map() -> dict[str, object]:
    return {
        **parkview_directory.source_row("2026-12-08T00:00:00Z"),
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
    """Stage completed Parkview Signature Care M5 resources over direct HTTPS."""
    completed = await capture_parkview_signature_care_directory(
        directory=SimpleNamespace(db=None),
        root_run_id="root-stage-1",
        options=ParkviewCaptureOptions(
            artifact_root=tmp_path / "artifacts",
            http_client_factory=lambda *_a, **_kw: _StubParkviewHTTP(sample_parkview_pdf_bytes()),
            min_states=2,
            npi_resolver=_stub_npi_resolver,
        ),
    )

    async def _fake_capture(**_kwargs):
        return completed

    @asynccontextmanager
    async def _fake_write_scope(_db):
        yield

    monkeypatch.setattr(directory, "FHIR_FETCH_MODES", directory.FHIR_FETCH_MODES | {TRANSPORT})
    monkeypatch.setattr(parkview_directory.capture, "capture_parkview_signature_care_directory", _fake_capture)
    monkeypatch.setattr(parkview_directory.capture, "candidate_write_scope", _fake_write_scope)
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

    summary = await parkview_directory.import_group(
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
    """Fail closed when a stray proxy binding is attached to direct-egress runs."""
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

    with pytest.raises(ParkviewSignatureCareDirectoryError, match="parkview_signature_care_directory_binding_changed"):
        await parkview_directory.import_group(
            directory,
            _stage_source_record_map(),
            run_id="run-2",
            persist=_noop,
            progress_callback=None,
            cancel_check=_noop,
        )


@pytest.mark.asyncio
async def test_capture_recovers_from_orphaned_raw_pdf_without_receipt(tmp_path):
    """Recover cleanly if a prior interrupted write left directory.pdf without raw_receipt.json."""
    artifact_root = tmp_path / "artifacts"
    store = parkview_capture.ParkviewCaptureStore(artifact_root, "orphan-raw-root")
    store.raw_dir.mkdir(parents=True, exist_ok=True)
    store.raw_pdf_path.write_bytes(b"%PDF-1.4 interrupted-partial-write")
    assert not store.raw_receipt_path.exists()

    sample_pdf = sample_parkview_pdf_bytes()
    stub_http = _StubParkviewHTTP(sample_pdf)
    completed = await capture_parkview_signature_care_directory(
        directory=SimpleNamespace(db=None),
        root_run_id="orphan-raw-root",
        options=ParkviewCaptureOptions(
            artifact_root=artifact_root,
            http_client_factory=lambda *_a, **_kw: stub_http,
            min_states=2,
            npi_resolver=_stub_npi_resolver,
        ),
    )
    assert stub_http.origin_requests == 2
    assert completed.proof["retained_raw_reused"] is False
    assert store.raw_receipt_path.is_file()
    assert store.raw_pdf_path.read_bytes() == sample_pdf

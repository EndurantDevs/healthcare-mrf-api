# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""End-to-end capture, retry reuse, HTTP error handling, and integration tests for MPCN."""

from __future__ import annotations

import asyncio
import importlib
import tempfile
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace

import aiohttp
import pytest

from process import mpcn_directory_capture as mpcn_capture
from process import mpcn_directory_integration as mpcn_directory
from process.mpcn_directory_capture import (
    MpcnCaptureOptions,
    MpcnHTTPClient,
    capture_mpcn_directory,
)
from process.mpcn_directory_contract import (
    ADAPTER_ID,
    ENDPOINT_SCOPE,
    HPN_HOSPITAL_INDEX_URL,
    HPN_OTHER_INDEX_URL,
    HPN_OTHER_SEARCH_URL,
    HPN_PHYSICIAN_INDEX_URL,
    HPN_PHYSICIAN_SEARCH_URL,
    MPCN_JSON_SLICES,
    RESOURCE_TYPES,
    SOURCE_ID,
    TRANSPORT,
    MpcnDirectoryError,
)
from tests.test_mpcn_directory_normalization import (
    _HPN_HOSPITAL_HTML,
    _HPN_OTHER_HTML,
    _HPN_PHYSICIAN_HTML,
    sample_mpcn_snapshot_map,
)

directory = importlib.import_module("process.provider_directory_fhir")


class _StubMpcnHTTP:
    def __init__(self, snapshot_by_key: dict[str, object]):
        self._snapshot_by_key = snapshot_by_key
        self.origin_requests = 0

    async def fetch_full_snapshot(self, progress_callback=None) -> dict[str, object]:
        self.origin_requests += 7
        if progress_callback is not None:
            progress_callback({"phase": "fetch_mpcn_slice", "slice": "full_practitioners"})
        return self._snapshot_by_key


def _forbid_call(*_args, **_kwargs):
    raise AssertionError("retry must not invoke origin HTTP or NPI resolver when retained manifest exists")


async def _stub_npi_resolver(_offices_by_id, clinician_entries):
    return [
        (
            office_id,
            provider_id,
            "1234567893" if cmap["Family"] == "Abai" else None,
            "tier_1a_address_key" if cmap["Family"] == "Abai" else "unmatched",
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
    def __init__(self, status: int, body: bytes = b"[]"):
        self.status = status
        self.headers = {"Content-Type": "text/html; charset=UTF-8"}
        self.content = _FakeChunkedContent([body])

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_exc):
        return False


class _FakeSession:
    def __init__(self, response_by_call: list[_FakeResponse | Exception]):
        self._queue = list(response_by_call)
        self.calls: list[dict[str, object]] = []

    def get(self, url, **kwargs):
        self.calls.append({"method": "GET", "url": url, **kwargs})
        next_response = self._queue.pop(0)
        if isinstance(next_response, Exception):
            raise next_response
        return next_response

    def post(self, url, **kwargs):
        self.calls.append({"method": "POST", "url": url, **kwargs})
        next_response = self._queue.pop(0)
        if isinstance(next_response, Exception):
            raise next_response
        return next_response


@pytest.mark.asyncio
async def test_http_client_retries_transient_holds_on_403_and_sends_xhr_header(monkeypatch):
    async def _no_sleep(_seconds):
        return None

    monkeypatch.setattr(mpcn_capture.asyncio, "sleep", _no_sleep)
    slice_spec = MPCN_JSON_SLICES[0]
    slice_bytes = sample_mpcn_snapshot_map()["mpcn_slices"]["full_practitioners"].encode("utf-8")

    session_retry = _FakeSession([_FakeResponse(503, b"busy"), _FakeResponse(200, slice_bytes)])
    client = MpcnHTTPClient(session_retry)
    fetched_text = await client.fetch_mpcn_slice(slice_spec)
    assert fetched_text == slice_bytes.decode("utf-8")
    assert client.origin_requests == 2
    assert session_retry.calls[0]["headers"]["X-Requested-With"] == "XMLHttpRequest"
    assert session_retry.calls[0]["allow_redirects"] is False

    session_hold = _FakeSession([_FakeResponse(403, b"forbidden")])
    with pytest.raises(MpcnDirectoryError, match="mpcn_directory_publisher_hold:http_403"):
        await MpcnHTTPClient(session_hold).fetch_mpcn_slice(slice_spec)
    assert len(session_hold.calls) == 1

    session_err = _FakeSession([aiohttp.ClientError("boom"), aiohttp.ClientError("boom"), aiohttp.ClientError("boom")])
    with pytest.raises(MpcnDirectoryError, match="mpcn_directory_transport_failed"):
        await MpcnHTTPClient(session_err).fetch_mpcn_slice(slice_spec)


@pytest.mark.asyncio
async def test_http_client_full_snapshot_enumerates_mpcn_and_hpn_forms():
    snapshot_map = sample_mpcn_snapshot_map()
    slices_by_name = snapshot_map["mpcn_slices"]
    phys_index = "<select name = 'sp'><option>Internal Medicine</option><option>-- All --</option></select>"
    hosp_index = "<a href='hospital.asp?db=fcub&t=ci&t2=y&complete=true&sr=Ackerman'>Ackerman</a>"
    other_index = "<select name = 'ci'><option>Macon</option><option>-- All --</option></select>"

    session = _FakeSession(
        [
            _FakeResponse(200, slices_by_name["full_practitioners"].encode("utf-8")),
            _FakeResponse(200, slices_by_name["full_facilities"].encode("utf-8")),
            _FakeResponse(200, slices_by_name["ancillary_practitioners"].encode("utf-8")),
            _FakeResponse(200, slices_by_name["ancillary_facilities"].encode("utf-8")),
            _FakeResponse(200, phys_index.encode("iso-8859-1")),
            _FakeResponse(200, _HPN_PHYSICIAN_HTML.encode("iso-8859-1")),
            _FakeResponse(200, hosp_index.encode("iso-8859-1")),
            _FakeResponse(200, _HPN_HOSPITAL_HTML.encode("iso-8859-1")),
            _FakeResponse(200, other_index.encode("iso-8859-1")),
            _FakeResponse(200, _HPN_OTHER_HTML.encode("iso-8859-1")),
        ]
    )
    client = MpcnHTTPClient(session, hpn_concurrency=2)
    captured = await client.fetch_full_snapshot()
    assert client.origin_requests == 10
    assert len(captured["hpn_physicians"]) == 1
    assert len(captured["hpn_hospitals"]) == 1
    assert len(captured["hpn_other"]) == 1
    assert session.calls[4]["url"] == HPN_PHYSICIAN_INDEX_URL
    assert session.calls[5]["url"] == HPN_PHYSICIAN_SEARCH_URL
    assert session.calls[6]["url"] == HPN_HOSPITAL_INDEX_URL
    assert session.calls[8]["url"] == HPN_OTHER_INDEX_URL
    assert session.calls[9]["url"] == HPN_OTHER_SEARCH_URL
    assert b"ci=Macon" in session.calls[9]["data"] and b"sp=--+All+--" in session.calls[9]["data"]


@pytest.mark.asyncio
async def test_http_client_rejects_oversized_response(monkeypatch):
    monkeypatch.setattr(mpcn_capture, "MAX_MPCN_RESPONSE_BYTES", 32)
    session = _FakeSession([_FakeResponse(200, b"[" + b"x" * 64 + b"]")])
    with pytest.raises(MpcnDirectoryError, match="mpcn_directory_response_too_large"):
        await MpcnHTTPClient(session).fetch_mpcn_slice(MPCN_JSON_SLICES[0])


@pytest.mark.asyncio
async def test_capture_retry_reuses_complete_and_retained_raw_zero_http(tmp_path):
    artifact_root = tmp_path / "artifacts"
    stub_http = _StubMpcnHTTP(sample_mpcn_snapshot_map())
    progress_events: list[dict[str, object]] = []

    completed = await capture_mpcn_directory(
        directory=SimpleNamespace(db=None),
        root_run_id="root-mpcn-1",
        progress_callback=progress_events.append,
        options=MpcnCaptureOptions(
            artifact_root=artifact_root,
            http_client_factory=lambda *_a, **_kw: stub_http,
            min_full_practitioners=1,
            min_full_facilities=1,
            min_hpn_entries=1,
            npi_resolver=_stub_npi_resolver,
        ),
    )
    assert stub_http.origin_requests == 7
    assert completed.proof["origin_requests"] == 7
    assert completed.proof["retained_raw_reused"] is False
    assert completed.resource_counts["Practitioner"] == 2
    assert len(list(completed.iter_resources())) == sum(completed.resource_counts.values())
    assert any(event.get("phase") == "resolve_medical_npis" for event in progress_events)

    reused_complete = await capture_mpcn_directory(
        directory=SimpleNamespace(db=None),
        root_run_id="root-mpcn-1",
        require_retained=True,
        options=MpcnCaptureOptions(
            artifact_root=artifact_root,
            http_client_factory=_forbid_call,
            min_full_practitioners=1,
            min_full_facilities=1,
            min_hpn_entries=1,
            npi_resolver=_forbid_call,
        ),
    )
    assert reused_complete.proof == completed.proof

    (completed.path / "complete.json").unlink()
    reused_raw = await capture_mpcn_directory(
        directory=SimpleNamespace(db=None),
        root_run_id="root-mpcn-1",
        require_retained=True,
        options=MpcnCaptureOptions(
            artifact_root=artifact_root,
            http_client_factory=_forbid_call,
            min_full_practitioners=1,
            min_full_facilities=1,
            min_hpn_entries=1,
            npi_resolver=_stub_npi_resolver,
        ),
    )
    assert reused_raw.proof["retained_raw_reused"] is True
    assert reused_raw.proof["origin_requests"] == 0
    assert reused_raw.proof["capture_sha256"] == completed.proof["capture_sha256"]


@pytest.mark.asyncio
async def test_capture_fails_closed_when_retained_missing_or_corrupted(tmp_path):
    artifact_root = tmp_path / "artifacts"
    with pytest.raises(MpcnDirectoryError, match="mpcn_directory_retained_capture_required"):
        await capture_mpcn_directory(
            directory=SimpleNamespace(db=None),
            root_run_id="missing-root",
            require_retained=True,
            options=MpcnCaptureOptions(
                artifact_root=artifact_root,
                http_client_factory=_forbid_call,
                min_full_practitioners=1,
                min_full_facilities=1,
                min_hpn_entries=1,
            ),
        )

    completed = await capture_mpcn_directory(
        directory=SimpleNamespace(db=None),
        root_run_id="tamper-root",
        options=MpcnCaptureOptions(
            artifact_root=artifact_root,
            http_client_factory=lambda *_a, **_kw: _StubMpcnHTTP(sample_mpcn_snapshot_map()),
            min_full_practitioners=1,
            min_full_facilities=1,
            min_hpn_entries=1,
            npi_resolver=_stub_npi_resolver,
        ),
    )
    (completed.path / "complete.json").unlink()
    (completed.path / "raw" / "snapshot.json.gz").write_bytes(b"\x1f\x8bcorrupt")
    with pytest.raises(MpcnDirectoryError, match="mpcn_directory_raw_corrupted"):
        await capture_mpcn_directory(
            directory=SimpleNamespace(db=None),
            root_run_id="tamper-root",
            require_retained=True,
            options=MpcnCaptureOptions(
                artifact_root=artifact_root,
                http_client_factory=_forbid_call,
                min_full_practitioners=1,
                min_full_facilities=1,
                min_hpn_entries=1,
                npi_resolver=_stub_npi_resolver,
            ),
        )


def test_configured_root_rejects_missing_or_temp_root(monkeypatch):
    monkeypatch.delenv("HLTHPRT_PROVIDER_DIRECTORY_ARTIFACT_ROOT", raising=False)
    with pytest.raises(MpcnDirectoryError, match="mpcn_directory_artifact_root_required"):
        mpcn_capture.configured_root()

    temp_root = Path(tempfile.gettempdir()) / "mpcn-temp-root-rejected"
    monkeypatch.setenv("HLTHPRT_PROVIDER_DIRECTORY_ARTIFACT_ROOT", str(temp_root))
    with pytest.raises(MpcnDirectoryError, match="mpcn_directory_artifact_root_invalid"):
        mpcn_capture.configured_root()


@pytest.mark.asyncio
async def test_capture_enforces_snapshot_size_cap_and_recovers_orphan_raw_gz(monkeypatch, tmp_path):
    artifact_root = tmp_path / "artifacts"
    monkeypatch.setattr(mpcn_capture, "_MAX_SNAPSHOT_BYTES", 64)
    with pytest.raises(MpcnDirectoryError, match="mpcn_directory_snapshot_too_large"):
        await capture_mpcn_directory(
            directory=SimpleNamespace(db=None),
            root_run_id="oversized-snapshot",
            options=MpcnCaptureOptions(
                artifact_root=artifact_root,
                http_client_factory=lambda *_a, **_kw: _StubMpcnHTTP(sample_mpcn_snapshot_map()),
                min_full_practitioners=1,
                min_full_facilities=1,
                min_hpn_entries=1,
                npi_resolver=_stub_npi_resolver,
            ),
        )
    store = mpcn_capture.MpcnCaptureStore(artifact_root, "oversized-snapshot")
    assert not store.raw_gz_path.exists()
    assert not store.raw_receipt_path.exists()

    monkeypatch.setattr(mpcn_capture, "_MAX_SNAPSHOT_BYTES", 512 * 1024 * 1024)
    orphan_store = mpcn_capture.MpcnCaptureStore(artifact_root, "orphan-raw-root")
    orphan_store.raw_dir.mkdir(parents=True, exist_ok=True)
    orphan_store.raw_gz_path.write_bytes(b"stale-uncommitted-payload")

    with pytest.raises(MpcnDirectoryError, match="mpcn_directory_retained_capture_required"):
        await capture_mpcn_directory(
            directory=SimpleNamespace(db=None),
            root_run_id="orphan-raw-root",
            require_retained=True,
            options=MpcnCaptureOptions(
                artifact_root=artifact_root,
                http_client_factory=_forbid_call,
                min_full_practitioners=1,
                min_full_facilities=1,
                min_hpn_entries=1,
            ),
        )

    recovered = await capture_mpcn_directory(
        directory=SimpleNamespace(db=None),
        root_run_id="orphan-raw-root",
        require_retained=False,
        options=MpcnCaptureOptions(
            artifact_root=artifact_root,
            http_client_factory=lambda *_a, **_kw: _StubMpcnHTTP(sample_mpcn_snapshot_map()),
            min_full_practitioners=1,
            min_full_facilities=1,
            min_hpn_entries=1,
            npi_resolver=_stub_npi_resolver,
        ),
    )
    assert recovered.proof["retained_raw_reused"] is False
    assert orphan_store.raw_receipt_path.is_file()
    assert orphan_store.load_verified_raw_snapshot() is not None


@pytest.mark.asyncio
async def test_hpn_fetch_cancels_and_awaits_sibling_tasks_on_hold():
    sibling_started = asyncio.Event()
    sibling_cancelled = asyncio.Event()

    class _CancellingClient(MpcnHTTPClient):
        async def fetch_hpn_get(self, _raw_url: str) -> str:
            return (
                "<select name='sp'>"
                "<option>Internal Medicine</option>"
                "<option>Cardiology</option>"
                "<option>Neurology</option>"
                "</select>"
            )

        async def fetch_hpn_post(self, _raw_url: str, form_by_field: dict[str, str]) -> str:
            specialty = form_by_field["sp"]
            if specialty == "Internal Medicine":
                await sibling_started.wait()
                raise MpcnDirectoryError("mpcn_directory_publisher_hold:http_403")
            if specialty == "Cardiology":
                sibling_started.set()
                try:
                    await asyncio.sleep(60)
                except asyncio.CancelledError:
                    sibling_cancelled.set()
                    raise
            raise AssertionError("queued task should not run after hold")

    client = _CancellingClient(session=None, hpn_concurrency=2)
    with pytest.raises(MpcnDirectoryError, match="mpcn_directory_publisher_hold:http_403"):
        await client._fetch_hpn_physicians(asyncio.Semaphore(2))
    assert sibling_cancelled.is_set()


def test_integration_identity_selection_and_task_guards():
    source_entry_map = mpcn_directory.source_row("2026-12-08T00:00:00Z")
    assert mpcn_directory.REQUIRES_PROXY is False
    assert mpcn_directory.is_explicit_selection([SOURCE_ID]) is True
    assert mpcn_directory.is_explicit_selection(["other"]) is False
    with pytest.raises(ValueError, match="mpcn_directory_single_source_required"):
        mpcn_directory.is_explicit_selection([SOURCE_ID, "other"])

    assert mpcn_directory.is_source(source_entry_map) is True
    assert mpcn_directory.endpoint_contract() == {
        "adapter": ADAPTER_ID,
        "transport": TRANSPORT,
        "resources": list(RESOURCE_TYPES),
    }

    mpcn_directory.require_task(
        {"provider_directory_endpoint_scope": ENDPOINT_SCOPE, "probe": False, "import_resources": True},
        test_mode=False,
    )
    with pytest.raises(ValueError, match="mpcn_directory_acquisition_mode_invalid"):
        mpcn_directory.require_task(
            {"provider_directory_endpoint_scope": ENDPOINT_SCOPE, "probe": True, "import_resources": True},
            test_mode=False,
        )


def _stage_source_entry_map() -> dict[str, object]:
    return {
        **mpcn_directory.source_row("2026-12-08T00:00:00Z"),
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
    completed = await capture_mpcn_directory(
        directory=SimpleNamespace(db=None),
        root_run_id="root-stage-1",
        options=MpcnCaptureOptions(
            artifact_root=tmp_path / "artifacts",
            http_client_factory=lambda *_a, **_kw: _StubMpcnHTTP(sample_mpcn_snapshot_map()),
            min_full_practitioners=1,
            min_full_facilities=1,
            min_hpn_entries=1,
            npi_resolver=_stub_npi_resolver,
        ),
    )

    async def _fake_capture(**_kwargs):
        return completed

    @asynccontextmanager
    async def _fake_write_scope(_db):
        yield

    monkeypatch.setattr(directory, "FHIR_FETCH_MODES", set(directory.FHIR_FETCH_MODES) | {TRANSPORT})
    monkeypatch.setattr(mpcn_directory.capture, "capture_mpcn_directory", _fake_capture)
    monkeypatch.setattr(mpcn_directory.capture, "candidate_write_scope", _fake_write_scope)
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

    summary = await mpcn_directory.import_group(
        directory,
        _stage_source_entry_map(),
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

    with pytest.raises(MpcnDirectoryError, match="mpcn_directory_binding_changed"):
        await mpcn_directory.import_group(
            directory,
            _stage_source_entry_map(),
            run_id="run-2",
            persist=_noop,
            progress_callback=None,
            cancel_check=_noop,
        )

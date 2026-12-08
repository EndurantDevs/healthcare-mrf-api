# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""End-to-end capture, adaptive subdivision, 50-egress proxy, retained replay, and hook tests for APN (NAMCI)."""

from __future__ import annotations

import hashlib
import importlib
import json
import sqlite3
from contextlib import asynccontextmanager
from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit

import aiohttp
import pytest

from api.provider_directory_sources import provider_directory_source_catalog
from process import apn_namci_directory_capture as apn_capture
from process import apn_namci_directory_http as apn_http
from process import apn_namci_directory_integration as apn_directory
from process import provider_directory_source_failure_control as failure_control
from process import provider_directory_source_selection as source_selection
from process.apn_namci_directory_capture import (
    ApnNamciCaptureOptions,
    capture_apn_namci_directory,
)
from process.apn_namci_directory_contract import (
    ADAPTER_ID,
    ENDPOINT_SCOPE,
    ENTRY_ID,
    OWNER_ID,
    RESOURCE_TYPES,
    SOURCE_ID,
    TRANSPORT,
    ApnNamciDirectoryError,
)
from process.apn_namci_directory_http import ApnNamciHTTPTransport, ApnNamciTransportConfig
from process.apn_namci_directory_store import configured_root
from process.ext.source_http_proxy import SourceProxyUnavailable
from tests.test_apn_namci_directory_contract import (
    SAMPLE_FACILITY_PROFILE_HTML,
    SAMPLE_FACILITY_RESULTS_HTML,
    SAMPLE_PROVIDER_PROFILE_HTML,
)

directory = importlib.import_module("process.provider_directory_fhir")

_MINI_PROVIDER_FORM = """
<form action="/find-provider" method="get">
  <select id="providersearch_search_specialty" name="providersearch_search_specialty">
    <option value=""></option>
    <option value="9">Emergency Medicine</option>
  </select>
  <select id="providersearch_search_state" name="providersearch_search_state">
    <option value=""></option>
    <option value="AL">AL</option>
  </select>
  <select id="providersearch_search_county" name="providersearch_search_county">
    <option value=""></option>
    <option value="Madison">Madison</option>
  </select>
  <input type="hidden" name="option" value="com_providersearch" />
  <input type="hidden" name="view" value="providersearchresults" />
  <input type="hidden" name="Itemid" value="167" />
</form>
"""

_MINI_FACILITY_FORM = """
<form action="/find-facility" method="get">
  <select id="facilitysearch_search_specialty" name="facilitysearch_search_specialty">
    <option value=""></option>
    <option value="47">Hospital</option>
  </select>
  <select id="facilitysearch_search_state" name="facilitysearch_search_state">
    <option value=""></option>
    <option value="AL">AL</option>
  </select>
  <select id="facilitysearch_search_county" name="facilitysearch_search_county">
    <option value=""></option>
    <option value="Madison">Madison</option>
  </select>
  <input type="hidden" name="option" value="com_providersearch" />
  <input type="hidden" name="view" value="facilitysearchresults" />
  <input type="hidden" name="Itemid" value="168" />
</form>
"""

_SATURATED_SPEC_RESULTS = """
<table id="com_providersearch_search_results_table"><tbody>
  <tr>
    <td><a href="/find-provider?view=providerprofile&amp;provider_id=1001">Jane A. Example, DO</a></td>
    <td>Valley Care Clinic LLC</td>
    <td>Huntsville,&nbspAL&nbsp35801</td>
    <td>Emergency Medicine</td>
  </tr>
  <tr>
    <td><a href="/find-provider?view=providerprofile&amp;provider_id=1002">Aaron Adams, MD</a></td>
    <td>Valley Care Clinic LLC</td>
    <td>Huntsville,&nbspAL&nbsp35801</td>
    <td>Emergency Medicine</td>
  </tr>
</tbody></table>
"""

_SUBDIVIDED_AA_RESULTS = """
<table id="com_providersearch_search_results_table"><tbody>
  <tr>
    <td><a href="/find-provider?view=providerprofile&amp;provider_id=1003">Alex Aaron, MD</a></td>
    <td>Huntsville Clinic</td>
    <td>Huntsville,&nbspAL&nbsp35801</td>
    <td>Emergency Medicine</td>
  </tr>
</tbody></table>
"""

_PROFILE_1002_HTML = """
<div class="com_providersearch_profile com_providersearch">
  <div class="provider_profile_name">Aaron Adams, MD</div>
  <div class="provider_profile_blocks">
    <div class="provider_profile_block">
      <div class="provider_profile_block_line">
        <span class="provider_profile_label">Practice Name:</span>
        <span class="provider_profile_data">Valley Care Clinic LLC</span>
      </div>
      <div class="provider_profile_block_line">
        <span class="provider_profile_label">Location:</span>
        <span class="provider_profile_data">100 Main Street<br />Huntsville, AL 35801</span>
      </div>
      <div class="provider_profile_block_line">
        <span class="provider_profile_label">Phone:</span>
        <span class="provider_profile_data">(256) 555-0101</span>
      </div>
      <div class="provider_profile_block_line">
        <span class="provider_profile_label">Specialty:</span>
        <span class="provider_profile_data">Emergency Medicine</span>
      </div>
    </div>
  </div>
</div>
"""

_PROFILE_1003_HTML = """
<div class="com_providersearch_profile com_providersearch">
  <div class="provider_profile_name">Alex Aaron, MD</div>
  <div class="provider_profile_blocks">
    <div class="provider_profile_block">
      <div class="provider_profile_block_line">
        <span class="provider_profile_label">Practice Name:</span>
        <span class="provider_profile_data">Huntsville Clinic</span>
      </div>
      <div class="provider_profile_block_line">
        <span class="provider_profile_label">Location:</span>
        <span class="provider_profile_data">250 River Blvd<br />Huntsville, AL 35801</span>
      </div>
      <div class="provider_profile_block_line">
        <span class="provider_profile_label">Phone:</span>
        <span class="provider_profile_data">(256) 555-0144</span>
      </div>
      <div class="provider_profile_block_line">
        <span class="provider_profile_label">Specialty:</span>
        <span class="provider_profile_data">Emergency Medicine</span>
      </div>
    </div>
  </div>
</div>
"""

_PROFILE_5002_HTML = """
<div class="com_providersearch_profile com_providersearch">
  <div class="facility_profile_name">Riverbend Imaging Center</div>
  <div class="facility_profile_blocks">
    <div class="facility_profile_block">
      <div class="facility_profile_block_line">
        <span class="facility_profile_label">Location:</span>
        <span class="facility_profile_data">77 Clinic Way<br />Athens, AL 35611</span>
      </div>
      <div class="facility_profile_block_line">
        <span class="facility_profile_label">Phone:</span>
        <span class="facility_profile_data">(256) 555-0244</span>
      </div>
      <div class="facility_profile_block_line">
        <span class="facility_profile_label">Specialty:</span>
        <span class="facility_profile_data">Diagnostic Radiology</span>
      </div>
    </div>
  </div>
</div>
"""


class _StubNamciTransport:
    """In-memory deterministic NAMCI HTML transport exercising 2-level subdivision & profile dedup."""

    def __init__(self, *, fail_on_url_substring: str | None = None):
        self.origin_requests = 0
        self.fetched_urls: list[str] = []
        self.worker_concurrency = 4
        self._fail_on_url_substring = fail_on_url_substring

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_exc):
        return None

    def transport_snapshot(self):
        return {"origin_requests": self.origin_requests, "uses_proxy_pool": False}

    async def fetch_html(self, target_url: str, *, referer: str = ENDPOINT_SCOPE) -> tuple[str, str]:
        self.origin_requests += 1
        self.fetched_urls.append(target_url)
        if self._fail_on_url_substring and self._fail_on_url_substring in target_url:
            raise ApnNamciDirectoryError("apn_namci_directory_simulated_interrupt")
        parsed = urlsplit(target_url)
        qs = parse_qs(parsed.query)
        html_body = self._route_html(parsed.path, qs)
        return html_body, hashlib.sha256(html_body.encode("utf-8")).hexdigest()

    def _route_html(self, path: str, qs: dict[str, list[str]]) -> str:
        if path == "/find-provider" and not qs:
            return _MINI_PROVIDER_FORM
        if path == "/find-facility" and not qs:
            return _MINI_FACILITY_FORM
        view = (qs.get("view") or [""])[0]
        if view == "providersearchresults":
            spec = (qs.get("providersearch_search_specialty") or [""])[0]
            prefix = (qs.get("providersearch_search_last_name") or [""])[0]
            if spec == "9" and prefix in {"", "A"}:
                # Saturated at depth 0 ("") AND depth 1 ("A") -> triggers A..Z AND AA..AZ!
                return _SATURATED_SPEC_RESULTS
            if spec == "9" and prefix == "AA":
                return _SUBDIVIDED_AA_RESULTS
            return '<div class="providersearch_no_results">Your search did not return any results.</div>'
        if view == "facilitysearchresults":
            spec = (qs.get("facilitysearch_search_specialty") or [""])[0]
            if spec == "47":
                return SAMPLE_FACILITY_RESULTS_HTML
            return '<div class="facilitysearch_no_results">Your search did not return any results.</div>'
        if view == "providerprofile":
            pid = (qs.get("provider_id") or [""])[0]
            return {"1001": SAMPLE_PROVIDER_PROFILE_HTML, "1002": _PROFILE_1002_HTML, "1003": _PROFILE_1003_HTML}[pid]
        if view == "facilityprofile":
            fid = (qs.get("provider_id") or qs.get("facility_id") or [""])[0]
            return {"5001": SAMPLE_FACILITY_PROFILE_HTML, "5002": _PROFILE_5002_HTML}[fid]
        raise AssertionError(f"Unexpected URL path={path} qs={qs}")


def _forbid_transport(*_args, **_kwargs):
    raise AssertionError("retry must not construct transport when retained capture exists")


async def _stub_npi_resolver(_offices_by_id, clinician_entries):
    return [
        (
            office_id,
            provider_id,
            "1234567893" if provider_id == "1001" else None,
            "tier_1a_address_key" if provider_id == "1001" else "unmatched",
        )
        for office_id, provider_id, _state, _cmap in clinician_entries
    ]


@pytest.mark.asyncio
async def test_capture_subdivision_and_resumable_sqlite_checkpoint(tmp_path):
    """Verify 2-level adaptive subdivision and resumable SQLite checkpointing across interruptions."""
    artifact_root = tmp_path / "artifacts"
    failing_transport = _StubNamciTransport(fail_on_url_substring="provider_id=1003")
    with pytest.raises(ApnNamciDirectoryError, match="apn_namci_directory_simulated_interrupt"):
        await capture_apn_namci_directory(
            directory=SimpleNamespace(db=None),
            root_run_id="root-apn-resume",
            options=ApnNamciCaptureOptions(
                artifact_root=artifact_root,
                transport_factory=lambda *_a, **_kw: failing_transport,
                subdivision_threshold=2,
                npi_resolver=_stub_npi_resolver,
            ),
        )
    assert any("providersearch_search_last_name=AA" in url for url in failing_transport.fetched_urls)

    resume_transport = _StubNamciTransport()
    progress_events: list[dict[str, object]] = []
    completed = await capture_apn_namci_directory(
        directory=SimpleNamespace(db=None),
        root_run_id="root-apn-resume",
        progress_callback=progress_events.append,
        options=ApnNamciCaptureOptions(
            artifact_root=artifact_root,
            transport_factory=lambda *_a, **_kw: resume_transport,
            subdivision_threshold=2,
            npi_resolver=_stub_npi_resolver,
        ),
    )
    assert not any("providersearchresults" in url for url in resume_transport.fetched_urls)
    assert completed.proof["discovery_telemetry"]["discovered_providers"] == 3
    assert completed.proof["discovery_telemetry"]["discovered_facilities"] == 3
    assert completed.proof["discovery_telemetry"]["slices_subdivided"] >= 2
    assert completed.resource_counts["Practitioner"] == 3
    assert len(list(completed.iter_resources())) == sum(completed.resource_counts.values())


@pytest.mark.asyncio
async def test_capture_zero_fetch_retry_complete_and_sqlite_replay(tmp_path):
    """Verify zero-fetch retry from complete.json and verified SQLite replay when complete.json is absent."""
    artifact_root = tmp_path / "artifacts"
    completed = await capture_apn_namci_directory(
        directory=SimpleNamespace(db=None),
        root_run_id="root-apn-replay",
        options=ApnNamciCaptureOptions(
            artifact_root=artifact_root,
            transport_factory=lambda *_a, **_kw: _StubNamciTransport(),
            subdivision_threshold=2,
            npi_resolver=_stub_npi_resolver,
        ),
    )

    reused_complete = await capture_apn_namci_directory(
        directory=SimpleNamespace(db=None),
        root_run_id="root-apn-replay",
        require_retained=True,
        options=ApnNamciCaptureOptions(
            artifact_root=artifact_root,
            transport_factory=_forbid_transport,
            npi_resolver=_forbid_transport,
        ),
    )
    assert reused_complete.proof == completed.proof

    (completed.path / "complete.json").unlink()
    reused_sqlite = await capture_apn_namci_directory(
        directory=SimpleNamespace(db=None),
        root_run_id="root-apn-replay",
        require_retained=True,
        options=ApnNamciCaptureOptions(
            artifact_root=artifact_root,
            transport_factory=_forbid_transport,
            npi_resolver=_stub_npi_resolver,
        ),
    )
    assert reused_sqlite.proof["retained_raw_reused"] is True
    assert reused_sqlite.proof["origin_requests"] == 0
    assert reused_sqlite.proof["capture_sha256"] == completed.proof["capture_sha256"]


@pytest.mark.asyncio
async def test_retained_capture_fails_closed_when_missing_or_tampered(tmp_path):
    artifact_root = tmp_path / "artifacts"
    with pytest.raises(ApnNamciDirectoryError, match="apn_namci_directory_retained_capture_required"):
        await capture_apn_namci_directory(
            directory=SimpleNamespace(db=None),
            root_run_id="missing-root",
            require_retained=True,
            options=ApnNamciCaptureOptions(artifact_root=artifact_root, transport_factory=_forbid_transport),
        )

    completed = await capture_apn_namci_directory(
        directory=SimpleNamespace(db=None),
        root_run_id="tamper-root",
        options=ApnNamciCaptureOptions(
            artifact_root=artifact_root,
            transport_factory=lambda *_a, **_kw: _StubNamciTransport(),
            subdivision_threshold=2,
            npi_resolver=_stub_npi_resolver,
        ),
    )
    (completed.path / "complete.json").unlink()
    conn = sqlite3.connect(completed.path / "state.sqlite")
    conn.execute("UPDATE discovered_records SET display_name = 'Tampered Name' WHERE record_id = '1001'")
    conn.commit()
    conn.close()

    with pytest.raises(ApnNamciDirectoryError, match="apn_namci_directory_raw_digest_mismatch"):
        await capture_apn_namci_directory(
            directory=SimpleNamespace(db=None),
            root_run_id="tamper-root",
            require_retained=True,
            options=ApnNamciCaptureOptions(
                artifact_root=artifact_root,
                transport_factory=_forbid_transport,
                npi_resolver=_stub_npi_resolver,
            ),
        )


class _FakeChunkedBody:
    def __init__(self, raw_bytes: bytes):
        self._raw = raw_bytes

    async def iter_chunked(self, _size: int):
        yield self._raw


class _FakeHTTPResponse:
    def __init__(self, status: int, body: bytes = b"<html>ok</html>", headers: dict[str, str] | None = None):
        self.status = status
        self.headers = headers or {}
        self.content = _FakeChunkedBody(body)

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_exc):
        return False


class _FakeHTTPSession:
    def __init__(self, responses: list[_FakeHTTPResponse | Exception]):
        self._responses = list(responses)
        self.calls: list[dict[str, object]] = []

    def get(self, url, **kwargs):
        self.calls.append({"url": url, **kwargs})
        nxt = self._responses.pop(0)
        if isinstance(nxt, Exception):
            raise nxt
        return nxt


class _FakeProxyPoolBinding:
    """Simulated 50-egress proxy pool supporting round-robin select, defer, and pool unavailability."""

    def __init__(self, proxy_ids: tuple[str, ...], *, unavailable_once: bool = False):
        self._proxy_ids = list(proxy_ids)
        self._index = 0
        self.deferred: list[tuple[str, str]] = []
        self.latencies: list[tuple[str, float]] = []
        self._unavailable_once = unavailable_once

    def select(self, _target_url: str, _cursor_key: str, excluded_ids: frozenset[str]):
        if self._unavailable_once:
            self._unavailable_once = False
            raise SourceProxyUnavailable(None)
        for _ in range(len(self._proxy_ids)):
            pid = self._proxy_ids[self._index % len(self._proxy_ids)]
            self._index += 1
            if pid not in excluded_ids:
                return SimpleNamespace(proxy_id=pid, request_options={"proxy": f"http://{pid}.proxy.test:8080"})
        raise SourceProxyUnavailable(None)

    def defer(self, proxy_id: str, boundary: str) -> None:
        self.deferred.append((proxy_id, boundary))

    def observe_latency(self, proxy_id: str, elapsed_ms: float) -> None:
        self.latencies.append((proxy_id, elapsed_ms))

    def cooldown_snapshot(self) -> dict[str, str]:
        return dict(self.deferred)


@pytest.mark.asyncio
async def test_50_egress_proxy_pool_rotation_and_per_proxy_cooldown():
    async def _no_wait(_seconds: float):
        return None

    pauses: list[tuple[str, dict]] = []

    async def _on_pause(boundary: str, cooldowns: dict):
        pauses.append((boundary, cooldowns))

    binding = _FakeProxyPoolBinding(("egress-01", "egress-02", "egress-03"), unavailable_once=True)
    session = _FakeHTTPSession(
        [
            _FakeHTTPResponse(403, b"blocked"),
            _FakeHTTPResponse(429, b"slow down", headers={"Retry-After": "12"}),
            _FakeHTTPResponse(200, b"<html>ok</html>"),
        ]
    )
    transport = ApnNamciHTTPTransport(
        binding,
        pause_callback=_on_pause,
        config=ApnNamciTransportConfig(
            session=session,
            max_concurrency=50,
            initial_concurrency=25,
            fixed_interval=0.0,
            wait_fn=_no_wait,
        ),
    )
    async with transport:
        html_text, _sha = await transport.fetch_html("https://namci.org/find-provider")

    assert html_text == "<html>ok</html>"
    assert transport.uses_proxy_pool is True
    assert transport.proxy_deferrals == 2
    assert len(transport.distinct_proxies_used) == 3
    assert [pid for pid, _ in binding.deferred] == ["egress-01", "egress-02"]
    assert len(pauses) >= 2
    assert session.calls[0]["proxy"] == "http://egress-01.proxy.test:8080"
    assert session.calls[1]["proxy"] == "http://egress-02.proxy.test:8080"
    assert session.calls[2]["proxy"] == "http://egress-03.proxy.test:8080"


@pytest.mark.asyncio
async def test_direct_https_fallback_retries_503_holds_403_and_bounds_size(monkeypatch):
    async def _no_wait(_seconds: float):
        return None

    session_retry = _FakeHTTPSession([_FakeHTTPResponse(503, b"busy"), _FakeHTTPResponse(200, b"<html>direct</html>")])
    direct = ApnNamciHTTPTransport(
        None,
        config=ApnNamciTransportConfig(session=session_retry, fixed_interval=0.0, wait_fn=_no_wait),
    )
    async with direct:
        text, _ = await direct.fetch_html("https://namci.org/find-provider")
    assert text == "<html>direct</html>"
    assert direct.uses_proxy_pool is False
    assert direct.origin_requests == 2

    session_hold = _FakeHTTPSession([_FakeHTTPResponse(403, b"denied")])
    direct_hold = ApnNamciHTTPTransport(
        None,
        config=ApnNamciTransportConfig(session=session_hold, fixed_interval=0.0, wait_fn=_no_wait),
    )
    with pytest.raises(ApnNamciDirectoryError, match="apn_namci_directory_publisher_hold:http_403"):
        async with direct_hold:
            await direct_hold.fetch_html("https://namci.org/find-provider")

    monkeypatch.setattr(apn_http, "MAX_RESPONSE_BYTES", 16)
    session_big = _FakeHTTPSession([_FakeHTTPResponse(200, b"x" * 64)])
    direct_big = ApnNamciHTTPTransport(
        None,
        config=ApnNamciTransportConfig(session=session_big, fixed_interval=0.0, wait_fn=_no_wait),
    )
    with pytest.raises(ApnNamciDirectoryError, match="apn_namci_directory_response_too_large"):
        async with direct_big:
            await direct_big.fetch_html("https://namci.org/find-provider")


def test_configured_root_rejects_missing_or_temp(monkeypatch, tmp_path):
    monkeypatch.delenv("HLTHPRT_PROVIDER_DIRECTORY_ARTIFACT_ROOT", raising=False)
    with pytest.raises(ApnNamciDirectoryError, match="apn_namci_directory_artifact_root_required"):
        configured_root()
    monkeypatch.setenv("HLTHPRT_PROVIDER_DIRECTORY_ARTIFACT_ROOT", str(tmp_path))
    with pytest.raises(ApnNamciDirectoryError, match="apn_namci_directory_artifact_root_invalid"):
        configured_root()


def test_registration_hooks_catalog_and_retry_locator(monkeypatch):
    source_record = apn_directory.source_row("2026-12-08T00:00:00Z")
    assert apn_directory.REQUIRES_PROXY is False
    assert apn_directory.is_explicit_selection([SOURCE_ID]) is True
    assert apn_directory.is_explicit_selection(["other"]) is False
    with pytest.raises(ValueError, match="apn_namci_directory_single_source_required"):
        apn_directory.is_explicit_selection([SOURCE_ID, "other"])

    assert apn_directory.is_source(source_record) is True
    assert source_selection.search_directory_adapter(source_record) is apn_directory
    assert source_selection.requested_directory_adapter([SOURCE_ID], None, None) is apn_directory
    assert source_selection.requires_verified_session(directory, source_record) is True
    assert apn_directory.endpoint_contract() == {
        "adapter": ADAPTER_ID,
        "transport": TRANSPORT,
        "resources": list(RESOURCE_TYPES),
    }

    retry_checkpoint = SimpleNamespace(
        source_ids=(SOURCE_ID,),
        canonical_api_base=ENDPOINT_SCOPE,
        retry_of_run_id="prior-run",
    )
    assert failure_control.retry_locator(retry_checkpoint) is apn_capture

    monkeypatch.setenv(
        "HLTHPRT_PROVIDER_DIRECTORY_SOURCE_WORKER_ROUTES_JSON",
        json.dumps(
            [
                {
                    "root_run_id": None,
                    "source_id": SOURCE_ID,
                    "endpoint_scope": ENDPOINT_SCOPE,
                    "image": "ghcr.io/example/worker@sha256:" + "b" * 64,
                    "secret_name": "provider-directory-source-apn-namci-v1",
                    "allow_retained_retries": True,
                }
            ]
        ),
    )
    catalog_entries = provider_directory_source_catalog()["items"]
    matching_entries = [entry for entry in catalog_entries if entry.get("entry_id") == ENTRY_ID]
    assert len(matching_entries) == 1
    assert matching_entries[0]["source_ids"] == [SOURCE_ID]
    assert matching_entries[0]["owner_id"] == OWNER_ID
    assert matching_entries[0]["resource_profile"] == "M5"
    assert matching_entries[0]["runnable"] is True


def _stage_source_record() -> dict[str, object]:
    return {
        **apn_directory.source_row("2026-12-08T00:00:00Z"),
        "_endpoint_dataset_id": "ds-apn-1",
        "_resource_hash_contract": "v2",
        "_semantic_projection_as_of": "2026-12-08",
        "_pagination_checkpoint_context": SimpleNamespace(
            acquisition_root_run_id="root-apn-stage",
            dataset_id="ds-apn-1",
            retry_of_run_id=None,
        ),
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("is_proxy_enabled", [False, True])
async def test_import_group_stages_m5_resources_direct_and_proxied(monkeypatch, tmp_path, is_proxy_enabled):
    completed = await capture_apn_namci_directory(
        directory=SimpleNamespace(db=None),
        root_run_id="root-apn-stage",
        options=ApnNamciCaptureOptions(
            artifact_root=tmp_path / f"artifacts-{int(is_proxy_enabled)}",
            transport_factory=lambda *_a, **_kw: _StubNamciTransport(),
            subdivision_threshold=2,
            npi_resolver=_stub_npi_resolver,
        ),
    )
    seen_bindings: list[object] = []

    async def _fake_capture(**kwargs):
        seen_bindings.append(kwargs.get("proxy_binding"))
        return completed

    @asynccontextmanager
    async def _fake_write_scope(_db):
        yield

    monkeypatch.setattr(apn_directory.capture, "capture_apn_namci_directory", _fake_capture)
    monkeypatch.setattr(apn_directory.capture, "candidate_write_scope", _fake_write_scope)

    proxy_obj = object() if is_proxy_enabled else None
    proxy_scope = SimpleNamespace(
        enabled=lambda _rec: is_proxy_enabled,
        credentials={},
        expected_binding=proxy_obj,
        bindings={SOURCE_ID: proxy_obj} if is_proxy_enabled else {},
        record_destination_hold=lambda *_a: None,
    )
    monkeypatch.setattr(directory.source_proxy, "current_run", lambda: proxy_scope)
    monkeypatch.setattr(directory, "_credential_spec_for_source", lambda _rec: None)

    persisted_by_model: dict[str, int] = {}

    async def _fake_persist(model, entries):
        name = getattr(model, "__name__", str(model))
        persisted_by_model[name] = persisted_by_model.get(name, 0) + len(entries)
        return len(entries)

    async def _cancel_check():
        return None

    summary = await apn_directory.import_group(
        directory,
        _stage_source_record(),
        run_id="run-apn-1",
        persist=_fake_persist,
        progress_callback=None,
        cancel_check=_cancel_check,
    )
    assert seen_bindings == [proxy_obj]
    assert summary[0] == [SOURCE_ID]
    assert summary[2] == completed.resource_counts
    assert sum(persisted_by_model.values()) == sum(completed.resource_counts.values())

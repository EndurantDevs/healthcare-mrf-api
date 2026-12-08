# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""End-to-end capture, proxy routing, resumable checkpoint, retry reuse, and integration tests for Trilogy."""

from __future__ import annotations

import asyncio
import importlib
import json
import sqlite3
from contextlib import asynccontextmanager
from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit

import pytest

from api.provider_directory_sources import provider_directory_source_catalog
from process import provider_directory_source_failure_control as failure_control
from process import provider_directory_source_selection as source_selection
from process import trilogy_directory_capture as trilogy_capture
from process import trilogy_directory_integration as trilogy_directory
from process.ext.source_http_proxy import SourceProxySelection, SourceProxyUnavailable
from process.trilogy_directory_capture import (
    TrilogyCaptureOptions,
    capture_trilogy_directory,
)
from process.trilogy_directory_contract import (
    ADAPTER_ID,
    AUTOCOMPLETE_PATH,
    ENDPOINT_SCOPE,
    ENTRY_ID,
    NETWORK_SPECS,
    PROVIDER_DATA_PATH,
    RESOURCE_TYPES,
    SEARCH_TAB_SPECS,
    SOURCE_ID,
    TRANSPORT,
    TrilogyDirectoryError,
)
from process.trilogy_directory_http import TrilogyHTTPTransport
from process.trilogy_directory_store import TrilogyCheckpointDB

directory = importlib.import_module("process.provider_directory_fhir")


class _FakeChunkedContent:
    def __init__(self, body_bytes: bytes):
        self._body_bytes = body_bytes

    async def iter_chunked(self, _size: int):
        yield self._body_bytes


class _FakeResponse:
    def __init__(self, status: int, body: bytes = b"{}", headers_by_name: dict[str, str] | None = None):
        self.status = status
        self.headers = headers_by_name or {}
        self.content = _FakeChunkedContent(body)

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_exc):
        return False


class _FakeProxyBinding:
    """In-memory 50-egress proxy binding verifying round-robin distribution and per-proxy deferrals."""

    def __init__(self, proxy_count: int = 50):
        self.proxy_ids = [f"proxy-{idx:02d}" for idx in range(proxy_count)]
        self.deferred_by_id: dict[str, str] = {}
        self.latencies: list[tuple[str, float]] = []
        self._next_idx = 0
        self.unavailable_once = False

    def select(self, _url: str, _cursor_key: str, exclude_ids: frozenset[str] = frozenset()) -> SourceProxySelection:
        if self.unavailable_once:
            self.unavailable_once = False
            raise SourceProxyUnavailable("2099-01-01T00:00:00Z")
        eligible_ids = [pid for pid in self.proxy_ids if pid not in exclude_ids and pid not in self.deferred_by_id]
        if not eligible_ids:
            raise SourceProxyUnavailable("2099-01-01T00:00:00Z")
        chosen = eligible_ids[self._next_idx % len(eligible_ids)]
        self._next_idx += 1
        return SourceProxySelection(chosen, {"proxy": f"http://{chosen}.internal:8080"})

    def defer(self, proxy_id: str, retry_not_before: str) -> None:
        self.deferred_by_id[proxy_id] = retry_not_before

    def observe_latency(self, proxy_id: str, elapsed_ms: float) -> None:
        self.latencies.append((proxy_id, elapsed_ms))

    def cooldown_snapshot(self) -> dict[str, object]:
        return {
            "version": 1,
            "cooldowns": [{"proxy_id": pid, "retry_not_before": ts} for pid, ts in self.deferred_by_id.items()],
        }


class _ScriptedTrilogySession:
    """Simulated Trilogy portal serving CSRF HTML, autocomplete options, and multi-page DataTables JSON."""

    def __init__(
        self,
        *,
        fail_403_proxies: set[str] | None = None,
        fail_429_once: bool = False,
        fail_419_once: bool = False,
        fail_page_at_start: int | None = None,
        rows_fn=None,
    ):
        self.calls: list[dict[str, object]] = []
        self.fail_403_proxies = set(fail_403_proxies or ())
        self.fail_429_once = fail_429_once
        self.fail_419_once = fail_419_once
        self.fail_page_at_start = fail_page_at_start
        self.rows_fn = rows_fn or _portal_rows

    def request(self, method: str, url: str, **kwargs):
        proxy_url = kwargs.get("proxy", "")
        self.calls.append({"method": method, "url": url, "proxy": proxy_url, "headers": kwargs.get("headers", {})})
        if proxy_url and any(pid in proxy_url for pid in self.fail_403_proxies):
            return _FakeResponse(403, b"forbidden")
        parts = urlsplit(url)
        if parts.path.startswith("/search/owner/"):
            return _FakeResponse(200, b'<html><meta name="csrf-token" content="csrf-tok-1"></html>')
        if self.fail_429_once and parts.path == PROVIDER_DATA_PATH:
            self.fail_429_once = False
            return _FakeResponse(429, b"slow down", {"Retry-After": "1"})
        if self.fail_419_once and parts.path == PROVIDER_DATA_PATH:
            self.fail_419_once = False
            return _FakeResponse(419, b"csrf mismatch")
        if parts.path == AUTOCOMPLETE_PATH:
            form_map = parse_qs((kwargs.get("data") or b"").decode("utf-8"))
            tab_type = form_map.get("type", [""])[0]
            tab_label = form_map.get("tab", [""])[0]
            if tab_label == "Medical Provider":
                opts = [{"label": "Cardiology", "value": "physicians"}]
            elif tab_label == "Medical Facility":
                opts = [{"label": "General Acute Care Hospital", "value": "facility"}]
            else:
                opts = []
            return _FakeResponse(200, json.dumps({"error": False, "result": {"options": opts}}).encode("utf-8"))
        if parts.path == PROVIDER_DATA_PATH:
            query_map = parse_qs(parts.query)
            owner_id = query_map["owner"][0]
            first_select = query_map["first_select"][0]
            start = int(query_map["start"][0])
            length = int(query_map["length"][0])
            if self.fail_page_at_start is not None and start == self.fail_page_at_start:
                self.fail_page_at_start = None
                raise RuntimeError("simulated_mid_slice_crash")
            all_rows = self.rows_fn(owner_id, first_select)
            page_rows = all_rows[start : start + length]
            body = json.dumps(
                {
                    "draw": query_map["draw"][0],
                    "recordsTotal": len(all_rows),
                    "recordsFiltered": len(all_rows),
                    "data": page_rows,
                }
            ).encode("utf-8")
            return _FakeResponse(200, body)
        return _FakeResponse(404, b"not found")

    async def close(self) -> None:
        return None


def _portal_rows(owner_id: str, first_select: str) -> list[dict[str, object]]:
    if first_select == "facility":
        return [
            {
                "P_ID": f"F-{owner_id}",
                "OWNER_ID": owner_id,
                "PROVIDER_ID": "FAC-1",
                "ADDRESS": "500 Harbor Blvd",
                "CITY": "Milwaukee",
                "STATE": "WI",
                "ZIPCODE": "53204",
                "PHONE_NUMBER": "4145550500",
                "name_facility": "Lakeside Regional Hospital",
                "NPI_NUMBER": "1245319599",
                "SPECIALTY": "General Acute Care Hospital",
            }
        ]
    return [
        {
            "P_ID": f"P1-{owner_id}",
            "OWNER_ID": owner_id,
            "PROVIDER_ID": "PRV-1",
            "PROVIDER_FIRST_NAME": "Elena",
            "PROVIDER_LAST_NAME": "Vance",
            "MEDICAL_TITLE": "MD",
            "ADDRESS": "100 Main St",
            "CITY": "Milwaukee",
            "STATE": "WI",
            "ZIPCODE": "53202",
            "PHONE_NUMBER": "4145550100",
            "SPECIALTY": "Cardiology",
            "ACCEPTING_YN": "Y",
            "GROUP_AFFILIATION": "Lakeside Heart Clinic",
            "NPI_NUMBER": "1234567893",
            "GENDER": "F",
        },
        {
            "P_ID": f"P2-{owner_id}",
            "OWNER_ID": owner_id,
            "PROVIDER_FIRST_NAME": "Marcus",
            "PROVIDER_LAST_NAME": "Cole",
            "MEDICAL_TITLE": "DO",
            "ADDRESS": "100 Main St",
            "CITY": "Milwaukee",
            "STATE": "WI",
            "ZIPCODE": "53202",
            "PHONE_NUMBER": "4145550100",
            "SPECIALTY": "Cardiology",
            "ACCEPTING_YN": "N",
            "GROUP_AFFILIATION": "Lakeside Heart Clinic",
            "NPI_NUMBER": "",
            "GENDER": "M",
        },
    ]


async def _no_wait(_seconds: float) -> None:
    return None


async def _stub_npi_resolver(_offices_by_id, clinician_entries):
    return [
        (office_id, provider_id, "1245319599", "tier_1a_address_key")
        for office_id, provider_id, _state, _cmap in clinician_entries
    ]


def _forbid_transport(*_args, **_kwargs):
    raise AssertionError("retry must not construct HTTP transport when retained capture is complete")


@pytest.mark.asyncio
async def test_proxy_pool_routing_deferrals_and_aimd_throttling():
    binding = _FakeProxyBinding(proxy_count=50)
    binding.unavailable_once = True
    pauses: list[tuple[str, dict]] = []

    async def _record_pause(boundary: str, cooldowns: dict) -> None:
        pauses.append((boundary, cooldowns))

    scripted = _ScriptedTrilogySession(fail_403_proxies={"proxy-00"}, fail_429_once=True)
    transport = TrilogyHTTPTransport(
        binding,
        pause=_record_pause,
        max_concurrency=10,
        overrides_by_key={"wait": _no_wait, "min_interval": 0.0, "session_factory": lambda: scripted},
    )
    worker = transport.make_worker_session()
    try:
        slices, _sha = await worker.fetch_autocomplete_options(SEARCH_TAB_SPECS[0], "1")
        assert len(slices) == 1
        page, _page_sha = await worker.fetch_provider_page(slices[0], draw=1, start=0, length=1)
        assert len(page.entries) == 1
        assert page.records_filtered == 2
    finally:
        await worker.close()

    assert "proxy-00" in binding.deferred_by_id
    assert transport.proxy_deferrals >= 2  # 403 on proxy-00 + 429 deferral
    assert len(transport.distinct_proxies_used) >= 2
    assert transport.slots.throttled_responses >= 2
    assert transport.slots.reductions >= 1
    assert len(pauses) >= 2  # SourceProxyUnavailable + 429 cooldown
    assert transport.transport_snapshot()["egress_mode"] == "proxy_pool"


@pytest.mark.asyncio
async def test_direct_https_fallback_csrf_419_refresh_and_403_hold():
    scripted = _ScriptedTrilogySession(fail_419_once=True)
    transport = TrilogyHTTPTransport(
        None,
        overrides_by_key={"wait": _no_wait, "min_interval": 0.0, "session_factory": lambda: scripted},
    )
    worker = transport.make_worker_session()
    try:
        slices, _sha = await worker.fetch_autocomplete_options(SEARCH_TAB_SPECS[0], "1")
        page, _sha2 = await worker.fetch_provider_page(slices[0], draw=1, start=0, length=2)
        assert len(page.entries) == 2
        assert transport.transport_snapshot()["egress_mode"] == "direct_https"
    finally:
        await worker.close()

    # Direct HTTPS mode fails closed immediately on HTTP 403 publisher hold.
    class _HoldSession:
        def request(self, *_args, **_kwargs):
            return _FakeResponse(403, b"blocked")

    hold_transport = TrilogyHTTPTransport(
        None,
        overrides_by_key={"wait": _no_wait, "min_interval": 0.0, "session_factory": lambda: _HoldSession()},
    )
    hold_worker = hold_transport.make_worker_session()
    try:
        with pytest.raises(TrilogyDirectoryError, match="trilogy_directory_publisher_hold:http_403"):
            await hold_worker.fetch_autocomplete_options(SEARCH_TAB_SPECS[0], "1")
    finally:
        await hold_worker.close()


def _resume_options(
    artifact_root, *, session=None, http_transport_factory=TrilogyHTTPTransport, npi_resolver=_stub_npi_resolver
):
    overrides = (
        {"wait": _no_wait, "min_interval": 0.0, "session_factory": lambda: session} if session is not None else None
    )
    return TrilogyCaptureOptions(
        artifact_root=artifact_root,
        network_specs=(NETWORK_SPECS[0], NETWORK_SPECS[1]),
        tab_specs=(SEARCH_TAB_SPECS[0], SEARCH_TAB_SPECS[1], SEARCH_TAB_SPECS[4]),
        page_length=1,
        max_concurrency=1,
        npi_resolver=npi_resolver,
        http_transport_factory=http_transport_factory,
        transport_overrides=overrides,
    )


@pytest.mark.asyncio
async def test_resumable_sqlite_checkpoint_and_zero_fetch_retry(tmp_path):
    artifact_root = tmp_path / "artifacts"
    crashing_session = _ScriptedTrilogySession(fail_page_at_start=1)
    with pytest.raises(RuntimeError, match="simulated_mid_slice_crash"):
        await capture_trilogy_directory(
            directory=SimpleNamespace(db=None),
            root_run_id="root-trilogy-resume",
            options=_resume_options(artifact_root, session=crashing_session),
        )

    resumed_session = _ScriptedTrilogySession()
    completed = await capture_trilogy_directory(
        directory=SimpleNamespace(db=None),
        root_run_id="root-trilogy-resume",
        require_retained=True,
        options=_resume_options(artifact_root, session=resumed_session),
    )
    assert not any(AUTOCOMPLETE_PATH in str(call["url"]) for call in resumed_session.calls)
    assert completed.resource_counts["Practitioner"] == 2
    assert len(list(completed.iter_resources())) == sum(completed.resource_counts.values())

    reused_complete = await capture_trilogy_directory(
        directory=SimpleNamespace(db=None),
        root_run_id="root-trilogy-resume",
        require_retained=True,
        options=_resume_options(
            artifact_root, http_transport_factory=_forbid_transport, npi_resolver=_forbid_transport
        ),
    )
    assert reused_complete.proof == completed.proof

    (completed.path / "complete.json").unlink()
    reused_sqlite = await capture_trilogy_directory(
        directory=SimpleNamespace(db=None),
        root_run_id="root-trilogy-resume",
        require_retained=True,
        options=_resume_options(artifact_root, http_transport_factory=_forbid_transport),
    )
    assert reused_sqlite.proof["retained_raw_reused"] is True
    assert reused_sqlite.proof["origin_requests"] == 0
    assert reused_sqlite.proof["capture_sha256"] == completed.proof["capture_sha256"]


def _shifted_portal_rows(owner_id: str, first_select: str) -> list[dict[str, object]]:
    if first_select == "facility":
        return _portal_rows(owner_id, first_select)
    return [
        {
            "P_ID": f"P3-{owner_id}",
            "OWNER_ID": owner_id,
            "PROVIDER_ID": "PRV-3",
            "PROVIDER_FIRST_NAME": "Clara",
            "PROVIDER_LAST_NAME": "Fresh",
            "MEDICAL_TITLE": "MD",
            "ADDRESS": "100 Main St",
            "CITY": "Milwaukee",
            "STATE": "WI",
            "ZIPCODE": "53202",
            "PHONE_NUMBER": "4145550100",
            "SPECIALTY": "Cardiology",
            "ACCEPTING_YN": "Y",
            "GROUP_AFFILIATION": "Lakeside Heart Clinic",
            "NPI_NUMBER": "1912553314",
            "GENDER": "F",
        },
        {
            "P_ID": f"P4-{owner_id}",
            "OWNER_ID": owner_id,
            "PROVIDER_ID": "PRV-4",
            "PROVIDER_FIRST_NAME": "David",
            "PROVIDER_LAST_NAME": "Fresh",
            "MEDICAL_TITLE": "DO",
            "ADDRESS": "100 Main St",
            "CITY": "Milwaukee",
            "STATE": "WI",
            "ZIPCODE": "53202",
            "PHONE_NUMBER": "4145550100",
            "SPECIALTY": "Cardiology",
            "ACCEPTING_YN": "Y",
            "GROUP_AFFILIATION": "Lakeside Heart Clinic",
            "NPI_NUMBER": "1619598539",
            "GENDER": "M",
        },
    ]


@pytest.mark.asyncio
async def test_incomplete_slice_discards_stale_pages_when_upstream_shifts(tmp_path):
    """Reset and recapture incomplete slices from offset 0 so shifted upstream pages never mix."""
    artifact_root = tmp_path / "artifacts"
    crashing_session = _ScriptedTrilogySession(fail_page_at_start=1)
    with pytest.raises(RuntimeError, match="simulated_mid_slice_crash"):
        await capture_trilogy_directory(
            directory=SimpleNamespace(db=None),
            root_run_id="root-trilogy-shift",
            options=_resume_options(artifact_root, session=crashing_session),
        )

    shifted_session = _ScriptedTrilogySession(rows_fn=_shifted_portal_rows)
    completed = await capture_trilogy_directory(
        directory=SimpleNamespace(db=None),
        root_run_id="root-trilogy-shift",
        require_retained=True,
        options=_resume_options(artifact_root, session=shifted_session),
    )
    assert not any(AUTOCOMPLETE_PATH in str(call["url"]) for call in shifted_session.calls)
    practitioner_ids = sorted(
        resource["id"] for resource in completed.iter_resources() if resource["resourceType"] == "Practitioner"
    )
    assert practitioner_ids == ["trilogy-npi-1619598539", "trilogy-npi-1912553314"]


@pytest.mark.asyncio
async def test_capture_fails_closed_on_missing_retained_or_tampered_ndjson(tmp_path):
    artifact_root = tmp_path / "artifacts"
    with pytest.raises(TrilogyDirectoryError, match="trilogy_directory_retained_capture_required"):
        await capture_trilogy_directory(
            directory=SimpleNamespace(db=None),
            root_run_id="missing-trilogy-root",
            require_retained=True,
            options=TrilogyCaptureOptions(artifact_root=artifact_root, http_transport_factory=_forbid_transport),
        )

    session = _ScriptedTrilogySession()
    completed = await capture_trilogy_directory(
        directory=SimpleNamespace(db=None),
        root_run_id="tamper-trilogy-root",
        options=TrilogyCaptureOptions(
            artifact_root=artifact_root,
            network_specs=(NETWORK_SPECS[0],),
            tab_specs=(SEARCH_TAB_SPECS[0], SEARCH_TAB_SPECS[1]),
            npi_resolver=_stub_npi_resolver,
            transport_overrides={"wait": _no_wait, "min_interval": 0.0, "session_factory": lambda: session},
        ),
    )
    # Tamper with Location.ndjson.gz -> iter_resources must fail SHA-256 verification.
    import gzip

    loc_gz = completed.path / "normalized" / "Location.ndjson.gz"
    tampered_text = gzip.decompress(loc_gz.read_bytes()).decode("utf-8").replace("Milwaukee", "Tampered")
    loc_gz.write_bytes(gzip.compress(tampered_text.encode("utf-8")))
    with pytest.raises(TrilogyDirectoryError, match="trilogy_directory_normalized_output_changed"):
        list(completed.iter_resources())


def test_configured_root_rejects_missing_or_temp_root(monkeypatch, tmp_path):
    monkeypatch.delenv("HLTHPRT_PROVIDER_DIRECTORY_ARTIFACT_ROOT", raising=False)
    with pytest.raises(TrilogyDirectoryError, match="trilogy_directory_artifact_root_required"):
        trilogy_capture.configured_root()

    monkeypatch.setenv("HLTHPRT_PROVIDER_DIRECTORY_ARTIFACT_ROOT", str(tmp_path))
    with pytest.raises(TrilogyDirectoryError, match="trilogy_directory_artifact_root_invalid"):
        trilogy_capture.configured_root()


def test_registration_selection_catalog_and_retry_locator(monkeypatch):
    source_record = trilogy_directory.source_row("2026-12-08T00:00:00Z")
    assert trilogy_directory.is_explicit_selection([SOURCE_ID]) is True
    assert trilogy_directory.is_explicit_selection(["other"]) is False
    with pytest.raises(ValueError, match="trilogy_directory_single_source_required"):
        trilogy_directory.is_explicit_selection([SOURCE_ID, "other"])

    assert trilogy_directory.is_source(source_record) is True
    assert source_selection.search_directory_adapter(source_record) is trilogy_directory
    assert source_selection.requires_verified_session(directory, source_record) is True
    assert trilogy_directory.endpoint_contract() == {
        "adapter": ADAPTER_ID,
        "transport": TRANSPORT,
        "resources": list(RESOURCE_TYPES),
    }

    trilogy_directory.require_task(
        {"provider_directory_endpoint_scope": ENDPOINT_SCOPE, "probe": False, "import_resources": True},
        test_mode=False,
    )
    with pytest.raises(ValueError, match="trilogy_directory_acquisition_mode_invalid"):
        trilogy_directory.require_task(
            {"provider_directory_endpoint_scope": ENDPOINT_SCOPE, "probe": True, "import_resources": True},
            test_mode=False,
        )

    retry_checkpoint = SimpleNamespace(
        source_ids=(SOURCE_ID,),
        canonical_api_base=ENDPOINT_SCOPE,
        retry_of_run_id="prior-run",
    )
    assert failure_control.retry_locator(retry_checkpoint) is trilogy_capture

    monkeypatch.setenv(
        "HLTHPRT_PROVIDER_DIRECTORY_SOURCE_WORKER_ROUTES_JSON",
        json.dumps(
            [
                {
                    "root_run_id": None,
                    "source_id": SOURCE_ID,
                    "endpoint_scope": ENDPOINT_SCOPE,
                    "image": "ghcr.io/example/worker@sha256:" + "a" * 64,
                    "secret_name": "provider-directory-source-trilogy-v1",
                    "allow_retained_retries": True,
                }
            ]
        ),
    )
    catalog_entries = provider_directory_source_catalog()["items"]
    matching_entries = [entry for entry in catalog_entries if entry.get("entry_id") == ENTRY_ID]
    assert len(matching_entries) == 1
    assert matching_entries[0]["source_ids"] == [SOURCE_ID]
    assert matching_entries[0]["owner_id"] == "trilogy"
    assert matching_entries[0]["resource_profile"] == "M5"
    assert matching_entries[0]["runnable"] is True
    assert matching_entries[0]["profile_enabled"] is False


def _stage_source_record_map() -> dict[str, object]:
    return {
        **trilogy_directory.source_row("2026-12-08T00:00:00Z"),
        "_endpoint_dataset_id": "ds-trilogy-1",
        "_resource_hash_contract": "v2",
        "_semantic_projection_as_of": "2026-12-08",
        "_pagination_checkpoint_context": SimpleNamespace(
            acquisition_root_run_id="root-trilogy-stage-1",
            dataset_id="ds-trilogy-1",
            retry_of_run_id=None,
        ),
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("use_proxy", [False, True])
async def test_import_group_stages_m5_resources_direct_and_proxied(monkeypatch, tmp_path, use_proxy):
    session = _ScriptedTrilogySession()
    completed = await capture_trilogy_directory(
        directory=SimpleNamespace(db=None),
        root_run_id="root-trilogy-stage-1",
        options=TrilogyCaptureOptions(
            artifact_root=tmp_path / "artifacts",
            network_specs=(NETWORK_SPECS[0],),
            tab_specs=(SEARCH_TAB_SPECS[0], SEARCH_TAB_SPECS[1]),
            npi_resolver=_stub_npi_resolver,
            transport_overrides={"wait": _no_wait, "min_interval": 0.0, "session_factory": lambda: session},
        ),
    )
    observed_proxies: list[object] = []

    async def _fake_capture(**kwargs):
        observed_proxies.append(kwargs.get("proxy_binding"))
        return completed

    @asynccontextmanager
    async def _fake_write_scope(_db):
        yield

    fake_binding = _FakeProxyBinding(50)
    monkeypatch.setattr(trilogy_directory.capture, "capture_trilogy_directory", _fake_capture)
    monkeypatch.setattr(trilogy_directory.capture, "candidate_write_scope", _fake_write_scope)
    proxy_scope = SimpleNamespace(
        enabled=lambda _rec: use_proxy,
        credentials={},
        expected_binding=fake_binding if use_proxy else None,
        bindings={SOURCE_ID: fake_binding} if use_proxy else {},
        record_destination_hold=lambda *_args: None,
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

    summary = await trilogy_directory.import_group(
        directory,
        _stage_source_record_map(),
        run_id="run-trilogy-1",
        persist=_fake_persist,
        progress_callback=None,
        cancel_check=_cancel_check,
    )
    assert summary[0] == [SOURCE_ID]
    assert summary[2] == completed.resource_counts
    assert sum(persisted_by_model.values()) == sum(completed.resource_counts.values())
    assert observed_proxies == [fake_binding if use_proxy else None]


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

    with pytest.raises(TrilogyDirectoryError, match="trilogy_directory_binding_changed"):
        await trilogy_directory.import_group(
            directory,
            _stage_source_record_map(),
            run_id="run-trilogy-2",
            persist=_noop,
            progress_callback=None,
            cancel_check=_noop,
        )


class _SiblingCrashSession:
    def __init__(self) -> None:
        self._calls = 0
        self.was_cancelled = False

    async def fetch_autocomplete_options(self, _tab_spec, _owner_id):
        self._calls += 1
        if self._calls == 1:
            await asyncio.sleep(0.01)
            raise RuntimeError("worker_a_boom")
        try:
            await asyncio.sleep(5.0)
        except asyncio.CancelledError:
            self.was_cancelled = True
            raise
        return (), "0" * 64

    async def close(self) -> None:
        return None


@pytest.mark.asyncio
async def test_concurrent_workers_handle_queue_drain_during_cancel_check(tmp_path):
    drained_event = asyncio.Event()
    counts_by_name = {"cancel_calls": 0, "autocomplete_calls": 0}
    session = _ScriptedTrilogySession()
    orig_request = session.request

    def _barrier_request(method: str, url: str, **kwargs):
        if urlsplit(url).path == AUTOCOMPLETE_PATH:
            counts_by_name["autocomplete_calls"] += 1
            if counts_by_name["autocomplete_calls"] == 2:
                drained_event.set()
        return orig_request(method, url, **kwargs)

    session.request = _barrier_request

    async def _gated_cancel() -> None:
        counts_by_name["cancel_calls"] += 1
        if counts_by_name["cancel_calls"] == 2:
            await asyncio.wait_for(drained_event.wait(), timeout=2.0)
        else:
            await asyncio.sleep(0)

    completed = await capture_trilogy_directory(
        directory=SimpleNamespace(db=None),
        root_run_id="root-trilogy-concurrent-drain",
        cancel_check=_gated_cancel,
        options=TrilogyCaptureOptions(
            artifact_root=tmp_path / "artifacts",
            network_specs=(NETWORK_SPECS[0], NETWORK_SPECS[1]),
            tab_specs=(SEARCH_TAB_SPECS[0],),
            max_concurrency=2,
            npi_resolver=_stub_npi_resolver,
            transport_overrides={"wait": _no_wait, "min_interval": 0.0, "session_factory": lambda: session},
        ),
    )
    assert drained_event.is_set()
    assert completed.resource_counts["Practitioner"] == 2


@pytest.mark.asyncio
async def test_worker_failure_cancels_sibling_workers(tmp_path):
    shared_session = _SiblingCrashSession()

    class _FakeTransport:
        def __init__(self, *_args, **_kwargs) -> None:
            return None

        def make_worker_session(self):
            return shared_session

    with pytest.raises(RuntimeError, match="worker_a_boom"):
        await capture_trilogy_directory(
            directory=SimpleNamespace(db=None),
            root_run_id="root-trilogy-sibling-cancel",
            options=TrilogyCaptureOptions(
                artifact_root=tmp_path / "artifacts-crash",
                network_specs=(NETWORK_SPECS[0], NETWORK_SPECS[1]),
                tab_specs=(SEARCH_TAB_SPECS[0],),
                max_concurrency=2,
                http_transport_factory=_FakeTransport,
            ),
        )
    assert shared_session.was_cancelled is True


@pytest.mark.asyncio
async def test_checkpoint_preserves_distinct_subspecialties_in_same_slice(tmp_path):
    def _subspecialty_rows(owner_id: str, _first_select: str) -> list[dict[str, object]]:
        base_row = _portal_rows(owner_id, "physicians")[0]
        return [
            {**base_row, "SUBSPECIALTY": "Heart Failure"},
            {**base_row, "SUBSPECIALTY": "Electrophysiology"},
            {**base_row, "SUBSPECIALTY": "Electrophysiology"},
        ]

    session = _ScriptedTrilogySession(rows_fn=_subspecialty_rows)
    completed = await capture_trilogy_directory(
        directory=SimpleNamespace(db=None),
        root_run_id="root-trilogy-subspecialties",
        options=TrilogyCaptureOptions(
            artifact_root=tmp_path / "artifacts-subspec",
            network_specs=(NETWORK_SPECS[0],),
            tab_specs=(SEARCH_TAB_SPECS[0],),
            max_concurrency=1,
            npi_resolver=_stub_npi_resolver,
            transport_overrides={"wait": _no_wait, "min_interval": 0.0, "session_factory": lambda: session},
        ),
    )
    roles = [
        resource_map
        for resource_map in completed.iter_resources()
        if resource_map["resourceType"] == "PractitionerRole"
    ]
    assert len(roles) == 1
    specialty_codes = {
        coding["code"]
        for concept in roles[0]["specialty"]
        for coding in concept["coding"]
        if coding["system"] == "urn:trilogy:specialty"
    }
    assert {"Cardiology", "Heart Failure", "Electrophysiology"} <= specialty_codes


@pytest.mark.asyncio
async def test_empty_page_before_reported_end_fails_without_marking_complete(tmp_path):
    class _TruncatedEmptySession:
        def request(self, _method: str, url: str, **kwargs):
            parts = urlsplit(url)
            if parts.path.startswith("/search/owner/"):
                return _FakeResponse(200, b'<html><meta name="csrf-token" content="tok"></html>')
            if parts.path == AUTOCOMPLETE_PATH:
                return _FakeResponse(
                    200,
                    json.dumps(
                        {"error": False, "result": {"options": [{"label": "Cardiology", "value": "physicians"}]}}
                    ).encode("utf-8"),
                )
            query_map = parse_qs(parts.query)
            start = int(query_map["start"][0])
            rows = _portal_rows("1", "physicians")[:1] if start == 0 else []
            body = json.dumps(
                {"draw": query_map["draw"][0], "recordsTotal": 2, "recordsFiltered": 2, "data": rows}
            ).encode("utf-8")
            return _FakeResponse(200, body)

    with pytest.raises(TrilogyDirectoryError, match="trilogy_directory_request_retries_exhausted"):
        await capture_trilogy_directory(
            directory=SimpleNamespace(db=None),
            root_run_id="root-trilogy-truncated-empty",
            options=TrilogyCaptureOptions(
                artifact_root=tmp_path / "artifacts-trunc",
                network_specs=(NETWORK_SPECS[0],),
                tab_specs=(SEARCH_TAB_SPECS[0],),
                page_length=1,
                max_concurrency=1,
                transport_overrides={"wait": _no_wait, "min_interval": 0.0, "session_factory": _TruncatedEmptySession},
            ),
        )

    # Valid empty slice (recordsFiltered=0, data=[]) completes normally.
    empty_session = _ScriptedTrilogySession(rows_fn=lambda _owner, _first: [])
    transport = TrilogyHTTPTransport(
        None,
        overrides_by_key={"wait": _no_wait, "min_interval": 0.0, "session_factory": lambda: empty_session},
    )
    worker = transport.make_worker_session()
    try:
        slices, _sha = await worker.fetch_autocomplete_options(SEARCH_TAB_SPECS[0], "1")
        page, _page_sha = await worker.fetch_provider_page(slices[0], draw=1, start=0, length=250)
        assert page.records_filtered == 0 and page.entries == ()
    finally:
        await worker.close()


@pytest.mark.asyncio
async def test_direct_mode_honors_retry_after_and_proxy_rechecks_route_before_send():
    clock_ticks = [100.0]
    waits: list[float] = []

    async def _advance_wait(seconds: float) -> None:
        waits.append(seconds)
        clock_ticks[0] += seconds

    direct_session = _ScriptedTrilogySession(fail_429_once=False)
    throttle_by_flag = {"done": False}
    orig_request = direct_session.request

    def _request_with_60s_429(method: str, url: str, **kwargs):
        if urlsplit(url).path == PROVIDER_DATA_PATH and not throttle_by_flag["done"]:
            throttle_by_flag["done"] = True
            return _FakeResponse(429, b"slow down", {"Retry-After": "60"})
        return orig_request(method, url, **kwargs)

    direct_session.request = _request_with_60s_429
    direct_transport = TrilogyHTTPTransport(
        None,
        overrides_by_key={
            "wait": _advance_wait,
            "clock": lambda: clock_ticks[0],
            "min_interval": 0.0,
            "session_factory": lambda: direct_session,
        },
    )
    direct_worker = direct_transport.make_worker_session()
    try:
        slices, _sha = await direct_worker.fetch_autocomplete_options(SEARCH_TAB_SPECS[0], "1")
        page, _sha2 = await direct_worker.fetch_provider_page(slices[0], draw=1, start=0, length=2)
        assert len(page.entries) == 2
    finally:
        await direct_worker.close()
    assert any(delay >= 60.0 for delay in waits)

    # Proxy mode: deferring a cached proxy before send discards session and rotates route.
    binding = _FakeProxyBinding(proxy_count=3)
    proxied_session = _ScriptedTrilogySession()
    proxied_transport = TrilogyHTTPTransport(
        binding,
        overrides_by_key={"wait": _no_wait, "min_interval": 0.0, "session_factory": lambda: proxied_session},
    )
    worker = proxied_transport.make_worker_session()
    try:
        slices, _sha = await worker.fetch_autocomplete_options(SEARCH_TAB_SPECS[0], "1")
        first_proxy_id = worker._proxy_selection.proxy_id
        binding.defer(first_proxy_id, "2099-01-01T00:00:00Z")
        calls_before = len(proxied_session.calls)
        page, _sha2 = await worker.fetch_provider_page(slices[0], draw=1, start=0, length=2)
        assert len(page.entries) == 2
        assert worker._proxy_selection.proxy_id != first_proxy_id
        new_calls = proxied_session.calls[calls_before:]
        assert all(first_proxy_id not in str(call["proxy"]) for call in new_calls)
        assert any("/search/owner/" in str(call["url"]) for call in new_calls)
    finally:
        await worker.close()


def test_checkpoint_db_schema_and_identity_are_atomic(monkeypatch, tmp_path):
    db_path = tmp_path / "atomic.sqlite"
    identity_by_field = {"source_id": SOURCE_ID, "root_run_id": "atomic-run"}
    monkeypatch.setattr(
        "process.trilogy_directory_store.canonical_json",
        lambda _obj: (_ for _ in ()).throw(RuntimeError("identity_write_failed")),
    )
    with pytest.raises(RuntimeError, match="identity_write_failed"):
        TrilogyCheckpointDB(db_path, identity_by_field)

    with sqlite3.connect(str(db_path)) as con:
        found_tables = [
            found[0] for found in con.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
        ]
    assert found_tables == []

    monkeypatch.undo()
    recovered = TrilogyCheckpointDB(db_path, identity_by_field)
    try:
        assert recovered.get_meta("capture_identity") == identity_by_field
    finally:
        recovered.close()


@pytest.mark.asyncio
async def test_regressed_filtered_count_fails_without_completing_slice(tmp_path):
    class _RegressedCountSession:
        def request(self, _method: str, url: str, **kwargs):
            parts = urlsplit(url)
            if parts.path.startswith("/search/owner/"):
                return _FakeResponse(200, b'<html><meta name="csrf-token" content="tok"></html>')
            if parts.path == AUTOCOMPLETE_PATH:
                return _FakeResponse(
                    200,
                    json.dumps(
                        {"error": False, "result": {"options": [{"label": "Cardiology", "value": "physicians"}]}}
                    ).encode("utf-8"),
                )
            query_map = parse_qs(parts.query)
            start = int(query_map["start"][0])
            if start == 0:
                payload_map = {
                    "draw": query_map["draw"][0],
                    "recordsTotal": 2,
                    "recordsFiltered": 2,
                    "data": _portal_rows("1", "physicians")[:1],
                }
            else:
                payload_map = {"draw": query_map["draw"][0], "recordsTotal": 0, "recordsFiltered": 0, "data": []}
            return _FakeResponse(200, json.dumps(payload_map).encode("utf-8"))

    with pytest.raises(TrilogyDirectoryError, match="trilogy_directory_request_retries_exhausted"):
        await capture_trilogy_directory(
            directory=SimpleNamespace(db=None),
            root_run_id="root-trilogy-regressed-count",
            options=TrilogyCaptureOptions(
                artifact_root=tmp_path / "artifacts-regress",
                network_specs=(NETWORK_SPECS[0],),
                tab_specs=(SEARCH_TAB_SPECS[0],),
                page_length=1,
                max_concurrency=1,
                transport_overrides={"wait": _no_wait, "min_interval": 0.0, "session_factory": _RegressedCountSession},
            ),
        )


@pytest.mark.asyncio
async def test_retained_capture_rejects_owner_or_tab_scope_mismatch(tmp_path):
    artifact_root = tmp_path / "artifacts-scope"
    session = _ScriptedTrilogySession()
    initial_options = TrilogyCaptureOptions(
        artifact_root=artifact_root,
        network_specs=(NETWORK_SPECS[0],),
        tab_specs=(SEARCH_TAB_SPECS[0],),
        npi_resolver=_stub_npi_resolver,
        transport_overrides={"wait": _no_wait, "min_interval": 0.0, "session_factory": lambda: session},
    )
    completed = await capture_trilogy_directory(
        directory=SimpleNamespace(db=None),
        root_run_id="root-trilogy-scope-check",
        options=initial_options,
    )

    expanded_options = TrilogyCaptureOptions(
        artifact_root=artifact_root,
        network_specs=(NETWORK_SPECS[0],),
        tab_specs=(SEARCH_TAB_SPECS[0], SEARCH_TAB_SPECS[1]),
        http_transport_factory=_forbid_transport,
        npi_resolver=_forbid_transport,
    )
    with pytest.raises(TrilogyDirectoryError, match="trilogy_directory_capture_scope_changed"):
        await capture_trilogy_directory(
            directory=SimpleNamespace(db=None),
            root_run_id="root-trilogy-scope-check",
            require_retained=True,
            options=expanded_options,
        )

    (completed.path / "complete.json").unlink()
    with pytest.raises(TrilogyDirectoryError, match="trilogy_directory_capture_identity_changed"):
        await capture_trilogy_directory(
            directory=SimpleNamespace(db=None),
            root_run_id="root-trilogy-scope-check",
            require_retained=True,
            options=expanded_options,
        )

    replayed = await capture_trilogy_directory(
        directory=SimpleNamespace(db=None),
        root_run_id="root-trilogy-scope-check",
        require_retained=True,
        options=TrilogyCaptureOptions(
            artifact_root=artifact_root,
            network_specs=(NETWORK_SPECS[0],),
            tab_specs=(SEARCH_TAB_SPECS[0],),
            npi_resolver=_stub_npi_resolver,
            http_transport_factory=_forbid_transport,
        ),
    )
    assert replayed.proof["retained_raw_reused"] is True
    assert replayed.proof["origin_requests"] == 0

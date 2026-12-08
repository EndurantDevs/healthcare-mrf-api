# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""End-to-end capture, proxy pool, resumable SQLite retry, and integration tests for PHP KC."""

from __future__ import annotations

import importlib
import json
from contextlib import asynccontextmanager
from types import SimpleNamespace

import aiohttp
import pytest

from api.provider_directory_sources import provider_directory_source_catalog
from process import phpkc_directory_capture as phpkc_capture
from process import phpkc_directory_integration as phpkc_directory
from process import provider_directory_source_failure_control as failure_control
from process import provider_directory_source_selection as source_selection
from process.phpkc_directory_capture import PhpkcCaptureOptions, capture_phpkc_directory
from process.phpkc_directory_contract import (
    ADAPTER_ID,
    ENDPOINT_SCOPE,
    ENTRY_ID,
    NETWORK_SPECS,
    OWNER_ID,
    PROVIDER_SEARCH_URL,
    RESOURCE_TYPES,
    SOURCE_ID,
    TRANSPORT,
    PhpkcDirectoryError,
    PhpkcSliceOversizedError,
)
from process.phpkc_directory_http import PhpkcHTTPTransport
from tests.test_phpkc_directory_contract import _sample_row

directory = importlib.import_module("process.provider_directory_fhir")


class _FakeChunkedContent:
    def __init__(self, chunks: list[bytes]):
        self._chunks = chunks

    async def iter_chunked(self, _size: int):
        for chunk in self._chunks:
            yield chunk


class _FakeResponse:
    def __init__(self, status: int, body: bytes = b"[]", content_type: str = "application/json", headers=None):
        self.status = status
        self.headers = {"Content-Type": content_type, **(headers or {})}
        self.content = _FakeChunkedContent([body])

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_exc):
        return False


class _FakeSession:
    def __init__(self, responses):
        self._responses = list(responses)
        self.calls: list[dict[str, object]] = []

    def post(self, url, **kwargs):
        self.calls.append({"url": url, **kwargs})
        next_response = self._responses.pop(0)
        if isinstance(next_response, Exception):
            raise next_response
        return next_response


class _FakeProxyPoolBinding:
    def __init__(self, proxy_ids: list[str]):
        self._proxy_ids = list(proxy_ids)
        self._cursor = 0
        self.deferred: list[tuple[str, str]] = []
        self.latencies: list[tuple[str, float]] = []

    def select(self, _url: str, _cursor_key: str, exclude_ids=frozenset()):
        eligible_ids = [pid for pid in self._proxy_ids if pid not in exclude_ids]
        assert eligible_ids, "no eligible proxy left in test pool"
        chosen = eligible_ids[self._cursor % len(eligible_ids)]
        self._cursor += 1
        return SimpleNamespace(proxy_id=chosen, request_options={"proxy": f"http://{chosen}.proxy.test:8080"})

    def defer(self, proxy_id: str, boundary: str):
        self.deferred.append((proxy_id, boundary))

    def observe_latency(self, proxy_id: str, elapsed_ms: float):
        self.latencies.append((proxy_id, elapsed_ms))

    def cooldown_snapshot(self):
        return {"cooldowns": [{"proxy_id": pid, "retry_not_before": bnd} for pid, bnd in self.deferred]}


class _StubPhpkcTransport:
    def __init__(self, *, fail_after_slices: int | None = None, oversize_key: str | None = None):
        self.origin_requests = 0
        self.recommended_concurrency = 4
        self._fail_after_slices = fail_after_slices
        self._oversize_key = oversize_key
        self._slice_calls = 0
        self.seen_slices: list[str] = []

    async def fetch_specialties(self, provider_type_id: str) -> bytes:
        self.origin_requests += 1
        if provider_type_id == "D":
            return json.dumps([{"SpecialtyID": "GD", "SpecialtyName": "General Dentistry"}]).encode("utf-8")
        return json.dumps([{"SpecialtyID": "ARNP", "SpecialtyName": "Nurse - Advanced Practice"}]).encode("utf-8")

    async def fetch_search_slice(
        self,
        *,
        directory_id: str,
        provider_type_id: str,
        specialty_id: str,
        last_or_facility_name: str,
        anchor,
        slice_key: str,
    ) -> bytes:
        self.origin_requests += 1
        self._slice_calls += 1
        self.seen_slices.append(slice_key)
        if self._fail_after_slices is not None and self._slice_calls > self._fail_after_slices:
            raise PhpkcDirectoryError("phpkc_directory_transport_failed")
        if self._oversize_key and slice_key == self._oversize_key:
            raise PhpkcSliceOversizedError("phpkc_directory_slice_timeout")
        if provider_type_id == "D":
            if last_or_facility_name not in {"", "D"}:
                return b"[]"
            return json.dumps(
                [
                    _sample_row(
                        PracticeNameReport="Dental Group",
                        NetworkName="Freedom Network Dental",
                        SysProviderId=209001,
                        clinic={
                            "Sys_Address_ID": 200101,
                            "Clinic_Name": "DENTAL GROUP",
                            "Latitude": 37.6872,
                            "Longitude": -97.3301,
                            "City": "WICHITA",
                            "State": "KS",
                            "Zip": "67202",
                        },
                        providers=[
                            {
                                "Last_Name": "DENTAL",
                                "First_Name": "BOB",
                                "Middle_Initial": "J",
                                "Suffix": None,
                                "Gender": "M",
                                "Phone": "3165550100",
                                "Sys_Provider_ID": 209001,
                                "PrimarySpecialtyID": "GD",
                                "PrimarySpecialty": "GENERAL DENTISTRY",
                                "NetworkName": "Freedom Network Dental",
                                "Degree": "DDS",
                            }
                        ],
                    )
                ]
            ).encode("utf-8")
        if last_or_facility_name not in {"", "P"}:
            return b"[]"
        return json.dumps([_sample_row()]).encode("utf-8")

    def transport_snapshot(self):
        return {"origin_requests": self.origin_requests, "is_proxied": False}


def _forbid_call(*_args, **_kwargs):
    raise AssertionError("zero-fetch retry must not execute network or NPI calls")


async def _stub_npi_resolver(_offices_by_id, clinician_entries):
    return [
        (
            office_id,
            provider_key,
            "1234567893" if cmap["LastName"] == "PRIMARY" else "1245319599",
            "tier_1a_address_key",
        )
        for office_id, provider_key, _state, cmap in clinician_entries
    ]


@pytest.mark.asyncio
async def test_http_transport_direct_and_50_egress_proxy_pool():
    async def _no_wait(_seconds):
        return None

    # Direct HTTPS: retries transient 503 and fails closed on 403
    direct_session = _FakeSession([_FakeResponse(503, b"busy", "text/plain"), _FakeResponse(200, b"[]")])
    direct = PhpkcHTTPTransport(direct_session, None, overrides_by_key={"wait": _no_wait, "min_interval": 0.0})
    assert direct.is_proxied is False
    assert await direct.post_json(PROVIDER_SEARCH_URL, {"x": 1}, cursor_key="direct-1") == b"[]"
    assert direct.origin_requests == 2

    hold_session = _FakeSession([_FakeResponse(403, b"denied", "text/html")])
    direct_hold = PhpkcHTTPTransport(hold_session, None, overrides_by_key={"wait": _no_wait, "min_interval": 0.0})
    with pytest.raises(PhpkcDirectoryError, match="phpkc_directory_publisher_hold:http_403"):
        await direct_hold.post_json(PROVIDER_SEARCH_URL, {"x": 1}, cursor_key="direct-hold")

    # Timeout subdivision signal on repeated 504
    timeout_session = _FakeSession([_FakeResponse(504, b"timeout", "text/plain"), _FakeResponse(504, b"timeout")])
    direct_timeout = PhpkcHTTPTransport(timeout_session, None, overrides_by_key={"wait": _no_wait, "min_interval": 0.0})
    with pytest.raises(PhpkcSliceOversizedError, match="phpkc_directory_slice_timeout"):
        await direct_timeout.post_json(
            PROVIDER_SEARCH_URL, {"x": 1}, cursor_key="slice-timeout", allow_timeout_subdivide=True
        )

    # 50-egress proxy pool: defers proxy on 403 and 429, rotates to healthy proxy, records pause + latency
    proxy_pool = _FakeProxyPoolBinding([f"egress-{idx:02d}" for idx in range(50)])
    pauses: list[tuple[str, dict]] = []

    async def _record_pause(boundary, cooldowns):
        pauses.append((boundary, cooldowns))

    proxy_session = _FakeSession(
        [
            _FakeResponse(403, b"blocked", "text/html"),
            _FakeResponse(429, b"rate limited", "text/plain", headers={"Retry-After": "10"}),
            _FakeResponse(200, b"[]"),
        ]
    )
    proxied = PhpkcHTTPTransport(
        proxy_session,
        proxy_pool,
        pause=_record_pause,
        overrides_by_key={"wait": _no_wait, "min_interval": 0.0},
    )
    assert proxied.is_proxied is True
    assert await proxied.post_json(PROVIDER_SEARCH_URL, {"x": 1}, cursor_key="slice-proxy") == b"[]"
    assert proxied.proxy_deferrals == 2
    assert len(proxy_pool.deferred) == 2
    assert len(pauses) == 1
    assert len(proxied.distinct_proxies_used) == 3
    assert len(proxy_pool.latencies) == 1


@pytest.mark.asyncio
async def test_capture_subdivision_and_mid_sweep_resume(tmp_path):
    """Verify automatic slice subdivision on timeout and resumable SQLite mid-sweep continuation."""
    artifact_root = tmp_path / "artifacts"
    subset_specs = (NETWORK_SPECS[0], NETWORK_SPECS[4])

    failing_transport = _StubPhpkcTransport(fail_after_slices=2, oversize_key="PHP|kc|ARNP|*")
    with pytest.raises(PhpkcDirectoryError, match="phpkc_directory_transport_failed"):
        await capture_phpkc_directory(
            directory=SimpleNamespace(db=None),
            root_run_id="root-phpkc-resume",
            options=PhpkcCaptureOptions(
                artifact_root=artifact_root,
                transport_factory=lambda *_a, **_kw: failing_transport,
                network_specs=subset_specs,
                include_blank_specialty_fallback=False,
                check_regional_anchors=False,
                npi_resolver=_stub_npi_resolver,
            ),
        )
    assert "PHP|kc|ARNP|*" in failing_transport.seen_slices

    resuming_transport = _StubPhpkcTransport()
    completed = await capture_phpkc_directory(
        directory=SimpleNamespace(db=None),
        root_run_id="root-phpkc-resume",
        require_retained=True,
        options=PhpkcCaptureOptions(
            artifact_root=artifact_root,
            transport_factory=lambda *_a, **_kw: resuming_transport,
            network_specs=subset_specs,
            include_blank_specialty_fallback=False,
            check_regional_anchors=False,
            npi_resolver=_stub_npi_resolver,
        ),
    )
    assert "PHP|kc|ARNP|*" not in resuming_transport.seen_slices
    assert completed.proof["slice_counts"]["subdivided"] == 1
    assert completed.resource_counts["Practitioner"] == 2
    assert len(list(completed.iter_resources())) == sum(completed.resource_counts.values())


@pytest.mark.asyncio
async def test_capture_zero_fetch_complete_and_raw_retry(tmp_path):
    """Verify zero-fetch replay from complete.json and from sealed SQLite raw capture."""
    artifact_root = tmp_path / "artifacts"
    subset_specs = (NETWORK_SPECS[0], NETWORK_SPECS[4])
    completed = await capture_phpkc_directory(
        directory=SimpleNamespace(db=None),
        root_run_id="root-phpkc-replay",
        options=PhpkcCaptureOptions(
            artifact_root=artifact_root,
            transport_factory=lambda *_a, **_kw: _StubPhpkcTransport(),
            network_specs=subset_specs,
            include_blank_specialty_fallback=False,
            check_regional_anchors=False,
            npi_resolver=_stub_npi_resolver,
        ),
    )

    reused_complete = await capture_phpkc_directory(
        directory=SimpleNamespace(db=None),
        root_run_id="root-phpkc-replay",
        require_retained=True,
        options=PhpkcCaptureOptions(
            artifact_root=artifact_root,
            transport_factory=_forbid_call,
            network_specs=subset_specs,
            npi_resolver=_forbid_call,
        ),
    )
    assert reused_complete.proof == completed.proof

    (completed.path / "complete.json").unlink()
    reused_raw = await capture_phpkc_directory(
        directory=SimpleNamespace(db=None),
        root_run_id="root-phpkc-replay",
        require_retained=True,
        options=PhpkcCaptureOptions(
            artifact_root=artifact_root,
            transport_factory=_forbid_call,
            network_specs=subset_specs,
            npi_resolver=_stub_npi_resolver,
        ),
    )
    assert reused_raw.proof["retained_raw_reused"] is True
    assert reused_raw.proof["origin_requests"] == 0
    assert reused_raw.proof["capture_sha256"] == completed.proof["capture_sha256"]


@pytest.mark.asyncio
async def test_capture_fails_closed_when_retained_missing_or_corrupted(tmp_path, monkeypatch):
    artifact_root = tmp_path / "artifacts"
    with pytest.raises(PhpkcDirectoryError, match="phpkc_directory_retained_capture_required"):
        await capture_phpkc_directory(
            directory=SimpleNamespace(db=None),
            root_run_id="missing-root",
            require_retained=True,
            options=PhpkcCaptureOptions(artifact_root=artifact_root, transport_factory=_forbid_call),
        )

    monkeypatch.delenv("HLTHPRT_PROVIDER_DIRECTORY_ARTIFACT_ROOT", raising=False)
    with pytest.raises(PhpkcDirectoryError, match="phpkc_directory_artifact_root_required"):
        phpkc_capture.configured_root()

    monkeypatch.setenv("HLTHPRT_PROVIDER_DIRECTORY_ARTIFACT_ROOT", str(tmp_path))
    with pytest.raises(PhpkcDirectoryError, match="phpkc_directory_artifact_root_invalid"):
        phpkc_capture.configured_root()


def test_registration_selection_catalog_and_retry_locator(monkeypatch):
    source_record = phpkc_directory.source_row("2026-12-08T00:00:00Z")
    assert phpkc_directory.REQUIRES_PROXY is False
    assert phpkc_directory.is_explicit_selection([SOURCE_ID]) is True
    assert phpkc_directory.is_explicit_selection(["other"]) is False
    with pytest.raises(ValueError, match="phpkc_directory_single_source_required"):
        phpkc_directory.is_explicit_selection([SOURCE_ID, "other"])

    assert phpkc_directory.is_source(source_record) is True
    assert source_selection.search_directory_adapter(source_record) is phpkc_directory
    assert source_selection.requires_verified_session(directory, source_record) is True
    assert phpkc_directory.endpoint_contract() == {
        "adapter": ADAPTER_ID,
        "transport": TRANSPORT,
        "resources": list(RESOURCE_TYPES),
    }

    phpkc_directory.require_task(
        {"provider_directory_endpoint_scope": ENDPOINT_SCOPE, "probe": False, "import_resources": True},
        test_mode=False,
    )
    with pytest.raises(ValueError, match="phpkc_directory_acquisition_mode_invalid"):
        phpkc_directory.require_task(
            {"provider_directory_endpoint_scope": ENDPOINT_SCOPE, "probe": True, "import_resources": True},
            test_mode=False,
        )

    retry_checkpoint = SimpleNamespace(
        source_ids=(SOURCE_ID,),
        canonical_api_base=ENDPOINT_SCOPE,
        retry_of_run_id="prior-run",
    )
    assert failure_control.retry_locator(retry_checkpoint) is phpkc_capture

    monkeypatch.setenv(
        "HLTHPRT_PROVIDER_DIRECTORY_SOURCE_WORKER_ROUTES_JSON",
        json.dumps(
            [
                {
                    "root_run_id": None,
                    "source_id": SOURCE_ID,
                    "endpoint_scope": ENDPOINT_SCOPE,
                    "image": "ghcr.io/example/worker@sha256:" + "a" * 64,
                    "secret_name": "provider-directory-source-phpkc-v1",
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
    assert matching_entries[0]["profile_enabled"] is False


def _stage_source_record_map() -> dict[str, object]:
    return {
        **phpkc_directory.source_row("2026-12-08T00:00:00Z"),
        "_endpoint_dataset_id": "ds-1",
        "_resource_hash_contract": "v2",
        "_semantic_projection_as_of": "2026-12-08",
        "_pagination_checkpoint_context": SimpleNamespace(
            acquisition_root_run_id="root-stage-1",
            dataset_id="ds-1",
            retry_of_run_id=None,
        ),
    }


def _install_import_group_fakes(monkeypatch, completed, use_proxy: bool):
    captured_by_arg: dict[str, object] = {}

    async def _fake_capture(**kwargs):
        captured_by_arg["proxy_binding"] = kwargs["proxy_binding"]
        captured_by_arg["pause"] = kwargs["pause"]
        return completed

    @asynccontextmanager
    async def _fake_write_scope(_db):
        yield

    monkeypatch.setattr(phpkc_directory.capture, "capture_phpkc_directory", _fake_capture)
    monkeypatch.setattr(phpkc_directory.capture, "candidate_write_scope", _fake_write_scope)
    fake_binding = _FakeProxyPoolBinding(["egress-01"]) if use_proxy else None
    proxy_scope = SimpleNamespace(
        enabled=lambda _rec: use_proxy,
        credentials={},
        expected_binding=fake_binding if use_proxy else None,
        bindings={SOURCE_ID: fake_binding} if use_proxy else {},
        record_destination_hold=lambda *_a: None,
    )
    monkeypatch.setattr(directory.source_proxy, "current_run", lambda: proxy_scope)
    monkeypatch.setattr(directory, "_credential_spec_for_source", lambda _rec: None)
    return fake_binding, captured_by_arg


@pytest.mark.asyncio
@pytest.mark.parametrize("use_proxy", [False, True])
async def test_import_group_stages_m5_resources_direct_and_proxied(monkeypatch, tmp_path, use_proxy):
    """Stage completed PHP KC M5 resources over both direct HTTPS and 50-egress proxy bindings."""
    completed = await capture_phpkc_directory(
        directory=SimpleNamespace(db=None),
        root_run_id="root-stage-1",
        options=PhpkcCaptureOptions(
            artifact_root=tmp_path / "artifacts",
            transport_factory=lambda *_a, **_kw: _StubPhpkcTransport(),
            network_specs=(NETWORK_SPECS[0], NETWORK_SPECS[4]),
            include_blank_specialty_fallback=False,
            check_regional_anchors=False,
            npi_resolver=_stub_npi_resolver,
        ),
    )
    fake_binding, captured_by_arg = _install_import_group_fakes(monkeypatch, completed, use_proxy)
    persisted_by_model: dict[str, int] = {}

    async def _fake_persist(model, entries):
        name = getattr(model, "__name__", str(model))
        persisted_by_model[name] = persisted_by_model.get(name, 0) + len(entries)
        return len(entries)

    async def _cancel_check():
        return None

    summary = await phpkc_directory.import_group(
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
    assert (captured_by_arg["proxy_binding"] is fake_binding) is True
    assert (captured_by_arg["pause"] is not None) is use_proxy


@pytest.mark.asyncio
async def test_import_group_rejects_stray_binding_and_credentials(monkeypatch):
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

    with pytest.raises(PhpkcDirectoryError, match="phpkc_directory_binding_changed"):
        await phpkc_directory.import_group(
            directory,
            _stage_source_record_map(),
            run_id="run-2",
            persist=_noop,
            progress_callback=None,
            cancel_check=_noop,
        )

    cred_scope = SimpleNamespace(
        enabled=lambda _rec: False,
        credentials={SOURCE_ID: "secret"},
        expected_binding=None,
        bindings={},
    )
    monkeypatch.setattr(directory.source_proxy, "current_run", lambda: cred_scope)
    with pytest.raises(PhpkcDirectoryError, match="phpkc_directory_credentials_forbidden"):
        await phpkc_directory.import_group(
            directory,
            _stage_source_record_map(),
            run_id="run-3",
            persist=_noop,
            progress_callback=None,
            cancel_check=_noop,
        )

# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""End-to-end capture, proxy pool, resumable SQLite retry, and integration tests for PHP KC."""

from __future__ import annotations

import asyncio
import importlib
import json
import sqlite3
from contextlib import asynccontextmanager
from types import SimpleNamespace

import aiohttp
import pytest

from api.provider_directory_sources import provider_directory_source_catalog
from process import phpkc_directory_capture as phpkc_capture
from process import phpkc_directory_integration as phpkc_directory
from process import provider_directory_source_failure_control as failure_control
from process import provider_directory_source_selection as source_selection
from process.ext.source_http_proxy import SourceProxyUnavailable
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
        self.selected_proxy_urls: list[str] = []

    def select(self, _url: str, _cursor_key: str, exclude_ids=frozenset()):
        eligible_ids = [pid for pid in self._proxy_ids if pid not in exclude_ids]
        assert eligible_ids, "no eligible proxy left in test pool"
        chosen = eligible_ids[self._cursor % len(eligible_ids)]
        self._cursor += 1
        proxy_url = f"http://{chosen}.proxy.test:8080"
        self.selected_proxy_urls.append(proxy_url)
        return SimpleNamespace(proxy_id=chosen, request_options={"proxy": proxy_url})

    def defer(self, proxy_id: str, boundary: str):
        self.deferred.append((proxy_id, boundary))

    def observe_latency(self, proxy_id: str, elapsed_ms: float):
        self.latencies.append((proxy_id, elapsed_ms))

    def cooldown_snapshot(self):
        return {"cooldowns": [{"proxy_id": pid, "retry_not_before": bnd} for pid, bnd in self.deferred]}


class _StubPhpkcTransport:
    def __init__(
        self,
        *,
        fail_after_slices: int | None = None,
        oversize_key: str | None = None,
        dense_slices: set[str] | None = None,
    ):
        self.origin_requests = 0
        self.recommended_concurrency = 4
        self._fail_after_slices = fail_after_slices
        self._oversize_key = oversize_key
        self._dense_slices = set(dense_slices or ())
        self._slice_calls = 0
        self.seen_slices: list[str] = []
        self.seen_subdivide_flags: list[tuple[str, bool]] = []

    async def fetch_specialties(self, provider_type_id: str) -> bytes:
        self.origin_requests += 1
        if provider_type_id == "D":
            return json.dumps([{"SpecialtyID": "GD", "SpecialtyName": "General Dentistry"}]).encode("utf-8")
        return json.dumps(
            [
                {"SpecialtyID": "ARNP", "SpecialtyName": "Nurse - Advanced Practice"},
                {"SpecialtyID": "CARD", "SpecialtyName": "Cardiology"},
                {"SpecialtyID": "FM", "SpecialtyName": "Family Medicine"},
                {"SpecialtyID": "IM", "SpecialtyName": "Internal Medicine"},
            ]
        ).encode("utf-8")

    async def fetch_search_slice(
        self,
        *,
        directory_id: str,
        provider_type_id: str,
        specialty_id: str,
        last_or_facility_name: str,
        anchor,
        slice_key: str,
        allow_timeout_subdivide: bool = True,
    ) -> bytes:
        self.origin_requests += 1
        self._slice_calls += 1
        self.seen_slices.append(slice_key)
        self.seen_subdivide_flags.append((slice_key, allow_timeout_subdivide))
        if self._fail_after_slices is not None and self._slice_calls > self._fail_after_slices:
            raise PhpkcDirectoryError("phpkc_directory_transport_failed")
        if self._oversize_key and slice_key == self._oversize_key:
            raise PhpkcSliceOversizedError("phpkc_directory_slice_timeout")
        if provider_type_id == "D":
            if last_or_facility_name not in {"", "D"}:
                return b"[]"
            dental_row = _sample_row(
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
            dental_entries = [dental_row, dental_row] if slice_key in self._dense_slices else [dental_row]
            return json.dumps(dental_entries).encode("utf-8")
        if last_or_facility_name not in {"", "P"}:
            return b"[]"
        medical_row = _sample_row()
        medical_entries = [medical_row, medical_row] if slice_key in self._dense_slices else [medical_row]
        return json.dumps(medical_entries).encode("utf-8")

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

    backoff_waits: list[float] = []

    async def _record_backoff(seconds: float):
        backoff_waits.append(seconds)

    # Direct HTTPS: retries transient 503 with ordinary backoff and fails closed on 403
    direct_session = _FakeSession([_FakeResponse(503, b"busy", "text/plain"), _FakeResponse(200, b"[]")])
    direct = PhpkcHTTPTransport(direct_session, None, overrides_by_key={"wait": _record_backoff, "min_interval": 0.0})
    assert direct.is_proxied is False
    assert await direct.post_json(PROVIDER_SEARCH_URL, {"x": 1}, cursor_key="direct-1") == b"[]"
    assert direct.origin_requests == 2
    assert backoff_waits == [1.0]
    assert all("proxy" not in call for call in direct_session.calls)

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
    assert [call.get("proxy") for call in proxy_session.calls] == proxy_pool.selected_proxy_urls


class _SingleProxyCooldownBinding:
    def __init__(self):
        self.is_cooled_down = False

    def select(self, _url: str, _cursor_key: str, exclude_ids=frozenset()):
        if self.is_cooled_down or "egress-00" in exclude_ids:
            raise SourceProxyUnavailable("2099-01-01T00:00:00Z")
        return SimpleNamespace(proxy_id="egress-00", request_options={"proxy": "http://egress-00.proxy.test:8080"})

    def defer(self, _proxy_id: str, _boundary: str):
        self.is_cooled_down = True

    def observe_latency(self, _proxy_id: str, _elapsed_ms: float):
        return None

    def cooldown_snapshot(self):
        return {"cooldowns": [{"proxy_id": "egress-00", "retry_not_before": "2099-01-01T00:00:00Z"}]}


class _GatedResponse(_FakeResponse):
    def __init__(
        self, status: int, gate: asyncio.Event, body: bytes = b"[]", content_type: str = "text/plain", headers=None
    ):
        super().__init__(status, body, content_type, headers=headers)
        self._gate = gate

    async def __aenter__(self):
        await self._gate.wait()
        return self


@pytest.mark.asyncio
async def test_http_transport_direct_retry_after_applies_to_waiting_workers():
    """Hold 429 until worker 2 enters pacing wait, then verify predispatch blocks sends before deadline."""
    clock_ticks = [100.0]
    send_times: list[float] = []
    recorded_waits: list[float] = []
    second_pacing_started = asyncio.Event()
    first_429_recorded = asyncio.Event()
    second_predispatch_waited = asyncio.Event()
    retry_wait_calls = [0]

    class _TimedSession:
        def __init__(self):
            self._responses = [
                _GatedResponse(429, second_pacing_started, b"slow down", "text/plain", headers={"Retry-After": "60"}),
                _FakeResponse(200, b'["ok1"]'),
                _FakeResponse(200, b'["ok2"]'),
            ]

        def post(self, _url, **_kwargs):
            send_times.append(clock_ticks[0])
            return self._responses.pop(0)

    async def _controlled_wait(seconds: float):
        recorded_waits.append(seconds)
        if seconds == 1.0:
            second_pacing_started.set()
            await first_429_recorded.wait()
            clock_ticks[0] = max(clock_ticks[0], 101.0)
            return
        retry_wait_calls[0] += 1
        if retry_wait_calls[0] == 1:
            first_429_recorded.set()
            await asyncio.wait_for(second_predispatch_waited.wait(), timeout=2.0)
        elif not second_predispatch_waited.is_set():
            assert clock_ticks[0] == 101.0
            second_predispatch_waited.set()
        clock_ticks[0] = max(clock_ticks[0], clock_ticks[0] + seconds)
        await asyncio.sleep(0)

    transport = PhpkcHTTPTransport(
        _TimedSession(),
        None,
        overrides_by_key={
            "wait": _controlled_wait,
            "clock": lambda: clock_ticks[0],
            "min_interval": 1.0,
            "max_concurrency": 2,
        },
    )
    worker_one = asyncio.create_task(transport.post_json(PROVIDER_SEARCH_URL, {"w": 1}, cursor_key="d1"))
    worker_two = asyncio.create_task(transport.post_json(PROVIDER_SEARCH_URL, {"w": 2}, cursor_key="d2"))
    await asyncio.gather(worker_one, worker_two)
    assert second_predispatch_waited.is_set()
    assert send_times[0] == 100.0
    assert all(sent_at >= 160.0 for sent_at in send_times[1:])
    assert all(wait_val <= 5.0 for wait_val in recorded_waits)


@pytest.mark.asyncio
async def test_http_transport_direct_retry_after_polls_cancellation():
    """Poll cancel_check between bounded intervals during a long direct Retry-After wait."""
    clock_ticks = [100.0]
    recorded_waits: list[float] = []
    cancel_polls = [0]

    async def _cancel_after_two_slices():
        cancel_polls[0] += 1
        if len(recorded_waits) >= 2:
            raise asyncio.CancelledError("operator cancelled")

    async def _bounded_wait(seconds: float):
        recorded_waits.append(seconds)
        clock_ticks[0] += seconds

    session = _FakeSession([_FakeResponse(429, b"hold", "text/plain", headers={"Retry-After": "3600"})])
    transport = PhpkcHTTPTransport(
        session,
        None,
        cancel_check=_cancel_after_two_slices,
        overrides_by_key={"wait": _bounded_wait, "clock": lambda: clock_ticks[0], "min_interval": 0.0},
    )
    with pytest.raises(asyncio.CancelledError):
        await transport.post_json(PROVIDER_SEARCH_URL, {"x": 1}, cursor_key="d-cancel")
    assert recorded_waits == [5.0, 5.0]
    assert cancel_polls[0] >= 4


class _CooldownAwareSession:
    def __init__(self, binding: _SingleProxyCooldownBinding, gate: asyncio.Event):
        self._binding = binding
        self.cooldown_send_flags: list[bool] = []
        self._responses = [
            _GatedResponse(429, gate, b"rate limited", "text/plain", headers={"Retry-After": "30"}),
            _FakeResponse(200, b'["ok1"]'),
            _FakeResponse(200, b'["ok2"]'),
        ]

    def post(self, _url, **_kwargs):
        self.cooldown_send_flags.append(self._binding.is_cooled_down)
        return self._responses.pop(0)


@pytest.mark.asyncio
async def test_http_transport_proxy_revalidates_after_pacing_and_releases_slot():
    """Cool the only route during worker 2's pacing wait and verify reselection releases the slot."""
    clock_ticks = [100.0]
    binding = _SingleProxyCooldownBinding()
    pool_wait_active_counts: list[int] = []
    second_pacing_started = asyncio.Event()
    first_429_deferred = asyncio.Event()
    second_pool_wait_started = asyncio.Event()
    pauses: list[tuple[str, dict]] = []
    session = _CooldownAwareSession(binding, second_pacing_started)

    async def _record_pause(boundary: str, cooldowns: dict):
        pauses.append((boundary, cooldowns))
        if binding.is_cooled_down:
            first_429_deferred.set()

    async def _controlled_wait(seconds: float):
        if seconds == 1.0 and not second_pacing_started.is_set():
            second_pacing_started.set()
            await first_429_deferred.wait()
            clock_ticks[0] = max(clock_ticks[0], 101.0)
            return
        if seconds == 0.5:
            await asyncio.wait_for(second_pool_wait_started.wait(), timeout=2.0)
            return
        if seconds >= 5.0:
            pool_wait_active_counts.append(transport.slots.active)
            second_pool_wait_started.set()
            binding.is_cooled_down = False
            clock_ticks[0] += seconds

    transport = PhpkcHTTPTransport(
        session,
        binding,
        pause=_record_pause,
        overrides_by_key={
            "wait": _controlled_wait,
            "clock": lambda: clock_ticks[0],
            "min_interval": 1.0,
            "max_concurrency": 2,
            "initial_concurrency": 2,
        },
    )
    worker_one = asyncio.create_task(transport.post_json(PROVIDER_SEARCH_URL, {"w": 1}, cursor_key="p1"))
    worker_two = asyncio.create_task(transport.post_json(PROVIDER_SEARCH_URL, {"w": 2}, cursor_key="p2"))
    await asyncio.gather(worker_one, worker_two)
    assert second_pacing_started.is_set() and second_pool_wait_started.is_set()
    assert session.cooldown_send_flags == [False, False, False]
    assert pool_wait_active_counts and all(active == 0 for active in pool_wait_active_counts)
    assert len(pauses) >= 2


@pytest.mark.asyncio
async def test_capture_subdivision_and_mid_sweep_resume(tmp_path):
    """Verify default batched specialty bisection on timeout, single-specialty guard, and SQLite resume."""
    assert PhpkcCaptureOptions().include_blank_specialty_fallback is False
    artifact_root = tmp_path / "artifacts"
    subset_specs = (NETWORK_SPECS[0], NETWORK_SPECS[4])

    failing_transport = _StubPhpkcTransport(fail_after_slices=2, oversize_key="PHP|kc|ARNP,CARD,FM,IM|*")
    with pytest.raises(PhpkcDirectoryError, match="phpkc_directory_transport_failed"):
        await capture_phpkc_directory(
            directory=SimpleNamespace(db=None),
            root_run_id="root-phpkc-resume",
            options=PhpkcCaptureOptions(
                artifact_root=artifact_root,
                transport_factory=lambda *_a, **_kw: failing_transport,
                network_specs=subset_specs,
                check_regional_anchors=False,
                npi_resolver=_stub_npi_resolver,
            ),
        )
    assert "PHP|kc|ARNP,CARD,FM,IM|*" in failing_transport.seen_slices
    assert ("PHP|kc|ARNP,CARD,FM,IM|*", True) in failing_transport.seen_subdivide_flags
    assert ("DNTL|kc|GD|*", False) in failing_transport.seen_subdivide_flags

    resuming_transport = _StubPhpkcTransport()
    completed = await capture_phpkc_directory(
        directory=SimpleNamespace(db=None),
        root_run_id="root-phpkc-resume",
        require_retained=True,
        options=PhpkcCaptureOptions(
            artifact_root=artifact_root,
            transport_factory=lambda *_a, **_kw: resuming_transport,
            network_specs=subset_specs,
            check_regional_anchors=False,
            npi_resolver=_stub_npi_resolver,
        ),
    )
    assert "PHP|kc|ARNP,CARD,FM,IM|*" not in resuming_transport.seen_slices
    assert "PHP|kc|FM,IM|*" in resuming_transport.seen_slices
    assert completed.proof["slice_counts"]["subdivided"] == 1
    assert completed.resource_counts["Practitioner"] == 2
    assert len(list(completed.iter_resources())) == sum(completed.resource_counts.values())


@pytest.mark.asyncio
async def test_capture_batched_threshold_bisection_and_gentle_proxy_slots(tmp_path):
    """Verify threshold bisection splits multi-specialty batches and proxy slots stay origin-safe."""
    proxy_pool = _FakeProxyPoolBinding([f"egress-{idx:02d}" for idx in range(50)])
    proxied = PhpkcHTTPTransport(_FakeSession([]), proxy_pool, overrides_by_key={"min_interval": 0.0})
    assert proxied.recommended_concurrency == 6
    assert proxied.slots.limit == 3

    threshold_transport = _StubPhpkcTransport(
        dense_slices={"PHP|kc|ARNP,CARD,FM,IM|*", "PHP|kc|ARNP,CARD|*", "PHP|kc|FM,IM|*"}
    )
    threshold_completed = await capture_phpkc_directory(
        directory=SimpleNamespace(db=None),
        root_run_id="root-phpkc-threshold",
        options=PhpkcCaptureOptions(
            artifact_root=tmp_path / "artifacts",
            transport_factory=lambda *_a, **_kw: threshold_transport,
            network_specs=(NETWORK_SPECS[0],),
            check_regional_anchors=False,
            subdivide_row_threshold=2,
            npi_resolver=_stub_npi_resolver,
        ),
    )
    assert threshold_completed.proof["slice_counts"]["subdivided"] == 3
    assert threshold_completed.proof["slice_counts"]["done"] == 4
    assert ("PHP|kc|ARNP|*", False) in threshold_transport.seen_subdivide_flags


@pytest.mark.asyncio
async def test_capture_single_specialty_over_threshold_prefix_subdivision(tmp_path):
    """Verify a single-specialty slice at or above subdivide_threshold refines via name prefixes."""
    transport = _StubPhpkcTransport(dense_slices={"DNTL|kc|GD|*"})
    completed = await capture_phpkc_directory(
        directory=SimpleNamespace(db=None),
        root_run_id="root-phpkc-single-spec-threshold",
        options=PhpkcCaptureOptions(
            artifact_root=tmp_path / "artifacts",
            transport_factory=lambda *_a, **_kw: transport,
            network_specs=(NETWORK_SPECS[4],),
            check_regional_anchors=False,
            subdivide_row_threshold=2,
            npi_resolver=_stub_npi_resolver,
        ),
    )
    assert completed.proof["slice_counts"]["subdivided"] == 1
    assert completed.proof["slice_counts"]["done"] == 36
    assert "DNTL|kc|GD|D" in transport.seen_slices
    assert completed.resource_counts["Practitioner"] == 1


@pytest.mark.asyncio
async def test_http_transport_subdivides_on_repeated_disconnect_and_backs_off_proxies():
    """Verify repeated disconnects trigger batch subdivision while non-subdividable slices retry cleanly."""
    recorded_waits: list[float] = []

    async def _record_wait(seconds: float):
        recorded_waits.append(seconds)

    proxy_pool = _FakeProxyPoolBinding([f"egress-{idx:02d}" for idx in range(10)])
    disconnect_session = _FakeSession(
        [aiohttp.ServerDisconnectedError("dropped"), aiohttp.ClientPayloadError("truncated")]
    )
    subdividing_transport = PhpkcHTTPTransport(
        disconnect_session,
        proxy_pool,
        overrides_by_key={"wait": _record_wait, "min_interval": 0.0},
    )
    with pytest.raises(PhpkcSliceOversizedError, match="phpkc_directory_slice_timeout"):
        await subdividing_transport.post_json(
            PROVIDER_SEARCH_URL,
            {"x": 1},
            cursor_key="batch-drop",
            allow_timeout_subdivide=True,
        )
    assert recorded_waits == [0.5]

    recorded_waits.clear()
    retry_session = _FakeSession(
        [
            aiohttp.ServerDisconnectedError("blip-1"),
            aiohttp.ServerDisconnectedError("blip-2"),
            _FakeResponse(200, b"[]"),
        ]
    )
    single_slice_transport = PhpkcHTTPTransport(
        retry_session,
        proxy_pool,
        overrides_by_key={"wait": _record_wait, "min_interval": 0.0},
    )
    assert (
        await single_slice_transport.post_json(
            PROVIDER_SEARCH_URL,
            {"x": 1},
            cursor_key="single-retry",
            allow_timeout_subdivide=False,
        )
        == b"[]"
    )
    assert recorded_waits == [0.5, 0.75]


@pytest.mark.asyncio
async def test_http_transport_retries_connector_errors_without_subdividing():
    """Verify repeated connector failures rotate proxies and retry instead of bisecting the slice."""
    connector_waits: list[float] = []

    async def _record_wait(seconds: float):
        connector_waits.append(seconds)

    proxy_pool = _FakeProxyPoolBinding([f"egress-{idx:02d}" for idx in range(10)])
    conn_key = aiohttp.client_reqrep.ConnectionKey("findprovider.phpkc.com", 443, True, None, None, None, None)
    connector_session = _FakeSession(
        [
            aiohttp.ClientConnectorError(conn_key, OSError("connect refused 1")),
            aiohttp.ClientConnectorError(conn_key, OSError("connect refused 2")),
            _FakeResponse(200, b"[]"),
        ]
    )
    transport = PhpkcHTTPTransport(
        connector_session,
        proxy_pool,
        overrides_by_key={"wait": _record_wait, "min_interval": 0.0},
    )
    assert (
        await transport.post_json(
            PROVIDER_SEARCH_URL,
            {"x": 1},
            cursor_key="batch-connect",
            allow_timeout_subdivide=True,
        )
        == b"[]"
    )
    assert connector_waits == [0.5, 0.75]
    assert len(proxy_pool.deferred) == 2


@pytest.mark.asyncio
async def test_http_transport_subdivides_on_peer_reset_and_retries_502():
    """Verify non-connector ClientOSError resets subdivide while HTTP 502 retries without bisecting."""

    async def _no_wait(_seconds: float):
        return None

    proxy_pool = _FakeProxyPoolBinding([f"egress-{idx:02d}" for idx in range(10)])
    reset_session = _FakeSession(
        [
            aiohttp.ClientOSError(104, "Connection reset by peer"),
            aiohttp.ClientOSError(104, "Connection reset by peer"),
        ]
    )
    reset_transport = PhpkcHTTPTransport(
        reset_session,
        proxy_pool,
        overrides_by_key={"wait": _no_wait, "min_interval": 0.0},
    )
    with pytest.raises(PhpkcSliceOversizedError, match="phpkc_directory_slice_timeout"):
        await reset_transport.post_json(
            PROVIDER_SEARCH_URL,
            {"x": 1},
            cursor_key="batch-reset",
            allow_timeout_subdivide=True,
        )

    gateway_session = _FakeSession(
        [
            _FakeResponse(502, b"bad gateway", "text/plain"),
            _FakeResponse(502, b"bad gateway", "text/plain"),
            _FakeResponse(200, b"[]"),
        ]
    )
    gateway_transport = PhpkcHTTPTransport(
        gateway_session,
        proxy_pool,
        overrides_by_key={"wait": _no_wait, "min_interval": 0.0},
    )
    assert (
        await gateway_transport.post_json(
            PROVIDER_SEARCH_URL,
            {"x": 1},
            cursor_key="batch-502",
            allow_timeout_subdivide=True,
        )
        == b"[]"
    )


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
async def test_capture_rejects_tampered_raw_entry_on_replay(tmp_path):
    """Reject retained SQLite raw replay when entry_json no longer matches entry_sha256."""
    artifact_root = tmp_path / "artifacts"
    subset_specs = (NETWORK_SPECS[0], NETWORK_SPECS[4])
    completed = await capture_phpkc_directory(
        directory=SimpleNamespace(db=None),
        root_run_id="root-phpkc-tamper",
        options=PhpkcCaptureOptions(
            artifact_root=artifact_root,
            transport_factory=lambda *_a, **_kw: _StubPhpkcTransport(),
            network_specs=subset_specs,
            include_blank_specialty_fallback=False,
            check_regional_anchors=False,
            npi_resolver=_stub_npi_resolver,
        ),
    )
    (completed.path / "complete.json").unlink()
    with sqlite3.connect(str(completed.path / "capture.sqlite3")) as conn:
        conn.execute("UPDATE raw_entries SET entry_json = '{}' WHERE rowid = (SELECT min(rowid) FROM raw_entries)")
    with pytest.raises(PhpkcDirectoryError, match="phpkc_directory_raw_corrupted"):
        await capture_phpkc_directory(
            directory=SimpleNamespace(db=None),
            root_run_id="root-phpkc-tamper",
            require_retained=True,
            options=PhpkcCaptureOptions(
                artifact_root=artifact_root,
                transport_factory=_forbid_call,
                network_specs=subset_specs,
                npi_resolver=_stub_npi_resolver,
            ),
        )


@pytest.mark.asyncio
async def test_capture_rejects_mismatched_manifest_capture_sha256(tmp_path):
    """Reject complete.json on retained replay when capture_sha256 does not match manifest contents."""
    artifact_root = tmp_path / "artifacts"
    subset_specs = (NETWORK_SPECS[0], NETWORK_SPECS[4])
    completed = await capture_phpkc_directory(
        directory=SimpleNamespace(db=None),
        root_run_id="root-phpkc-bad-manifest",
        options=PhpkcCaptureOptions(
            artifact_root=artifact_root,
            transport_factory=lambda *_a, **_kw: _StubPhpkcTransport(),
            network_specs=subset_specs,
            include_blank_specialty_fallback=False,
            check_regional_anchors=False,
            npi_resolver=_stub_npi_resolver,
        ),
    )
    complete_path = completed.path / "complete.json"
    tampered = json.loads(complete_path.read_text(encoding="utf-8"))
    tampered["capture_sha256"] = "0" * 64
    complete_path.write_text(json.dumps(tampered) + "\n", encoding="utf-8")
    with pytest.raises(PhpkcDirectoryError, match="phpkc_directory_manifest_invalid"):
        await capture_phpkc_directory(
            directory=SimpleNamespace(db=None),
            root_run_id="root-phpkc-bad-manifest",
            require_retained=True,
            options=PhpkcCaptureOptions(
                artifact_root=artifact_root,
                transport_factory=_forbid_call,
                network_specs=subset_specs,
                npi_resolver=_forbid_call,
            ),
        )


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

# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for BeamHTTP transport guarantees and BeamCaptureStore durability."""

from __future__ import annotations

import gzip
import hashlib
import json

import pytest

from process.beam_directory_contract import MAX_RESPONSE_BYTES, BeamDirectoryError, search_url
from process.beam_directory_http import BeamHTTP
from process.beam_directory_store import BeamCaptureStore


class _FakeContent:
    def __init__(self, raw: bytes):
        self._raw = raw

    async def iter_chunked(self, size):
        for offset in range(0, len(self._raw), size):
            yield self._raw[offset : offset + size]


class _FakeResponse:
    def __init__(self, url, status, body: bytes, headers=None):
        self.url = url
        self.status = status
        self.headers = {"Content-Type": "application/json", **(headers or {})}
        self.content = _FakeContent(body)

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_exc):
        return False


class _FakeSession:
    def __init__(self, responses):
        self._responses = list(responses)
        self.calls = []

    def request(self, method, url, **kwargs):
        self.calls.append((method, url, kwargs))
        item = self._responses.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


@pytest.mark.asyncio
async def test_beam_http_supports_gzip_and_rejects_oversized_response():
    url = search_url("02903", 5)
    payload = json.dumps({"meta": {"total_practices": 0}, "data": []}).encode()
    gz_body = gzip.compress(payload)
    session = _FakeSession([_FakeResponse(url, 200, gz_body, {"Content-Encoding": "gzip"})])
    pauses = []

    async def pause(boundary, cooldowns):
        pauses.append((boundary, cooldowns))

    async def no_sleep(_seconds):
        return None

    client = BeamHTTP(session, pause=pause, min_interval=0.0, sleep=no_sleep)
    decoded, raw, provenance = await client.get_json(url)
    assert decoded == {"meta": {"total_practices": 0}, "data": []}
    assert raw == payload
    assert provenance["http_status"] == 200
    assert not pauses

    oversized_session = _FakeSession([_FakeResponse(url, 200, b"{}", {"Content-Length": str(MAX_RESPONSE_BYTES + 1)})])
    oversized_client = BeamHTTP(oversized_session, pause=pause, min_interval=0.0, sleep=no_sleep)
    with pytest.raises(BeamDirectoryError, match="beam_response_length_invalid"):
        await oversized_client.get_json(url)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("status", "error_code"),
    [(401, "beam_http_access_denied"), (403, "beam_http_access_denied"), (429, "beam_http_rate_limited")],
)
async def test_beam_http_halts_immediately_on_publisher_hold(status, error_code):
    url = search_url("02903", 5)
    session = _FakeSession([_FakeResponse(url, status, b"{}", {"Retry-After": "120"})])
    pauses = []

    async def pause(boundary, cooldowns):
        pauses.append((boundary, cooldowns))

    async def no_sleep(_seconds):
        return None

    client = BeamHTTP(session, pause=pause, min_interval=0.0, sleep=no_sleep)
    with pytest.raises(BeamDirectoryError, match=error_code):
        await client.get_json(url)
    assert len(session.calls) == 1
    assert len(pauses) == 1


def test_beam_http_default_interval_stays_below_sixty_requests_per_minute():
    """Keep default Beam pacing strictly under 60 requests per minute with margin."""
    from process.beam_directory_contract import MIN_REQUEST_INTERVAL

    async def pause(_boundary, _cooldowns):
        return None

    client = BeamHTTP(_FakeSession([]), pause=pause)
    assert client.min_interval == MIN_REQUEST_INTERVAL == 1.25
    assert 60.0 / client.min_interval <= 48.0


@pytest.mark.asyncio
async def test_beam_http_retries_503_and_timeout_and_accepts_422_ungeocodable():
    url = search_url("02903", 5)
    body = json.dumps({"meta": {"total_practices": 0}, "data": []}).encode()
    session = _FakeSession(
        [
            _FakeResponse(url, 503, b"{}"),
            TimeoutError("read timed out"),
            _FakeResponse(url, 200, body),
        ]
    )
    pauses = []
    sleeps = []

    async def pause(boundary, cooldowns):
        pauses.append(boundary)

    async def record_sleep(seconds):
        sleeps.append(seconds)

    client = BeamHTTP(session, pause=pause, min_interval=0.0, sleep=record_sleep)
    decoded, _raw, provenance = await client.get_json(url)
    assert decoded["data"] == []
    assert provenance["http_status"] == 200
    assert len(session.calls) == 3
    assert len(pauses) == 2
    assert len(sleeps) >= 2

    bad_zip_url = search_url("00000", 1)
    body_422 = json.dumps({"errors": [{"detail": "Geocoding 00000 returned no results"}]}).encode()
    session_422 = _FakeSession([_FakeResponse(bad_zip_url, 422, body_422)])
    client_422 = BeamHTTP(session_422, pause=pause, min_interval=0.0, sleep=record_sleep)
    decoded_422, _raw, prov_422 = await client_422.get_json(bad_zip_url)
    assert prov_422["http_status"] == 422
    assert decoded_422["errors"][0]["detail"].startswith("Geocoding 00000")


def test_beam_capture_store_reuses_saved_responses_and_isolates_roots(tmp_path):
    universe = hashlib.sha256(b"test-universe").hexdigest()
    url = search_url("02903", 5)
    raw = json.dumps({"meta": {"total_practices": 0}, "data": []}).encode()
    provenance_map = {
        "request_key": hashlib.sha256(json.dumps(["GET", url], separators=(",", ":")).encode()).hexdigest(),
        "url": url,
        "http_status": 200,
        "sha256": hashlib.sha256(raw).hexdigest(),
        "byte_count": len(raw),
        "observed_at": "2026-11-29T00:00:00+00:00",
    }

    store_a = BeamCaptureStore(tmp_path, "run_root_1", universe_sha256=universe)
    store_a.acquire()
    try:
        store_a.retain(raw, provenance_map)
        assert store_a.cached_request_count() == 1
        with pytest.raises(BeamDirectoryError, match="beam_source_capture_already_active"):
            BeamCaptureStore(tmp_path, "run_root_1", universe_sha256=universe).acquire()
    finally:
        store_a.release()

    # Retry on same root_run_id reuses retained SQLite response
    retry_a = BeamCaptureStore(tmp_path, "run_root_1", universe_sha256=universe, require_retained=True)
    retry_a.acquire()
    try:
        hit = retry_a.lookup(url)
        assert hit is not None
        assert hit[0] == {"meta": {"total_practices": 0}, "data": []}
    finally:
        retry_a.release()

    # Fresh root_run_id gets an isolated capture directory with zero cached responses
    store_b = BeamCaptureStore(tmp_path, "run_root_2", universe_sha256=universe)
    store_b.acquire()
    try:
        assert store_b.capture_id != store_a.capture_id
        assert store_b.lookup(url) is None
    finally:
        store_b.release()

    with pytest.raises(BeamDirectoryError, match="beam_retained_capture_required"):
        BeamCaptureStore(tmp_path, "run_root_missing", universe_sha256=universe, require_retained=True).acquire()


class _FakeProxyBinding:
    pool_revision = "test-pool-v1"

    def __init__(self, proxy_ids, *, unavailable_first=0):
        import ssl

        self.proxy_ids = list(proxy_ids)
        self.deferred = []
        self.selected = []
        self._unavailable_remaining = unavailable_first
        self._ssl = ssl.create_default_context()

    def select(self, url, cursor_key, exclude_ids=frozenset()):
        from process.ext.source_http_proxy import SourceProxySelection, SourceProxyUnavailable

        if self._unavailable_remaining > 0:
            self._unavailable_remaining -= 1
            raise SourceProxyUnavailable("2026-11-30T00:00:10+00:00")
        eligible_ids = [pid for pid in self.proxy_ids if pid not in exclude_ids]
        if not eligible_ids:
            raise SourceProxyUnavailable("2026-11-30T00:01:00+00:00")
        pid = eligible_ids[0]
        self.selected.append((pid, cursor_key, frozenset(exclude_ids)))
        return SourceProxySelection(pid, {"proxy": f"http://{pid}.example:3128", "ssl": self._ssl})

    def defer(self, proxy_id, boundary):
        self.deferred.append((proxy_id, boundary))

    def cooldown_snapshot(self):
        return {
            "version": 1,
            "pool_revision": self.pool_revision,
            "origin": "https://api.beambenefits.com",
            "cooldowns": [{"proxy_id": pid, "retry_not_before": b} for pid, b in self.deferred],
        }


@pytest.mark.asyncio
async def test_beam_adaptive_slots_scales_down_and_recovers_within_max_rps():
    from process.beam_directory_contract import MAX_REQUESTS_PER_SECOND
    from process.beam_directory_pacing import BeamAdaptiveSlots

    clock_values = [100.0]
    slots = BeamAdaptiveSlots(
        capacity=16, initial_limit=16, max_rps=MAX_REQUESTS_PER_SECOND, clock=lambda: clock_values[0]
    )
    assert slots.limit == 16
    assert slots.effective_rps == 32.0
    assert slots.effective_rps <= MAX_REQUESTS_PER_SECOND

    # Simultaneous stale-epoch throttles halve only once (16 -> 8).
    slots.observe_outcome("throttle", send_epoch=0, send_limit=16, now=101.0)
    assert slots.limit == 8 and slots.reductions == 1
    slots.observe_outcome("throttle", send_epoch=0, send_limit=16, now=101.1)
    assert slots.limit == 8 and slots.reductions == 1

    # Four consecutive transients reduce further within the current epoch (8 -> 4).
    for offset in range(4):
        slots.observe_outcome("transient", send_epoch=1, send_limit=8, now=102.0 + offset)
    assert slots.limit == 4 and slots.reductions == 2

    # Another throttle drops below transient floor (4 -> 2).
    slots.observe_outcome("throttle", send_epoch=2, send_limit=4, now=110.0)
    assert slots.limit == 2 and slots.reductions == 3

    # Saturation-gated additive recovery ramps up and stays strictly <= MAX_REQUESTS_PER_SECOND.
    slots.waiters = 2
    slots.saturated_seconds = slots.MIN_SATURATED_SECONDS
    slots.last_saturated_at = 130.0
    for idx in range(slots.MIN_HEALTHY_RESPONSES):
        slots.observe_outcome("healthy", send_epoch=3, send_limit=2, now=130.0 + idx * 0.05)
    assert slots.limit == 4 and slots.recoveries == 1
    assert slots.effective_rps <= MAX_REQUESTS_PER_SECOND

    # Sustained 5xx backend errors trigger an outage hold cleared by a healthy probe.
    for idx in range(slots.OUTAGE_SAMPLE_SIZE):
        slots.observe_outcome(
            "transient", send_epoch=slots.reductions + slots.recoveries, send_limit=slots.limit, now=140.0 + idx
        )
    assert slots.outage_epoch == 1
    assert slots.probe_after is not None
    waits = []

    async def record_wait(seconds):
        waits.append(seconds)
        clock_values[0] += seconds

    clock_values[0] = 160.0
    await slots.wait_if_outage(record_wait)
    assert slots.outage_probes == 1 and len(waits) == 1
    slots.observe_outcome(
        "healthy", send_epoch=slots.reductions + slots.recoveries, send_limit=slots.limit, now=clock_values[0]
    )
    assert slots.probe_after is None


@pytest.mark.asyncio
async def test_beam_http_proxy_defers_throttled_egress_and_rotates():
    url = search_url("02903", 5)
    ok_body = json.dumps({"meta": {"total_practices": 0}, "data": []}).encode()
    nginx_403 = _FakeResponse(url, 403, b"<html>403 Forbidden nginx</html>", {"Content-Type": "text/html"})
    rate_429 = _FakeResponse(url, 429, b"{}", {"Retry-After": "45"})
    ok_200 = _FakeResponse(url, 200, ok_body)
    session = _FakeSession([nginx_403, rate_429, ok_200])
    binding = _FakeProxyBinding(["proxy-1", "proxy-2", "proxy-3"])
    pauses = []

    async def pause(boundary, cooldowns):
        pauses.append((boundary, cooldowns))

    async def no_sleep(_seconds):
        return None

    client = BeamHTTP(session, binding, pause=pause, min_interval=0.0, sleep=no_sleep)
    decoded, _raw, provenance = await client.get_json(url)
    assert decoded["data"] == []
    assert provenance["proxy_id"] == "proxy-3"
    assert [pid for pid, _ in binding.deferred] == ["proxy-1", "proxy-2"]
    snap = client.transport_snapshot()
    assert snap["proxy_deferrals"] == 2
    assert snap["throttled_responses"] == 2
    assert snap["reductions"] >= 1
    assert snap["limit"] < 4
    assert snap["max_rps"] <= 32.0
    assert not pauses

    # HTTP 401 always halts immediately even with a proxy binding.
    auth_session = _FakeSession([_FakeResponse(url, 401, b"{}")])
    auth_client = BeamHTTP(
        auth_session, _FakeProxyBinding(["proxy-1", "proxy-2"]), pause=pause, min_interval=0.0, sleep=no_sleep
    )
    with pytest.raises(BeamDirectoryError, match="beam_http_access_denied"):
        await auth_client.get_json(url)
    assert len(auth_session.calls) == 1


@pytest.mark.asyncio
async def test_beam_http_waits_and_recovers_when_proxy_pool_unavailable():
    url = search_url("02903", 5)
    ok_body = json.dumps({"meta": {"total_practices": 0}, "data": []}).encode()
    session = _FakeSession([_FakeResponse(url, 200, ok_body)])
    binding = _FakeProxyBinding(["proxy-1"], unavailable_first=1)
    pauses = []
    sleeps = []

    async def pause(boundary, cooldowns):
        pauses.append((boundary, cooldowns))

    async def record_sleep(seconds):
        sleeps.append(seconds)

    client = BeamHTTP(session, binding, pause=pause, min_interval=0.0, sleep=record_sleep)
    decoded, _raw, provenance = await client.get_json(url)
    assert decoded["data"] == []
    assert provenance["proxy_id"] == "proxy-1"
    assert client.transport_snapshot()["proxy_pool_waits"] == 1
    assert len(pauses) == 1 and len(sleeps) >= 1

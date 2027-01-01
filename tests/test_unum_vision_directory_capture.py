# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Async capture, zero-fetch retry, off-plan verification, and proxy hold tests."""

import asyncio
import json
import sqlite3
import ssl
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from process.importers.provider_directory.unum_vision.capture import acquire_directory, load_plan, prepare_capture
from process.importers.provider_directory.unum_vision.contract import UnumVisionDirectoryError
from process.importers.provider_directory.unum_vision.planner import OffPlanPoint, build_cover_cell


class _FakeContent:
    def __init__(self, body_bytes):
        self._body = body_bytes

    async def iter_chunked(self, _size):
        yield self._body


class _FakeResponse:
    def __init__(self, status, body_obj, headers=None):
        self.status = status
        self._body = body_obj if isinstance(body_obj, bytes) else json.dumps(body_obj).encode("utf-8")
        self.headers = headers or {"Content-Type": "application/json"}
        self.content = _FakeContent(self._body)

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_exc):
        return False


class _FakeSession:
    def __init__(self, responder):
        self._responder = responder
        self.calls = []

    def post(self, url, **_kwargs):
        self.calls.append(url)
        return self._responder(url)


class _FakeProxyBinding:
    def __init__(self):
        self.deferred = []
        self._ssl = ssl.create_default_context()

    def select(self, _url, cursor, exclude_ids=frozenset()):
        start = sum(ord(ch) for ch in str(cursor))
        for offset in range(6):
            idx = ((start + offset) % 6) + 1
            pid = f"egress-{idx}"
            if pid not in exclude_ids:
                return SimpleNamespace(
                    proxy_id=pid,
                    request_options={"proxy": f"http://127.0.0.1:{10000 + idx}", "ssl": self._ssl},
                )
        return SimpleNamespace(
            proxy_id="egress-fallback",
            request_options={"proxy": "http://127.0.0.1:10099", "ssl": self._ssl},
        )

    def defer(self, proxy_id, retry_not_before):
        assert isinstance(proxy_id, str) and proxy_id
        assert isinstance(retry_not_before, str) and retry_not_before.endswith("Z")
        self.deferred.append((proxy_id, retry_not_before))

    def cooldown_snapshot(self):
        return {"deferred": len(self.deferred)}


def _sample_points():
    return (
        build_cover_cell("tx-1", 30.0, -98.0, 30.5, -97.5),
        build_cover_cell("tx-2", 30.0, -97.5, 30.5, -97.0),
    )


def _sample_off_plan_points():
    return (OffPlanPoint("78702", 30.2630, -97.7210),)


def _sample_member_rows():
    return [
        {
            "practice_office_id": 7001,
            "practice_office_name": "SAMPLE VISION CLINIC",
            "address1": "100 CONGRESS AVE",
            "address2": "",
            "city": "AUSTIN",
            "state": "TX",
            "zip": "78701-0001",
            "phone": "(512)555-0100",
            "latitude": 30.2660,
            "longitude": -97.7400,
            "STDistance": 400.0,
            "Provider_Info": ",ALEX RIVERA OD:8001",
            "Service": "Exam and Materials",
            "Designation": "None",
        }
    ]


def _sample_detail():
    return [
        {
            "Provider_name": "Dr. ALEX RIVERA",
            "specialty": "Optometrist",
            "Gender": "Female",
            "license": "TX1001",
            "NPID": "1234567893",
            "BoardCert": None,
            "county": "Travis",
            "practice_office_name": "SAMPLE VISION CLINIC",
            "address1": "100 CONGRESS AVE",
            "address2": "",
            "city": "AUSTIN",
            "state": "TX",
            "zip": "78701-0001",
            "phone": "(512)555-0100",
            "Designation": "None",
            "Service": "Exam and Materials",
            "AcceptingNewPatients": "Yes",
            "Accessibility": "Yes",
            "Hours": "",
            "ProviderLanguage": "Spanish",
            "LocationLanguage": "",
        }
    ]


@pytest.mark.asyncio
async def test_acquire_and_zero_fetch_retry(tmp_path):
    """Run fresh capture, prepare M5 blocks, and verify retry reuses SQLite with zero HTTP calls."""
    plan = load_plan(root=tmp_path / "artifacts", points=_sample_points())
    binding = _FakeProxyBinding()

    def respond(url):
        if "apikey/token" in url:
            return _FakeResponse(200, "test-token-value")
        if "getMember" in url:
            return _FakeResponse(200, _sample_member_rows())
        if "getProviderInfo" in url:
            return _FakeResponse(200, _sample_detail())
        raise AssertionError(f"unexpected url: {url}")

    session_one = _FakeSession(respond)
    async with acquire_directory(
        plan,
        "root-run-1",
        binding,
        cancel_check=AsyncMock(),
        progress=AsyncMock(),
        pause=AsyncMock(),
        http_session=session_one,
    ) as (capture, proof_by_field):
        await prepare_capture(None, capture, proof_by_field, progress=AsyncMock(), cancel_check=AsyncMock())
        assert proof_by_field["offices_captured"] == 1
        assert proof_by_field["off_plan_check"]["checked_zips"] == 1
        assert proof_by_field["off_plan_check"]["missing_office_count"] == 0
        assert proof_by_field["resource_counts"]["Practitioner"] == 1
    assert len(session_one.calls) == 4

    session_two = _FakeSession(respond)
    async with acquire_directory(
        plan,
        "root-run-1",
        binding,
        cancel_check=AsyncMock(),
        progress=AsyncMock(),
        pause=AsyncMock(),
        require_retained=True,
        http_session=session_two,
    ) as (capture_retry, retry_proof):
        await prepare_capture(None, capture_retry, retry_proof, progress=AsyncMock(), cancel_check=AsyncMock())
        assert retry_proof["replayed_windows"] == 1
        assert retry_proof["fetched_windows"] == 0
        assert retry_proof["fetched_details"] == 0
        assert retry_proof["resource_counts"]["Practitioner"] == 1
    assert session_two.calls == []


@pytest.mark.asyncio
async def test_off_plan_missing_office_fails_closed(tmp_path):
    """Fail closed if an off-plan verification probe reveals an office missing inside a certified disk."""
    plan = load_plan(root=tmp_path / "artifacts", points=_sample_points())
    binding = _FakeProxyBinding()
    member_call_counts = [0]

    def respond(url):
        if "apikey/token" in url:
            return _FakeResponse(200, "test-token-value")
        if "getMember" in url:
            member_call_counts[0] += 1
            if member_call_counts[0] == 1:
                return _FakeResponse(200, _sample_member_rows())
            extra_by_field = {**_sample_member_rows()[0], "practice_office_id": 9999}
            return _FakeResponse(200, [*_sample_member_rows(), extra_by_field])
        return _FakeResponse(200, _sample_detail())

    with pytest.raises(UnumVisionDirectoryError, match="unum_vision_off_plan_missing_offices"):
        async with acquire_directory(
            plan,
            "root-run-missing",
            binding,
            cancel_check=AsyncMock(),
            progress=AsyncMock(),
            pause=AsyncMock(),
            http_session=_FakeSession(respond),
        ):
            pytest.fail("expected off-plan verification failure")


@pytest.mark.asyncio
async def test_consecutive_403_triggers_pause_and_access_denied(tmp_path, monkeypatch):
    """Rotate proxy routes on HTTP 403 and pause + fail closed after five consecutive denials."""
    plan = load_plan(root=tmp_path / "artifacts", points=_sample_points())
    binding = _FakeProxyBinding()
    pause_mock = AsyncMock()
    monkeypatch.setattr("asyncio.sleep", AsyncMock())

    def respond(_url):
        return _FakeResponse(403, {"error": "forbidden"})

    with pytest.raises(UnumVisionDirectoryError, match="unum_vision_access_denied"):
        async with acquire_directory(
            plan,
            "root-run-403",
            binding,
            cancel_check=AsyncMock(),
            progress=AsyncMock(),
            pause=pause_mock,
            http_session=_FakeSession(respond),
        ):
            pytest.fail("expected access-denied failure")
    assert len(binding.deferred) == 5
    pause_mock.assert_awaited_once()


class _BlockingResponse:
    def __init__(self, started_event, cancelled_flags):
        self._started = started_event
        self._cancelled_flags = cancelled_flags

    async def __aenter__(self):
        self._started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            self._cancelled_flags.append("cancelled")
            raise

    async def __aexit__(self, *_exc):
        return False


@pytest.mark.asyncio
async def test_detail_failure_cancels_blocked_sibling_before_flush_and_close(tmp_path):
    """Cancel and await sibling detail tasks before flushing buffered rows and closing SQLite."""
    plan = load_plan(root=tmp_path / "artifacts", points=_sample_points())
    binding = _FakeProxyBinding()
    first_done = asyncio.Event()
    sibling_started = asyncio.Event()
    sibling_events = []
    multi_provider_rows = [
        {
            **_sample_member_rows()[0],
            "Provider_Info": "ALEX RIVERA OD:8001,JORDAN LEE OD:8002,CASEY PATEL OD:8003",
        }
    ]

    class _SignalingOkResponse(_FakeResponse):
        async def __aexit__(self, *exc):
            first_done.set()
            return await super().__aexit__(*exc)

    class _DelayedErrorResponse:
        async def __aenter__(self):
            await first_done.wait()
            await sibling_started.wait()
            return _FakeResponse(400, {"error": "bad request"})

        async def __aexit__(self, *_exc):
            return False

    def respond(url):
        if "apikey/token" in url:
            return _FakeResponse(200, "test-token-value")
        if "getMember" in url:
            return _FakeResponse(200, multi_provider_rows)
        if "provider_id=8001" in url:
            return _SignalingOkResponse(200, _sample_detail())
        if "provider_id=8002" in url:
            return _BlockingResponse(sibling_started, sibling_events)
        if "provider_id=8003" in url:
            return _DelayedErrorResponse()
        raise AssertionError(f"unexpected url: {url}")

    with pytest.raises(UnumVisionDirectoryError, match="unum_vision_response_status_invalid"):
        async with acquire_directory(
            plan,
            "root-run-sibling-cancel",
            binding,
            cancel_check=AsyncMock(),
            progress=AsyncMock(),
            pause=AsyncMock(),
            http_session=_FakeSession(respond),
        ):
            pytest.fail("expected detail fetch failure")

    assert sibling_events == ["cancelled"]
    db_path = tmp_path / "artifacts" / "root-run-sibling-cancel" / "capture.sqlite3"
    with sqlite3.connect(db_path) as connection:
        persisted_rows = connection.execute("SELECT provider_id, status FROM provider_details").fetchall()
    assert persisted_rows == [("8001", "ok")]


@pytest.mark.asyncio
async def test_member_window_persisted_before_sibling_failure(tmp_path):
    """Commit each completed getMember window before a failing sibling can abort the batch."""
    distant_points = (
        build_cover_cell("tx-1", 30.0, -98.0, 30.5, -97.5),
        build_cover_cell("sea-1", 47.5, -122.5, 48.0, -122.0),
    )
    plan = load_plan(root=tmp_path / "artifacts", points=distant_points)
    binding = _FakeProxyBinding()
    first_persisted = asyncio.Event()

    class _SignalingWindowResponse(_FakeResponse):
        async def __aexit__(self, *exc):
            first_persisted.set()
            return await super().__aexit__(*exc)

    class _FailingSiblingWindowResponse:
        async def __aenter__(self):
            await first_persisted.wait()
            await asyncio.sleep(0)
            return _FakeResponse(400, {"error": "bad window"})

        async def __aexit__(self, *_exc):
            return False

    def respond(url):
        if "apikey/token" in url:
            return _FakeResponse(200, "test-token-value")
        if "latitude=30.25" in url:
            return _SignalingWindowResponse(200, _sample_member_rows())
        if "latitude=47.75" in url:
            return _FailingSiblingWindowResponse()
        raise AssertionError(f"unexpected url: {url}")

    with pytest.raises(UnumVisionDirectoryError, match="unum_vision_response_status_invalid"):
        async with acquire_directory(
            plan,
            "root-run-window-persist",
            binding,
            cancel_check=AsyncMock(),
            progress=AsyncMock(),
            pause=AsyncMock(),
            http_session=_FakeSession(respond),
        ):
            pytest.fail("expected sibling window failure")

    db_path = tmp_path / "artifacts" / "root-run-window-persist" / "capture.sqlite3"
    with sqlite3.connect(db_path) as connection:
        persisted_zips = [entry[0] for entry in connection.execute("SELECT zip_code FROM member_windows").fetchall()]
    assert persisted_zips == ["tx-1"]


@pytest.mark.asyncio
async def test_off_plan_missing_provider_membership_fails_closed(tmp_path):
    """Fail completeness when an off-plan probe finds an uncaptured provider on a known interior office."""
    plan = load_plan(root=tmp_path / "artifacts", points=_sample_points(), off_plan_points=_sample_off_plan_points())
    binding = _FakeProxyBinding()
    member_call_counts = [0]

    def respond(url):
        if "apikey/token" in url:
            return _FakeResponse(200, "test-token-value")
        if "getMember" in url:
            member_call_counts[0] += 1
            if member_call_counts[0] == 1:
                return _FakeResponse(200, _sample_member_rows())
            extra_provider_rows = [{**_sample_member_rows()[0], "Provider_Info": "ALEX RIVERA OD:8001,NEW DOC OD:8999"}]
            return _FakeResponse(200, extra_provider_rows)
        raise AssertionError(f"unexpected url: {url}")

    with pytest.raises(UnumVisionDirectoryError, match="unum_vision_off_plan_missing_offices"):
        async with acquire_directory(
            plan,
            "root-run-off-plan-provider",
            binding,
            cancel_check=AsyncMock(),
            progress=AsyncMock(),
            pause=AsyncMock(),
            http_session=_FakeSession(respond),
        ):
            pytest.fail("expected off-plan missing provider failure")


@pytest.mark.asyncio
async def test_off_plan_null_coordinates_fail_closed(tmp_path):
    """Do not silently skip null-coordinate off-plan rows with uncaptured provider memberships."""
    plan = load_plan(root=tmp_path / "artifacts", points=_sample_points(), off_plan_points=_sample_off_plan_points())
    binding = _FakeProxyBinding()
    member_call_counts = [0]

    def respond(url):
        if "apikey/token" in url:
            return _FakeResponse(200, "test-token-value")
        if "getMember" in url:
            member_call_counts[0] += 1
            if member_call_counts[0] == 1:
                return _FakeResponse(200, _sample_member_rows())
            null_coord_rows = [
                {
                    **_sample_member_rows()[0],
                    "latitude": None,
                    "longitude": None,
                    "Provider_Info": "ALEX RIVERA OD:8001,NULL COORD DOC OD:8998",
                }
            ]
            return _FakeResponse(200, null_coord_rows)
        raise AssertionError(f"unexpected url: {url}")

    with pytest.raises(UnumVisionDirectoryError, match="unum_vision_off_plan_missing_offices"):
        async with acquire_directory(
            plan,
            "root-run-off-plan-null-coord",
            binding,
            cancel_check=AsyncMock(),
            progress=AsyncMock(),
            pause=AsyncMock(),
            http_session=_FakeSession(respond),
        ):
            pytest.fail("expected null-coord off-plan failure")


@pytest.mark.asyncio
async def test_prepare_capture_rebuilds_when_telemetry_missing(tmp_path):
    """Repeat local normalization without HTTP calls if normalization_telemetry was absent."""
    plan = load_plan(root=tmp_path / "artifacts", points=_sample_points(), off_plan_points=_sample_off_plan_points())
    binding = _FakeProxyBinding()

    def respond(url):
        if "apikey/token" in url:
            return _FakeResponse(200, "test-token-value")
        if "getMember" in url:
            return _FakeResponse(200, _sample_member_rows())
        if "getProviderInfo" in url:
            return _FakeResponse(200, _sample_detail())
        raise AssertionError(f"unexpected url: {url}")

    async with acquire_directory(
        plan,
        "root-run-missing-telemetry",
        binding,
        cancel_check=AsyncMock(),
        progress=AsyncMock(),
        pause=AsyncMock(),
        http_session=_FakeSession(respond),
    ) as (capture, proof_by_field):
        await prepare_capture(None, capture, proof_by_field, progress=AsyncMock(), cancel_check=AsyncMock())
        capture.connection.execute("DELETE FROM meta WHERE key = 'normalization_telemetry'")
        capture.connection.commit()
        assert not capture.has_resource_blocks()

    retry_session = _FakeSession(respond)
    async with acquire_directory(
        plan,
        "root-run-missing-telemetry",
        binding,
        cancel_check=AsyncMock(),
        progress=AsyncMock(),
        pause=AsyncMock(),
        require_retained=True,
        http_session=retry_session,
    ) as (capture_retry, retry_proof):
        await prepare_capture(None, capture_retry, retry_proof, progress=AsyncMock(), cancel_check=AsyncMock())
        assert retry_proof["normalized_output_only"] is True
        assert retry_proof["networks_emitted"] == ["unum-vision-network-first-look"]
    assert retry_session.calls == []


@pytest.mark.asyncio
async def test_proxy_deferral_uses_real_source_proxy_binding(monkeypatch):
    """Defer transient proxy failures using the exact SourceProxyBinding(proxy_id, iso_z) contract."""
    from process.ext import source_http_proxy as proxy
    from process.importers.provider_directory.unum_vision.contract import ENDPOINT_SCOPE, SOURCE_ID
    from process.importers.provider_directory.unum_vision.http import UnumVisionHTTP

    policy_by_field = {
        "version": 1,
        "revision": "policy-1",
        "sources": [{"source_id": SOURCE_ID, "endpoint_scope": ENDPOINT_SCOPE, "use_proxy": True}],
    }
    pool_by_field = {
        "version": 1,
        "revision": "pool-1",
        "proxies": [
            {"id": f"route-{suffix}", "url": f"https://synthetic-user:synthetic-password@proxy.example:{port}"}
            for suffix, port in (("a", 8401), ("b", 8402))
        ],
    }
    monkeypatch.setenv(proxy.POLICY_ENV, json.dumps(policy_by_field))
    monkeypatch.setenv(proxy.POOL_ENV, json.dumps(pool_by_field))
    binding = proxy.SourceProxyConfig.from_environment().bind(SOURCE_ID, ENDPOINT_SCOPE)

    member_attempts = [0]

    def respond(url):
        if "apikey/token" in url:
            return _FakeResponse(200, "real-binding-token")
        member_attempts[0] += 1
        if member_attempts[0] == 1:
            return _FakeResponse(503, {"error": "temporary"})
        return _FakeResponse(200, _sample_member_rows())

    client = UnumVisionHTTP(
        _FakeSession(respond),
        binding,
        pause=AsyncMock(),
        sleep=AsyncMock(),
        cancel_check=AsyncMock(),
    )
    entries, _raw_bytes, _sha = await client.fetch_member_window("win-1", 30.25, -97.75)
    assert len(entries) == 1
    assert member_attempts[0] == 2
    assert client.proxy_deferrals == 1
    cooldowns = binding.cooldown_snapshot()["cooldowns"]
    assert len(cooldowns) == 1
    assert cooldowns[0]["proxy_id"] in {"route-a", "route-b"}
    assert cooldowns[0]["retry_not_before"].endswith("Z")


@pytest.mark.asyncio
async def test_401_invalidates_and_refreshes_access_token():
    """Invalidate the cached token on HTTP 401 so the retry uses a freshly minted token."""
    from process.importers.provider_directory.unum_vision.http import UnumVisionHTTP

    binding = _FakeProxyBinding()
    token_calls = [0]
    seen_member_tokens = []

    def respond(url):
        if "apikey/token" in url:
            token_calls[0] += 1
            return _FakeResponse(200, f"token-{token_calls[0]}")
        seen_member_tokens.append(url)
        if "token-1" in url:
            return _FakeResponse(401, {"error": "expired"})
        return _FakeResponse(200, _sample_member_rows())

    client = UnumVisionHTTP(
        _FakeSession(respond),
        binding,
        pause=AsyncMock(),
        sleep=AsyncMock(),
        cancel_check=AsyncMock(),
    )
    entries, _raw_bytes, _sha = await client.fetch_member_window("win-refresh", 30.25, -97.75)
    assert len(entries) == 1
    assert token_calls[0] == 2
    assert any("token-1" in call for call in seen_member_tokens)
    assert any("token-2" in call for call in seen_member_tokens)


@pytest.mark.asyncio
async def test_http_records_healthy_and_throttle_aimd_outcomes_and_full_budget():
    """Report BeamAdaptiveSlots outcome names cleanly and size the default request budget for full sweeps."""
    from process.importers.provider_directory.unum_vision.contract import MAX_ORIGIN_REQUESTS
    from process.importers.provider_directory.unum_vision.http import UnumVisionHTTP

    binding = _FakeProxyBinding()
    member_attempts = [0]

    def respond(url):
        if "apikey/token" in url:
            return _FakeResponse(200, "aimd-token")
        member_attempts[0] += 1
        if member_attempts[0] == 1:
            return _FakeResponse(429, {"error": "rate-limited"})
        return _FakeResponse(200, _sample_member_rows())

    client = UnumVisionHTTP(
        _FakeSession(respond),
        binding,
        pause=AsyncMock(),
        sleep=AsyncMock(),
        cancel_check=AsyncMock(),
    )
    assert client.max_requests == MAX_ORIGIN_REQUESTS == 400000
    entries, _raw_bytes, _sha = await client.fetch_member_window("win-aimd", 30.25, -97.75)
    assert len(entries) == 1
    assert client.slots.throttled_responses == 1
    assert client.slots.reductions == 1
    assert list(client.slots.recent_outcomes) == ["healthy"]

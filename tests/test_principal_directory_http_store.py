# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""HTTP transport and SQLite capture store tests for Principal Dental."""

from __future__ import annotations

import gzip
from datetime import UTC, datetime, timedelta

import pytest

from process.principal_directory_contract import (
    ADAPTER_ID,
    SOURCE_ID,
    PrincipalDirectoryError,
    request_signature,
)
from process.principal_directory_http import PrincipalHTTP, PrincipalWindowTimeout
from process.principal_directory_store import PrincipalCaptureStore


class _FakeStream:
    def __init__(self, body: bytes):
        self._body = body

    async def iter_chunked(self, _size: int):
        yield self._body


class _FakeResponse:
    def __init__(self, status: int, body: bytes, headers_by_name: dict[str, str] | None = None):
        self.status = status
        self.content = _FakeStream(body)
        self.headers = headers_by_name or {}

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_exc):
        return False


class _FakeSession:
    def __init__(self, outcomes: list):
        self._outcomes = list(outcomes)
        self.calls: list[dict] = []

    def post(self, url, *, data, headers, allow_redirects, timeout, **kwargs):
        self.calls.append({"url": url, "data": data, "headers": headers, "allow_redirects": allow_redirects})
        outcome = self._outcomes.pop(0)
        if isinstance(outcome, BaseException):
            raise outcome
        return outcome


@pytest.mark.asyncio
async def test_principal_http_decompresses_gzip_and_signals_timeout_shrink():
    raw_html = b"<html><body>gzip ok</body></html>"
    compressed = gzip.compress(raw_html)
    session = _FakeSession(
        [
            _FakeResponse(200, compressed, {"Content-Encoding": "gzip"}),
            TimeoutError("slow window"),
        ]
    )
    pauses: list[str] = []

    async def _pause(boundary, _cooldowns):
        pauses.append(boundary)

    async def _no_sleep(_seconds):
        return None

    client = PrincipalHTTP(session, pause=_pause, min_interval=0.0, sleep=_no_sleep)
    html_text, raw_bytes, provenance_by_field = await client.post_search("50392", 10)
    assert html_text == "<html><body>gzip ok</body></html>"
    assert raw_bytes == raw_html
    assert provenance_by_field["http_status"] == 200
    assert session.calls[0]["headers"]["Referer"].endswith("/searchprov.cgi")
    assert session.calls[0]["allow_redirects"] is False

    with pytest.raises(PrincipalWindowTimeout, match="principal_window_timeout_shrink"):
        await client.post_search("10001", 50, can_shrink_on_timeout=True)
    assert pauses == []


@pytest.mark.asyncio
async def test_principal_http_pauses_on_403_and_retries_503():
    raw_html = b"<html><body>recovered</body></html>"
    session = _FakeSession(
        [
            _FakeResponse(503, b"busy", {"Retry-After": "1"}),
            _FakeResponse(200, raw_html),
            _FakeResponse(403, b"denied"),
        ]
    )
    pauses: list[str] = []

    async def _pause(boundary, _cooldowns):
        pauses.append(boundary)

    async def _no_sleep(_seconds):
        return None

    client = PrincipalHTTP(session, pause=_pause, min_interval=0.0, sleep=_no_sleep)
    html_text, _raw, _prov = await client.post_search("50392", 10)
    assert html_text == "<html><body>recovered</body></html>"
    assert len(pauses) == 1

    with pytest.raises(PrincipalDirectoryError, match="principal_http_access_denied"):
        await client.post_search("50392", 10)
    assert len(pauses) == 2


@pytest.mark.asyncio
async def test_capture_store_retains_verifies_locks_and_pauses(tmp_path):
    store = PrincipalCaptureStore(tmp_path, "run_test_1", universe_sha256="a" * 64)
    store.acquire()
    try:
        contender = PrincipalCaptureStore(tmp_path, "run_test_1", universe_sha256="a" * 64)
        with pytest.raises(PrincipalDirectoryError, match="principal_source_capture_already_active"):
            contender.acquire()

        sig = request_signature("50392", 10)
        raw_bytes = b"<html><body>stored</body></html>"
        import hashlib

        provenance_by_field = {
            "request_key": hashlib.sha256(sig.encode()).hexdigest(),
            "url": sig,
            "http_status": 200,
            "sha256": hashlib.sha256(raw_bytes).hexdigest(),
            "byte_count": len(raw_bytes),
            "observed_at": datetime.now(UTC).isoformat(),
        }
        store.retain(raw_bytes, provenance_by_field)
        cached = store.lookup(sig)
        assert cached is not None
        assert cached[0] == "<html><body>stored</body></html>"
        assert store.cached_request_count() == 1

        desc = store.write_normalized("Organization", [{"resourceType": "Organization", "id": "principal-network-ppo"}])
        assert desc["count"] == 1

        future = (datetime.now(UTC) + timedelta(minutes=5)).isoformat()
        await store.pause(future, {"pool_revision": "rev1"})
        state_by_field = store.pause_state()
        assert state_by_field is not None and state_by_field["cooldowns"] == {"pool_revision": "rev1"}

        store.write_complete({"capture_id": store.capture_id, "source_id": SOURCE_ID, "adapter_id": ADAPTER_ID})
        assert store.load_complete()["capture_id"] == store.capture_id
    finally:
        store.release()

    missing_store = PrincipalCaptureStore(tmp_path, "run_missing", universe_sha256="a" * 64, require_retained=True)
    with pytest.raises(PrincipalDirectoryError, match="principal_retained_capture_required"):
        missing_store.acquire()

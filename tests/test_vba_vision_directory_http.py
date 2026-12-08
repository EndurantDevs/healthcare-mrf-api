# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Focused unit tests for VBA Vision HTTP retries, cooldowns, timeout shrinking, and size bounds."""

import gzip
import ssl
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from process import vba_vision_directory_http as http_mod
from process.vba_vision_directory_contract import VbaVisionDirectoryError
from process.vba_vision_directory_http import VbaVisionHTTP, VbaWindowTimeout


def _sample_html_bytes():
    return (
        "<!doctype html><html><head><title>VBA Doctor Search</title></head><body>"
        "<h1>Provider Search Results</h1>"
        '<table class="fdtable">'
        '<tr><td colspan="5"><span>Notice</span></td></tr>'
        "<tr class='fdtablehdrrow'><th>Provider Name & Address</th><th>Degree</th>"
        "<th>Telephone Number</th><th>Distance</th><th>&nbsp;</th></tr>"
        "<tr><td class='colname'><b>Doe, Jane</b><br />100 Main St<br />Pittsburgh, PA 15219</td>"
        "<td class='coldegree'>OD</td>"
        "<td class='coltele'>412-555-0100</td>"
        "<td align='center' class='coldist'>0.2</td>"
        '<td align="center"><a href="http://maps.example.test">View Map</a></td></tr>'
        "</table></body></html>"
    ).encode("utf-8")


class _FakeContent:
    def __init__(self, raw_bytes):
        self._raw = raw_bytes

    async def iter_chunked(self, _size):
        yield self._raw


class _FakeResponse:
    def __init__(self, status, raw_bytes=b"", headers=None):
        self.status = status
        self.headers = headers or {}
        self.content = _FakeContent(raw_bytes)

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_exc):
        return False


class _ScriptedSession:
    def __init__(self, outcomes):
        self._outcomes = list(outcomes)
        self.calls = []

    def get(self, url, **_kwargs):
        self.calls.append(url)
        outcome = self._outcomes.pop(0)
        if isinstance(outcome, BaseException):
            raise outcome
        status, raw_bytes, headers = outcome
        return _FakeResponse(status, raw_bytes, headers)


class _RotatingProxyBinding:
    def __init__(self):
        self.tls = ssl.create_default_context()
        self.deferred = []
        self.excluded_history = []
        self._counter = 0

    def select(self, _url, _cursor, exclude_ids=frozenset()):
        self.excluded_history.append(set(exclude_ids))
        self._counter += 1
        return SimpleNamespace(
            proxy_id=f"egress-{self._counter}",
            request_options={"proxy": f"http://proxy-{self._counter}.example.test:8080", "ssl": self.tls},
        )

    def defer(self, proxy_id, until):
        self.deferred.append((proxy_id, until))

    def cooldown_snapshot(self):
        return {"deferred_count": len(self.deferred)}


def _build_client(session, binding):
    return VbaVisionHTTP(
        session,
        binding,
        pause=AsyncMock(),
        sleep=AsyncMock(),
        cancel_check=AsyncMock(),
        min_interval=0.0,
    )


@pytest.mark.asyncio
async def test_http_429_and_403_defer_proxies_and_succeed_with_gzip():
    """Defer throttled/denied proxies with cooldowns, rotate, and decode valid gzipped HTML."""
    gzipped_body = gzip.compress(_sample_html_bytes())
    session = _ScriptedSession(
        [
            (429, b"", {"Retry-After": "8"}),
            (403, b"", {}),
            (200, gzipped_body, {"Content-Encoding": "gzip"}),
        ]
    )
    binding = _RotatingProxyBinding()
    client = _build_client(session, binding)

    entries, raw_bytes, _sha = await client.fetch_window("15219", 50)
    assert len(entries) == 1 and entries[0].display_name == "Doe, Jane"
    assert b"Doe, Jane" in raw_bytes
    assert [proxy_id for proxy_id, _until in binding.deferred] == ["egress-1", "egress-2"]
    assert binding.excluded_history[2] == {"egress-1", "egress-2"}
    assert client.proxy_deferrals == 2
    assert client.pause.await_count == 1


@pytest.mark.asyncio
async def test_http_retry_exhaustion_and_denial_ceiling_fail_closed():
    """Fail closed on exhausted 503 retries and repeated 403 proxy denials."""
    transient_session = _ScriptedSession([(503, b"", {}) for _ in range(http_mod._MAX_PROXY_ATTEMPTS)])
    transient_client = _build_client(transient_session, _RotatingProxyBinding())
    with pytest.raises(VbaVisionDirectoryError, match="vba_vision_retry_exhausted"):
        await transient_client.fetch_window("15219", 50)

    denied_session = _ScriptedSession([(403, b"", {}) for _ in range(http_mod._MAX_CONSECUTIVE_DENIALS)])
    denied_client = _build_client(denied_session, _RotatingProxyBinding())
    with pytest.raises(VbaVisionDirectoryError, match="vba_vision_access_denied"):
        await denied_client.fetch_window("15219", 50)


@pytest.mark.asyncio
async def test_http_timeouts_trigger_window_shrink_signal():
    """Raise VbaWindowTimeout after repeated timeouts when radius shrinking is permitted."""
    session = _ScriptedSession([TimeoutError("slow-1"), TimeoutError("slow-2")])
    client = _build_client(session, _RotatingProxyBinding())
    with pytest.raises(VbaWindowTimeout, match="vba_vision_window_timeout"):
        await client.fetch_window("15219", 100, can_shrink_on_timeout=True)
    assert len(session.calls) == 2


@pytest.mark.asyncio
async def test_http_rejects_oversized_compressed_payload_and_bad_encoding(monkeypatch):
    """Enforce MAX_RESPONSE_BYTES during decompression and reject unknown Content-Encoding."""
    monkeypatch.setattr(http_mod, "MAX_RESPONSE_BYTES", 128)
    bomb_bytes = gzip.compress(b"A" * 512)
    assert len(bomb_bytes) <= 128

    bomb_session = _ScriptedSession([(200, bomb_bytes, {"Content-Encoding": "gzip"})])
    bomb_client = _build_client(bomb_session, _RotatingProxyBinding())
    with pytest.raises(VbaVisionDirectoryError, match="vba_vision_response_too_large"):
        await bomb_client.fetch_window("15219", 50)

    bad_enc_session = _ScriptedSession([(200, b"payload", {"Content-Encoding": "br"})])
    bad_enc_client = _build_client(bad_enc_session, _RotatingProxyBinding())
    with pytest.raises(VbaVisionDirectoryError, match="vba_vision_response_encoding_invalid"):
        await bad_enc_client.fetch_window("15219", 50)

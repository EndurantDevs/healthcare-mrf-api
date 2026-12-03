# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Contract and HTTP transport tests for United Concordia Dental directory capture."""

from __future__ import annotations

import asyncio
import gzip
import json
import ssl
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import aiohttp
import pytest

from process.ext.source_http_proxy import SourceProxyUnavailable
from process.united_concordia_dental_directory_contract import (
    JURISDICTIONS,
    NETWORK_BY_KEY,
    NETWORK_SPECS,
    PAGE_SIZE,
    PUBLIC_KEY_HEADER,
    PUBLIC_KEY_VALUE,
    CountyPageQuery,
    UnitedConcordiaDirectoryError,
    parse_counties_response,
    parse_search_response,
    universe_digest,
    validate_page_query,
)
from process.united_concordia_dental_directory_http import UnitedConcordiaHTTP
from process.united_concordia_dental_directory_store import UnitedConcordiaCaptureStore


def test_network_catalog_covers_core_commercial_and_all_35_networks():
    assert len(NETWORK_SPECS) == 35
    assert len(NETWORK_BY_KEY) == 35
    assert len({spec.org_id for spec in NETWORK_SPECS}) == 35
    for key in ("074", "898", "070", "094", "017", "049", "057", "060", "895"):
        assert key in NETWORK_BY_KEY
    assert len(JURISDICTIONS) == 55


def test_query_validation_and_url_encoding():
    query = CountyPageQuery("898", "CA", "LOS ANGELES", 1, PAGE_SIZE)
    assert validate_page_query(query) == query
    url = query.url()
    assert "networkKey=898" in url
    assert "state=CA" in url
    assert "county=LOS+ANGELES" in url
    assert f"first=1&last={PAGE_SIZE}" in url

    with pytest.raises(UnitedConcordiaDirectoryError, match="ucci_dental_network_invalid"):
        validate_page_query(CountyPageQuery("000", "PA", "ALLEGHENY", 1, 10))
    with pytest.raises(UnitedConcordiaDirectoryError, match="ucci_dental_state_invalid"):
        validate_page_query(CountyPageQuery("898", "PENN", "ALLEGHENY", 1, 10))
    with pytest.raises(UnitedConcordiaDirectoryError, match="ucci_dental_county_invalid"):
        validate_page_query(CountyPageQuery("898", "PA", "   ", 1, 10))
    with pytest.raises(UnitedConcordiaDirectoryError, match="ucci_dental_page_bounds_invalid"):
        validate_page_query(CountyPageQuery("898", "PA", "ALLEGHENY", 1, 2500))


def test_counties_and_search_response_parsing():
    assert parse_counties_response(["", "ALLEGHENY", "ADAMS", "ALLEGHENY", "  "]) == ("ADAMS", "ALLEGHENY")
    with pytest.raises(UnitedConcordiaDirectoryError, match="ucci_dental_counties_invalid"):
        parse_counties_response({"PA": ["ADAMS"]})

    page = parse_search_response({"matchCount": 1, "matches": [{"providerId": 1001}]})
    assert page.match_count == 1
    assert len(page.rows) == 1

    with pytest.raises(UnitedConcordiaDirectoryError, match="ucci_dental_match_count_invalid"):
        parse_search_response({"matchCount": -1, "matches": []})
    with pytest.raises(UnitedConcordiaDirectoryError, match="ucci_dental_rows_invalid"):
        parse_search_response({"matchCount": 1, "matches": "bad"})


def test_universe_digest_is_deterministic():
    d1 = universe_digest(("898", "074"), ("PA", "CA"))
    d2 = universe_digest(("898", "074"), ("PA", "CA"))
    d3 = universe_digest(("074", "898"), ("PA", "CA"))
    assert d1 == d2
    assert len(d1) == 64
    assert d1 != d3


class _FakeContent:
    def __init__(self, body: bytes):
        self._body = body

    async def iter_chunked(self, size: int):
        for offset in range(0, len(self._body), size):
            yield self._body[offset : offset + size]


class _FakeResponse:
    def __init__(self, status: int, body: bytes, headers: dict[str, str] | None = None):
        self.status = status
        self.headers = headers or {}
        self.content = _FakeContent(body)

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False


class _FakeSession:
    def __init__(self, responses):
        self._responses = list(responses)
        self.calls = []

    def get(self, url, **kwargs):
        self.calls.append((url, kwargs))
        return self._responses.pop(0)


class _FakeProxyBinding:
    def __init__(self):
        self.deferred = []
        self._ssl = ssl.create_default_context()

    def select(self, url, cursor, exclude_ids=frozenset()):
        pid = "proxy-2" if "proxy-1" in exclude_ids else "proxy-1"
        return SimpleNamespace(
            proxy_id=pid,
            request_options={"proxy": f"http://{pid}.example:8080", "ssl": self._ssl},
        )

    def defer(self, proxy_id, boundary):
        self.deferred.append((proxy_id, boundary))

    def cooldown_snapshot(self):
        return [{"proxy_id": pid, "not_before": boundary} for pid, boundary in self.deferred]


def test_http_preserves_exact_header_casing_and_rotates_proxy_on_429():
    payload = json.dumps({"matchCount": 0, "matches": []}).encode("utf-8")
    session = _FakeSession(
        [
            _FakeResponse(429, b"", {"Retry-After": "10"}),
            _FakeResponse(200, payload, {"Content-Length": str(len(payload))}),
        ]
    )
    binding = _FakeProxyBinding()
    pauses = []

    async def _pause(boundary, cooldowns):
        pauses.append((boundary, cooldowns))

    async def _sleep(_sec):
        return None

    client = UnitedConcordiaHTTP(session, binding, pause=_pause, sleep=_sleep)
    decoded, raw, provenance = asyncio.run(client.get_county_page(CountyPageQuery("898", "PA", "ALLEGHENY", 1, 10)))

    assert decoded == {"matchCount": 0, "matches": []}
    assert raw == payload
    assert provenance["proxy_id"] == "proxy-2"
    assert len(binding.deferred) == 1
    assert binding.deferred[0][0] == "proxy-1"
    sent_headers = session.calls[0][1]["headers"]
    assert PUBLIC_KEY_HEADER in sent_headers
    assert sent_headers[PUBLIC_KEY_HEADER] == PUBLIC_KEY_VALUE
    assert sent_headers["clientHost"] == "www.unitedconcordia.com"


def test_http_gzip_counties_transient_and_auth_denied():
    """Verify multi-member gzip decoding, 503 retry, and 401 pause on county endpoint."""
    counties_payload = json.dumps(["", "ALLEGHENY"]).encode("utf-8")
    gzip_bytes = gzip.compress(counties_payload[:5]) + gzip.compress(counties_payload[5:])
    session = _FakeSession(
        [
            _FakeResponse(503, b"", {"Retry-After": "1"}),
            _FakeResponse(
                200,
                gzip_bytes,
                {"Content-Encoding": "gzip", "Content-Length": str(len(gzip_bytes))},
            ),
            _FakeResponse(401, b"", {"Retry-After": "15"}),
        ]
    )
    binding = _FakeProxyBinding()
    pauses = []

    async def _pause(boundary, cooldowns):
        pauses.append((boundary, cooldowns))

    async def _sleep(_sec):
        return None

    client = UnitedConcordiaHTTP(session, binding, pause=_pause, sleep=_sleep)
    assert client.max_concurrency >= 1
    assert client.pipeline_concurrency >= 1
    assert client.transport_snapshot()["mode"] == "proxy_pool"

    decoded, raw, provenance = asyncio.run(client.get_counties("PA"))
    assert decoded == ["", "ALLEGHENY"]
    assert raw == counties_payload
    assert provenance["request_kind"] == "counties"

    with pytest.raises(UnitedConcordiaDirectoryError, match="ucci_dental_access_denied"):
        asyncio.run(client.get_counties("PA"))
    assert len(pauses) >= 2


def test_http_pool_exhausted_transport_error_and_store_pause(tmp_path):
    """Verify proxy pool exhaustion, transport failure, and durable pause state."""
    binding = _FakeProxyBinding()

    async def _noop(*_args):
        return None

    class _UnavailableBinding(_FakeProxyBinding):
        def select(self, url, cursor, exclude_ids=frozenset()):
            raise SourceProxyUnavailable((datetime.now(UTC) + timedelta(seconds=5)).isoformat())

    exhausted_client = UnitedConcordiaHTTP(_FakeSession([]), _UnavailableBinding(), pause=_noop, sleep=_noop)
    with pytest.raises(UnitedConcordiaDirectoryError, match="ucci_dental_proxy_pool_exhausted"):
        asyncio.run(exhausted_client.get_counties("PA"))

    class _ErrorSession:
        def get(self, url, **kwargs):
            raise aiohttp.ClientError("network")

    err_client = UnitedConcordiaHTTP(_ErrorSession(), binding, pause=_noop, sleep=_noop)
    with pytest.raises(UnitedConcordiaDirectoryError, match="ucci_dental_transport_failed"):
        asyncio.run(err_client.get_counties("PA"))

    store = UnitedConcordiaCaptureStore(tmp_path, "run-pause", universe_sha256="a" * 64)
    store.acquire()
    try:
        expired_boundary = (datetime.now(UTC) - timedelta(seconds=60)).isoformat()
        asyncio.run(store.pause(expired_boundary, {"p1": "2026-12-03T13:00:00+00:00"}))
        expired_state = store.pause_state()
        assert expired_state is not None
        assert expired_state["cooldowns"] == {"p1": "2026-12-03T13:00:00+00:00"}

        future_boundary = (datetime.now(UTC) + timedelta(seconds=60)).isoformat()
        asyncio.run(store.pause(future_boundary, [{"proxy_id": "p1"}]))
        state = store.pause_state()
        assert state is not None
        assert state["cooldowns"] == [{"proxy_id": "p1"}]
    finally:
        store.release()

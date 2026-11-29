# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Check source-wide pacing and the disposition of concurrent finder calls."""

import asyncio
import sqlite3
from contextlib import asynccontextmanager, closing
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, Mock
from uuid import UUID

import pytest

from process import guardian_directory_capture as guardian
from process.ext.source_http_proxy import SourceProxyUnavailable
from process.guardian_directory_store import GuardianCapture
from process.vsp_directory_contract import canonical_json


@pytest.fixture
def open_pool(tmp_path, monkeypatch):
    """Run the ordinary transport with an isolated store and an observable HTTP endpoint."""
    plan = SimpleNamespace(root=tmp_path, max_concurrency=2, requests_per_second=20)
    binding = Mock()
    binding.cooldown_snapshot.return_value = {"cooldowns": []}
    selection = Mock(
        side_effect=[
            SimpleNamespace(proxy_id=route_id, request_options={"proxy": "https://proxy.test"})
            for route_id in ("route-a", "route-b")
        ]
    )
    monkeypatch.setattr(guardian, "_selection", selection)
    monkeypatch.setattr(guardian, "_json_body", AsyncMock(return_value=b'{"ok":true}'))
    pause = AsyncMock()

    @asynccontextmanager
    async def open_transport(response):
        @asynccontextmanager
        async def create_http(**options):
            assert options["connector"].limit == 2
            await options["connector"].close()
            yield SimpleNamespace(request=response)

        monkeypatch.setattr(guardian.aiohttp, "ClientSession", create_http)
        with closing(sqlite3.connect(":memory:")) as db:
            capture = GuardianCapture(db, "example", 10, fresh=True)
            async with guardian._requester(plan, capture, binding, AsyncMock(), pause, AsyncMock()) as request:
                yield request, capture, pause, selection

    return open_transport


async def test_pooled_requests_share_origin_starts_and_exact_bodies(open_pool):
    """Two connections overlap, remain paced, and issue a shared request once."""
    pair_started, release = asyncio.Event(), asyncio.Event()
    starts = []

    @asynccontextmanager
    async def response(method, url, **options):
        starts.append(asyncio.get_running_loop().time())
        if len(starts) == 2:
            pair_started.set()
        await release.wait()
        yield SimpleNamespace(status=200)

    async with open_pool(response) as (request, capture, _, selection):
        calls = [asyncio.create_task(request("search", {"q": term})) for term in ("a", "a", "b")]
        try:
            await asyncio.wait_for(pair_started.wait(), 5)
        finally:
            release.set()
        assert all(reply == {"ok": True} for reply in await asyncio.gather(*calls))
        assert request.stats() == {
            "requested_concurrency": 2,
            "worker_peak_in_flight": 2,
            "worker_joined_requests": 1,
            "worker_distinct_proxy_routes": 2,
        }
        assert starts[1] - starts[0] >= 0.04
        assert await request("search", {"q": "a"}) == await request("search", {"q": "c"})
        assert capture.attempt_count() == 3
        assert selection.call_count == 2 and all(call.args[2] is None for call in selection.call_args_list)


async def test_destination_hold_stops_queued_request_and_keeps_admitted_response(open_pool):
    """A rate limit on one connection fences the pool while its peer retains a success."""
    admitted, limited = asyncio.Event(), asyncio.Event()
    issued_terms = []

    @asynccontextmanager
    async def response(method, url, **options):
        query = options["json"]["q"]
        issued_terms.append(query)
        if query == "admitted":
            admitted.set()
            await asyncio.wait_for(limited.wait(), 5)
            yield SimpleNamespace(status=200)
        else:
            await asyncio.wait_for(admitted.wait(), 5)
            try:
                yield SimpleNamespace(status=429, headers={"Retry-After": "30"})
            finally:
                limited.set()

    with pytest.raises(SourceProxyUnavailable):
        async with open_pool(response) as (request, capture, pause, _):
            outcomes = await asyncio.gather(
                *(request("search", {"q": term}) for term in ("admitted", "limited", "queued")), return_exceptions=True
            )
            assert issued_terms == ["admitted", "limited"]
            assert outcomes[0] == {"ok": True} and all(
                isinstance(error, SourceProxyUnavailable) for error in outcomes[1:]
            )
            assert capture.lookup("search", canonical_json({"q": "admitted"}))
            assert capture.attempt_count() == 2
            raise outcomes[1]
    pause.assert_awaited_once()


@pytest.mark.parametrize(
    ("media", "encoding", "categories"),
    [
        ("text/html; charset=utf-8", None, ("text/html", "absent")),
        ("application/json", "gzip", ("application/json", "gzip")),
        (None, "identity", ("absent", "identity")),
        ("application/x-example", "x-example", ("other", "other")),
        ("application/json", "IDENTITY", ("application/json", "noncanonical:identity")),
        ("application/json", "identity", None),
    ],
)
async def test_rejected_headers_stay_with_the_charged_exchange(tmp_path, media, encoding, categories):
    """An older capture can retain a new rejection without releasing its charge or storing untrusted headers."""
    path = tmp_path / "capture.sqlite"
    query_map = {"q": "example"}
    key = canonical_json(query_map)
    with closing(sqlite3.connect(path)) as db:
        capture = GuardianCapture(db, "example", 10, fresh=True)
        capture.reserve("search", key)
        capture.retain("search", key, b"{}")
        db.execute("DROP TABLE header_rejection")

    header_map = {"ga-request-id": "untrusted-response-value"}
    if media is not None:
        header_map["Content-Type"] = media
    if encoding is not None:
        header_map["Content-Encoding"] = encoding
    response = Mock(
        status=200,
        headers=header_map,
        content_type=(media or "application/octet-stream").split(";")[0],
        content_length=9 * 1024 * 1024,
    )
    http = MagicMock()
    http.request.return_value.__aenter__.return_value = response
    plan = SimpleNamespace(root=tmp_path, max_concurrency=1, requests_per_second=None)
    with closing(sqlite3.connect(path)) as db:
        capture = GuardianCapture(db, "example", 10, fresh=False)
        assert db.execute("SELECT count(*) FROM header_rejection").fetchone() == (0,)
        capture.reserve("detail", key)
        requester = guardian.GuardianRequests(plan, capture, Mock(), AsyncMock(), AsyncMock(), http)
        reason = "guardian_response_content_invalid" if categories else "guardian_response_too_large"
        with pytest.raises(guardian.SourceProxyError, match=f"^{reason}$"):
            await requester._send("detail", key, query_map, "https://example.test", Mock(request_options={}))
        response.content.iter_chunked.assert_not_called()
        request_id = http.request.call_args.kwargs["headers"]["ga-request-id"]
        assert UUID(request_id).version == 4

    with closing(sqlite3.connect(path)) as db:
        capture = GuardianCapture(db, "example", 10, fresh=False)
        receipts = db.execute(
            "SELECT kind,payload,request_id,http_status,media_category,encoding_category FROM header_rejection"
        )
        assert receipts.fetchall() == ([("detail", key, request_id, 200, *categories)] if categories else [])
        assert capture.attempt_count() == 2 and capture.lookup("search", key) == b"{}"
        assert db.execute("SELECT status,body FROM request WHERE kind='detail' AND payload=?", (key,)).fetchone() == (
            "sent",
            None,
        )
        with pytest.raises(ValueError, match="guardian_request_outcome_unresolved"):
            capture.lookup("detail", key)
        with pytest.raises(ValueError, match="guardian_request_outcome_unresolved"):
            capture.summary(())

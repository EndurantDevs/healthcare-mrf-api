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
    routes = [
        SimpleNamespace(proxy_id=route_id, request_options={"proxy": "https://proxy.test"})
        for route_id in ("route-a", "route-b", "route-c", "route-d")
    ]
    call_indices = [0]

    def pick_route(_binding, _url, _cursor=None, exclude_ids=frozenset(), **_kwargs):
        candidates = [route for route in routes if route.proxy_id not in exclude_ids]
        if not candidates:
            raise SourceProxyUnavailable("2099-01-01T00:00:00+00:00")
        route = candidates[call_indices[0] % len(candidates)]
        call_indices[0] += 1
        return route

    selection = Mock(side_effect=pick_route)
    monkeypatch.setattr(guardian, "_selection", selection)
    monkeypatch.setattr(guardian, "_json_body", AsyncMock(return_value=b'{"ok":true}'))
    pause = AsyncMock()

    @asynccontextmanager
    async def open_transport(response):
        @asynccontextmanager
        async def create_http(**options):
            assert options["connector"].limit == 4
            await options["connector"].close()
            yield SimpleNamespace(request=response)

        monkeypatch.setattr(guardian.aiohttp, "ClientSession", create_http)
        with closing(sqlite3.connect(":memory:")) as db:
            capture = GuardianCapture(db, "example", 20, fresh=True)
            async with guardian._requester(plan, capture, binding, AsyncMock(), pause, AsyncMock()) as request:
                yield request, capture, pause, selection

    return open_transport


async def test_pooled_requests_share_origin_starts_and_exact_bodies(open_pool):
    """Two connections overlap, rotate proxies, remain paced, and issue a shared request once."""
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
            "worker_transient_retries": 0,
        }
        assert starts[1] - starts[0] >= 0.04
        assert await request("search", {"q": "a"}) == await request("search", {"q": "c"})
        assert capture.attempt_count() == 3
        assert selection.call_count == 3 and all(call.args[2] is None for call in selection.call_args_list)


async def test_transient_transport_and_rate_limit_rotate_to_healthy_proxy(open_pool, monkeypatch):
    """A single proxy timeout or 429 defers that proxy and retries cleanly on another route."""
    monkeypatch.setattr(guardian.asyncio, "sleep", AsyncMock())
    attempts_by_query = {"flaky": 0, "limited": 0}

    @asynccontextmanager
    async def response(method, url, **options):
        query = options["json"]["q"]
        attempts_by_query[query] += 1
        if query == "flaky" and attempts_by_query[query] == 1:
            raise TimeoutError("proxy timeout")
        if query == "limited" and attempts_by_query[query] == 1:
            yield SimpleNamespace(status=429, headers={"Retry-After": "30"})
            return
        yield SimpleNamespace(status=200)

    async with open_pool(response) as (request, capture, pause, _selection):
        outcomes = await asyncio.gather(
            request("search", {"q": "flaky"}),
            request("search", {"q": "limited"}),
        )
        assert outcomes == [{"ok": True}, {"ok": True}]
        assert request.stats()["worker_transient_retries"] == 2
        assert capture.attempt_count() == 4
        pause.assert_not_awaited()


async def test_destination_hold_when_all_routes_are_unavailable(open_pool):
    """When every proxy route is unavailable, the pool pauses and drains cleanly."""

    @asynccontextmanager
    async def response(method, url, **options):
        yield SimpleNamespace(status=200)

    with pytest.raises(SourceProxyUnavailable):
        async with open_pool(response) as (request, _capture, pause, selection):
            selection.side_effect = SourceProxyUnavailable("2099-01-01T00:00:00+00:00")
            await request("search", {"q": "blocked"})
    pause.assert_awaited_once()


@pytest.mark.parametrize(
    ("media", "encoding", "categories"),
    [
        ("text/html; charset=utf-8", None, ("text/html", "absent")),
        ("application/json", "br", ("application/json", "br")),
        (None, "identity", ("absent", "identity")),
        ("application/x-example", "x-example", ("other", "other")),
        ("application/json", "IDENTITY", ("application/json", "noncanonical:identity")),
        ("application/json", "identity", None),
        ("application/json", "gzip", None),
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

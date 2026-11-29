# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Verify Ameritas proxy transport rotation, rate-limit deferral, access-hold, and end-to-end acquire/prepare."""

import asyncio
import json
import sqlite3
import ssl
from contextlib import asynccontextmanager, closing
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from process import ameritas_directory_capture as ameritas
from process.ameritas_directory_store import AmeritasCapture
from process.ext.source_http_proxy import SourceProxyError, SourceProxyUnavailable
from tests.test_ameritas_directory_normalization import VALID_NPI_ONE, make_synthetic_row


@pytest.fixture
def transport_pool(tmp_path, monkeypatch):
    """Run AmeritasRequests with an in-memory SQLite store and fake proxy pool."""
    plan = SimpleNamespace(root=tmp_path, max_concurrency=2, requests_per_second=25.0)
    binding = Mock()
    binding.cooldown_snapshot.return_value = {"cooldowns": []}
    routes = [
        SimpleNamespace(proxy_id=rid, request_options={"proxy": "https://proxy.test"})
        for rid in ("route-1", "route-2", "route-3", "route-4", "route-5", "route-6")
    ]
    counters = [0]

    def pick_route(_binding, _url, _cursor=None, exclude_ids=frozenset()):
        candidates = [route for route in routes if route.proxy_id not in exclude_ids]
        if not candidates:
            raise SourceProxyUnavailable("2099-01-01T00:00:00+00:00")
        chosen = candidates[counters[0] % len(candidates)]
        counters[0] += 1
        return chosen

    selector = Mock(side_effect=pick_route)
    monkeypatch.setattr(ameritas, "_select_proxy_route", selector)
    empty_search = b'{"availableProvidersCount":0,"finalProvidersCount":0,"providers":[]}'
    monkeypatch.setattr(ameritas, "_json_body", AsyncMock(return_value=empty_search))
    pause = AsyncMock()

    @asynccontextmanager
    async def open_client(get_handler):
        @asynccontextmanager
        async def create_session(**options):
            await options["connector"].close()
            yield SimpleNamespace(get=get_handler)

        monkeypatch.setattr(ameritas.aiohttp, "ClientSession", create_session)
        with closing(sqlite3.connect(":memory:")) as conn:
            capture = AmeritasCapture(conn, '["ameritas-dental-directory-json-v1","{}"]', 50, is_fresh=True)
            async with ameritas._requester(plan, capture, binding, AsyncMock(), pause, AsyncMock()) as request:
                yield request, capture, pause, binding

    return open_client


def test_select_proxy_route_enforces_verified_https_tls():
    tls_ctx = ssl.create_default_context()
    valid_route = SimpleNamespace(
        proxy_id="r1",
        request_options={"proxy": "https://proxy.example.test:10001", "proxy_auth": object(), "ssl": tls_ctx},
    )
    binding = SimpleNamespace(select_random_https=lambda _url, _ex: valid_route)
    assert ameritas._select_proxy_route(binding, ameritas.ENDPOINT_SCOPE) is valid_route

    insecure_route = SimpleNamespace(
        proxy_id="r2",
        request_options={"proxy": "http://proxy.example.test:10001", "proxy_auth": object(), "ssl": tls_ctx},
    )
    bad_binding = SimpleNamespace(select_random_https=lambda _url, _ex: insecure_route)
    with pytest.raises(SourceProxyError, match="authenticated_proxy_required"):
        ameritas._select_proxy_route(bad_binding, ameritas.ENDPOINT_SCOPE)


@pytest.mark.asyncio
async def test_pooled_requests_coalesce_and_rotate_routes(transport_pool):
    both_started, gate = asyncio.Event(), asyncio.Event()
    seen_counts = [0]

    @asynccontextmanager
    async def get_handler(_url, **_opts):
        seen_counts[0] += 1
        if seen_counts[0] == 2:
            both_started.set()
        await gate.wait()
        yield SimpleNamespace(status=200, headers={})

    async with transport_pool(get_handler) as (request, capture, _pause, _binding):
        tasks = [asyncio.create_task(request("search", {"zipCode": code})) for code in ("78701", "78701", "78702")]
        try:
            await asyncio.wait_for(both_started.wait(), 5)
        finally:
            gate.set()
        replies = await asyncio.gather(*tasks)
        expected_empty_by_field = {"availableProvidersCount": 0, "finalProvidersCount": 0, "providers": []}
        assert replies == [expected_empty_by_field, expected_empty_by_field, expected_empty_by_field]
        assert request.stats()["worker_joined_requests"] == 1
        assert request.stats()["worker_distinct_proxy_routes"] == 2
        assert capture.attempt_count() == 2


@pytest.mark.asyncio
async def test_rate_limit_territory_400_and_access_denied_hold(transport_pool, monkeypatch):
    monkeypatch.setattr(ameritas.asyncio, "sleep", AsyncMock())
    counts_by_tag = {"limited": 0, "denied": 0}

    @asynccontextmanager
    async def get_handler(_url, **opts):
        params_by_name = opts["params"]
        if params_by_name.get("state") == "AS":
            yield SimpleNamespace(status=400, headers={})
            return
        tag = params_by_name.get("tag")
        counts_by_tag[tag] = counts_by_tag.get(tag, 0) + 1
        if tag == "limited" and counts_by_tag[tag] == 1:
            yield SimpleNamespace(status=429, headers={"Retry-After": "5"})
            return
        if tag == "denied":
            yield SimpleNamespace(status=403, headers={})
            return
        yield SimpleNamespace(status=200, headers={})

    async with transport_pool(get_handler) as (request, _capture, _pause, binding):
        as_rules = await request("rules", {"state": "AS", "optOut": "false"})
        assert "Classic (PPO)" in as_rules["businessRule"]["networks"]
        ok_reply = await request("search", {"tag": "limited"})
        assert ok_reply == {"availableProvidersCount": 0, "finalProvidersCount": 0, "providers": []}
        assert binding.defer.called

    with pytest.raises(SourceProxyError, match="ameritas_directory_access_denied"):
        async with transport_pool(get_handler) as (request, _capture, pause, _binding):
            await request("search", {"tag": "denied"})
    pause.assert_awaited()


def _write_covering_plan(plan_file, monkeypatch):
    from process.guardian_directory_geography import JURISDICTIONS

    monkeypatch.setattr("process.ameritas_directory_sweep.validate_region_coverage", lambda _regions: None)
    regions = [
        {"state": st, "zip_code": f"{10000 + idx:05d}", "bounds": [30.0, 31.0, -98.0, -97.0]}
        for idx, st in enumerate(sorted(JURISDICTIONS))
    ]
    plan_file.write_text(
        json.dumps(
            {
                "regions": regions,
                "networks": ["classic-ppo", "classic-ppo-plus", "platinum-coinsurance"],
                "requests_per_second": 20.0,
                "max_origin_requests": 10000,
                "max_concurrency": 4,
            }
        )
    )


@pytest.mark.asyncio
async def test_acquire_and_prepare_capture(tmp_path, monkeypatch):
    monkeypatch.setenv("HLTHPRT_PROVIDER_DIRECTORY_ARTIFACT_ROOT", str(tmp_path / "artifacts"))
    with pytest.raises(ValueError, match="artifact_root_invalid"):
        ameritas.load_search_plan()
    monkeypatch.setattr(ameritas, "gettempdir", lambda: "/nonexistent-system-tmp")
    plan_file = tmp_path / "plan.json"
    _write_covering_plan(plan_file, monkeypatch)
    monkeypatch.setattr(ameritas, "_MANIFEST", plan_file)
    loaded_plan = ameritas.load_search_plan()
    assert len(loaded_plan.regions) >= 56

    sample_entry = make_synthetic_row(npi=VALID_NPI_ONE, stdState="CA", latitude=34.05, longitude=-118.25)

    async def fake_capture_dir(capture, plan, _req, _cancel, _prog):
        capture.set_last_updated("2026-11-29T03:00:01Z")
        capture.record_providers(
            '["CA","Classic (PPO) & Plus"]', [sample_entry], [(sample_entry["ain"], 34.05, -118.25)]
        )
        return {"selected_networks": list(plan.networks)}

    @asynccontextmanager
    async def fake_requester(_plan, _capture, _binding, _cancel, _pause, _prog):
        yield SimpleNamespace(stats=lambda: {"worker_distinct_proxy_routes": 5})

    monkeypatch.setattr("process.ameritas_directory_sweep.capture_directory", fake_capture_dir)
    monkeypatch.setattr(ameritas, "_requester", fake_requester)

    fake_dir = SimpleNamespace(db=object(), _schema=lambda: "mrf")
    async with ameritas.acquire_directory(
        loaded_plan, "run_root_01", object(), cancel_check=AsyncMock(), progress=AsyncMock(), pause=AsyncMock()
    ) as (capture, proof_by_field):
        await ameritas.prepare_capture(
            fake_dir, capture, proof_by_field, progress=AsyncMock(), cancel_check=AsyncMock()
        )
        assert proof_by_field["npi_resolution_by_tier"] == {"tier_0_publisher_npi": 1}
        assert proof_by_field["resource_counts"]["Practitioner"] == 1
        assert proof_by_field["resource_counts"]["Organization"] == 5

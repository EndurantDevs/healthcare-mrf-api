# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PTG source locations must never reach internal addresses or local files."""

import asyncio.selector_events
import importlib
import json
import socket
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from aiohttp import web

from process import ptg_control
from process.ptg_parts import source_download
from process.url_security import FETCH_ALLOW_LOCAL_ENV, UnsafeUrlError

ptg = importlib.import_module("process.ptg")

PUBLIC_ADDRESS = "8.8.8.8"
INTERNAL_ADDRESS = "127.0.0.1"
PLANS = [{"plan_name": "Example", "plan_id": "1", "plan_id_type": "EIN", "plan_market_type": "group"}]


@pytest.fixture
async def source_host(monkeypatch, tmp_path):
    """Serve `files.example` locally and record every address a client connects to."""
    connected_addresses = []
    responses_by_path = {}
    connect = asyncio.selector_events.BaseSelectorEventLoop.sock_connect

    def resolve(host, port, *connector_options, **_kwargs):
        # Only the connection lookup passes positional options, so the rebinding host turns internal there.
        is_internal = host == "internal.example" or (host == "rebinding.example" and connector_options)
        address = INTERNAL_ADDRESS if is_internal else PUBLIC_ADDRESS
        return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", (address, port))]

    async def record_connect(loop, sock, address):
        connected_addresses.append(address[0])
        await connect(loop, sock, (INTERNAL_ADDRESS, address[1]))

    async def respond(request):
        location_or_document = responses_by_path[request.path]
        if isinstance(location_or_document, str):
            return web.Response(status=302, headers={"Location": location_or_document})
        return web.json_response(location_or_document)

    app = web.Application()
    app.router.add_route("*", "/{path:.*}", respond)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, INTERNAL_ADDRESS, 0)
    await site.start()
    monkeypatch.delenv(FETCH_ALLOW_LOCAL_ENV, raising=False)
    monkeypatch.setenv("HLTHPRT_PTG2_ARTIFACT_DIR", str(tmp_path / "store"))
    monkeypatch.setattr(source_download, "_download_retry_count", lambda: 0)
    monkeypatch.setattr(socket, "getaddrinfo", resolve)
    monkeypatch.setattr(asyncio.selector_events.BaseSelectorEventLoop, "sock_connect", record_connect)
    yield SimpleNamespace(
        port=runner.addresses[0][1],
        connected_addresses=connected_addresses,
        responses_by_path=responses_by_path,
    )
    await runner.cleanup()


@pytest.mark.parametrize("fetch", [source_download.download_raw_artifact, source_download.fetch_head_metadata])
@pytest.mark.parametrize("host", [INTERNAL_ADDRESS, "169.254.169.254", "internal.example", "rebinding.example"])
async def test_internal_source_is_refused_before_connecting(source_host, fetch, host):
    with pytest.raises(UnsafeUrlError, match="non-public IP"):
        await fetch(f"http://{host}:{source_host.port}/rates.json")

    assert source_host.connected_addresses == []


@pytest.mark.parametrize("fetch", [source_download.download_raw_artifact, source_download.fetch_head_metadata])
@pytest.mark.parametrize(
    "target", ["http://127.0.0.1:{port}/rates.json", "http://internal.example:{port}/rates.json", "file:///etc/hosts"]
)
async def test_redirect_to_internal_source_is_not_followed(source_host, fetch, target):
    source_host.responses_by_path["/start.json"] = target.format(port=source_host.port)

    with pytest.raises(UnsafeUrlError):
        await fetch(f"http://files.example:{source_host.port}/start.json")

    assert source_host.connected_addresses == [PUBLIC_ADDRESS]


async def test_range_probe_does_not_follow_internal_redirect(source_host):
    source_host.responses_by_path["/start.json"] = f"http://{INTERNAL_ADDRESS}:{source_host.port}/rates.json"

    probe = await source_download._probe_http_range_support(f"http://files.example:{source_host.port}/start.json")

    assert probe == (False, None, None, None)
    assert source_host.connected_addresses == [PUBLIC_ADDRESS]


def _toc_document(shape, locations):
    if shape == "reporting_structure":
        return {
            "reporting_structure": [
                {
                    "reporting_plans": PLANS,
                    "in_network_files": [{"location": location} for location in locations],
                    "allowed_amount_files": [{"location": location} for location in locations[:-1]],
                }
            ]
        }
    if shape == "flat":
        return {"In-Network Negotiated Rates Files": [{"location": location} for location in locations]}
    return {
        "files": [
            {"fileSchema": "IN_NETWORK_RATES", "filePath": location, "reportingPlans": PLANS} for location in locations
        ]
    }


@pytest.mark.parametrize("shape", ["reporting_structure", "flat", "files"])
async def test_toc_cannot_select_local_files(source_host, monkeypatch, tmp_path, shape):
    local_path = tmp_path / "in-network-rates.json"
    local_path.write_text(json.dumps({"in_network": []}))
    base_url = f"http://files.example:{source_host.port}"
    local_locations = [local_path.as_uri(), f"file://localhost{local_path}"]
    if shape != "files":  # This shape resolves a bare path against the remote index URL.
        local_locations.append(str(local_path))
    source_host.responses_by_path["/index.json"] = _toc_document(shape, [*local_locations, f"{base_url}/rates.json"])

    monkeypatch.setattr(ptg, "push_objects", AsyncMock())
    monkeypatch.setattr(ptg, "flush_error_log", AsyncMock())
    jobs = await ptg._process_table_of_contents(
        f"{base_url}/index.json", {"PTGFile": object, "ImportLog": object}, test_mode=False, raise_on_error=True
    )

    assert [job["url"] for job in jobs] == [f"{base_url}/rates.json"]


@pytest.mark.parametrize("as_location", [str, lambda path: path.as_uri()], ids=["path", "file-url"])
async def test_download_job_refuses_local_file(source_host, tmp_path, as_location):
    local_path = tmp_path / "in-network-rates.json"
    local_path.write_text(json.dumps({"in_network": []}))

    downloaded = await source_download._download_ptg_job_artifact(
        {"type": "in_network", "url": as_location(local_path)},
        reuse_raw_artifacts=True,
        max_bytes=None,
        keep_partial_artifacts=False,
    )

    assert downloaded.raw_artifact is None
    assert downloaded.error == "only http(s) URLs are allowed"


async def test_control_run_refuses_worker_local_toc_list(monkeypatch, tmp_path):
    local_list = tmp_path / "list.txt"
    local_list.write_text("https://files.example/index.json")
    run_import, mark_run = AsyncMock(), AsyncMock(return_value=True)
    monkeypatch.setattr(ptg_control, "ptg_main", run_import)
    monkeypatch.setattr(ptg_control, "mark_control_run", mark_run)
    for helper_name in ("guard_ptg_worker_start", "_stale_ptg_job_result", "_flush_terminal_status_events"):
        monkeypatch.setattr(ptg_control, helper_name, AsyncMock(return_value=None))

    with pytest.raises(ValueError, match="toc_list is not supported"):
        await ptg_control.ptg_control_start({}, {"run_id": "run_ptg", "params": {"toc_list": str(local_list)}})

    run_import.assert_not_awaited()
    assert [call.kwargs["status"] for call in mark_run.await_args_list] == ["running", "failed"]

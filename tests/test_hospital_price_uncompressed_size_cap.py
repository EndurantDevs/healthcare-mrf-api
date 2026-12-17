# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Unit and integration proof for split uncompressed vs. compressed hospital download caps."""

from __future__ import annotations

import asyncio
import contextlib
import gzip
import hashlib
import zipfile
from io import BytesIO
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import aiohttp
import pytest
from aiohttp import web

from process import hospital_price_acquisition as acquisition
from process import hospital_price_runtime as runtime
from process import hospital_price_transport as transport
from process.ptg_parts import source_download
from process.ptg_parts.artifacts import PTG2ArtifactStore
from process.ptg_parts.download_size_guard import (
    DownloadSizeGuard,
    UncompressedDownloadEscalationRequired,
    _DownloadSizeLimitError,
)
from tests.hospital_price_orchestration_support import (
    ArtifactStore as _ArtifactStore,
)
from tests.hospital_price_orchestration_support import (
    Attempt as _Attempt,
)
from tests.hospital_price_orchestration_support import (
    DownloadedSource as _DownloadedSource,
)
from tests.hospital_price_orchestration_support import (
    orchestrator_module as _orchestrator_module,
)


def _gzip_bytes(payload: bytes) -> bytes:
    buffer = BytesIO()
    with gzip.GzipFile(fileobj=buffer, mode="wb", mtime=0) as gzip_fp:
        gzip_fp.write(payload)
    return buffer.getvalue()


def _incompressible_bytes(length: int) -> bytes:
    return bytes(hashlib.sha256(f"block-{index}".encode()).digest()[index % 32] for index in range(length))


def _zip_bytes(member_name: str, payload: bytes) -> bytes:
    buffer = BytesIO()
    with zipfile.ZipFile(buffer, mode="w", compression=zipfile.ZIP_DEFLATED) as archive:
        archive.writestr(member_name, payload)
    return buffer.getvalue()


def test_uncompressed_raw_limit_respects_decompressed_cap_and_slot_budget() -> None:
    """Derive uncompressed raw limits bounded by both max_decompressed and fetch_slots * max_raw."""

    gib = 1024**3
    assert runtime.uncompressed_raw_limit(16 * gib, 64 * gib, 4) == 64 * gib
    assert runtime.uncompressed_raw_limit(16 * gib, 64 * gib, 2) == 32 * gib
    assert runtime.uncompressed_raw_limit(16 * gib, 64 * gib, 1) is None
    assert runtime.uncompressed_raw_limit(16 * gib, 16 * gib, 4) is None
    assert runtime.uncompressed_raw_limit(16 * gib, 8 * gib, 4) is None


def test_locator_policy_never_enables_uncompressed_allowance() -> None:
    """Keep cms-hpt.txt locators strictly bounded to their small single-slot cap."""

    locator_policy = transport.build_hospital_download_policy(
        has_proxy_fallback=False,
        is_locator=True,
        uncompressed_max_bytes=64 * 1024**3,
        require_exclusive_above_max_bytes=True,
    )
    assert locator_policy.uncompressed_max_bytes is None
    assert locator_policy.require_exclusive_above_max_bytes is False
    assert locator_policy.download_size_guard(1_000_000).has_uncompressed_allowance() is False


@pytest.mark.parametrize(
    ("url", "content_encoding", "content_type"),
    [
        ("https://hospital.example/rates.csv.gz", None, "application/octet-stream"),
        ("https://hospital.example/rates.zip", None, "application/octet-stream"),
        ("https://hospital.example/download?filename=rates.json.gz", None, "application/octet-stream"),
        ("https://hospital.example/rates.csv", "gzip", "text/csv"),
        ("https://hospital.example/rates.csv", "br", "text/csv"),
        ("https://hospital.example/rates.csv", None, "application/gzip"),
        ("https://hospital.example/rates.csv", None, "application/zip"),
    ],
)
def test_size_guard_keeps_compressed_metadata_at_base_max_bytes(
    url: str,
    content_encoding: str | None,
    content_type: str | None,
) -> None:
    """Reject compressed URLs, encodings, and media types above max_bytes without escalating."""

    guard = DownloadSizeGuard(max_bytes=100, uncompressed_max_bytes=400, require_exclusive_above_max_bytes=True)
    with pytest.raises(_DownloadSizeLimitError):
        guard.check_headers(
            url,
            total_bytes=150,
            content_encoding=content_encoding,
            content_type=content_type,
        )


@pytest.mark.parametrize(
    "magic_bytes",
    [
        b"\x1f\x8b\x08\x00\x00\x00",
        b"PK\x03\x04\x14\x00",
        b"PK\x05\x06\x00\x00",
        b"PK\x07\x08\x00\x00",
        b"\x28\xb5\x2f\xfd\x00\x00",
        b"BZh91AY",
        b"\xfd7zXZ\x00",
        b"7z\xbc\xaf\x27\x1c",
    ],
)
def test_size_guard_rejects_disguised_compressed_magic_even_byte_by_byte(magic_bytes: bytes) -> None:
    """Inspect streamed magic prefixes so compressed files at .csv URLs stay at max_bytes."""

    guard = DownloadSizeGuard(max_bytes=100, uncompressed_max_bytes=400, require_exclusive_above_max_bytes=True)
    prefix = bytearray()
    is_rejected = False
    for byte_value in magic_bytes:
        prefix.append(byte_value)
        try:
            guard.check_stream(
                "https://hospital.example/standardcharges.csv",
                byte_count=len(prefix),
                total_bytes=250,
                magic_prefix=bytes(prefix),
                content_type="application/octet-stream",
            )
        except _DownloadSizeLimitError:
            is_rejected = True
            break
    assert is_rejected is True


def test_size_guard_clamp_bounds_both_compressed_and_uncompressed_caps() -> None:
    """Keep proxy single-GET caps bounded even when an uncompressed allowance is active."""

    guard = DownloadSizeGuard(max_bytes=1000, uncompressed_max_bytes=4000, require_exclusive_above_max_bytes=False)
    clamped = guard.clamp(512)
    assert clamped.max_bytes == 512
    assert clamped.uncompressed_max_bytes == 512
    assert clamped.has_uncompressed_allowance() is False


@contextlib.asynccontextmanager
async def _http_test_server(handler_by_path: dict[str, Any]):
    app = web.Application()
    for path, handler in handler_by_path.items():
        app.router.add_route("*", path, handler)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    try:
        yield f"http://127.0.0.1:{port}"
    finally:
        await runner.cleanup()


def _loopback_session(timeout: aiohttp.ClientTimeout, user_agent: str | None = None) -> aiohttp.ClientSession:
    return aiohttp.ClientSession(
        timeout=timeout,
        headers={"Accept-Encoding": "identity", "User-Agent": user_agent or "test-agent"},
        auto_decompress=False,
    )


def _allow_loopback_http(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(source_download, "assert_safe_url", AsyncMock(return_value=None))
    monkeypatch.setattr(source_download, "_assert_safe_url_for_policy", AsyncMock(return_value=None))
    monkeypatch.setattr(source_download, "_download_session", _loopback_session)


def _single_get_fixture_handlers(
    csv_payload: bytes,
    oversized_csv: bytes,
    gzip_payload: bytes,
    zip_payload: bytes,
) -> dict[str, Any]:
    async def handle_csv(request: web.Request) -> web.StreamResponse:
        header_by_name = {"Content-Type": "application/octet-stream", "ETag": "0xUNQUOTED"}
        if request.method == "HEAD":
            return web.Response(status=200, headers={**header_by_name, "Content-Length": str(len(csv_payload))})
        return web.Response(body=csv_payload, headers=header_by_name)

    async def handle_chunked_csv(request: web.Request) -> web.StreamResponse:
        if request.method == "HEAD":
            return web.Response(status=405)
        response = web.StreamResponse(status=200, headers={"Content-Type": "text/csv"})
        await response.prepare(request)
        for offset in range(0, len(csv_payload), 64):
            await response.write(csv_payload[offset : offset + 64])
        await response.write_eof()
        return response

    async def handle_disguised_gzip(request: web.Request) -> web.StreamResponse:
        header_by_name = {"Content-Type": "application/octet-stream"}
        if request.method == "HEAD":
            return web.Response(status=200, headers={**header_by_name, "Content-Length": str(len(gzip_payload))})
        return web.Response(body=gzip_payload, headers=header_by_name)

    async def handle_disguised_zip(_request: web.Request) -> web.StreamResponse:
        return web.Response(body=zip_payload, headers={"Content-Type": "application/octet-stream"})

    async def handle_encoded_csv(_request: web.Request) -> web.StreamResponse:
        return web.Response(body=gzip_payload, headers={"Content-Type": "text/csv", "Content-Encoding": "gzip"})

    async def handle_too_large_csv(_request: web.Request) -> web.StreamResponse:
        return web.Response(body=oversized_csv, headers={"Content-Type": "text/csv"})

    return {
        "/large_charges.csv": handle_csv,
        "/chunked.csv": handle_chunked_csv,
        "/disguised_gz.csv": handle_disguised_gzip,
        "/disguised_zip.csv": handle_disguised_zip,
        "/encoded.csv": handle_encoded_csv,
        "/too_large.csv": handle_too_large_csv,
    }


@pytest.mark.asyncio
async def test_single_get_escalates_uncompressed_csv_and_rejects_disguised_gzip(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Allow uncompressed CSVs up to the expanded cap after escalation while capping disguised gzips."""

    _allow_loopback_http(monkeypatch)
    csv_payload = b"\xef\xbb\xbfhospital_name,last_updated_on,version\n" + (b"row,1,2\n" * 40)
    oversized_csv = csv_payload + (b"extra,9\n" * 50)
    gzip_payload = _gzip_bytes(_incompressible_bytes(220))
    zip_payload = _zip_bytes("rates.csv", _incompressible_bytes(220))
    assert 128 < len(csv_payload) < 512 < len(oversized_csv)
    assert 128 < len(gzip_payload) < 512 and 128 < len(zip_payload) < 512

    handler_by_path = _single_get_fixture_handlers(csv_payload, oversized_csv, gzip_payload, zip_payload)
    store = PTG2ArtifactStore(tmp_path / "store")
    pass1_policy = transport.HospitalDownloadPolicy(uncompressed_max_bytes=512, require_exclusive_above_max_bytes=True)
    pass2_policy = transport.HospitalDownloadPolicy(uncompressed_max_bytes=512, require_exclusive_above_max_bytes=False)
    download_option_map = {
        "store": store,
        "reuse_raw_artifacts": False,
        "max_bytes": 128,
        "keep_partial_artifacts": False,
    }

    async with _http_test_server(handler_by_path) as base_url:
        with transport.hospital_download_policy_context(pass1_policy):
            for escalatable_path in ("/large_charges.csv", "/chunked.csv"):
                with pytest.raises(UncompressedDownloadEscalationRequired):
                    await source_download.download_raw_artifact(f"{base_url}{escalatable_path}", **download_option_map)
            for rejected_path in ("/disguised_gz.csv", "/disguised_zip.csv", "/encoded.csv", "/too_large.csv"):
                with pytest.raises(_DownloadSizeLimitError):
                    await source_download.download_raw_artifact(f"{base_url}{rejected_path}", **download_option_map)

        with transport.hospital_download_policy_context(pass2_policy):
            downloaded_csv = await source_download.download_raw_artifact(
                f"{base_url}/large_charges.csv", **download_option_map
            )
            assert downloaded_csv.byte_count == len(csv_payload)
            assert Path(downloaded_csv.raw_path).read_bytes() == csv_payload
            downloaded_chunked = await source_download.download_raw_artifact(
                f"{base_url}/chunked.csv", **download_option_map
            )
            assert downloaded_chunked.byte_count == len(csv_payload)
            with pytest.raises(_DownloadSizeLimitError):
                await source_download.download_raw_artifact(f"{base_url}/disguised_gz.csv", **download_option_map)


def _range_fixture_handler(
    payload: bytes,
    etag: str,
    seen_requests: list[tuple[str, str, str | None]],
):
    async def handler(request: web.Request) -> web.Response:
        range_header = request.headers.get("Range")
        seen_requests.append((request.method, request.path, range_header))
        base_header_by_name = {"ETag": etag, "Accept-Ranges": "bytes", "Content-Type": "application/octet-stream"}
        if request.method == "HEAD":
            return web.Response(status=200, headers={**base_header_by_name, "Content-Length": str(len(payload))})
        if range_header and range_header.startswith("bytes="):
            start_text, end_text = range_header.removeprefix("bytes=").split("-", 1)
            start, end = int(start_text), int(end_text)
            chunk = payload[start : end + 1]
            return web.Response(
                status=206,
                body=chunk,
                headers={
                    **base_header_by_name,
                    "Content-Range": f"bytes {start}-{end}/{len(payload)}",
                    "Content-Length": str(len(chunk)),
                },
            )
        return web.Response(body=payload, headers=base_header_by_name)

    return handler


@pytest.mark.asyncio
async def test_ranged_download_probes_magic_prefix_before_escalating_or_rejecting(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Inspect byte 0-5 via HTTP Range before allowing or escalating >max_bytes ranged artifacts."""

    _allow_loopback_http(monkeypatch)
    monkeypatch.setattr(source_download, "_range_download_min_bytes", lambda: 64)
    monkeypatch.setattr(source_download, "_range_download_chunk_bytes", lambda: 128)
    csv_payload = b"hospital_name,last_updated_on,version\n" + (b"r,1,2\n" * 45)
    gzip_payload = _gzip_bytes(_incompressible_bytes(220))
    assert 128 < len(csv_payload) < 512 and 128 < len(gzip_payload) < 512
    seen_requests: list[tuple[str, str, str | None]] = []
    handler_by_path = {
        "/ranged.csv": _range_fixture_handler(csv_payload, '"csv-v1"', seen_requests),
        "/ranged_gz.csv": _range_fixture_handler(gzip_payload, '"gz-v1"', seen_requests),
    }
    store = PTG2ArtifactStore(tmp_path / "ranged-store")
    pass1_policy = transport.HospitalDownloadPolicy(uncompressed_max_bytes=512, require_exclusive_above_max_bytes=True)
    pass2_policy = transport.HospitalDownloadPolicy(uncompressed_max_bytes=512, require_exclusive_above_max_bytes=False)
    download_option_map = {
        "store": store,
        "reuse_raw_artifacts": False,
        "max_bytes": 128,
        "keep_partial_artifacts": False,
    }

    async with _http_test_server(handler_by_path) as base_url:
        with transport.hospital_download_policy_context(pass1_policy):
            with pytest.raises(UncompressedDownloadEscalationRequired):
                await source_download.download_raw_artifact(f"{base_url}/ranged.csv", **download_option_map)
            assert ("GET", "/ranged.csv", "bytes=0-5") in seen_requests
            assert not any(
                method == "GET" and path == "/ranged.csv" and range_value == "bytes=0-127"
                for method, path, range_value in seen_requests
            )
            with pytest.raises(_DownloadSizeLimitError):
                await source_download.download_raw_artifact(f"{base_url}/ranged_gz.csv", **download_option_map)
            assert ("GET", "/ranged_gz.csv", "bytes=0-5") in seen_requests
            assert ("GET", "/ranged_gz.csv", None) not in seen_requests

        with transport.hospital_download_policy_context(pass2_policy):
            downloaded = await source_download.download_raw_artifact(f"{base_url}/ranged.csv", **download_option_map)
            assert downloaded.byte_count == len(csv_payload)
            assert Path(downloaded.raw_path).read_bytes() == csv_payload


@pytest.mark.asyncio
async def test_exclusive_resource_slots_drain_peers_serialize_and_unwind_on_cancel(tmp_path: Path) -> None:
    """Acquire all slots in ascending order without deadlock and release partial locks on cancellation."""

    store = PTG2ArtifactStore(tmp_path)
    peer_lock = store.named_lock("hospital-price", "fetch-slot-001")
    peer_lock.acquire()
    exclusive_entered = asyncio.Event()
    release_exclusive = asyncio.Event()

    async def hold_exclusive() -> None:
        async with runtime.hospital_exclusive_resource_slots(store, "fetch", 3):
            exclusive_entered.set()
            await release_exclusive.wait()

    exclusive_task = asyncio.create_task(hold_exclusive())
    try:
        await asyncio.sleep(0.05)
        assert not exclusive_entered.is_set()
        peer_lock.release()
        await asyncio.wait_for(exclusive_entered.wait(), timeout=2)

        for slot_index in range(3):
            probe_lock = store.named_lock("hospital-price", f"fetch-slot-{slot_index:03d}")
            assert probe_lock.try_acquire() is None

        second_entered = asyncio.Event()

        async def second_exclusive() -> None:
            async with runtime.hospital_exclusive_resource_slots(store, "fetch", 3):
                second_entered.set()

        second_task = asyncio.create_task(second_exclusive())
        await asyncio.sleep(0.05)
        assert not second_entered.is_set()
        release_exclusive.set()
        await asyncio.wait_for(exclusive_task, timeout=2)
        await asyncio.wait_for(second_task, timeout=2)
        assert second_entered.is_set()
    finally:
        release_exclusive.set()
        if not exclusive_task.done():
            exclusive_task.cancel()
        await asyncio.gather(exclusive_task, return_exceptions=True)

    blocker = store.named_lock("hospital-price", "fetch-slot-001")
    blocker.acquire()
    waiting_task = asyncio.create_task(runtime.hospital_exclusive_resource_slots(store, "fetch", 2).__aenter__())
    try:
        await asyncio.sleep(0.15)
        waiting_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(waiting_task, timeout=2)
    finally:
        blocker.release()
    reacquired = store.named_lock("hospital-price", "fetch-slot-000")
    assert reacquired.try_acquire() is reacquired
    reacquired.release()


def _install_escalation_pipeline_stubs(
    orchestrator: Any,
    monkeypatch: pytest.MonkeyPatch,
    *,
    oversized_url: str,
    observed_budgets: list[tuple[str, int | None, bool, int]],
    counters_by_name: dict[str, int],
) -> None:
    @contextlib.asynccontextmanager
    async def tracked_exclusive_slots(slot_store: Any, resource: str, slot_count: int):
        async with runtime.hospital_exclusive_resource_slots(slot_store, resource, slot_count):
            counters_by_name["exclusive_slots"] += 1
            try:
                yield
            finally:
                counters_by_name["exclusive_slots"] -= 1

    async def fake_download_source(job: Any, source_store: Any, _max_bytes: int, **_kwargs: Any) -> _DownloadedSource:
        url, attempts = job
        uncompressed_max, require_exclusive = acquisition._UNCOMPRESSED_DOWNLOAD_BUDGET.get()
        observed_budgets.append((url, uncompressed_max, require_exclusive, counters_by_name["exclusive_slots"]))
        if url == oversized_url and require_exclusive:
            return _DownloadedSource(
                url, None, attempts, "escalation", "needs all slots", exclusive_fetch_required=True
            )
        payload_bytes = 250 if url == oversized_url else 50
        raw_path = Path(source_store.root) / "raw" / "source.csv"
        raw_path.parent.mkdir(parents=True, exist_ok=True)
        raw_path.write_bytes(b"x" * payload_bytes)
        counters_by_name["active_raw"] += payload_bytes
        counters_by_name["peak_raw"] = max(counters_by_name["peak_raw"], counters_by_name["active_raw"])
        assert counters_by_name["active_raw"] <= 300
        raw = SimpleNamespace(
            raw_sha256=hashlib.sha256(url.encode()).hexdigest(), raw_path=str(raw_path), byte_count=payload_bytes
        )
        return _DownloadedSource(url, raw, attempts)

    async def fake_cleanup(_cleanup_store: Any, raw: Any) -> None:
        counters_by_name["active_raw"] -= raw.byte_count
        Path(raw.raw_path).unlink(missing_ok=True)

    monkeypatch.setattr(orchestrator, "download_source", fake_download_source)
    monkeypatch.setattr(
        orchestrator, "hospital_uncompressed_download_budget", acquisition.hospital_uncompressed_download_budget
    )
    monkeypatch.setattr(orchestrator, "_hospital_exclusive_resource_slots", tracked_exclusive_slots)
    monkeypatch.setattr(orchestrator, "_cleanup_transient_source", fake_cleanup)
    monkeypatch.setattr(orchestrator, "_ensure_content", AsyncMock(return_value="v1"))
    monkeypatch.setattr(orchestrator, "has_existing_version", AsyncMock(return_value=False))
    monkeypatch.setattr(orchestrator, "_publish_download", AsyncMock(return_value=(1, 0, 0, 0)))
    monkeypatch.setattr(orchestrator, "_require_disk_capacity", lambda *_args: None)
    monkeypatch.setattr(orchestrator, "_progress", lambda *_args: None)


@pytest.mark.asyncio
async def test_stream_sources_escalates_oversized_uncompressed_job_into_exclusive_slots(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Release the single fetch slot and hold all fetch slots exclusively for >max_raw uncompressed sources."""

    orchestrator = _orchestrator_module()
    normal_url = "https://normal.example/small.csv"
    oversized_url = "https://large-hospital.example/large.csv"
    attempts_by_url = {
        normal_url: [_Attempt("a-small", "h-small", "Small", normal_url, 0)],
        oversized_url: [_Attempt("a-large", "h-large", "Large", oversized_url, 0)],
    }
    observed_budgets: list[tuple[str, int | None, bool, int]] = []
    counters_by_name = {"active_raw": 0, "peak_raw": 0, "exclusive_slots": 0}
    _install_escalation_pipeline_stubs(
        orchestrator,
        monkeypatch,
        oversized_url=oversized_url,
        observed_budgets=observed_budgets,
        counters_by_name=counters_by_name,
    )

    metrics = await orchestrator._stream_sources(
        {},
        {},
        _ArtifactStore(tmp_path),
        attempts_by_url,
        (2, 1, 3, 1),
        (None, 0, 2),
        ("hospital-prices:test", 100, 300, 100, 1),
    )

    assert metrics["published"] == 2
    assert metrics["failed"] == 0
    assert counters_by_name["peak_raw"] <= 300
    assert (oversized_url, 300, True, 0) in observed_budgets
    assert (oversized_url, 300, False, 1) in observed_budgets


@pytest.mark.asyncio
async def test_download_source_marks_exclusive_fetch_required_without_ua_retries(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Propagate uncompressed slot escalation immediately without retrying user agents or proxy."""

    url = "https://hospital.example/large.csv"
    attempt = acquisition.Attempt("a1", "h1", "Hospital", url, 0)
    calls: list[tuple[str, int | None, bool]] = []

    async def fake_raw_download(target_url: str, **_kwargs: Any) -> Any:
        policy = transport.active_hospital_download_policy()
        assert policy is not None
        calls.append((target_url, policy.uncompressed_max_bytes, policy.require_exclusive_above_max_bytes))
        raise UncompressedDownloadEscalationRequired(target_url, byte_count=300)

    monkeypatch.setattr(acquisition, "download_raw_artifact", fake_raw_download)
    with acquisition.hospital_uncompressed_download_budget(512, require_exclusive_above_max_bytes=True):
        result = await acquisition.download_source((url, (attempt,)), PTG2ArtifactStore(tmp_path), 128)

    assert result.raw is None
    assert result.exclusive_fetch_required is True
    assert result.url == url
    assert calls == [(url, 512, True)]

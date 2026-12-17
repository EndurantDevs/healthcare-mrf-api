# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Focused tests for hospital-price TLS, retry, locator, and host-fair scheduling."""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import hashlib
import socket
import ssl
import threading
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import aiohttp
import pytest
from curl_cffi import CurlECode, CurlHttpVersion, CurlOpt
from curl_cffi.requests.exceptions import RequestException
from multidict import CIMultiDict, CIMultiDictProxy
from yarl import URL

from process import hospital_price_pipeline as pipeline
from process import hospital_price_runtime as runtime
from process import hospital_price_source_download as hospital_download
from process import hospital_price_tls as hospital_tls
from process import hospital_price_transport as hospital_transport
from process.ptg_parts import source_download
from process.ptg_parts.domain import PTG2HeadMetadata
from process.url_security import UnsafeUrlError


def _http_error(
    status: int,
    *,
    headers: dict[str, str] | None = None,
    url: str = "https://hospital.example/mrf.json",
) -> aiohttp.ClientResponseError:
    info = aiohttp.RequestInfo(
        url=URL(url),
        method="GET",
        headers=CIMultiDictProxy(CIMultiDict()),
        real_url=URL(url),
    )
    return aiohttp.ClientResponseError(
        request_info=info,
        history=(),
        status=status,
        message=f"HTTP {status}",
        headers=CIMultiDictProxy(CIMultiDict(headers or {})),
    )


def _cert_error(verify_code: int) -> aiohttp.ClientConnectorCertificateError:
    ssl_exc = ssl.SSLCertVerificationError(verify_code, "certificate verify failed")
    ssl_exc.verify_code = verify_code
    key = SimpleNamespace(host="vanity.example", port=443, ssl=True)
    return aiohttp.ClientConnectorCertificateError(key, ssl_exc)


def _install_probe_status(monkeypatch: pytest.MonkeyPatch, status_code: int) -> None:
    @contextlib.asynccontextmanager
    async def _session(*_args: Any, **_kwargs: Any):
        yield object()

    @contextlib.asynccontextmanager
    async def _request(*_args: Any, **_kwargs: Any):
        class _Resp:
            status = status_code
            url = URL("https://hospital.example/mrf.json")
            headers: dict[str, str] = {}

            def raise_for_status(self) -> None:
                raise _http_error(status_code)

        yield _Resp()

    monkeypatch.setattr(source_download, "_download_session_for_transport", _session)
    monkeypatch.setattr(source_download, "_validated_request", _request)


def _failed_download_operations(
    slot_state_by_key: dict[str, bool],
    slot_released: asyncio.Event,
) -> SimpleNamespace:
    @contextlib.asynccontextmanager
    async def resource_slot(_store: Any):
        slot_state_by_key["held"] = True
        try:
            yield
        finally:
            slot_state_by_key["held"] = False
            slot_released.set()

    @contextlib.contextmanager
    def lease_context(*, owner: str, store: Any):
        yield object()

    @contextlib.asynccontextmanager
    async def disk_write(_store: Any, _free: int):
        yield

    @contextlib.contextmanager
    def artifact_cleanup():
        with contextlib.ExitStack() as stack:
            yield stack

    async def download_fail(job: Any, _store: Any, _max_bytes: int, **_kwargs: Any) -> Any:
        return SimpleNamespace(
            url=job[0],
            raw=None,
            attempts=job[1],
            error_code="clientresponse",
            error_detail="404",
            auth_refresh_required=False,
        )

    async def guard_lease(_lease: Any, coro: Any) -> Any:
        return await coro

    return SimpleNamespace(
        source_prefix="hospital-test-",
        store_factory=source_download.PTG2ArtifactStore,
        artifact_lease_context=lease_context,
        guard_artifact_lease=guard_lease,
        resource_slot=resource_slot,
        disk_write=disk_write,
        account_artifact=lambda *_args: contextlib.nullcontext(),
        artifact_cleanup=artifact_cleanup,
        download_source=download_fail,
        refreshed_source_job=AsyncMock(return_value=None),
    )


def test_godaddy_r1_context_disables_partial_chain_and_verifies_der_digest() -> None:
    """Bundled GoDaddy cross-certificate keeps strict chain termination to trusted G2."""

    default_ctx = hospital_tls.hospital_default_ssl_context()
    godaddy_ctx = hospital_tls.hospital_godaddy_r1_ssl_context()

    assert default_ctx is not godaddy_ctx
    assert default_ctx.verify_mode == ssl.CERT_REQUIRED
    assert godaddy_ctx.verify_mode == ssl.CERT_REQUIRED
    assert godaddy_ctx.check_hostname is True
    assert not (godaddy_ctx.verify_flags & ssl.VERIFY_X509_PARTIAL_CHAIN)
    assert hospital_tls.hospital_ssl_context_for_url("https://apps.para-hcfs.com/Reports.aspx") is godaddy_ctx
    assert hospital_tls.hospital_ssl_context_for_url("https://other.hospital.example/mrf.json") is default_ctx

    pem = hospital_tls._CROSS_CERT_PATH.read_text(encoding="ascii")
    der_sha256 = hashlib.sha256(ssl.PEM_cert_to_DER_cert(pem)).hexdigest().upper()
    assert der_sha256 == hospital_tls.GODADDY_R1_G2_CROSS_CERT_SHA256
    for cert_path, expected_sha256, _label in hospital_tls._BRIDGE_CERT_SPECS:
        bridge_der = ssl.PEM_cert_to_DER_cert(cert_path.read_text(encoding="ascii"))
        assert hashlib.sha256(bridge_der).hexdigest().upper() == expected_sha256


@pytest.mark.asyncio
async def test_hospital_ssl_resolves_per_hop_and_falls_back_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Resolve hospital SSL per redirect hop, ignore ssl=False, and retry missing issuer once."""

    monkeypatch.setenv(source_download.INCOMPLETE_TLS_CHAIN_HOSTS_ENV, "legacy.example")
    monkeypatch.setattr(source_download, "assert_safe_url", AsyncMock(return_value=None))
    seen_calls: list[tuple[str, Any]] = []

    class _Response:
        def __init__(self, status: int, url: str, location: str | None = None) -> None:
            self.status = status
            self.url = URL(url)
            self.headers = {"Location": location} if location else {}

        def release(self) -> None:
            return None

    class _Session:
        async def request(self, _method: str, url: Any, **kwargs: Any) -> Any:
            seen_calls.append((str(url), kwargs.get("ssl")))
            if str(url) == "https://apps.para-hcfs.com/start":
                return _Response(302, str(url), "https://legacy.example/final")
            if str(url) == "https://vanity.example/mrf" and len(seen_calls) == 1:
                raise _cert_error(19)
            return _Response(200, str(url))

    policy = hospital_transport.build_hospital_download_policy(has_proxy_fallback=False, is_locator=False)
    with hospital_transport.hospital_download_policy_context(policy):
        response = await source_download._open_validated_request(
            _Session(),
            "GET",
            "https://apps.para-hcfs.com/start",
            force_tls_verification=True,
        )
        assert response.status == 200
        assert seen_calls == [
            ("https://apps.para-hcfs.com/start", hospital_tls.hospital_godaddy_r1_ssl_context()),
            ("https://legacy.example/final", hospital_tls.hospital_default_ssl_context()),
        ]
        seen_calls.clear()
        vanity_response = await source_download._open_validated_request(_Session(), "GET", "https://vanity.example/mrf")
        assert vanity_response.status == 200
        assert seen_calls == [
            ("https://vanity.example/mrf", hospital_tls.hospital_default_ssl_context()),
            ("https://vanity.example/mrf", hospital_tls.hospital_godaddy_r1_ssl_context()),
        ]


def test_hospital_download_policy_classifies_fail_fast_and_retryable_errors() -> None:
    """Fail fast on permanent HTTP/TLS/DNS/challenge errors and bound transient retries."""

    policy = hospital_transport.build_hospital_download_policy(has_proxy_fallback=False, is_locator=False)
    proxy_policy = hospital_transport.build_hospital_download_policy(has_proxy_fallback=True, is_locator=False)

    assert proxy_policy.connect_timeout_seconds == 5.0
    assert proxy_policy.max_retries == 1
    assert proxy_policy.retry_delay_seconds(asyncio.TimeoutError(), 0) is None
    assert proxy_policy.retry_delay_seconds(_http_error(503), 0) == 1.5
    assert proxy_policy.retry_delay_seconds(_http_error(429, headers={"Retry-After": "3"}), 0) == 3.0

    permanent_dns = aiohttp.ClientConnectorDNSError(
        SimpleNamespace(host="missing.example", port=443, ssl=True),
        socket.gaierror(socket.EAI_NONAME, "name not resolved"),
    )
    for terminal_error in (
        UnsafeUrlError("private"),
        _cert_error(19),
        permanent_dns,
        _http_error(400),
        _http_error(401),
        _http_error(403),
        _http_error(404),
        _http_error(410),
        _http_error(451),
        _http_error(403, headers={"cf-mitigated": "challenge"}),
        _http_error(429, headers={"x-vercel-mitigated": "challenge"}),
        _http_error(429, headers={"Retry-After": "120"}),
        RequestException("bad cert", code=CurlECode.PEER_FAILED_VERIFICATION),
    ):
        assert policy.retry_delay_seconds(terminal_error, 0) is None

    assert policy.retry_delay_seconds(_http_error(503), 0) == 1.5
    assert policy.retry_delay_seconds(_http_error(503), 1) is None
    assert policy.retry_delay_seconds(_http_error(429, headers={"Retry-After": "12"}), 0) == 10.0
    assert policy.retry_delay_seconds(_http_error(429, headers={"Retry-After": "3"}), 0) == 3.0
    assert policy.retry_delay_seconds(asyncio.TimeoutError(), 0) == 1.5
    assert policy.retry_delay_seconds(RequestException("timeout", code=CurlECode.OPERATION_TIMEDOUT), 0) == 1.5


@pytest.mark.asyncio
async def test_single_get_and_403_compat_do_not_multiply_retries(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Avoid 3x5=15 GET multiplication on 403s and stop immediately on challenges."""

    seen_user_agents: list[str | None] = []
    sleeps: list[float] = []

    async def fake_sleep(seconds: float) -> None:
        sleeps.append(seconds)

    async def fail_403(*, user_agent: str | None = None, **_kwargs: Any) -> None:
        seen_user_agents.append(user_agent)
        raise _http_error(403)

    monkeypatch.setattr(source_download.asyncio, "sleep", fake_sleep)
    monkeypatch.setattr(source_download, "_run_single_get_attempt", fail_403)

    async def direct_download(url: str, **kwargs: Any) -> Any:
        return await source_download._download_raw_artifact_single_get(
            url=url,
            path=tmp_path / "mrf.json",
            head=source_download.PTG2HeadMetadata(url=url, supports_head=False),
            max_bytes=1024,
            started_at=0.0,
            allow_resume=False,
            user_agent=kwargs.get("user_agent"),
        )

    with pytest.raises(aiohttp.ClientResponseError):
        await hospital_download.download_hospital_source(
            direct_download, "https://hospital.example/mrf.json", SimpleNamespace(), 1024, "Mozilla/5.0"
        )
    assert len(seen_user_agents) == 3
    assert sleeps == []

    seen_user_agents.clear()

    async def fail_challenge(*, user_agent: str | None = None, **_kwargs: Any) -> None:
        seen_user_agents.append(user_agent)
        raise _http_error(403, headers={"cf-mitigated": "challenge"})

    monkeypatch.setattr(source_download, "_run_single_get_attempt", fail_challenge)
    with pytest.raises(aiohttp.ClientResponseError):
        await hospital_download.download_hospital_source(
            direct_download, "https://hospital.example/mrf.json", SimpleNamespace(), 1024, "Mozilla/5.0"
        )
    assert len(seen_user_agents) == 1
    assert sleeps == []


@pytest.mark.asyncio
async def test_hospital_head_skip_and_range_probe_status_handling(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Skip locator HEAD, re-raise terminal probe errors, and keep 416 fallback."""

    head_mock = AsyncMock()
    monkeypatch.setattr(source_download, "fetch_head_metadata", head_mock)
    locator_policy = hospital_transport.build_hospital_download_policy(has_proxy_fallback=False, is_locator=True)
    head = await source_download._download_head_metadata(
        "https://hospital.example/cms-hpt.txt",
        source_download._DownloadTransport(policy=locator_policy),
        exact_get_evidence=True,
        max_bytes=1_000_000,
    )
    assert head.supports_head is False
    head_mock.assert_not_awaited()

    monkeypatch.setattr(source_download, "assert_safe_url", AsyncMock(return_value=None))
    mrf_policy = hospital_transport.build_hospital_download_policy(has_proxy_fallback=False, is_locator=False)
    with hospital_transport.hospital_download_policy_context(mrf_policy):
        for fallback_status in (416, 429, 503):
            _install_probe_status(monkeypatch, fallback_status)
            assert await source_download._probe_http_range_support("https://hospital.example/mrf.json") == (
                False,
                None,
                None,
                None,
            )
        _install_probe_status(monkeypatch, 404)
        with pytest.raises(aiohttp.ClientResponseError) as exc_info:
            await source_download._probe_http_range_support("https://hospital.example/mrf.json")
        assert exc_info.value.status == 404
        assert getattr(exc_info.value, "_ptg2_response_body_started", None) is False


@pytest.mark.asyncio
async def test_locator_concurrency_and_host_fair_queue_prevent_starvation(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Decouple locator slots and interleave hosts while capping per-host downloads."""

    monkeypatch.delenv(runtime.HOSPITAL_PRICE_LOCATOR_CONCURRENCY_ENV, raising=False)
    assert runtime.configured_locator_concurrency() == 16
    monkeypatch.setenv(runtime.HOSPITAL_PRICE_LOCATOR_CONCURRENCY_ENV, "64")
    assert runtime.configured_locator_concurrency() == 32

    store = source_download.PTG2ArtifactStore(tmp_path)
    async with runtime.hospital_resource_slot(store, "locator", 2):
        assert store.root == tmp_path

    ordered = pipeline.ordered_source_jobs(
        {
            "https://slow.example/1": ["s1"],
            "https://slow.example/2": ["s2"],
            "https://fast.example/1": ["f1"],
            "https://signed.example/1?sig=a": ["e1"],
            "https://signed.example/2?sig=b": ["e2"],
            "https://other.example/1?sig=c": ["e3"],
        }
    )
    assert [url for url, _attempts in ordered] == [
        "https://signed.example/1?sig=a",
        "https://other.example/1?sig=c",
        "https://signed.example/2?sig=b",
        "https://slow.example/1",
        "https://fast.example/1",
        "https://slow.example/2",
    ]

    queue = pipeline._HostFairSourceQueue(
        {
            "https://slow.example/1": ["a1"],
            "https://slow.example/2": ["a2"],
            "https://slow.example/3": ["a3"],
            "https://fast.example/1": ["b1"],
        },
        max_per_host=2,
    )
    job1, job2, job3 = await queue.get(), await queue.get(), await queue.get()
    assert job1 is not None and job2 is not None and job3 is not None
    assert [job1[0], job2[0], job3[0]] == [
        "https://slow.example/1",
        "https://fast.example/1",
        "https://slow.example/2",
    ]
    blocked_get = asyncio.create_task(queue.get())
    await asyncio.sleep(0.02)
    assert not blocked_get.done()
    queue.release("slow.example")
    job4 = await asyncio.wait_for(blocked_get, timeout=1)
    assert job4 is not None and job4[0] == "https://slow.example/3"
    assert await queue.get() is None


@pytest.mark.asyncio
async def test_failed_download_releases_fetch_slot_before_loader_ack(
    tmp_path: Path,
) -> None:
    """Release multi-GB fetch slots immediately when a download fails with raw=None."""

    slot_state_by_key = {"held": False}
    slot_released = asyncio.Event()
    source_jobs = pipeline._HostFairSourceQueue({"https://dead.example/mrf.json": ["a1"]})
    downloads: asyncio.Queue[Any] = asyncio.Queue(maxsize=4)
    store = source_download.PTG2ArtifactStore(tmp_path)
    operations = _failed_download_operations(slot_state_by_key, slot_released)

    worker = asyncio.create_task(
        pipeline.download_worker(source_jobs, downloads, store, "hospital-prices:test", 1024, 1, operations)
    )
    await asyncio.wait_for(worker, timeout=1)
    assert slot_released.is_set()
    assert not slot_state_by_key["held"]
    downloaded, acknowledgement = downloads.get_nowait()
    assert downloaded.raw is None
    assert not acknowledgement.done()
    acknowledgement.set_result(None)


def test_curl_request_options_honor_hospital_policy_connect_timeout() -> None:
    """Use hospital policy connect timeout on curl transports while keeping PTG2 defaults."""

    default_options = source_download._curl_request_option_map(None, "Agent/1.0")
    assert default_options["timeout"] == (
        source_download._BROWSER_CONNECT_TIMEOUT_SECONDS,
        source_download._BROWSER_READ_TIMEOUT_SECONDS,
    )

    proxy_policy = hospital_transport.build_hospital_download_policy(has_proxy_fallback=False, is_locator=False)
    hospital_options = source_download._curl_request_option_map(None, "Agent/1.0", proxy_policy)
    assert hospital_options["timeout"] == (10.0, source_download._BROWSER_READ_TIMEOUT_SECONDS)

    fast_policy = hospital_transport.build_hospital_download_policy(has_proxy_fallback=True, is_locator=True)
    fast_options = source_download._curl_request_option_map("chrome136", None, fast_policy)
    assert fast_options["timeout"] == (5.0, source_download._BROWSER_READ_TIMEOUT_SECONDS)


class _RecordingBrowserResponse:
    def __init__(self, body: bytes) -> None:
        self.status_code = 200
        self.url = "https://hospital.example/mrf.json"
        self.redirect_count = 0
        self.primary_ip = "8.8.8.8"
        self.primary_port = 443
        self.http_version = CurlHttpVersion.V2_0
        self.headers = {"Content-Length": str(len(body)), "Content-Type": "application/json"}
        self._body = body

    async def aiter_content(self, chunk_size: int | None = None):
        assert chunk_size is None
        yield self._body


class _RecordingBrowserSession:
    def __init__(
        self,
        *,
        curl_options: dict[Any, Any],
        captured_calls: list[tuple[dict[Any, Any], dict[str, Any]]],
        body: bytes,
    ) -> None:
        self._curl_options = dict(curl_options)
        self._captured_calls = captured_calls
        self._body = body

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_args: object) -> None:
        return None

    @contextlib.asynccontextmanager
    async def stream(self, _method: str, _url: str, **kwargs: Any):
        self._captured_calls.append((self._curl_options, dict(kwargs)))
        yield _RecordingBrowserResponse(self._body)


@pytest.mark.asyncio
async def test_browser_download_path_applies_active_hospital_policy_timeouts(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Wire active hospital connect timeout and full low-speed read timeout into browser downloads."""

    captured_calls: list[tuple[dict[Any, Any], dict[str, Any]]] = []
    body = b'{"hospital_name":"Test"}'

    async def fake_resolve(_url: str) -> tuple[str, int, tuple[str, ...]]:
        return "hospital.example", 443, ("8.8.8.8",)

    monkeypatch.setattr(
        source_download,
        "AsyncSession",
        lambda *, curl_options: _RecordingBrowserSession(
            curl_options=curl_options,
            captured_calls=captured_calls,
            body=body,
        ),
    )
    monkeypatch.setattr(source_download, "resolve_safe_url", fake_resolve)

    url = "https://hospital.example/mrf.json"
    distinctive_policy = dataclasses.replace(
        hospital_transport.build_hospital_download_policy(has_proxy_fallback=False, is_locator=False),
        connect_timeout_seconds=7.5,
    )
    with hospital_transport.hospital_download_policy_context(distinctive_policy):
        await source_download._download_raw_artifact_browser_once(
            url=url,
            path=tmp_path / "hospital.json.part",
            head=PTG2HeadMetadata(url=url),
            max_bytes=1024,
            started_at=0.0,
            browser_profile="chrome136",
        )
    await source_download._download_raw_artifact_browser_once(
        url=url,
        path=tmp_path / "default.json.part",
        head=PTG2HeadMetadata(url=url),
        max_bytes=1024,
        started_at=0.0,
        browser_profile="chrome136",
    )

    policy_curl_options, policy_stream_kwargs = captured_calls[0]
    assert policy_stream_kwargs["timeout"] == (7.5, source_download._BROWSER_READ_TIMEOUT_SECONDS)
    assert policy_curl_options[CurlOpt.LOW_SPEED_LIMIT] == 1
    assert policy_curl_options[CurlOpt.LOW_SPEED_TIME] == source_download._BROWSER_STREAM_LOW_SPEED_TIMEOUT_SECONDS

    default_curl_options, default_stream_kwargs = captured_calls[1]
    assert default_stream_kwargs["timeout"] == (
        source_download._BROWSER_CONNECT_TIMEOUT_SECONDS,
        source_download._BROWSER_READ_TIMEOUT_SECONDS,
    )
    assert CurlOpt.LOW_SPEED_TIME not in default_curl_options


@pytest.mark.asyncio
async def test_hospital_policy_bounds_stalled_response_headers_and_releases_cleanly(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Abort stalled pre-header responses at header_timeout_seconds without leaking connections."""

    monkeypatch.setattr(source_download, "assert_safe_url", AsyncMock(return_value=None))
    cancelled_events: list[bool] = []
    released_responses: list[bool] = []

    class _SlowHeaderSession:
        async def request(self, *_args: Any, **_kwargs: Any):
            try:
                await asyncio.sleep(5)
            except asyncio.CancelledError:
                cancelled_events.append(True)
                raise

    fast_header_policy = dataclasses.replace(
        hospital_transport.build_hospital_download_policy(has_proxy_fallback=False, is_locator=False),
        header_timeout_seconds=0.05,
        read_timeout_seconds=120.0,
    )
    with hospital_transport.hospital_download_policy_context(fast_header_policy):
        with pytest.raises(TimeoutError):
            await source_download._open_validated_request(
                _SlowHeaderSession(),
                "GET",
                "https://stalled.example/mrf.csv",
            )
    assert cancelled_events == [True]

    class _LateResponse:
        def release(self) -> None:
            released_responses.append(True)

    ready_event = asyncio.Event()

    async def _uninterruptible_open():
        try:
            await asyncio.sleep(5)
        except asyncio.CancelledError:
            ready_event.set()
            return _LateResponse()

    with pytest.raises(TimeoutError):
        await hospital_transport.await_response_headers(_uninterruptible_open(), 0.02)
    assert ready_event.is_set()
    assert released_responses == [True]


@pytest.mark.asyncio
async def test_hospital_policy_bounds_stalled_dns_resolution(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Bound DNS lookup stalls under hospital policy connect_timeout_seconds."""

    async def hanging_safe(_url: str) -> None:
        await asyncio.sleep(5)

    async def hanging_resolve(_url: str) -> tuple[str, int, tuple[str, ...]]:
        await asyncio.sleep(5)
        return "stalled.example", 443, ("8.8.8.8",)

    monkeypatch.setattr(source_download, "assert_safe_url", hanging_safe)
    monkeypatch.setattr(source_download, "resolve_safe_url", hanging_resolve)
    fast_dns_policy = dataclasses.replace(
        hospital_transport.build_hospital_download_policy(has_proxy_fallback=False, is_locator=False),
        connect_timeout_seconds=0.04,
    )
    url = "https://stalled-dns.example/mrf.json"

    with hospital_transport.hospital_download_policy_context(fast_dns_policy):
        with pytest.raises(TimeoutError):
            await source_download.fetch_head_metadata(url)
        with pytest.raises(TimeoutError):
            await source_download._probe_http_range_support(url)
        with pytest.raises(TimeoutError):
            await source_download._download_raw_artifact_browser_once(
                url=url,
                path=tmp_path / "dns.part",
                head=PTG2HeadMetadata(url=url),
                max_bytes=1024,
                started_at=0.0,
                browser_profile="chrome136",
            )


@pytest.mark.asyncio
async def test_resume_and_reuse_hashing_run_off_event_loop_thread(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Offload partial-resume and artifact-reuse SHA-256 hashing onto worker threads."""

    loop_thread_id = threading.get_ident()
    observed_thread_ids: list[int] = []
    real_state = source_download._single_get_download_state
    real_reuse = source_download._try_reuse_raw_artifact

    def spy_state(path: Path, head: PTG2HeadMetadata):
        observed_thread_ids.append(threading.get_ident())
        return real_state(path, head)

    def spy_reuse(url: str, **kwargs: Any):
        observed_thread_ids.append(threading.get_ident())
        return real_reuse(url, **kwargs)

    async def fake_single_get_attempt(*, state: Any, **_kwargs: Any) -> None:
        state.path.write_bytes(b"{}")
        state.digest.update(b"{}")
        state.byte_count = 2
        state.response_status = 200

    monkeypatch.setattr(source_download, "_single_get_download_state", spy_state)
    monkeypatch.setattr(source_download, "_run_single_get_attempt", fake_single_get_attempt)
    url = "https://hospital.example/mrf.json"
    await source_download._download_raw_artifact_single_get(
        url=url,
        path=tmp_path / "resume.part",
        head=PTG2HeadMetadata(url=url),
        max_bytes=1024,
        started_at=0.0,
    )

    monkeypatch.setattr(source_download, "_try_reuse_raw_artifact", spy_reuse)
    monkeypatch.setattr(
        source_download,
        "_download_head_metadata",
        AsyncMock(return_value=PTG2HeadMetadata(url=url, status=200, supports_head=True)),
    )
    monkeypatch.setattr(
        source_download,
        "_execute_locked_raw_download",
        AsyncMock(return_value=SimpleNamespace(raw_path=str(tmp_path / "x"))),
    )
    await source_download._download_raw_artifact_locked(
        url,
        store=source_download.PTG2ArtifactStore(tmp_path),
        canonical_url=url,
        reuse_raw_artifacts=True,
        max_bytes=1024,
        keep_partial_artifacts=False,
    )

    assert len(observed_thread_ids) == 2
    assert all(thread_id != loop_thread_id for thread_id in observed_thread_ids)


@pytest.mark.asyncio
async def test_open_validated_request_releases_response_when_final_url_check_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Release an open response if final URL validation times out or raises."""

    released_responses: list[bool] = []
    checked_urls: list[str] = []

    class _OpenResponse:
        status = 200
        url = "https://hospital.example/mrf.json"
        headers: dict[str, str] = {}

        def release(self) -> None:
            released_responses.append(True)

    class _ImmediateSession:
        async def request(self, *_args: Any, **_kwargs: Any):
            return _OpenResponse()

    async def fail_on_second_check(url: str) -> None:
        checked_urls.append(url)
        if len(checked_urls) == 2:
            await asyncio.sleep(5)

    monkeypatch.setattr(source_download, "assert_safe_url", fail_on_second_check)
    fast_policy = dataclasses.replace(
        hospital_transport.build_hospital_download_policy(has_proxy_fallback=False, is_locator=False),
        connect_timeout_seconds=0.04,
    )
    with hospital_transport.hospital_download_policy_context(fast_policy):
        with pytest.raises(TimeoutError):
            await source_download._open_validated_request(
                _ImmediateSession(),
                "GET",
                "https://hospital.example/mrf.json",
            )
    assert released_responses == [True]

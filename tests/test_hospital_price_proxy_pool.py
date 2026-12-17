# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Tests for hospital price proxy-pool rotation, HTTPS proxies, redirects, and 429 throttling."""

from __future__ import annotations

import asyncio
import json
import traceback
from types import SimpleNamespace

import aiohttp
import pytest
from curl_cffi import CurlHttpVersion, CurlOpt

from api import control_workers
from process import hospital_price_proxy_pool, hospital_price_source_download
from process.ptg_parts import source_download
from process.url_security import UnsafeUrlError


def test_validated_http_proxy_url_supports_https_and_percent_encoded_pool_credentials():
    pool_proxy = "https://pool-user:tok%2Ben%3D1@proxy-1.example:10001"
    assert source_download.validated_http_proxy_url(pool_proxy, allow_https=True) == pool_proxy

    curl_options = source_download._curl_transport_option_map(
        "hospital.example",
        443,
        ("93.184.216.34",),
        None,
        pool_proxy,
    )
    assert curl_options[CurlOpt.PROXY] == "https://proxy-1.example:10001"
    assert curl_options[CurlOpt.PROXYUSERNAME] == "pool-user"
    assert curl_options[CurlOpt.PROXYPASSWORD] == "tok+en=1"

    aiohttp_kwargs = source_download._proxy_request_kwargs(pool_proxy)
    assert aiohttp_kwargs["proxy"] == "https://proxy-1.example:10001"
    assert aiohttp_kwargs["proxy_auth"].login == "pool-user"
    assert aiohttp_kwargs["proxy_auth"].password == "tok+en=1"

    with pytest.raises(RuntimeError, match="must be an authenticated HTTP URL"):
        source_download.validated_http_proxy_url(pool_proxy, allow_https=False)


def test_configured_proxy_pool_validates_and_never_leaks_credentials(monkeypatch):
    valid_pool_map = {
        "version": 1,
        "proxies": [
            {"id": "egress-1", "url": "https://pool-user:tok%2B1@proxy-1.example:10001"},
            {"id": "egress-2", "url": "https://pool-user:tok%2B2@proxy-2.example:10002"},
        ],
    }
    monkeypatch.setenv("HLTHPRT_HTTP_PROXY_POOL_JSON", json.dumps(valid_pool_map))
    assert hospital_price_proxy_pool.configured_proxy_pool() == (
        "https://pool-user:tok%2B1@proxy-1.example:10001",
        "https://pool-user:tok%2B2@proxy-2.example:10002",
    )

    secret_marker = "do-not-expose-me"
    bad_pool_map = {
        "proxies": [{"id": "egress-bad", "url": f"https://pool-user:{secret_marker}@proxy.example:badport"}]
    }
    monkeypatch.setenv("HLTHPRT_HTTP_PROXY_POOL_JSON", json.dumps(bad_pool_map))
    with pytest.raises(RuntimeError) as failure:
        hospital_price_proxy_pool.configured_proxy_pool()
    assert secret_marker not in str(failure.value)
    assert secret_marker not in "".join(traceback.format_exception(failure.value))


def test_configured_proxy_pool_rejects_malformed_or_empty_payload(monkeypatch):
    monkeypatch.setenv("HLTHPRT_HTTP_PROXY_POOL_JSON", "{not-json")
    with pytest.raises(RuntimeError, match="JSON is invalid"):
        hospital_price_proxy_pool.configured_proxy_pool()

    monkeypatch.setenv("HLTHPRT_HTTP_PROXY_POOL_JSON", json.dumps({"proxies": []}))
    with pytest.raises(RuntimeError, match="at least one proxy"):
        hospital_price_proxy_pool.configured_proxy_pool()


class _FakeStreamResponse:
    def __init__(
        self,
        *,
        url: str,
        status_code: int = 200,
        headers: dict[str, str] | None = None,
        chunks: tuple[bytes, ...] = (b"ok",),
    ) -> None:
        self.url = url
        self.status_code = status_code
        self.headers = headers or {}
        self._chunks = chunks
        self.redirect_count = 0
        self.primary_ip = "93.184.216.34"
        self.primary_port = 443
        self.http_version = CurlHttpVersion.V2_0
        self.quit_now = asyncio.Event()
        self.astream_task = None

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_args):
        return False

    async def aiter_content(self):
        for chunk in self._chunks:
            yield chunk


@pytest.mark.asyncio
async def test_browser_download_follows_hop_validated_https_redirects(tmp_path, monkeypatch):
    initial_url = "https://www.hospital.example/cms-hpt.txt"
    final_url = "https://cdn.hospital.example/cms-hpt.txt"
    resolved_urls: list[str] = []
    responses_by_url = {
        initial_url: _FakeStreamResponse(
            url=initial_url,
            status_code=301,
            headers={"Location": final_url},
            chunks=(),
        ),
        final_url: _FakeStreamResponse(
            url=final_url,
            status_code=200,
            headers={"Content-Length": "4"},
            chunks=(b"data",),
        ),
    }

    async def fake_resolve(target_url: str, _policy=None):
        resolved_urls.append(target_url)
        return ("hospital.example", 443, ("93.184.216.34",))

    class _FakeSession:
        def __init__(self, **session_kwargs):
            self.session_kwargs = session_kwargs

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return False

        def stream(self, _method: str, target_url: str, **_kwargs):
            return responses_by_url[target_url]

    monkeypatch.setattr(source_download, "_resolve_safe_url_for_policy", fake_resolve)
    monkeypatch.setattr(source_download, "AsyncSession", _FakeSession)

    artifact_path = tmp_path / "redirect.part"
    with source_download._browser_redirect_context(True):
        download_tuple = await source_download._download_raw_artifact_browser_once(
            url=initial_url,
            path=artifact_path,
            head=source_download.PTG2HeadMetadata(url=initial_url),
            max_bytes=1024,
            started_at=0.0,
            browser_profile="chrome136",
            proxy_url="https://pool-user:tok%2B1@proxy-1.example:10001",
        )
    assert resolved_urls == [initial_url, final_url]
    assert download_tuple[1] == 4
    assert download_tuple[5] == final_url
    assert artifact_path.read_bytes() == b"data"


@pytest.mark.asyncio
async def test_browser_download_rejects_http_downgrade_redirect(tmp_path, monkeypatch):
    initial_url = "https://www.hospital.example/cms-hpt.txt"
    downgraded_url = "http://insecure.hospital.example/cms-hpt.txt"

    async def fake_resolve(_target_url: str, _policy=None):
        return ("hospital.example", 443, ("93.184.216.34",))

    class _FakeSession:
        def __init__(self, **session_kwargs):
            self.session_kwargs = session_kwargs

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return False

        def stream(self, _method: str, target_url: str, **_kwargs):
            return _FakeStreamResponse(
                url=target_url,
                status_code=302,
                headers={"Location": downgraded_url},
                chunks=(),
            )

    monkeypatch.setattr(source_download, "_resolve_safe_url_for_policy", fake_resolve)
    monkeypatch.setattr(source_download, "AsyncSession", _FakeSession)

    with pytest.raises(UnsafeUrlError, match="requires HTTPS"):
        with source_download._browser_redirect_context(True):
            await source_download._download_raw_artifact_browser_once(
                url=initial_url,
                path=tmp_path / "downgrade.part",
                head=source_download.PTG2HeadMetadata(url=initial_url),
                max_bytes=1024,
                started_at=0.0,
                browser_profile="chrome136",
                proxy_url="https://pool-user:tok%2B1@proxy-1.example:10001",
            )


def _install_pool_test_harness(monkeypatch):
    pool_proxies = [
        {"id": "egress-1", "url": "https://pool-user:tok1@proxy-1.example:10001"},
        {"id": "egress-2", "url": "https://pool-user:tok2@proxy-2.example:10002"},
        {"id": "egress-3", "url": "https://pool-user:tok3@proxy-3.example:10003"},
    ]
    monkeypatch.setenv("HLTHPRT_HTTP_PROXY_POOL_JSON", json.dumps({"proxies": pool_proxies}))
    throttle = hospital_price_proxy_pool.HospitalEgressThrottle()
    monkeypatch.setattr(hospital_price_source_download, "active_egress_throttle", lambda: throttle)
    sleep_delays: list[float] = []

    async def fake_sleep(seconds: float) -> None:
        sleep_delays.append(seconds)

    monkeypatch.setattr(hospital_price_source_download.asyncio, "sleep", fake_sleep)
    monkeypatch.setattr(hospital_price_proxy_pool.asyncio, "sleep", fake_sleep)
    return sleep_delays


@pytest.mark.asyncio
async def test_hospital_download_rotates_proxy_pool_and_skips_direct(monkeypatch):
    sleep_delays = _install_pool_test_harness(monkeypatch)
    direct_calls: list[str] = []
    proxy_calls: list[dict[str, object]] = []
    downloaded = object()

    async def fake_direct(target_url: str, **_options):
        direct_calls.append(target_url)
        rate_limited = aiohttp.ClientResponseError(
            request_info=SimpleNamespace(real_url=target_url),
            history=(),
            status=429,
            message="Too Many Requests",
            headers={"Retry-After": "2"},
        )
        rate_limited._ptg2_response_body_started = False
        raise rate_limited

    async def fake_proxy_slot(target_url: str, **options):
        proxy_calls.append({"url": target_url, **options})
        if len(proxy_calls) == 1:
            slot_429 = source_download._BrowserDownloadStatusError(429, retry_after=1.5)
            slot_429._ptg2_response_body_started = False
            raise slot_429
        return downloaded

    monkeypatch.setattr(hospital_price_source_download, "download_via_proxy_pool", fake_proxy_slot)
    first_artifact = await hospital_price_source_download.download_hospital_source(
        fake_direct, "https://hca-sample.example/cms-hpt.txt", object(), 1024, "Mozilla/5.0", exact_get_evidence=True
    )
    second_artifact = await hospital_price_source_download.download_hospital_source(
        fake_direct, "https://hca-sample.example/other.csv", object(), 1024, "Mozilla/5.0"
    )
    assert first_artifact is downloaded and second_artifact is downloaded
    assert len(direct_calls) == 1 and len(proxy_calls) == 3
    assert proxy_calls[0]["proxy_url"] != proxy_calls[1]["proxy_url"]
    assert proxy_calls[2]["proxy_url"] != proxy_calls[0]["proxy_url"]
    assert proxy_calls[0]["browser_profile"] == "chrome136"
    assert 1.5 in sleep_delays


@pytest.mark.asyncio
async def test_hospital_download_does_not_route_explicit_challenge_to_proxy_pool(monkeypatch):
    pool_proxies = [{"id": "egress-1", "url": "https://pool-user:tok1@proxy-1.example:10001"}]
    monkeypatch.setenv("HLTHPRT_HTTP_PROXY_POOL_JSON", json.dumps({"proxies": pool_proxies}))
    throttle = hospital_price_proxy_pool.HospitalEgressThrottle()
    monkeypatch.setattr(hospital_price_source_download, "active_egress_throttle", lambda: throttle)

    proxy_calls: list[str] = []

    async def fake_direct(target_url: str, **_options):
        challenge = aiohttp.ClientResponseError(
            request_info=SimpleNamespace(real_url=target_url),
            history=(),
            status=403,
            message="Forbidden",
            headers={"cf-mitigated": "challenge"},
        )
        challenge._ptg2_response_body_started = False
        raise challenge

    async def fake_proxy_slot(target_url: str, **_options):
        proxy_calls.append(target_url)

    monkeypatch.setattr(hospital_price_source_download, "download_via_proxy_pool", fake_proxy_slot)

    with pytest.raises(aiohttp.ClientResponseError):
        await hospital_price_source_download.download_hospital_source(
            fake_direct,
            "https://challenged.example/cms-hpt.txt",
            object(),
            1024,
            "Mozilla/5.0",
        )
    assert proxy_calls == []


@pytest.mark.asyncio
async def test_egress_throttle_caps_per_host_concurrency():
    throttle = hospital_price_proxy_pool.HospitalEgressThrottle(max_concurrent_per_host=2)
    concurrency_by_metric = {"active": 0, "peak": 0}

    async def worker() -> None:
        async with throttle.host_slot("busy.example"):
            concurrency_by_metric["active"] += 1
            concurrency_by_metric["peak"] = max(concurrency_by_metric["peak"], concurrency_by_metric["active"])
            await asyncio.sleep(0.02)
            concurrency_by_metric["active"] -= 1

    await asyncio.gather(*(worker() for _ in range(6)))
    assert concurrency_by_metric["peak"] == 2


def test_control_workers_admits_exact_hospital_proxy_pool_selector(monkeypatch):
    selectors = [
        {
            "name": "HLTHPRT_HTTP_PROXY_POOL_JSON",
            "secretName": "example-proxy-pool",
            "key": "HLTHPRT_HTTP_PROXY_POOL_JSON",
            "sourceProxyPool": True,
            "purposes": ["provider-directory-source"],
            "importers": ["provider-directory-fhir"],
            "workerClasses": ["process.ProviderDirectoryFHIR"],
            "optional": False,
        },
        {
            "name": "HLTHPRT_HTTP_PROXY_POOL_JSON",
            "secretName": "example-proxy-pool",
            "key": "HLTHPRT_HTTP_PROXY_POOL_JSON",
            "workerClasses": ["process.HospitalPrices"],
        },
    ]
    monkeypatch.setenv("HLTHPRT_HTTP_PROXY_POOL_SECRET_NAME", "example-proxy-pool")
    monkeypatch.setenv("HLTHPRT_WORKER_JOB_SECRET_ENV_JSON", json.dumps(selectors))
    monkeypatch.delenv("HLTHPRT_WORKER_JOB_SECRET_ENV_JSON_FILE", raising=False)

    hospital_env = control_workers._worker_job_secret_env("process.HospitalPrices")
    assert hospital_env == [
        {
            "name": "HLTHPRT_HTTP_PROXY_POOL_JSON",
            "valueFrom": {
                "secretKeyRef": {
                    "name": "example-proxy-pool",
                    "key": "HLTHPRT_HTTP_PROXY_POOL_JSON",
                }
            },
        }
    ]
    assert control_workers._worker_job_secret_env("process.MRF") == []


@pytest.mark.parametrize(
    "bad_override_map",
    [
        {"optional": True},
        {"key": "OTHER_KEY"},
        {"secretName": "wrong-secret"},
        {"name": "HLTHPRT_SOURCE_HTTP_PROXY_POLICY_JSON"},
        {"workerClasses": ["process.HospitalPrices", "process.MRF"]},
        {"sourceProxyPool": True},
        {"sharedForRoutes": True},
    ],
)
def test_control_workers_rejects_broadened_hospital_proxy_pool_selector(monkeypatch, bad_override_map):
    monkeypatch.setenv("HLTHPRT_HTTP_PROXY_POOL_SECRET_NAME", "example-proxy-pool")
    selector_map = {
        "name": "HLTHPRT_HTTP_PROXY_POOL_JSON",
        "secretName": "example-proxy-pool",
        "key": "HLTHPRT_HTTP_PROXY_POOL_JSON",
        "workerClasses": ["process.HospitalPrices"],
        **bad_override_map,
    }
    with pytest.raises(ValueError, match="selector is invalid"):
        control_workers._is_admitted_importer_selected(selector_map, "process.HospitalPrices", None)


@pytest.mark.asyncio
async def test_proxy_pool_stops_rotation_on_explicit_browser_challenge(monkeypatch):
    _install_pool_test_harness(monkeypatch)
    proxy_calls: list[str] = []

    async def fake_direct(target_url: str, **_options):
        denied = aiohttp.ClientResponseError(
            request_info=SimpleNamespace(real_url=target_url),
            history=(),
            status=403,
            message="Forbidden",
            headers={},
        )
        denied._ptg2_response_body_started = False
        raise denied

    async def fake_proxy_slot(target_url: str, **_options):
        proxy_calls.append(target_url)
        challenge = source_download._BrowserDownloadStatusError(403, headers={"cf-mitigated": "challenge"})
        challenge._ptg2_response_body_started = False
        raise challenge

    monkeypatch.setattr(hospital_price_source_download, "download_via_proxy_pool", fake_proxy_slot)

    with pytest.raises(source_download._BrowserDownloadStatusError):
        await hospital_price_source_download.download_hospital_source(
            fake_direct,
            "https://challenge-behind-pool.example/cms-hpt.txt",
            object(),
            1024,
            "Mozilla/5.0",
        )
    assert len(proxy_calls) == 1


@pytest.mark.asyncio
async def test_host_slot_rechecks_extended_cooldown_during_sleep(monkeypatch):
    clock_state_map = {"now": 100.0}
    sleep_calls: list[float] = []

    class _FakeClock:
        @staticmethod
        def monotonic() -> float:
            return clock_state_map["now"]

    throttle = hospital_price_proxy_pool.HospitalEgressThrottle(clock=_FakeClock)
    throttle._host_cooldown_until["slow.example"] = 102.0

    async def fake_sleep(seconds: float) -> None:
        sleep_calls.append(seconds)
        clock_state_map["now"] += seconds
        if len(sleep_calls) == 1:
            throttle._host_cooldown_until["slow.example"] = 105.0

    monkeypatch.setattr(hospital_price_proxy_pool.asyncio, "sleep", fake_sleep)

    async with throttle.host_slot("slow.example"):
        assert clock_state_map["now"] == 105.0
    assert sleep_calls == [2.0, 3.0]


class _ModernCurlStreamResponse:
    """Minimal curl_cffi >=0.17 stream Response double (aclose only, no quit_now/astream_task)."""

    def __init__(
        self,
        *,
        url: str,
        status_code: int = 200,
        headers: dict[str, str] | None = None,
        chunks: tuple[bytes, ...] = (b"ok",),
    ) -> None:
        self.url = url
        self.status_code = status_code
        self.headers = headers or {}
        self._chunks = chunks
        self.redirect_count = 0
        self.primary_ip = "93.184.216.34"
        self.primary_port = 443
        self.http_version = CurlHttpVersion.V2_0
        self._stream_closed = False
        self.aclose_calls = 0

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_args):
        await self.aclose()
        return False

    async def aclose(self) -> None:
        self._stream_closed = True
        self.aclose_calls += 1

    async def aiter_content(self):
        for chunk in self._chunks:
            yield chunk


def _install_modern_curl_session(
    monkeypatch,
    responses_by_url: dict[str, _ModernCurlStreamResponse],
) -> None:
    async def fake_resolve(_target_url: str, _policy=None):
        return ("modern-redirect.example", 443, ("93.184.216.34",))

    async def fake_assert_safe(_target_url: str, _policy=None):
        return None

    class _ModernSession:
        def __init__(self, **kwargs: object) -> None:
            self.kwargs = kwargs

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return False

        def stream(self, _method: str, target_url: str, **_kwargs):
            return responses_by_url[target_url]

    monkeypatch.setattr(source_download, "_assert_safe_url_for_policy", fake_assert_safe)
    monkeypatch.setattr(source_download, "_resolve_safe_url_for_policy", fake_resolve)
    monkeypatch.setattr(source_download, "AsyncSession", _ModernSession)


@pytest.mark.asyncio
async def test_modern_curl_response_without_quit_now_handles_redirect(tmp_path, monkeypatch):
    """Follow redirects on curl_cffi >=0.17 stream responses that expose aclose only."""
    initial_url = "https://www.modern-redirect.example/cms-hpt.txt"
    final_url = "https://cdn.modern-redirect.example/cms-hpt.txt"
    redirect_response = _ModernCurlStreamResponse(
        url=initial_url,
        status_code=302,
        headers={"Location": final_url},
        chunks=(),
    )
    final_response = _ModernCurlStreamResponse(
        url=final_url,
        status_code=200,
        headers={"Content-Length": "4"},
        chunks=(b"data",),
    )
    _install_modern_curl_session(monkeypatch, {initial_url: redirect_response, final_url: final_response})

    artifact = await source_download.download_via_proxy_pool(
        initial_url,
        proxy_url="https://user:pass@proxy.example:10001",
        store=source_download.PTG2ArtifactStore(tmp_path),
        max_bytes=1024,
        exact_get_evidence=True,
        browser_profile="chrome136",
    )
    assert artifact.head is not None
    assert artifact.head.url == final_url
    assert artifact.byte_count == 4
    assert redirect_response.aclose_calls >= 1


@pytest.mark.asyncio
async def test_modern_curl_response_without_quit_now_preserves_status_headers(tmp_path, monkeypatch):
    """Preserve normalized status headers on curl_cffi >=0.17 errors without quit_now."""
    challenge_url = "https://www.modern-challenge.example/cms-hpt.txt"
    challenge_response = _ModernCurlStreamResponse(
        url=challenge_url,
        status_code=403,
        headers={"CF-Mitigated": "challenge", "Retry-After": "7"},
        chunks=(),
    )
    _install_modern_curl_session(monkeypatch, {challenge_url: challenge_response})

    with pytest.raises(source_download._BrowserDownloadStatusError) as exc_info:
        await source_download.download_via_proxy_pool(
            challenge_url,
            proxy_url="https://user:pass@proxy.example:10002",
            store=source_download.PTG2ArtifactStore(tmp_path),
            max_bytes=1024,
            exact_get_evidence=True,
            browser_profile="chrome136",
        )
    assert exc_info.value.status == 403
    assert challenge_response.aclose_calls >= 1
    assert hospital_price_source_download.is_challenge_response(exc_info.value)
    assert hospital_price_proxy_pool.extract_retry_after_seconds(exc_info.value) == 7.0


def test_mixed_case_challenge_and_retry_after_headers():
    mixed_challenge = source_download._BrowserDownloadStatusError(403, headers={"X-Vercel-Mitigated": "Challenge"})
    assert hospital_price_source_download.is_challenge_response(mixed_challenge)
    mixed_retry = SimpleNamespace(headers={"retry-after": "12"})
    assert hospital_price_proxy_pool.extract_retry_after_seconds(mixed_retry) == 12.0

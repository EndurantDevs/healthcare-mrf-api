# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Hospital source-download compatibility policy."""

from __future__ import annotations

import asyncio
import os
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from urllib.parse import urlsplit

from process.control_cancel import ImportCancelledError
from process.hospital_price_proxy_pool import (
    DEFAULT_HOSPITAL_POOL_MAX_ATTEMPTS,
    HospitalEgressThrottle,
    active_egress_throttle,
    configured_proxy_pool,
    extract_retry_after_seconds,
    normalized_request_hostname,
)
from process.hospital_price_transport import (
    HospitalDownloadPolicy,
    build_hospital_download_policy,
    hospital_download_policy_context,
    is_challenge_response,
)
from process.ptg_parts.artifacts import PTG2ArtifactStore
from process.ptg_parts.domain import PTG2RawArtifact
from process.ptg_parts.download_size_guard import UncompressedDownloadEscalationRequired
from process.ptg_parts.source_download import (
    download_raw_artifact_via_proxy,
    download_via_proxy_pool,
    is_prebody_connect_or_timeout,
    validated_http_proxy_url,
)

_RUNTIME_USER_AGENT = "Python/3.12 aiohttp/3.11"
_AVERA_BROWSER_PROFILE = "chrome136"
_POOL_BROWSER_PROFILE = "chrome136"
_HOSPITAL_PROXY_ENV = "HLTHPRT_HOSPITAL_PRICE_US_EGRESS_PROXY"
_PROXY_HOSTS_ENV = "HLTHPRT_HOSPITAL_PRICE_US_EGRESS_HOSTS"
_PROXY_SINGLE_GET_MAX_BYTES = 512 * 1024**2
_POOL_FALLBACK_STATUSES = frozenset({403, 429, 520, 522, 524})


def _browser_profile(url: str) -> str | None:
    parsed = urlsplit(url)
    if (
        parsed.scheme != "https"
        or parsed.hostname != "www.avera.org"
        or (parsed.port or 443) != 443
        or parsed.username is not None
        or parsed.password is not None
    ):
        return None
    if parsed.path == "/cms-hpt.txt" or parsed.path.startswith("/app/files/public/"):
        return _AVERA_BROWSER_PROFILE
    return None


def _configured_proxy(url: str) -> str | None:
    value = os.getenv(_HOSPITAL_PROXY_ENV, "").strip()
    if not value:
        return None
    proxy_url = validated_http_proxy_url(value)
    allowed_hosts = {host.strip().lower() for host in os.getenv(_PROXY_HOSTS_ENV, "").split(",") if host.strip()}
    if not allowed_hosts or any(urlsplit(f"https://{host}").hostname != host for host in allowed_hosts):
        raise RuntimeError(f"{_PROXY_HOSTS_ENV} must contain exact hostnames")
    source = urlsplit(url)
    return (
        proxy_url if source.scheme == "https" and source.hostname and source.hostname.lower() in allowed_hosts else None
    )


async def _download_with_user_agents(
    download: Callable[..., Awaitable[PTG2RawArtifact]],
    url: str,
    options: dict[str, object],
    user_agent: str,
) -> PTG2RawArtifact:
    first_error: Exception | None = None
    for index, override in enumerate((user_agent, None, _RUNTIME_USER_AGENT)):
        try:
            return await download(
                url,
                **options,
                **({"user_agent": override} if override else {}),
            )
        except ImportCancelledError, asyncio.CancelledError, UncompressedDownloadEscalationRequired:
            raise
        except Exception as exc:
            if first_error is None:
                first_error = exc
            setattr(first_error, "_hospital_terminal_error", exc)
            if not (
                index < 2
                and getattr(exc, "status", None) == 403
                and getattr(exc, "_ptg2_response_body_started", None) is False
                and not is_challenge_response(exc)
            ):
                break
    assert first_error is not None
    raise first_error


def _is_proxyable_failure(error: Exception) -> bool:
    terminal_error = getattr(error, "_hospital_terminal_error", error)
    if is_challenge_response(terminal_error):
        return False
    return getattr(terminal_error, "_ptg2_response_body_started", None) is False and (
        getattr(terminal_error, "status", None) == 403 or is_prebody_connect_or_timeout(terminal_error)
    )


def _is_pool_fallback_failure(error: Exception) -> bool:
    terminal_error = getattr(error, "_hospital_terminal_error", error)
    if is_challenge_response(terminal_error):
        return False
    if getattr(terminal_error, "_ptg2_response_body_started", None) is not False:
        return False
    return getattr(terminal_error, "status", None) in _POOL_FALLBACK_STATUSES or is_prebody_connect_or_timeout(
        terminal_error
    )


async def _download_direct(
    download: Callable[..., Awaitable[PTG2RawArtifact]],
    url: str,
    download_option_map: dict[str, object],
    user_agent: str,
    browser_profile: str | None,
) -> PTG2RawArtifact:
    if browser_profile:
        return await download(url, browser_profile=browser_profile, **download_option_map)
    return await _download_with_user_agents(download, url, download_option_map, user_agent)


@dataclass(frozen=True)
class _HospitalRequestSpec:
    url: str
    hostname: str
    store: PTG2ArtifactStore
    max_bytes: int
    user_agent: str
    exact_get_evidence: bool
    browser_profile: str | None
    proxy_url: str | None
    proxy_pool: tuple[str, ...]
    throttle: HospitalEgressThrottle
    size_policy_options: dict[str, object]


async def _download_via_proxy(
    spec: _HospitalRequestSpec,
    *,
    proxy_url: str,
    browser_profile: str | None,
    proxy_policy: HospitalDownloadPolicy,
    use_proxy_pool: bool = False,
) -> PTG2RawArtifact:
    with hospital_download_policy_context(proxy_policy):
        if use_proxy_pool:
            return await download_via_proxy_pool(
                spec.url,
                proxy_url=proxy_url,
                store=spec.store,
                max_bytes=spec.max_bytes,
                exact_get_evidence=spec.exact_get_evidence,
                browser_profile=browser_profile,
            )
        return await download_raw_artifact_via_proxy(
            spec.url,
            proxy_url=proxy_url,
            store=spec.store,
            max_bytes=spec.max_bytes,
            exact_get_evidence=spec.exact_get_evidence,
            user_agent=None if browser_profile else spec.user_agent,
            browser_profile=browser_profile,
            single_get_max_bytes=min(spec.max_bytes, _PROXY_SINGLE_GET_MAX_BYTES),
        )


async def _handle_pool_attempt_error(
    spec: _HospitalRequestSpec,
    pool_error: Exception,
    *,
    proxy_index: int,
    attempt_index: int,
    has_more_attempts: bool,
) -> None:
    if not _is_pool_fallback_failure(pool_error):
        raise pool_error
    if getattr(pool_error, "status", None) == 429:
        backoff_seconds = spec.throttle.record_rate_limit(
            spec.hostname,
            retry_after_seconds=extract_retry_after_seconds(pool_error),
            proxy_index=proxy_index,
            attempt_index=attempt_index,
        )
        if has_more_attempts:
            await asyncio.sleep(backoff_seconds)
        return
    spec.throttle.record_proxy_failure(spec.hostname, proxy_index)


async def _download_via_proxy_pool(
    spec: _HospitalRequestSpec,
    *,
    proxy_policy: HospitalDownloadPolicy,
    prior_error: Exception | None,
) -> PTG2RawArtifact:
    selected_indices = spec.throttle.select_proxy_indices(
        spec.hostname,
        len(spec.proxy_pool),
        max_attempts=DEFAULT_HOSPITAL_POOL_MAX_ATTEMPTS,
    )
    last_error: Exception | None = prior_error
    for attempt_index, proxy_index in enumerate(selected_indices):
        try:
            async with spec.throttle.host_slot(spec.hostname):
                return await _download_via_proxy(
                    spec,
                    proxy_url=spec.proxy_pool[proxy_index],
                    browser_profile=_POOL_BROWSER_PROFILE,
                    proxy_policy=proxy_policy,
                    use_proxy_pool=True,
                )
        except ImportCancelledError, asyncio.CancelledError, UncompressedDownloadEscalationRequired:
            raise
        except Exception as pool_error:
            last_error = pool_error
            await _handle_pool_attempt_error(
                spec,
                pool_error,
                proxy_index=proxy_index,
                attempt_index=attempt_index,
                has_more_attempts=attempt_index + 1 < len(selected_indices),
            )
    assert last_error is not None
    if (
        prior_error is not None
        and getattr(prior_error, "status", None) == 403
        and is_prebody_connect_or_timeout(last_error)
    ):
        raise prior_error
    raise last_error


async def _attempt_single_proxy_fallback(
    spec: _HospitalRequestSpec,
    direct_error: Exception,
) -> tuple[PTG2RawArtifact | None, Exception | None]:
    assert spec.proxy_url is not None
    single_proxy_policy = build_hospital_download_policy(has_proxy_fallback=False, **spec.size_policy_options)
    try:
        async with spec.throttle.host_slot(spec.hostname if spec.proxy_pool else ""):
            artifact = await _download_via_proxy(
                spec,
                proxy_url=spec.proxy_url,
                browser_profile=spec.browser_profile,
                proxy_policy=single_proxy_policy,
            )
        return artifact, None
    except ImportCancelledError, asyncio.CancelledError, UncompressedDownloadEscalationRequired:
        raise
    except Exception as proxy_error:
        if spec.proxy_pool and _is_pool_fallback_failure(proxy_error):
            return None, direct_error if getattr(direct_error, "status", None) == 403 else proxy_error
        if getattr(direct_error, "status", None) == 403 and is_prebody_connect_or_timeout(proxy_error):
            raise direct_error
        raise


async def _attempt_direct_and_single_proxy(
    download: Callable[..., Awaitable[PTG2RawArtifact]],
    spec: _HospitalRequestSpec,
) -> tuple[PTG2RawArtifact | None, Exception | None]:
    download_option_map = {
        "store": spec.store,
        "reuse_raw_artifacts": False,
        "max_bytes": spec.max_bytes,
        "keep_partial_artifacts": False,
        "exact_get_evidence": spec.exact_get_evidence,
    }
    has_proxy_pool = bool(spec.proxy_pool)
    direct_policy = build_hospital_download_policy(
        has_proxy_fallback=spec.proxy_url is not None or has_proxy_pool,
        **spec.size_policy_options,
    )
    try:
        async with spec.throttle.host_slot(spec.hostname if has_proxy_pool else ""):
            with hospital_download_policy_context(direct_policy):
                artifact = await _download_direct(
                    download, spec.url, download_option_map, spec.user_agent, spec.browser_profile
                )
        return artifact, None
    except ImportCancelledError, asyncio.CancelledError, UncompressedDownloadEscalationRequired:
        raise
    except Exception as direct_error:
        terminal_direct = getattr(direct_error, "_hospital_terminal_error", direct_error)
        if has_proxy_pool and getattr(terminal_direct, "status", None) == 429:
            spec.throttle.mark_direct_rate_limited(spec.hostname)
        if not spec.proxy_url or not _is_proxyable_failure(direct_error):
            return None, direct_error
        return await _attempt_single_proxy_fallback(spec, direct_error)


async def download_hospital_source(
    download: Callable[..., Awaitable[PTG2RawArtifact]],
    url: str,
    store: PTG2ArtifactStore,
    max_bytes: int,
    user_agent: str,
    *,
    exact_get_evidence: bool = False,
    uncompressed_max_bytes: int | None = None,
    require_exclusive_above_max_bytes: bool = False,
) -> PTG2RawArtifact:
    """Retry pre-body 403/429/transport blocks with approved agents, proxy, or pool."""

    spec = _HospitalRequestSpec(
        url=url,
        hostname=normalized_request_hostname(url),
        store=store,
        max_bytes=max_bytes,
        user_agent=user_agent,
        exact_get_evidence=exact_get_evidence,
        browser_profile=_browser_profile(url),
        proxy_url=_configured_proxy(url),
        proxy_pool=configured_proxy_pool(),
        throttle=active_egress_throttle(),
        size_policy_options={
            "is_locator": exact_get_evidence,
            "uncompressed_max_bytes": uncompressed_max_bytes,
            "require_exclusive_above_max_bytes": require_exclusive_above_max_bytes,
        },
    )
    pool_policy = build_hospital_download_policy(has_proxy_fallback=False, **spec.size_policy_options)
    can_use_pool = bool(spec.proxy_pool) and urlsplit(url).scheme == "https"
    if can_use_pool and spec.throttle.should_skip_direct(spec.hostname):
        return await _download_via_proxy_pool(spec, proxy_policy=pool_policy, prior_error=None)
    artifact, failure = await _attempt_direct_and_single_proxy(download, spec)
    if artifact is not None:
        return artifact
    assert failure is not None
    if can_use_pool and _is_pool_fallback_failure(failure):
        return await _download_via_proxy_pool(spec, proxy_policy=pool_policy, prior_error=failure)
    raise failure

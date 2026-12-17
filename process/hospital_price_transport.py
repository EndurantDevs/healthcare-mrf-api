# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Hospital-scoped HTTP retry, timeout, and TLS transport policy."""

from __future__ import annotations

import asyncio
import datetime as dt
import socket
import ssl
from collections.abc import Mapping
from contextlib import contextmanager, suppress
from contextvars import ContextVar
from dataclasses import dataclass
from email.utils import parsedate_to_datetime
from typing import Any, Iterator

import aiohttp
from curl_cffi.const import CurlECode
from curl_cffi.requests.exceptions import RequestException

from process.hospital_price_tls import (
    fallback_ssl_context_for_tls_error,
    hospital_ssl_context_for_url,
)
from process.ptg_parts.download_size_guard import (
    DownloadSizeGuard,
    UncompressedDownloadEscalationRequired,
    _DownloadSizeLimitError,
)
from process.url_security import UnsafeUrlError

_ACTIVE_HOSPITAL_DOWNLOAD_POLICY: ContextVar[HospitalDownloadPolicy | None] = ContextVar(
    "hospital_price_download_policy",
    default=None,
)
_PERMANENT_DNS_ERRNOS = frozenset(
    code for name in ("EAI_NONAME", "EAI_NODATA", "EAI_FAIL") if (code := getattr(socket, name, None)) is not None
)
_TRANSIENT_HTTP_STATUSES = frozenset({408, 500, 502, 503, 504})
_TERMINAL_RANGE_PROBE_STATUSES = frozenset({401, 403, 404, 410, 451})
_PREBODY_PROXY_CURL_CODES = frozenset(
    code for name in ("OPERATION_TIMEDOUT", "COULDNT_CONNECT") if (code := getattr(CurlECode, name, None)) is not None
)
_TRANSIENT_CURL_CODES = frozenset(
    code
    for name in (
        "OPERATION_TIMEDOUT",
        "COULDNT_CONNECT",
        "GOT_NOTHING",
        "RECV_ERROR",
        "SEND_ERROR",
        "PARTIAL_FILE",
        "HTTP2",
        "HTTP2_STREAM",
    )
    if (code := getattr(CurlECode, name, None)) is not None
)
_CHALLENGE_HEADERS = ("cf-mitigated", "x-vercel-mitigated")


def _iter_exception_chain(exc: BaseException) -> Iterator[BaseException]:
    pending_errors: list[BaseException | None] = [exc]
    seen_ids: set[int] = set()
    while pending_errors:
        current = pending_errors.pop()
        if current is None or id(current) in seen_ids:
            continue
        seen_ids.add(id(current))
        yield current
        pending_errors.extend(
            (
                getattr(current, "os_error", None),
                current.__cause__,
                current.__context__,
            )
        )


def is_tls_error(exc: BaseException) -> bool:
    """Return True when an exception represents a TLS verification or handshake failure."""

    return any(
        isinstance(
            current,
            (
                ssl.SSLError,
                aiohttp.ClientSSLError,
                aiohttp.ClientConnectorSSLError,
                aiohttp.ClientConnectorCertificateError,
            ),
        )
        for current in _iter_exception_chain(exc)
    )


def is_permanent_dns_error(exc: BaseException) -> bool:
    """Return True when DNS resolution failed with a non-transient error."""

    for current in _iter_exception_chain(exc):
        if isinstance(current, socket.gaierror) and current.errno in _PERMANENT_DNS_ERRNOS:
            return True
    return False


def is_challenge_response(exc: BaseException) -> bool:
    """Return True when an HTTP response carries an explicit anti-bot challenge header."""

    if isinstance(exc, aiohttp.ClientResponseError):
        headers = exc.headers or {}
    elif getattr(exc, "status", None) is not None and isinstance(getattr(exc, "headers", None), Mapping):
        headers = getattr(exc, "headers")
    else:
        return False
    for header_name, header_value in headers.items():
        if str(header_name).lower() in _CHALLENGE_HEADERS and "challenge" in str(header_value or "").strip().lower():
            return True
    return False


def parse_retry_after_seconds(raw_value: str | None) -> float | None:
    """Parse an HTTP Retry-After delta-seconds or HTTP-date value."""

    value = str(raw_value or "").strip()
    if not value:
        return None
    with suppress(ValueError):
        return max(float(value), 0.0)
    try:
        target_time = parsedate_to_datetime(value)
    except TypeError, ValueError:
        return None
    if target_time.tzinfo is None:
        target_time = target_time.replace(tzinfo=dt.UTC)
    return max((target_time - dt.datetime.now(dt.UTC)).total_seconds(), 0.0)


def _is_connect_or_timeout_error(exc: BaseException) -> bool:
    if is_tls_error(exc) or is_permanent_dns_error(exc):
        return False
    if isinstance(exc, RequestException):
        return exc.code in _PREBODY_PROXY_CURL_CODES
    return isinstance(
        exc,
        (
            asyncio.TimeoutError,
            aiohttp.ServerTimeoutError,
            aiohttp.ClientConnectorError,
        ),
    )


def _is_prebody_connect_or_timeout(exc: BaseException) -> bool:
    return getattr(exc, "_ptg2_response_body_started", False) is False and _is_connect_or_timeout_error(exc)


@dataclass(frozen=True)
class HospitalDownloadPolicy:
    """Bounded retry, timeout, and strict TLS rules for hospital price fetches."""

    has_proxy_fallback: bool = False
    is_locator: bool = False
    connect_timeout_seconds: float = 10.0
    header_timeout_seconds: float = 30.0
    read_timeout_seconds: float = 120.0
    locator_total_timeout_seconds: float = 30.0
    max_retries: int = 1
    retry_delay: float = 1.5
    max_retry_after_seconds: float = 10.0
    fail_fast_retry_after_seconds: float = 15.0
    range_download_tasks: int = 2
    uncompressed_max_bytes: int | None = None
    require_exclusive_above_max_bytes: bool = False

    def download_size_guard(self, max_bytes: int | None) -> DownloadSizeGuard:
        """Build the active compressed vs. uncompressed byte-size guard for max_bytes."""

        return DownloadSizeGuard(
            max_bytes=max_bytes,
            uncompressed_max_bytes=self.uncompressed_max_bytes,
            require_exclusive_above_max_bytes=self.require_exclusive_above_max_bytes,
        )

    def should_skip_head(
        self,
        *,
        exact_get_evidence: bool,
        max_bytes: int | None,
        range_min_bytes: int,
    ) -> bool:
        """Skip HEAD for exact locator GETs and small files below the range threshold."""

        if self.is_locator or exact_get_evidence:
            return True
        if max_bytes is None:
            return False
        effective_max_bytes = (
            max(max_bytes, self.uncompressed_max_bytes) if self.uncompressed_max_bytes is not None else max_bytes
        )
        return effective_max_bytes <= range_min_bytes

    def head_timeout(self) -> aiohttp.ClientTimeout:
        """Return the bounded timeout for hospital HEAD metadata checks."""

        return aiohttp.ClientTimeout(
            total=self.header_timeout_seconds,
            connect=self.connect_timeout_seconds,
            sock_read=self.header_timeout_seconds,
        )

    def probe_timeout(self) -> aiohttp.ClientTimeout:
        """Return the bounded timeout for hospital HTTP byte-range probes."""

        return aiohttp.ClientTimeout(
            total=self.header_timeout_seconds,
            connect=self.connect_timeout_seconds,
            sock_read=self.header_timeout_seconds,
        )

    def single_get_timeout(self) -> aiohttp.ClientTimeout:
        """Return the timeout for single-GET locator or MRF downloads."""

        if self.is_locator:
            return aiohttp.ClientTimeout(
                total=self.locator_total_timeout_seconds,
                connect=self.connect_timeout_seconds,
                sock_read=self.locator_total_timeout_seconds,
            )
        return aiohttp.ClientTimeout(
            total=None,
            connect=self.connect_timeout_seconds,
            sock_read=self.read_timeout_seconds,
        )

    def range_timeout(self) -> aiohttp.ClientTimeout:
        """Return the timeout for ranged hospital MRF chunk transfers."""

        return aiohttp.ClientTimeout(
            total=None,
            connect=self.connect_timeout_seconds,
            sock_read=self.read_timeout_seconds,
        )

    def ssl_for_url(self, url: str) -> ssl.SSLContext:
        """Select the verified TLS context for one hospital HTTPS hop."""

        return hospital_ssl_context_for_url(url)

    def fallback_ssl_for_tls_error(
        self,
        url: str,
        current_ssl: ssl.SSLContext | bool | None,
        exc: BaseException,
    ) -> ssl.SSLContext | None:
        """Return a strict R1-to-G2 fallback context once on missing-issuer errors."""

        return fallback_ssl_context_for_tls_error(url, current_ssl, exc)

    def is_terminal_head_error(self, exc: BaseException) -> bool:
        """Re-raise transport/TLS/DNS failures from HEAD instead of doubling timeouts."""

        if isinstance(exc, UnsafeUrlError):
            return True
        if is_tls_error(exc) or is_permanent_dns_error(exc):
            return True
        return isinstance(
            exc,
            (
                asyncio.TimeoutError,
                aiohttp.ServerTimeoutError,
                aiohttp.ClientConnectorError,
            ),
        )

    def is_terminal_range_probe_status(self, status: int) -> bool:
        """Propagate definitive non-retryable auth or missing-resource probe statuses."""

        return status in _TERMINAL_RANGE_PROBE_STATUSES

    def is_terminal_range_probe_error(self, exc: BaseException) -> bool:
        """Re-raise definitive probe errors while letting transient ones fall through to GET."""

        if (
            isinstance(
                exc,
                (UnsafeUrlError, _DownloadSizeLimitError, UncompressedDownloadEscalationRequired),
            )
            or is_tls_error(exc)
            or is_permanent_dns_error(exc)
        ):
            return True
        if self.has_proxy_fallback and _is_prebody_connect_or_timeout(exc):
            return True
        return isinstance(exc, aiohttp.ClientResponseError) and self.is_terminal_range_probe_status(exc.status)

    def should_skip_range_fallback(self, exc: BaseException) -> bool:
        """Avoid redundant full-GET fallback after definitive range transport failures."""

        if is_challenge_response(exc):
            return True
        return self.is_terminal_range_probe_error(exc)

    def retry_delay_seconds(self, exc: BaseException, attempt: int) -> float | None:
        """Return bounded retry sleep seconds, or None to fail fast."""

        if attempt >= self.max_retries:
            return None
        if (
            isinstance(
                exc,
                (UnsafeUrlError, _DownloadSizeLimitError, UncompressedDownloadEscalationRequired),
            )
            or is_tls_error(exc)
            or is_permanent_dns_error(exc)
        ):
            return None
        if is_challenge_response(exc):
            return None
        if self.has_proxy_fallback and _is_prebody_connect_or_timeout(exc):
            return None
        if isinstance(exc, aiohttp.ClientResponseError):
            if exc.status == 429:
                retry_after = parse_retry_after_seconds((exc.headers or {}).get("Retry-After"))
                if retry_after is not None:
                    if retry_after > self.fail_fast_retry_after_seconds:
                        return None
                    return min(retry_after, self.max_retry_after_seconds)
                return self.retry_delay
            return self.retry_delay if exc.status in _TRANSIENT_HTTP_STATUSES else None
        if isinstance(exc, RequestException):
            return self.retry_delay if exc.code in _TRANSIENT_CURL_CODES else None
        if isinstance(
            exc,
            (
                asyncio.TimeoutError,
                aiohttp.ServerTimeoutError,
                aiohttp.ClientConnectorError,
                aiohttp.ServerDisconnectedError,
                aiohttp.ClientPayloadError,
                ConnectionError,
            ),
        ):
            return self.retry_delay
        return None


def build_hospital_download_policy(
    *,
    has_proxy_fallback: bool,
    is_locator: bool,
    uncompressed_max_bytes: int | None = None,
    require_exclusive_above_max_bytes: bool = False,
) -> HospitalDownloadPolicy:
    """Build the hospital download policy for direct or proxied execution."""

    return HospitalDownloadPolicy(
        has_proxy_fallback=has_proxy_fallback,
        is_locator=is_locator,
        connect_timeout_seconds=5.0 if has_proxy_fallback else 10.0,
        max_retries=1,
        uncompressed_max_bytes=None if is_locator else uncompressed_max_bytes,
        require_exclusive_above_max_bytes=False if is_locator else require_exclusive_above_max_bytes,
    )


def active_hospital_download_policy() -> HospitalDownloadPolicy | None:
    """Return the active hospital download policy for the current async task, if any."""

    return _ACTIVE_HOSPITAL_DOWNLOAD_POLICY.get()


@contextmanager
def hospital_download_policy_context(
    policy: HospitalDownloadPolicy | None,
) -> Iterator[None]:
    """Scope a hospital download policy to the current async context."""

    token = _ACTIVE_HOSPITAL_DOWNLOAD_POLICY.set(policy)
    try:
        yield
    finally:
        _ACTIVE_HOSPITAL_DOWNLOAD_POLICY.reset(token)


async def await_response_headers(
    request_awaitable: Any,
    timeout_seconds: float,
) -> aiohttp.ClientResponse:
    """Await HTTP response headers within timeout_seconds, releasing any response on abort."""

    async def _open() -> aiohttp.ClientResponse:
        return await request_awaitable

    task = asyncio.create_task(_open())
    try:
        return await asyncio.wait_for(asyncio.shield(task), timeout=timeout_seconds)
    except BaseException:
        if not task.done():
            task.cancel()
        with suppress(BaseException):
            await task
        if not task.cancelled() and task.exception() is None:
            release = getattr(task.result(), "release", None)
            if callable(release):
                release()
        raise

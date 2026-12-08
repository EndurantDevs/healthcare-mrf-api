# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Adaptive 50-egress proxy pool and direct HTTPS transport for Alabama Premier Network (NAMCI)."""

from __future__ import annotations

import asyncio
import hashlib
import ssl
import time
import zlib
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import aiohttp

from process.apn_namci_directory_contract import (
    DIRECT_CONCURRENCY,
    DIRECT_MAX_RPS,
    ENDPOINT_SCOPE,
    INITIAL_PROXY_CONCURRENCY,
    MAX_PROXY_CONCURRENCY,
    MAX_REQUESTS_PER_SECOND,
    MAX_RESPONSE_BYTES,
    PROXY_403_COOLDOWN_SECONDS,
    PROXY_429_COOLDOWN_SECONDS,
    PROXY_RATE_PER_SLOT,
    REQUEST_TIMEOUT_SECONDS,
    USER_AGENT,
    ApnNamciDirectoryError,
    require,
    validated_url,
)
from process.ext.source_http_proxy import SourceProxyUnavailable
from process.first_health_directory_pacing import FirstHealthAdaptiveSlots
from process.vsp_directory_http import retry_delay

_TRANSIENT_STATUSES = frozenset({408, 423, 425, 500, 502, 503, 504})
_HOLD_STATUSES = frozenset({401, 403})
_PROXY_ERROR_TYPES = (aiohttp.ClientProxyConnectionError, aiohttp.ClientConnectorError)
_MAX_ATTEMPTS = 12
_DIRECT_MAX_ATTEMPTS = 4
_MAX_EXCLUDED_PROXIES = 10
_MAX_CONSECUTIVE_DENIALS = 8
_MIN_POOL_WAIT_SECONDS = 5.0
_MAX_POOL_WAIT_SECONDS = 300.0
_CHUNK_BYTES = 65536


async def _noop_async(*_args: Any, **_kwargs: Any) -> None:
    return None


def _boundary_from_delay(seconds: float) -> str:
    return (datetime.now(UTC) + timedelta(seconds=seconds)).isoformat().replace("+00:00", "Z")


def _pool_wait_seconds(retry_not_before: str | None) -> float:
    if not retry_not_before:
        return PROXY_429_COOLDOWN_SECONDS
    try:
        remaining = (datetime.fromisoformat(retry_not_before) - datetime.now(UTC)).total_seconds()
    except ValueError:
        return PROXY_429_COOLDOWN_SECONDS
    return max(_MIN_POOL_WAIT_SECONDS, min(_MAX_POOL_WAIT_SECONDS, remaining))


def _parse_retry_delay(header_value: str | None, default_seconds: float) -> float:
    if header_value is None:
        return default_seconds
    try:
        return float(retry_delay(header_value))
    except ValueError:
        return default_seconds


def _decode_compressed_bytes(raw_bytes: bytes, encoding: str) -> bytes:
    if encoding in {"", "identity"}:
        return raw_bytes
    if encoding == "gzip":
        wbits = 16 + zlib.MAX_WBITS
    elif encoding == "deflate":
        wbits = zlib.MAX_WBITS
    else:
        raise ApnNamciDirectoryError("apn_namci_directory_response_encoding_invalid")
    decompressor = zlib.decompressobj(wbits)
    chunks: list[bytes] = []
    total_size = 0
    for offset in range(0, len(raw_bytes), _CHUNK_BYTES):
        piece = decompressor.decompress(raw_bytes[offset : offset + _CHUNK_BYTES], MAX_RESPONSE_BYTES - total_size + 1)
        total_size += len(piece)
        require(total_size <= MAX_RESPONSE_BYTES, "apn_namci_directory_response_too_large")
        chunks.append(piece)
    tail = decompressor.flush(MAX_RESPONSE_BYTES - total_size + 1)
    total_size += len(tail)
    require(total_size <= MAX_RESPONSE_BYTES and decompressor.eof, "apn_namci_directory_response_too_large")
    chunks.append(tail)
    return b"".join(chunks)


def _request_headers(referer: str) -> dict[str, str]:
    return {
        "User-Agent": USER_AGENT,
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "en-US,en;q=0.9",
        "Accept-Encoding": "gzip, deflate",
        "Referer": referer,
    }


class _RetryableFetchError(Exception):
    """Signal a transient or proxy-deferred HTTP outcome that can rotate routes and retry."""

    def __init__(self, code: str, *, should_exclude_proxy: bool = False):
        super().__init__(code)
        self.code = code
        self.should_exclude_proxy = should_exclude_proxy


@dataclass(frozen=True)
class ApnNamciTransportConfig:
    """Bounded concurrency, pacing, and testing hooks for NAMCI HTTP transport."""

    max_requests: int = 250_000
    request_timeout: float = REQUEST_TIMEOUT_SECONDS
    max_concurrency: int | None = None
    initial_concurrency: int | None = None
    max_rps: float | None = None
    fixed_interval: float | None = None
    session: aiohttp.ClientSession | None = None
    wait_fn: Any = asyncio.sleep
    clock_fn: Any = time.monotonic


class ApnNamciHTTPTransport:
    """Adaptive 50-egress proxy pool transport with direct verified HTTPS fallback."""

    def __init__(
        self,
        proxy_binding: Any = None,
        *,
        pause_callback: Any = None,
        cancel_check: Any = None,
        config: ApnNamciTransportConfig | None = None,
    ):
        resolved = ApnNamciTransportConfig() if config is None else config
        self.proxy_binding = proxy_binding
        self.uses_proxy_pool = proxy_binding is not None and callable(getattr(proxy_binding, "select", None))
        self.pause_callback = pause_callback or _noop_async
        self.cancel_check = cancel_check or _noop_async
        self.wait_fn = resolved.wait_fn
        self.clock_fn = resolved.clock_fn
        self.max_requests = int(resolved.max_requests)
        self.request_timeout = float(resolved.request_timeout)
        self._external_session = resolved.session
        self._owned_session: aiohttp.ClientSession | None = None
        self._default_ssl = ssl.create_default_context()
        self._cursor_counter = 0

        default_cap = MAX_PROXY_CONCURRENCY if self.uses_proxy_pool else DIRECT_CONCURRENCY
        default_init = INITIAL_PROXY_CONCURRENCY if self.uses_proxy_pool else DIRECT_CONCURRENCY
        default_rps = MAX_REQUESTS_PER_SECOND if self.uses_proxy_pool else DIRECT_MAX_RPS
        capacity = max(1, min(int(resolved.max_concurrency or default_cap), FirstHealthAdaptiveSlots.MAX_CAPACITY))
        initial_limit = max(1, min(capacity, int(resolved.initial_concurrency or default_init)))
        self.slots = FirstHealthAdaptiveSlots(
            capacity=capacity,
            initial_limit=initial_limit,
            max_rps=float(resolved.max_rps or default_rps),
            rate_per_slot=PROXY_RATE_PER_SLOT,
            fixed_interval=resolved.fixed_interval,
            clock=self.clock_fn,
        )
        self.origin_requests = 0
        self.proxy_deferrals = 0
        self.distinct_proxies_used: set[str] = set()
        self._consecutive_denials = 0

    @property
    def worker_concurrency(self) -> int:
        """Return the bounded worker task count for this transport mode."""
        return self.slots.capacity

    async def __aenter__(self) -> ApnNamciHTTPTransport:
        if self._external_session is None:
            connector = aiohttp.TCPConnector(limit=max(8, self.slots.capacity * 2), keepalive_timeout=45.0)
            self._owned_session = aiohttp.ClientSession(connector=connector)
        return self

    async def __aexit__(self, *_exc: object) -> None:
        if self._owned_session is not None:
            await self._owned_session.close()
            self._owned_session = None

    def transport_snapshot(self) -> dict[str, Any]:
        """Return bounded transport and 50-egress proxy utilization metrics."""
        return {
            "uses_proxy_pool": self.uses_proxy_pool,
            "origin_requests": self.origin_requests,
            "proxy_deferrals": self.proxy_deferrals,
            "distinct_proxies_used": len(self.distinct_proxies_used),
            **self.slots.snapshot(),
        }

    def _active_session(self) -> aiohttp.ClientSession:
        active = self._external_session if self._external_session is not None else self._owned_session
        require(active is not None, "apn_namci_directory_session_closed")
        return active

    async def _acquire_proxy_selection(self, target_url: str, excluded_ids: set[str]) -> Any:
        if self.proxy_binding is None:
            return None
        if not self.uses_proxy_pool:
            return None
        self._cursor_counter += 1
        cursor_key = f"namci:{self._cursor_counter}"
        while True:
            await self.cancel_check()
            try:
                selection = self.proxy_binding.select(target_url, cursor_key, frozenset(excluded_ids))
                proxy_id = getattr(selection, "proxy_id", None)
                if proxy_id:
                    self.distinct_proxies_used.add(proxy_id)
                return selection
            except SourceProxyUnavailable as error:
                wait_seconds = _pool_wait_seconds(getattr(error, "retry_not_before", None))
                boundary = getattr(error, "retry_not_before", None) or _boundary_from_delay(wait_seconds)
                cooldown_fn = getattr(self.proxy_binding, "cooldown_snapshot", None)
                cooldowns_by_id = cooldown_fn() if callable(cooldown_fn) else {}
                await self.pause_callback(boundary, cooldowns_by_id)
                excluded_ids.clear()
                await self.wait_fn(wait_seconds)

    def _request_options(self, target_url: str, selection: Any) -> dict[str, Any]:
        options_by_name: dict[str, Any] = {}
        if selection is not None:
            options_by_name.update(dict(getattr(selection, "request_options", {}) or {}))
        elif self.proxy_binding is not None and callable(getattr(self.proxy_binding, "proxy_url", None)):
            proxy_url = self.proxy_binding.proxy_url(target_url)
            if proxy_url:
                options_by_name["proxy"] = proxy_url
        if "ssl" not in options_by_name:
            options_by_name["ssl"] = self._default_ssl
        return options_by_name

    def _defer_proxy(self, selection: Any, delay_seconds: float) -> None:
        if selection is None or self.proxy_binding is None:
            return
        self.proxy_deferrals += 1
        proxy_id = getattr(selection, "proxy_id", None)
        defer_fn = getattr(self.proxy_binding, "defer", None)
        if proxy_id and callable(defer_fn):
            defer_fn(proxy_id, _boundary_from_delay(delay_seconds))

    def _observe_latency(self, selection: Any, elapsed_ms: float) -> None:
        if selection is None or self.proxy_binding is None:
            return
        proxy_id = getattr(selection, "proxy_id", None)
        observe_fn = getattr(self.proxy_binding, "observe_latency", None)
        if proxy_id and callable(observe_fn):
            observe_fn(proxy_id, elapsed_ms)

    async def _read_bounded_body(self, response: aiohttp.ClientResponse) -> bytes:
        chunks: list[bytes] = []
        total_bytes = 0
        async for chunk in response.content.iter_chunked(_CHUNK_BYTES):
            await self.cancel_check()
            total_bytes += len(chunk)
            require(total_bytes <= MAX_RESPONSE_BYTES, "apn_namci_directory_response_too_large")
            chunks.append(chunk)
        return b"".join(chunks)

    async def _handle_non_200(
        self,
        status_code: int,
        retry_after: str | None,
        selection: Any,
        send_epoch: int,
        send_limit: int,
    ) -> None:
        if status_code in _HOLD_STATUSES or status_code == 429:
            default_cd = PROXY_429_COOLDOWN_SECONDS if status_code == 429 else PROXY_403_COOLDOWN_SECONDS
            delay = _parse_retry_delay(retry_after, default_cd)
            self._defer_proxy(selection, delay)
            self.slots.observe_outcome("throttle", send_epoch=send_epoch, send_limit=send_limit)
            if self.uses_proxy_pool and status_code == 429:
                cooldown_fn = getattr(self.proxy_binding, "cooldown_snapshot", None)
                if callable(cooldown_fn):
                    await self.pause_callback(_boundary_from_delay(delay), cooldown_fn())
            if status_code in _HOLD_STATUSES:
                self._consecutive_denials += 1
                if not self.uses_proxy_pool or self._consecutive_denials >= _MAX_CONSECUTIVE_DENIALS:
                    raise ApnNamciDirectoryError(f"apn_namci_directory_publisher_hold:http_{status_code}")
            raise _RetryableFetchError(f"apn_namci_directory_http_{status_code}", should_exclude_proxy=True)
        if status_code in _TRANSIENT_STATUSES:
            self.slots.observe_outcome("transient", send_epoch=send_epoch, send_limit=send_limit)
            raise _RetryableFetchError(f"apn_namci_directory_http_{status_code}", should_exclude_proxy=True)
        raise ApnNamciDirectoryError(f"apn_namci_directory_http_{status_code}")

    async def _send_once(self, target_url: str, *, referer: str, selection: Any) -> tuple[str, str]:
        options_by_name = self._request_options(target_url, selection)
        await self.slots.wait_outage_probe(self.wait_fn)
        async with self.slots.acquire_slot() as (send_epoch, send_limit):
            wait_for = await self.slots.reserve_send_delay()
            if wait_for > 0.0:
                await self.wait_fn(wait_for)
            self.origin_requests += 1
            require(self.origin_requests <= self.max_requests, "apn_namci_directory_request_budget_exceeded")
            started_at = self.clock_fn()
            try:
                async with self._active_session().get(
                    target_url,
                    headers=_request_headers(referer),
                    allow_redirects=False,
                    auto_decompress=False,
                    timeout=aiohttp.ClientTimeout(total=self.request_timeout),
                    **options_by_name,
                ) as response:
                    status_code = int(response.status)
                    retry_after = response.headers.get("Retry-After")
                    encoding = str(response.headers.get("Content-Encoding") or "").strip().lower()
                    if status_code != 200:
                        await self._handle_non_200(status_code, retry_after, selection, send_epoch, send_limit)
                    raw_bytes = await self._read_bounded_body(response)
            except (aiohttp.ClientError, TimeoutError) as error:
                if isinstance(error, _PROXY_ERROR_TYPES):
                    self._defer_proxy(selection, 15.0)
                self.slots.observe_outcome("transient", send_epoch=send_epoch, send_limit=send_limit)
                raise _RetryableFetchError("apn_namci_directory_transport_failed", should_exclude_proxy=True) from error
            elapsed_ms = (self.clock_fn() - started_at) * 1000.0
            self._consecutive_denials = 0
            self.slots.observe_outcome("healthy", send_epoch=send_epoch, send_limit=send_limit)
            self._observe_latency(selection, elapsed_ms)
            decoded_bytes = _decode_compressed_bytes(raw_bytes, encoding)
            return decoded_bytes.decode("utf-8", errors="replace"), hashlib.sha256(decoded_bytes).hexdigest()

    async def fetch_html(self, target_url: str, *, referer: str = ENDPOINT_SCOPE) -> tuple[str, str]:
        """Fetch one verified NAMCI HTML page with adaptive pacing and proxy rotation on throttling."""
        checked_url = validated_url(target_url)
        excluded_ids: set[str] = set()
        max_attempts = _MAX_ATTEMPTS if self.uses_proxy_pool else _DIRECT_MAX_ATTEMPTS
        last_code = "apn_namci_directory_transport_failed"

        for attempt in range(1, max_attempts + 1):
            await self.cancel_check()
            selection = await self._acquire_proxy_selection(checked_url, excluded_ids)
            try:
                return await self._send_once(checked_url, referer=referer, selection=selection)
            except _RetryableFetchError as error:
                last_code = error.code
                proxy_id = getattr(selection, "proxy_id", None) if selection is not None else None
                if error.should_exclude_proxy and proxy_id:
                    if len(excluded_ids) >= _MAX_EXCLUDED_PROXIES:
                        excluded_ids.clear()
                    excluded_ids.add(proxy_id)
                if attempt == max_attempts:
                    break
                if self.slots.is_in_outage:
                    await self.slots.wait_outage_probe(self.wait_fn)
                elif not self.uses_proxy_pool:
                    await self.wait_fn(min(30.0, 1.5 ** (attempt - 1)))
        raise ApnNamciDirectoryError(last_code)

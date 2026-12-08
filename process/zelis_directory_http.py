# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Bounded 50-egress adaptive HTTPS transport for Zelis multi-network directory capture."""

from __future__ import annotations

import asyncio
import hashlib
import ssl
import time
import zlib
from datetime import UTC, datetime, timedelta
from typing import Any

import aiohttp

from process.ext.source_http_proxy import SourceProxyUnavailable
from process.first_health_directory_pacing import FirstHealthAdaptiveSlots
from process.vsp_directory_http import retry_delay
from process.zelis_directory_contract import (
    INITIAL_PROXY_CONCURRENCY,
    MAX_ORIGIN_REQUESTS,
    MAX_PROXY_CONCURRENCY,
    MAX_REQUESTS_PER_SECOND,
    MAX_RESPONSE_BYTES,
    PROXY_403_COOLDOWN_SECONDS,
    PROXY_429_COOLDOWN_SECONDS,
    PROXY_RATE_PER_SLOT,
    REQUEST_TIMEOUT_SECONDS,
    ZelisDirectoryError,
    ZelisProxyDeferredError,
    require,
    validated_url,
    zelis_request_headers,
)

_TRANSIENT_STATUSES = frozenset({408, 423, 425, 500, 502, 503, 504})
_CHALLENGE_STATUSES = frozenset({401, 403})
_PROXY_ERROR_TYPES = (aiohttp.ClientProxyConnectionError, aiohttp.ClientConnectorError)
_MAX_ATTEMPTS = 12
_MAX_UNAVAILABLE_WAITS = 6
_MIN_POOL_WAIT_SECONDS = 5.0
_MAX_POOL_WAIT_SECONDS = 300.0
_MAX_CONSECUTIVE_DENIALS = 50


async def _noop_async(*_args: object, **_kwargs: object) -> None:
    return None


def _decode_compressed(raw_bytes: bytes, encoding: str) -> bytes:
    if encoding in {"", "identity"}:
        return raw_bytes
    if encoding == "gzip":
        wbits = 16 + zlib.MAX_WBITS
    elif encoding == "deflate":
        wbits = zlib.MAX_WBITS
    else:
        raise ZelisDirectoryError("zelis_directory_response_encoding_invalid")
    decompressor = zlib.decompressobj(wbits)
    chunks: list[bytes] = []
    total_bytes = 0
    for offset in range(0, len(raw_bytes), 65536):
        piece = decompressor.decompress(raw_bytes[offset : offset + 65536], MAX_RESPONSE_BYTES - total_bytes + 1)
        total_bytes += len(piece)
        require(total_bytes <= MAX_RESPONSE_BYTES, "zelis_directory_response_too_large")
        chunks.append(piece)
    tail = decompressor.flush(MAX_RESPONSE_BYTES - total_bytes + 1)
    total_bytes += len(tail)
    require(total_bytes <= MAX_RESPONSE_BYTES and decompressor.eof, "zelis_directory_response_too_large")
    chunks.append(tail)
    return b"".join(chunks)


def _parse_retry_delay(header_value: str | None, default_seconds: float) -> float:
    if header_value is None:
        return default_seconds
    try:
        return float(retry_delay(header_value))
    except ValueError as error:
        raise ZelisDirectoryError("zelis_directory_retry_after_invalid") from error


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


def _is_challenge_body(content_type: str, body_bytes: bytes) -> bool:
    if "html" in content_type:
        return True
    stripped = body_bytes.lstrip()[:32].lower()
    return stripped.startswith((b"<!doctype", b"<html", b"<script", b"<meta"))


class ZelisHTTPTransport:
    """50-egress round-robin HTTPS transport with Imperva 403/429 proxy deferral."""

    def __init__(
        self,
        binding=None,
        *,
        pause=None,
        max_requests: int = MAX_ORIGIN_REQUESTS,
        max_concurrency: int = MAX_PROXY_CONCURRENCY,
        cancel_check=None,
        overrides_by_key: dict[str, Any] | None = None,
    ):
        overrides = overrides_by_key or {}
        self.binding = binding
        self.pause = pause or _noop_async
        self.max_requests = int(max_requests)
        self.cancel_check = cancel_check or _noop_async
        self.wait = overrides.get("wait", asyncio.sleep)
        self.clock = overrides.get("clock", time.monotonic)
        self._session_factory = overrides.get("session_factory")
        self._shared_session: aiohttp.ClientSession | None = overrides.get("session")
        self._owned_session: aiohttp.ClientSession | None = None
        self.request_timeout = float(overrides.get("request_timeout", REQUEST_TIMEOUT_SECONDS))
        self.max_attempts = int(overrides.get("max_attempts", _MAX_ATTEMPTS))
        self.max_consecutive_denials = int(overrides.get("max_consecutive_denials", _MAX_CONSECUTIVE_DENIALS))
        capacity = max(1, min(int(max_concurrency), FirstHealthAdaptiveSlots.MAX_CAPACITY))
        initial_limit = min(capacity, int(overrides.get("initial_concurrency", INITIAL_PROXY_CONCURRENCY)))
        self.slots = FirstHealthAdaptiveSlots(
            capacity=capacity,
            initial_limit=initial_limit,
            max_rps=float(overrides.get("max_rps", MAX_REQUESTS_PER_SECOND)),
            rate_per_slot=float(overrides.get("rate_per_slot", PROXY_RATE_PER_SLOT)),
            fixed_interval=None if overrides.get("min_interval") is None else float(overrides["min_interval"]),
            clock=self.clock,
        )
        self._default_ssl = ssl.create_default_context()
        self.origin_requests = 0
        self.proxy_deferrals = 0
        self.challenge_deferrals = 0
        self.distinct_proxies_used: set[str] = set()
        self._consecutive_denials = 0
        self._cursor_seq = 0

    async def close(self) -> None:
        """Close any internally created aiohttp session."""
        if self._owned_session is not None:
            await self._owned_session.close()
            self._owned_session = None

    def transport_snapshot(self) -> dict[str, int | float]:
        """Return bounded transport and egress-pool utilization telemetry."""
        return {
            "origin_requests": self.origin_requests,
            "proxy_deferrals": self.proxy_deferrals,
            "challenge_deferrals": self.challenge_deferrals,
            "distinct_proxies_used": len(self.distinct_proxies_used),
            **self.slots.snapshot(),
        }

    def _get_session(self) -> aiohttp.ClientSession:
        if self._shared_session is not None:
            return self._shared_session
        if self._session_factory is not None:
            self._shared_session = self._session_factory()
            return self._shared_session
        if self._owned_session is None:
            connector = aiohttp.TCPConnector(limit=self.slots.capacity + 4, keepalive_timeout=60.0, ttl_dns_cache=300)
            self._owned_session = aiohttp.ClientSession(connector=connector)
        return self._owned_session

    def _request_options(self, proxy_selection) -> dict[str, Any]:
        if proxy_selection is None:
            return {"ssl": self._default_ssl}
        options_by_name = dict(getattr(proxy_selection, "request_options", {}) or {})
        if "ssl" not in options_by_name:
            options_by_name["ssl"] = self._default_ssl
        return options_by_name

    def _defer_proxy(self, proxy_selection, delay_seconds: float, *, is_challenge: bool = False) -> None:
        self.proxy_deferrals += 1
        if is_challenge:
            self.challenge_deferrals += 1
        proxy_id = getattr(proxy_selection, "proxy_id", None)
        defer_fn = getattr(self.binding, "defer", None)
        if proxy_id and callable(defer_fn):
            defer_fn(proxy_id, _boundary_from_delay(delay_seconds))

    def _observe_latency(self, proxy_selection, elapsed_ms: float) -> None:
        proxy_id = getattr(proxy_selection, "proxy_id", None)
        observe_fn = getattr(self.binding, "observe_latency", None)
        if proxy_id and callable(observe_fn):
            observe_fn(proxy_id, elapsed_ms)

    async def _select_proxy(self, target_url: str, excluded_ids: set[str], *, has_challenge_denial: bool):
        if self.binding is None:
            return None
        unavailable_waits = 0
        while True:
            await self.cancel_check()
            self._cursor_seq += 1
            cursor_key = f"zelis:{self._cursor_seq}"
            try:
                selection = self.binding.select(target_url, cursor_key, frozenset(excluded_ids))
                proxy_id = getattr(selection, "proxy_id", None)
                if proxy_id:
                    self.distinct_proxies_used.add(proxy_id)
                return selection
            except SourceProxyUnavailable as error:
                if has_challenge_denial:
                    raise ZelisDirectoryError("zelis_directory_all_proxies_challenged") from error
                unavailable_waits += 1
                require(unavailable_waits <= _MAX_UNAVAILABLE_WAITS, "zelis_directory_proxy_pool_exhausted")
                wait_seconds = _pool_wait_seconds(getattr(error, "retry_not_before", None))
                boundary = getattr(error, "retry_not_before", None) or _boundary_from_delay(wait_seconds)
                cooldown_fn = getattr(self.binding, "cooldown_snapshot", None)
                cooldowns = cooldown_fn() if callable(cooldown_fn) else {}
                await self.pause(boundary, cooldowns)
                excluded_ids.clear()
                await self.wait(wait_seconds)

    async def _read_bounded_body(self, response: aiohttp.ClientResponse) -> bytes:
        chunks: list[bytes] = []
        total_bytes = 0
        async for chunk in response.content.iter_chunked(65536):
            await self.cancel_check()
            total_bytes += len(chunk)
            require(total_bytes <= MAX_RESPONSE_BYTES, "zelis_directory_response_too_large")
            chunks.append(chunk)
        return b"".join(chunks)

    async def _handle_challenge_or_throttle(
        self,
        status_code: int,
        retry_after: str | None,
        proxy_selection,
        send_epoch: int,
        send_limit: int,
    ) -> None:
        is_challenge = status_code in _CHALLENGE_STATUSES or status_code == 200
        default_delay = PROXY_403_COOLDOWN_SECONDS if is_challenge else PROXY_429_COOLDOWN_SECONDS
        delay_seconds = _parse_retry_delay(retry_after, default_delay)
        self.slots.observe_outcome("throttle", send_epoch=send_epoch, send_limit=send_limit)
        if self.binding is None:
            code = "zelis_directory_http_403_blocked" if is_challenge else f"zelis_directory_http_{status_code}"
            raise ZelisDirectoryError(code)
        self._defer_proxy(proxy_selection, delay_seconds, is_challenge=is_challenge)
        cooldown_fn = getattr(self.binding, "cooldown_snapshot", None)
        if callable(cooldown_fn) and status_code == 429:
            await self.pause(_boundary_from_delay(delay_seconds), cooldown_fn())
        if is_challenge:
            self._consecutive_denials += 1
            require(
                self._consecutive_denials < self.max_consecutive_denials,
                "zelis_directory_all_proxies_challenged",
            )
            raise ZelisProxyDeferredError("zelis_directory_proxy_challenged")
        raise ZelisProxyDeferredError("zelis_directory_proxy_throttled")

    async def _send_once(self, target_url: str, proxy_selection) -> bytes:
        session = self._get_session()
        options_by_name = self._request_options(proxy_selection)
        await self.slots.wait_outage_probe(self.wait)
        async with self.slots.acquire_slot() as (send_epoch, send_limit):
            wait_for = await self.slots.reserve_send_delay()
            if wait_for > 0.0:
                await self.wait(wait_for)
            self.origin_requests += 1
            require(self.origin_requests <= self.max_requests, "zelis_directory_request_budget_exceeded")
            started_at = self.clock()
            try:
                async with session.get(
                    target_url,
                    headers=zelis_request_headers(),
                    allow_redirects=False,
                    auto_decompress=False,
                    timeout=aiohttp.ClientTimeout(total=self.request_timeout),
                    **options_by_name,
                ) as response:
                    status_code = int(response.status)
                    retry_after = response.headers.get("Retry-After")
                    content_type = str(response.headers.get("Content-Type") or "").lower()
                    encoding = str(response.headers.get("Content-Encoding") or "").strip().lower()
                    if status_code in _CHALLENGE_STATUSES or status_code == 429:
                        await self._handle_challenge_or_throttle(
                            status_code, retry_after, proxy_selection, send_epoch, send_limit
                        )
                    if status_code in _TRANSIENT_STATUSES:
                        self.slots.observe_outcome("transient", send_epoch=send_epoch, send_limit=send_limit)
                        raise ZelisProxyDeferredError(f"zelis_directory_transient_http_{status_code}")
                    if status_code != 200:
                        raise ZelisDirectoryError(f"zelis_directory_http_{status_code}")
                    raw_bytes = await self._read_bounded_body(response)
            except (aiohttp.ClientError, TimeoutError) as error:
                if isinstance(error, _PROXY_ERROR_TYPES) and self.binding is not None:
                    self._defer_proxy(proxy_selection, 15.0)
                self.slots.observe_outcome("transient", send_epoch=send_epoch, send_limit=send_limit)
                raise
            decoded_bytes = _decode_compressed(raw_bytes, encoding)
            if _is_challenge_body(content_type, decoded_bytes):
                await self._handle_challenge_or_throttle(200, None, proxy_selection, send_epoch, send_limit)
            elapsed_ms = (self.clock() - started_at) * 1000.0
            self._consecutive_denials = 0
            self.slots.observe_outcome("healthy", send_epoch=send_epoch, send_limit=send_limit)
            self._observe_latency(proxy_selection, elapsed_ms)
            return decoded_bytes

    async def get_json_bytes(self, raw_url: str) -> tuple[bytes, str]:
        """Fetch verified JSON bytes via the 50-egress pool, rotating deferred proxies cleanly."""
        target_url = validated_url(raw_url)
        excluded_ids: set[str] = set()
        has_challenge_denial = False
        last_error: Exception | None = None

        for attempt in range(1, self.max_attempts + 1):
            await self.cancel_check()
            proxy_selection = await self._select_proxy(
                target_url, excluded_ids, has_challenge_denial=has_challenge_denial
            )
            proxy_id = getattr(proxy_selection, "proxy_id", None)
            try:
                body_bytes = await self._send_once(target_url, proxy_selection)
                return body_bytes, hashlib.sha256(body_bytes).hexdigest()
            except ZelisProxyDeferredError as error:
                last_error = error
                if proxy_id:
                    excluded_ids.add(proxy_id)
                if str(error) == "zelis_directory_proxy_challenged":
                    has_challenge_denial = True
                if attempt == self.max_attempts:
                    break
                if str(error).startswith("zelis_directory_transient_http_"):
                    await self.wait(min(30.0, 1.5 * attempt))
            except (aiohttp.ClientError, TimeoutError) as error:
                last_error = error
                if proxy_id:
                    excluded_ids.add(proxy_id)
                if attempt == self.max_attempts:
                    break
                await self.wait(min(30.0, 1.5 * attempt))

        if has_challenge_denial:
            raise ZelisDirectoryError("zelis_directory_all_proxies_challenged") from last_error
        raise ZelisDirectoryError("zelis_directory_request_retries_exhausted") from last_error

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


def _parse_iso_utc(raw_boundary: str) -> datetime | None:
    try:
        parsed = datetime.fromisoformat(raw_boundary)
    except ValueError:
        return None
    return parsed.astimezone(UTC) if parsed.tzinfo is not None else parsed.replace(tzinfo=UTC)


def _cooldown_boundaries_from_snapshot(snapshot: object) -> dict[str, datetime | None]:
    if not isinstance(snapshot, dict):
        return {}
    boundaries_by_proxy: dict[str, datetime | None] = {}
    raw_entries = snapshot.get("cooldowns")
    if isinstance(raw_entries, list):
        for entry in raw_entries:
            if not isinstance(entry, dict) or not isinstance(entry.get("proxy_id"), str):
                continue
            raw_boundary = entry.get("retry_not_before")
            if raw_boundary is None:
                boundaries_by_proxy[entry["proxy_id"]] = None
            elif isinstance(raw_boundary, str) and (parsed := _parse_iso_utc(raw_boundary)) is not None:
                boundaries_by_proxy[entry["proxy_id"]] = parsed
        return boundaries_by_proxy
    for proxy_id, raw_boundary in snapshot.items():
        if not isinstance(proxy_id, str):
            continue
        if raw_boundary is None:
            boundaries_by_proxy[proxy_id] = None
        elif isinstance(raw_boundary, str) and (parsed := _parse_iso_utc(raw_boundary)) is not None:
            boundaries_by_proxy[proxy_id] = parsed
    return boundaries_by_proxy


def _boundary_from_delay(seconds: float) -> str:
    return (datetime.now(UTC) + timedelta(seconds=seconds)).isoformat().replace("+00:00", "Z")


def _pool_wait_seconds(retry_not_before: str | None) -> float:
    if not retry_not_before:
        return PROXY_429_COOLDOWN_SECONDS
    parsed = _parse_iso_utc(retry_not_before)
    if parsed is None:
        return PROXY_429_COOLDOWN_SECONDS
    remaining = (parsed - datetime.now(UTC)).total_seconds()
    if remaining <= 0.0:
        return _MIN_POOL_WAIT_SECONDS
    return max(_MIN_POOL_WAIT_SECONDS, min(_MAX_POOL_WAIT_SECONDS, remaining + 0.05))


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
        self.max_challenge_rotations = int(overrides.get("max_challenge_rotations", MAX_PROXY_CONCURRENCY))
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
        self._on_request_reserve = overrides.get("on_request_reserve")
        self._defer_until_by_proxy: dict[str, datetime] = {}
        self._challenge_until_by_proxy: dict[str, datetime] = {}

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
        deadline = datetime.now(UTC) + timedelta(seconds=delay_seconds)
        boundary = deadline.isoformat().replace("+00:00", "Z")
        if proxy_id:
            prev_defer = self._defer_until_by_proxy.get(proxy_id)
            self._defer_until_by_proxy[proxy_id] = deadline if prev_defer is None else max(prev_defer, deadline)
            if is_challenge:
                prev_challenge = self._challenge_until_by_proxy.get(proxy_id)
                self._challenge_until_by_proxy[proxy_id] = (
                    deadline if prev_challenge is None else max(prev_challenge, deadline)
                )
        defer_fn = getattr(self.binding, "defer", None)
        if proxy_id and callable(defer_fn):
            defer_fn(proxy_id, boundary)

    def _observe_latency(self, proxy_selection, elapsed_ms: float) -> None:
        proxy_id = getattr(proxy_selection, "proxy_id", None)
        observe_fn = getattr(self.binding, "observe_latency", None)
        if proxy_id and callable(observe_fn):
            observe_fn(proxy_id, elapsed_ms)

    def _active_cooldown_map(self, now: datetime) -> dict[str, datetime | None]:
        cooldown_fn = getattr(self.binding, "cooldown_snapshot", None)
        boundaries_by_proxy = _cooldown_boundaries_from_snapshot(cooldown_fn()) if callable(cooldown_fn) else {}
        for proxy_id, deadline in self._defer_until_by_proxy.items():
            if deadline <= now:
                continue
            if proxy_id not in boundaries_by_proxy:
                boundaries_by_proxy[proxy_id] = deadline
            elif boundaries_by_proxy[proxy_id] is not None and deadline > boundaries_by_proxy[proxy_id]:
                boundaries_by_proxy[proxy_id] = deadline
        return boundaries_by_proxy

    def _is_proxy_challenged(self, proxy_id: str, now: datetime) -> bool:
        deadline = self._challenge_until_by_proxy.get(proxy_id)
        return deadline is not None and deadline > now

    def _ensure_proxy_eligible(self, proxy_selection) -> None:
        proxy_id = getattr(proxy_selection, "proxy_id", None)
        if not proxy_id or self.binding is None:
            return
        now = datetime.now(UTC)
        boundaries_by_proxy = self._active_cooldown_map(now)
        if proxy_id not in boundaries_by_proxy:
            return
        boundary = boundaries_by_proxy[proxy_id]
        if boundary is None or boundary > now:
            if self._is_proxy_challenged(proxy_id, now):
                raise ZelisProxyDeferredError("zelis_directory_proxy_challenged")
            raise ZelisProxyDeferredError("zelis_directory_proxy_throttled")

    def _select_from_binding(self, target_url: str, excluded_ids: set[str]):
        select_random = getattr(self.binding, "select_random_https", None)
        if callable(select_random):
            return select_random(target_url, frozenset(excluded_ids))
        cursor_key = f"zelis:{self._cursor_seq}"
        self._cursor_seq = (self._cursor_seq + 1) % self.slots.capacity
        return self.binding.select(target_url, cursor_key, frozenset(excluded_ids))

    def _recoverable_pool_boundary(self, error_boundary: str | None, *, has_challenge_denial: bool) -> str | None:
        now = datetime.now(UTC)
        boundaries_by_proxy = self._active_cooldown_map(now)
        non_challenged_boundaries = [
            boundary
            for proxy_id, boundary in boundaries_by_proxy.items()
            if boundary is not None and boundary > now and not self._is_proxy_challenged(proxy_id, now)
        ]
        if non_challenged_boundaries:
            return min(non_challenged_boundaries).isoformat().replace("+00:00", "Z")
        if not has_challenge_denial:
            return error_boundary
        if error_boundary is not None and not callable(getattr(self.binding, "cooldown_snapshot", None)):
            return error_boundary
        return None

    async def _select_proxy(self, target_url: str, excluded_ids: set[str], *, has_challenge_denial: bool):
        if self.binding is None:
            return None
        unavailable_waits = 0
        while True:
            await self.cancel_check()
            try:
                selection = self._select_from_binding(target_url, excluded_ids)
                proxy_id = getattr(selection, "proxy_id", None)
                if proxy_id:
                    self.distinct_proxies_used.add(proxy_id)
                return selection
            except SourceProxyUnavailable as error:
                error_boundary = getattr(error, "retry_not_before", None)
                recoverable = self._recoverable_pool_boundary(error_boundary, has_challenge_denial=has_challenge_denial)
                if has_challenge_denial and recoverable is None:
                    raise ZelisDirectoryError("zelis_directory_all_proxies_challenged") from error
                unavailable_waits += 1
                require(unavailable_waits <= _MAX_UNAVAILABLE_WAITS, "zelis_directory_proxy_pool_exhausted")
                effective_boundary = recoverable or error_boundary
                wait_seconds = _pool_wait_seconds(effective_boundary)
                boundary = effective_boundary or _boundary_from_delay(wait_seconds)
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
            await self.cancel_check()
            self._ensure_proxy_eligible(proxy_selection)
            require(self.origin_requests < self.max_requests, "zelis_directory_request_budget_exceeded")
            self.origin_requests += 1
            if self._on_request_reserve is not None:
                self._on_request_reserve(self.origin_requests)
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

    def _has_remaining_eligible_proxy(self, target_url: str, excluded_ids: set[str]) -> bool:
        if self.binding is None:
            return False
        try:
            self._select_from_binding(target_url, excluded_ids)
            return True
        except SourceProxyUnavailable as error:
            error_boundary = getattr(error, "retry_not_before", None)
            return self._recoverable_pool_boundary(error_boundary, has_challenge_denial=True) is not None

    async def get_json_bytes(self, raw_url: str) -> tuple[bytes, str]:
        """Fetch verified JSON bytes via the 50-egress pool, rotating deferred proxies cleanly."""
        target_url = validated_url(raw_url)
        excluded_ids: set[str] = set()
        has_challenge_denial = False
        has_non_challenge_retry = False
        retry_attempts = 0
        challenge_rotations = 0
        last_error: Exception | None = None

        while True:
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
                    challenge_rotations += 1
                    if challenge_rotations >= self.max_challenge_rotations:
                        break
                    continue
                has_non_challenge_retry = True
                retry_attempts += 1
                if retry_attempts >= self.max_attempts:
                    break
                if str(error).startswith("zelis_directory_transient_http_"):
                    await self.wait(min(30.0, 1.5 * retry_attempts))
            except (aiohttp.ClientError, TimeoutError) as error:
                last_error = error
                has_non_challenge_retry = True
                if proxy_id:
                    excluded_ids.add(proxy_id)
                retry_attempts += 1
                if retry_attempts >= self.max_attempts:
                    break
                await self.wait(min(30.0, 1.5 * retry_attempts))

        if (
            has_challenge_denial
            and not has_non_challenge_retry
            and not self._has_remaining_eligible_proxy(target_url, excluded_ids)
        ):
            raise ZelisDirectoryError("zelis_directory_all_proxies_challenged") from last_error
        raise ZelisDirectoryError("zelis_directory_request_retries_exhausted") from last_error

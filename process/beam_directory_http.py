# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Bounded adaptive HTTP transport for the Beam Benefits public dentist search API."""

from __future__ import annotations

import asyncio
import hashlib
import ssl
import time
import zlib
from datetime import UTC, datetime, timedelta

import aiohttp

from process.beam_directory_contract import (
    INITIAL_PROXY_CONCURRENCY,
    MAX_PROXY_CONCURRENCY,
    MAX_REQUESTS_PER_SECOND,
    MAX_RESPONSE_BYTES,
    MIN_REQUEST_INTERVAL,
    PROXY_403_COOLDOWN_SECONDS,
    PROXY_429_COOLDOWN_SECONDS,
    BeamDirectoryError,
    is_ungeocodable_response,
    request_key,
    require,
    validated_url,
)
from process.beam_directory_pacing import BeamAdaptiveSlots
from process.ext.source_http_proxy import SourceProxyUnavailable
from process.vsp_directory_http import retry_delay, strict_json

_TRANSIENT_STATUSES = frozenset({408, 423, 425, 500, 502, 503, 504})
_REQUEST_TIMEOUT_SECONDS = 30.0
_MAX_ATTEMPTS = 3
_MAX_PROXY_ATTEMPTS = 8
_MIN_POOL_WAIT_SECONDS = 5.0
_MAX_POOL_WAIT_SECONDS = 300.0


async def _noop():
    return None


def _decode_compressed(raw_bytes, encoding):
    if encoding in {"", "identity"}:
        return raw_bytes
    require(encoding == "gzip", "beam_response_encoding_invalid")
    decompressor = zlib.decompressobj(16 + zlib.MAX_WBITS)
    chunks = []
    total = 0
    for offset in range(0, len(raw_bytes), 65536):
        piece = decompressor.decompress(raw_bytes[offset : offset + 65536], MAX_RESPONSE_BYTES - total + 1)
        total += len(piece)
        require(total <= MAX_RESPONSE_BYTES, "beam_response_length_invalid")
        chunks.append(piece)
    tail = decompressor.flush(MAX_RESPONSE_BYTES - total + 1)
    total += len(tail)
    require(total <= MAX_RESPONSE_BYTES and decompressor.eof, "beam_response_length_invalid")
    chunks.append(tail)
    return b"".join(chunks)


def _decode_json_body(raw_bytes):
    try:
        return strict_json(raw_bytes)
    except ValueError as error:
        raise BeamDirectoryError("beam_response_json_invalid") from error


def _parse_retry_delay(header, default_seconds):
    if header is None:
        return default_seconds
    try:
        return retry_delay(header)
    except ValueError as error:
        raise BeamDirectoryError("beam_retry_after_invalid") from error


def _boundary_from_delay(seconds: float) -> str:
    return (datetime.now(UTC) + timedelta(seconds=seconds)).isoformat()


def _pool_wait_seconds(retry_not_before: str | None) -> float:
    if not retry_not_before:
        return PROXY_429_COOLDOWN_SECONDS
    try:
        remaining = (datetime.fromisoformat(retry_not_before) - datetime.now(UTC)).total_seconds()
    except ValueError:
        return PROXY_429_COOLDOWN_SECONDS
    return max(_MIN_POOL_WAIT_SECONDS, min(_MAX_POOL_WAIT_SECONDS, remaining))


class BeamHTTP:
    """Execute dentist searches with adaptive AIMD pacing over direct TLS or a verified proxy pool."""

    def __init__(
        self,
        session,
        proxy_binding=None,
        *,
        pause,
        max_requests=25000,
        min_interval=MIN_REQUEST_INTERVAL,
        sleep=asyncio.sleep,
        cancel_check=_noop,
    ):
        require(proxy_binding is None or callable(getattr(proxy_binding, "select", None)), "beam_source_proxy_invalid")
        require(callable(pause) and type(max_requests) is int and max_requests > 0, "beam_http_configuration_invalid")
        self.session = session
        self.binding = proxy_binding
        self._direct_tls = ssl.create_default_context() if proxy_binding is None else None
        self.pause = pause
        self.max_requests = max_requests
        self.min_interval = min_interval
        self.sleep = sleep
        self.cancel_check = cancel_check
        self.requests = 0
        self.proxy_deferrals = 0
        self.proxy_pool_waits = 0
        if proxy_binding is None:
            capacity = 1
            initial = 1
            fixed_interval = min_interval
        else:
            capacity = MAX_PROXY_CONCURRENCY
            initial = INITIAL_PROXY_CONCURRENCY
            fixed_interval = None if min_interval == MIN_REQUEST_INTERVAL else min_interval
        self.slots = BeamAdaptiveSlots(
            capacity=capacity,
            initial_limit=initial,
            max_rps=MAX_REQUESTS_PER_SECOND,
            fixed_interval=fixed_interval,
            clock=time.monotonic,
        )

    @property
    def clock(self):
        """Return the monotonic clock callable used by adaptive pacing."""
        return self.slots.clock

    @clock.setter
    def clock(self, clock_fn):
        """Override the monotonic clock callable for deterministic pacing tests."""
        self.slots.clock = clock_fn

    @property
    def max_concurrency(self) -> int:
        """Return the hard ceiling on concurrent in-flight requests."""
        return self.slots.capacity

    @property
    def effective_concurrency(self) -> int:
        """Return the current AIMD-adjusted concurrency limit."""
        return self.slots.limit

    @property
    def pipeline_concurrency(self) -> int:
        """Return the bounded pipeline depth needed to signal healthy saturation."""
        return self.slots.pipeline_concurrency

    def transport_snapshot(self) -> dict[str, int | float]:
        """Return bounded adaptive transport counters for progress and completion proofs."""
        return {
            **self.slots.snapshot(),
            "proxy_deferrals": self.proxy_deferrals,
            "proxy_pool_waits": self.proxy_pool_waits,
        }

    async def wait(self, seconds):
        """Honor pacing or backoff delays while polling cancellation."""
        while seconds > 0:
            await self.cancel_check()
            interval = min(15.0, seconds)
            await self.sleep(interval)
            seconds -= interval
        await self.cancel_check()

    def _request_options(self, selection):
        if self.binding is None:
            return {"ssl": self._direct_tls}
        require(selection is not None, "beam_source_proxy_invalid")
        options_by_name = dict(selection.request_options)
        context = options_by_name.get("ssl")
        require(
            bool(options_by_name.get("proxy"))
            and isinstance(context, ssl.SSLContext)
            and context.check_hostname
            and context.verify_mode == ssl.CERT_REQUIRED,
            "beam_source_proxy_invalid",
        )
        return options_by_name

    def _select_proxy(self, url, key, attempt, excluded_ids):
        if self.binding is None:
            return None
        cursor = key if attempt == 0 else f"{key}:{attempt}"
        excluded = frozenset(excluded_ids)
        try:
            return self.binding.select(url, cursor, exclude_ids=excluded)
        except TypeError:
            return self.binding.select(url, cursor)

    def _cooldowns(self):
        return self.binding.cooldown_snapshot() if self.binding is not None else None

    async def _read_body(self, response):
        length = response.headers.get("Content-Length")
        if length is not None:
            require(
                length.isascii() and length.isdigit() and int(length) <= MAX_RESPONSE_BYTES,
                "beam_response_length_invalid",
            )
        encoding = response.headers.get("Content-Encoding", "identity").strip().lower()
        require(encoding in {"", "identity", "gzip"}, "beam_response_encoding_invalid")
        content_type = response.headers.get("Content-Type", "").split(";", 1)[0].strip().lower()
        require(
            content_type in {"application/json", "application/vnd.api+json"},
            "beam_response_media_type_invalid",
        )
        wire = bytearray()
        async for chunk in response.content.iter_chunked(65536):
            wire.extend(chunk)
            require(len(wire) <= MAX_RESPONSE_BYTES, "beam_response_length_invalid")
        require(length is None or len(wire) == int(length), "beam_response_truncated")
        return _decode_compressed(bytes(wire), encoding)

    async def _exchange(self, url, selection):
        headers_by_name = {
            "Accept": "application/json",
            "Accept-Encoding": "gzip, identity",
            "User-Agent": "HealthPorta-Provider-Directory/1.0",
        }
        async with self.session.request(
            "GET",
            url,
            headers=headers_by_name,
            timeout=aiohttp.ClientTimeout(total=_REQUEST_TIMEOUT_SECONDS, sock_read=_REQUEST_TIMEOUT_SECONDS),
            allow_redirects=False,
            auto_decompress=False,
            **self._request_options(selection),
        ) as response:
            require(str(response.url) == url, "beam_response_url_changed")
            if response.status == 401:
                return "auth_denied", _parse_retry_delay(response.headers.get("Retry-After"), 300.0)
            if response.status in {403, 429}:
                default_hold = (
                    PROXY_429_COOLDOWN_SECONDS
                    if response.status == 429
                    else (PROXY_403_COOLDOWN_SECONDS if self.binding is not None else 300.0)
                )
                return "throttled", (
                    response.status,
                    _parse_retry_delay(response.headers.get("Retry-After"), default_hold),
                )
            if response.status in _TRANSIENT_STATUSES:
                return "transient", _parse_retry_delay(response.headers.get("Retry-After"), 5.0)
            require(response.status in {200, 422}, "beam_http_terminal_status")
            raw = await self._read_body(response)
            decoded = _decode_json_body(raw)
            if response.status == 422:
                require(is_ungeocodable_response(422, decoded), "beam_http_terminal_status")
            else:
                require(not isinstance(decoded, dict) or not decoded.get("errors"), "beam_search_source_error")
            provenance_map = {
                "request_key": request_key(url),
                "url": url,
                "observed_at": datetime.now(UTC).isoformat(),
                "sha256": hashlib.sha256(raw).hexdigest(),
                "byte_count": len(raw),
                "http_status": response.status,
                "proxy_id": selection.proxy_id if selection is not None else None,
            }
            return "ok", (decoded, raw, provenance_map)

    async def _handle_throttled(self, status, delay, selection, excluded_ids, attempt, max_attempts):
        code = "beam_http_rate_limited" if status == 429 else "beam_http_access_denied"
        boundary = _boundary_from_delay(delay)
        if self.binding is None:
            await self.pause(boundary, None)
            raise BeamDirectoryError(code)
        self.binding.defer(selection.proxy_id, boundary)
        self.proxy_deferrals += 1
        excluded_ids.add(selection.proxy_id)
        if attempt >= max_attempts - 1:
            await self.pause(boundary, self._cooldowns())
            raise BeamDirectoryError(code)

    async def _handle_pool_unavailable(self, unavailable, excluded_ids, attempt, max_attempts):
        wait_seconds = _pool_wait_seconds(unavailable.retry_not_before)
        boundary = unavailable.retry_not_before or _boundary_from_delay(wait_seconds)
        self.proxy_pool_waits += 1
        await self.pause(boundary, self._cooldowns())
        if attempt >= max_attempts - 1:
            raise BeamDirectoryError("beam_http_access_denied")
        excluded_ids.clear()
        await self.wait(wait_seconds)

    async def _attempt_once(self, url, selection):
        async with self.slots.acquire_slot() as (send_epoch, send_limit):
            wait_for = await self.slots.reserve_send_delay()
            if wait_for > 0.0:
                await self.wait(wait_for)
            require(self.requests < self.max_requests, "beam_request_budget_exhausted")
            self.requests += 1
            try:
                kind, outcome_detail = await self._exchange(url, selection)
            except aiohttp.ClientError, TimeoutError:
                self.slots.observe_outcome("transient", send_epoch=send_epoch, send_limit=send_limit)
                return "transport_error", None
            if kind == "ok":
                self.slots.observe_outcome("healthy", send_epoch=send_epoch, send_limit=send_limit)
            elif kind in {"auth_denied", "throttled"}:
                self.slots.observe_outcome("throttle", send_epoch=send_epoch, send_limit=send_limit)
            else:
                self.slots.observe_outcome("transient", send_epoch=send_epoch, send_limit=send_limit)
            return kind, outcome_detail

    async def get_json(self, url):
        """Fetch one validated Beam search URL with AIMD adaptive pacing and per-proxy deferral."""
        validated_url(url)
        key = request_key(url)
        max_attempts = _MAX_PROXY_ATTEMPTS if self.binding is not None else _MAX_ATTEMPTS
        excluded_ids: set[str] = set()
        for attempt in range(max_attempts):
            await self.slots.wait_if_outage(self.wait)
            try:
                selection = self._select_proxy(url, key, attempt, excluded_ids)
                self._request_options(selection)
            except SourceProxyUnavailable as unavailable:
                await self._handle_pool_unavailable(unavailable, excluded_ids, attempt, max_attempts)
                continue
            kind, outcome_detail = await self._attempt_once(url, selection)
            if kind == "ok":
                return outcome_detail
            if kind == "auth_denied":
                await self.pause(_boundary_from_delay(outcome_detail), self._cooldowns())
                raise BeamDirectoryError("beam_http_access_denied")
            if kind == "throttled":
                status, delay = outcome_detail
                await self._handle_throttled(status, delay, selection, excluded_ids, attempt, max_attempts)
                continue
            if kind == "transport_error":
                require(attempt < max_attempts - 1, "beam_http_transport_failed")
                backoff = 5.0 * (attempt + 1)
                boundary = _boundary_from_delay(backoff)
                if self.binding is not None:
                    self.binding.defer(selection.proxy_id, boundary)
                    excluded_ids.add(selection.proxy_id)
                await self.pause(boundary, self._cooldowns())
                await self.wait(backoff)
                continue
            backoff = max(outcome_detail, 5.0 * (attempt + 1))
            await self.pause(_boundary_from_delay(backoff), self._cooldowns())
            require(attempt < max_attempts - 1, "beam_http_retry_exhausted")
            await self.wait(backoff)
        raise BeamDirectoryError("beam_http_retry_exhausted")

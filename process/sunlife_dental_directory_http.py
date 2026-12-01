# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Bounded HTTP transport for the Sun Life commercial dental directory API."""

from __future__ import annotations

import asyncio
import hashlib
import json
import ssl
import time
import zlib
from datetime import UTC, datetime, timedelta

import aiohttp

from process.beam_directory_pacing import BeamAdaptiveSlots
from process.ext.source_http_proxy import SourceProxyUnavailable
from process.sunlife_dental_directory_contract import (
    ENDPOINT_SCOPE,
    INITIAL_PROXY_CONCURRENCY,
    MAX_PROXY_CONCURRENCY,
    MAX_REQUESTS_PER_SECOND,
    MAX_RESPONSE_BYTES,
    MIN_REQUEST_INTERVAL,
    PROXY_403_COOLDOWN_SECONDS,
    PROXY_429_COOLDOWN_SECONDS,
    REFERER_URL,
    SEARCH_URL,
    SearchQuery,
    SunLifeDirectoryError,
    require,
    validate_query,
)
from process.vsp_directory_http import retry_delay, strict_json

_TRANSIENT_STATUSES = frozenset({408, 423, 425, 500, 502, 503, 504})
_REQUEST_TIMEOUT_SECONDS = 120.0
_MAX_ATTEMPTS = 3
_MAX_PROXY_ATTEMPTS = 8
_MIN_POOL_WAIT_SECONDS = 5.0
_MAX_POOL_WAIT_SECONDS = 300.0


async def _noop():
    return None


def _decode_compressed(raw_bytes, encoding):
    if encoding in {"", "identity"}:
        return raw_bytes
    require(encoding == "gzip", "sunlife_dental_response_encoding_invalid")
    decompressor = zlib.decompressobj(16 + zlib.MAX_WBITS)
    chunks = []
    total = 0
    for offset in range(0, len(raw_bytes), 65536):
        piece = decompressor.decompress(raw_bytes[offset : offset + 65536], MAX_RESPONSE_BYTES - total + 1)
        total += len(piece)
        require(total <= MAX_RESPONSE_BYTES, "sunlife_dental_response_length_invalid")
        chunks.append(piece)
    tail = decompressor.flush(MAX_RESPONSE_BYTES - total + 1)
    total += len(tail)
    require(total <= MAX_RESPONSE_BYTES and decompressor.eof, "sunlife_dental_response_length_invalid")
    chunks.append(tail)
    return b"".join(chunks)


def _decode_json_body(raw_bytes):
    try:
        return strict_json(raw_bytes)
    except ValueError as error:
        raise SunLifeDirectoryError("sunlife_dental_response_json_invalid") from error


def _parse_retry_delay(header, default_seconds):
    if header is None:
        return default_seconds
    try:
        return retry_delay(header)
    except ValueError as error:
        raise SunLifeDirectoryError("sunlife_dental_retry_after_invalid") from error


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


class SunLifeHTTP:
    """Execute dentist searches with adaptive AIMD pacing over a verified proxy pool."""

    def __init__(
        self,
        session,
        proxy_binding=None,
        *,
        pause,
        max_requests=2000,
        min_interval=MIN_REQUEST_INTERVAL,
        sleep=asyncio.sleep,
        cancel_check=_noop,
    ):
        require(
            proxy_binding is None or callable(getattr(proxy_binding, "select", None)), "sunlife_dental_proxy_invalid"
        )
        require(
            callable(pause) and type(max_requests) is int and max_requests > 0, "sunlife_dental_http_config_invalid"
        )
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
        capacity = 1 if proxy_binding is None else MAX_PROXY_CONCURRENCY
        initial = 1 if proxy_binding is None else INITIAL_PROXY_CONCURRENCY
        fixed_interval = min_interval if proxy_binding is None else None
        self.slots = BeamAdaptiveSlots(
            capacity=capacity,
            initial_limit=initial,
            max_rps=MAX_REQUESTS_PER_SECOND,
            fixed_interval=fixed_interval,
            clock=time.monotonic,
        )

    @property
    def max_concurrency(self) -> int:
        """Return the hard ceiling on concurrent in-flight requests."""
        return self.slots.capacity

    @property
    def pipeline_concurrency(self) -> int:
        """Return the bounded pipeline depth for concurrent query batches."""
        return self.slots.pipeline_concurrency

    def transport_snapshot(self) -> dict[str, object]:
        """Return compact transport pacing telemetry without proxy credentials."""
        return {
            **self.slots.snapshot(),
            "mode": "direct" if self.binding is None else "proxy_pool",
            "proxy_deferrals": self.proxy_deferrals,
            "proxy_pool_waits": self.proxy_pool_waits,
        }

    async def wait(self, seconds: float):
        """Honor pacing or backoff delays while polling cancellation."""
        remaining = seconds
        while remaining > 0.0:
            await self.cancel_check()
            interval = min(15.0, remaining)
            await self.sleep(interval)
            remaining -= interval
        await self.cancel_check()

    def _headers(self) -> dict[str, str]:
        return {
            "Accept": "application/json",
            "Accept-Encoding": "gzip, identity",
            "Content-Type": "application/json; charset=utf-8",
            "Origin": ENDPOINT_SCOPE,
            "Referer": REFERER_URL,
        }

    def _request_options(self, selection):
        if self.binding is None:
            return {"ssl": self._direct_tls}
        require(selection is not None, "sunlife_dental_proxy_invalid")
        options_by_name = dict(selection.request_options)
        context = options_by_name.get("ssl")
        require(
            bool(options_by_name.get("proxy"))
            and isinstance(context, ssl.SSLContext)
            and context.check_hostname
            and context.verify_mode == ssl.CERT_REQUIRED,
            "sunlife_dental_proxy_invalid",
        )
        return options_by_name

    def _select_proxy(self, key: str, attempt: int, excluded_ids: set[str]):
        if self.binding is None:
            return None
        cursor = key if attempt == 0 else f"{key}:{attempt}"
        excluded = frozenset(excluded_ids)
        try:
            return self.binding.select(SEARCH_URL, cursor, exclude_ids=excluded)
        except TypeError:
            return self.binding.select(SEARCH_URL, cursor)

    def _cooldowns(self):
        return self.binding.cooldown_snapshot() if self.binding is not None else None

    async def _read_bounded(self, response) -> bytes:
        length = response.headers.get("Content-Length")
        if length is not None:
            require(
                length.isascii() and length.isdigit() and int(length) <= MAX_RESPONSE_BYTES,
                "sunlife_dental_response_length_invalid",
            )
        encoding = (response.headers.get("Content-Encoding") or "").strip().lower()
        require(encoding in {"", "identity", "gzip"}, "sunlife_dental_response_encoding_invalid")
        wire = bytearray()
        async for chunk in response.content.iter_chunked(65536):
            wire.extend(chunk)
            require(len(wire) <= MAX_RESPONSE_BYTES, "sunlife_dental_response_length_invalid")
        require(length is None or len(wire) == int(length), "sunlife_dental_response_truncated")
        return _decode_compressed(bytes(wire), encoding)

    async def _exchange(self, query: SearchQuery, body_bytes: bytes, selection):
        async with self.session.post(
            SEARCH_URL,
            data=body_bytes,
            headers=self._headers(),
            allow_redirects=False,
            auto_decompress=False,
            timeout=aiohttp.ClientTimeout(total=_REQUEST_TIMEOUT_SECONDS, sock_read=_REQUEST_TIMEOUT_SECONDS),
            **self._request_options(selection),
        ) as response:
            status = int(response.status)
            if status == 401:
                return "auth_denied", _parse_retry_delay(response.headers.get("Retry-After"), 300.0)
            if status in {403, 429}:
                default_wait = PROXY_429_COOLDOWN_SECONDS if status == 429 else PROXY_403_COOLDOWN_SECONDS
                return "throttled", (status, _parse_retry_delay(response.headers.get("Retry-After"), default_wait))
            if status in _TRANSIENT_STATUSES:
                return "transient", _parse_retry_delay(response.headers.get("Retry-After"), 5.0)
            require(status == 200, "sunlife_dental_http_status_invalid")
            raw = await self._read_bounded(response)
            decoded = _decode_json_body(raw)
            provenance_map = {
                "request_key": query.key(),
                "plan_number": query.plan_number,
                "from_state": query.from_state,
                "plan_state": query.plan_state,
                "spec_code": query.spec_code,
                "max_limit": query.max_limit,
                "http_status": status,
                "sha256": hashlib.sha256(raw).hexdigest(),
                "byte_count": len(raw),
                "observed_at": datetime.now(UTC).isoformat(),
                "proxy_id": selection.proxy_id if selection is not None else None,
            }
            return "ok", (decoded, raw, provenance_map)

    async def _handle_throttled(self, status, delay, selection, excluded_ids, attempt, max_attempts):
        code = "sunlife_dental_rate_limited" if status == 429 else "sunlife_dental_access_denied"
        boundary = _boundary_from_delay(delay)
        if self.binding is None:
            await self.pause(boundary, None)
            raise SunLifeDirectoryError(code)
        self.binding.defer(selection.proxy_id, boundary)
        self.proxy_deferrals += 1
        excluded_ids.add(selection.proxy_id)
        if attempt >= max_attempts - 1:
            await self.pause(boundary, self._cooldowns())
            raise SunLifeDirectoryError(code)

    async def _handle_pool_unavailable(self, unavailable, excluded_ids, attempt, max_attempts):
        wait_seconds = _pool_wait_seconds(getattr(unavailable, "retry_not_before", None))
        boundary = getattr(unavailable, "retry_not_before", None) or _boundary_from_delay(wait_seconds)
        self.proxy_pool_waits += 1
        await self.pause(boundary, self._cooldowns())
        if attempt >= max_attempts - 1:
            raise SunLifeDirectoryError("sunlife_dental_proxy_pool_exhausted") from unavailable
        excluded_ids.clear()
        await self.wait(wait_seconds)

    async def _attempt_once(self, query: SearchQuery, body_bytes: bytes, selection):
        async with self.slots.acquire_slot() as (send_epoch, send_limit):
            delay = await self.slots.reserve_send_delay()
            if delay > 0.0:
                await self.wait(delay)
            await self.cancel_check()
            require(self.requests < self.max_requests, "sunlife_dental_request_budget_exceeded")
            self.requests += 1
            try:
                kind, detail = await self._exchange(query, body_bytes, selection)
            except aiohttp.ClientError, TimeoutError:
                self.slots.observe_outcome("transient", send_epoch=send_epoch, send_limit=send_limit)
                return "transport_error", None
            outcome = (
                "healthy" if kind == "ok" else ("throttle" if kind in {"auth_denied", "throttled"} else "transient")
            )
            self.slots.observe_outcome(outcome, send_epoch=send_epoch, send_limit=send_limit)
            return kind, detail

    async def post_search(self, query: SearchQuery):
        """Execute one validated POST search with AIMD pacing and per-proxy deferral."""
        validate_query(query)
        key = query.key()
        body_bytes = json.dumps(query.payload(), separators=(",", ":")).encode("utf-8")
        max_attempts = _MAX_ATTEMPTS if self.binding is None else _MAX_PROXY_ATTEMPTS
        excluded_ids: set[str] = set()
        for attempt in range(max_attempts):
            await self.slots.wait_if_outage(self.wait)
            try:
                selection = self._select_proxy(key, attempt, excluded_ids)
                self._request_options(selection)
            except SourceProxyUnavailable as unavailable:
                await self._handle_pool_unavailable(unavailable, excluded_ids, attempt, max_attempts)
                continue
            kind, detail = await self._attempt_once(query, body_bytes, selection)
            if kind == "ok":
                return detail
            if kind == "auth_denied":
                await self.pause(_boundary_from_delay(detail), self._cooldowns())
                raise SunLifeDirectoryError("sunlife_dental_access_denied")
            if kind == "throttled":
                status, delay = detail
                await self._handle_throttled(status, delay, selection, excluded_ids, attempt, max_attempts)
                continue
            if kind == "transport_error":
                require(attempt < max_attempts - 1, "sunlife_dental_transport_failed")
                backoff = min(20.0, 3.0 * (attempt + 1))
                boundary = _boundary_from_delay(backoff)
                if self.binding is not None:
                    self.binding.defer(selection.proxy_id, boundary)
                    excluded_ids.add(selection.proxy_id)
                await self.pause(boundary, self._cooldowns())
                await self.wait(backoff)
                continue
            backoff = max(detail, 5.0 * (attempt + 1))
            await self.pause(_boundary_from_delay(backoff), self._cooldowns())
            require(attempt < max_attempts - 1, "sunlife_dental_transport_failed")
            await self.wait(backoff)
        raise SunLifeDirectoryError("sunlife_dental_transport_failed")

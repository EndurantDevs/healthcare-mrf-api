# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Bounded adaptive HTTPS GET transport for VBA Vision's public SoloDocs directory."""

from __future__ import annotations

import asyncio
import hashlib
import ssl
import time
import zlib
from datetime import UTC, datetime, timedelta
from types import MappingProxyType

import aiohttp

from process.beam_directory_pacing import BeamAdaptiveSlots
from process.ext.source_http_proxy import SourceProxyUnavailable
from process.vba_vision_directory_contract import (
    BROWSER_USER_AGENT,
    INITIAL_PROXY_CONCURRENCY,
    LIVENESS_RADIUS,
    MAX_PROXY_CONCURRENCY,
    MAX_REQUESTS_PER_SECOND,
    MAX_RESPONSE_BYTES,
    MIN_REQUEST_INTERVAL,
    PROXY_403_COOLDOWN_SECONDS,
    PROXY_429_COOLDOWN_SECONDS,
    PROXY_RATE_PER_SLOT,
    REFERER_URL,
    VbaVisionDirectoryError,
    decode_html_bytes,
    parse_search_html,
    require,
    search_request_url,
)
from process.vsp_directory_http import retry_delay

_TRANSIENT_STATUSES = frozenset({408, 423, 425, 500, 502, 503, 504})
_REQUEST_TIMEOUT_SECONDS = 45.0
_MAX_PROXY_ATTEMPTS = 8
_MIN_POOL_WAIT_SECONDS = 5.0
_MAX_POOL_WAIT_SECONDS = 300.0
_MAX_CONSECUTIVE_DENIALS = 5


class VbaWindowTimeout(VbaVisionDirectoryError):
    """Signal that a large-radius window timed out repeatedly and should shrink."""


async def _noop():
    return None


def _decode_compressed(raw_bytes, encoding):
    if encoding in {"", "identity"}:
        return raw_bytes
    if encoding == "gzip":
        wbits = 16 + zlib.MAX_WBITS
    elif encoding == "deflate":
        wbits = zlib.MAX_WBITS
    else:
        raise VbaVisionDirectoryError("vba_vision_response_encoding_invalid")
    decompressor = zlib.decompressobj(wbits)
    chunks = []
    total = 0
    for offset in range(0, len(raw_bytes), 65536):
        piece = decompressor.decompress(raw_bytes[offset : offset + 65536], MAX_RESPONSE_BYTES - total + 1)
        total += len(piece)
        require(total <= MAX_RESPONSE_BYTES, "vba_vision_response_too_large")
        chunks.append(piece)
    tail = decompressor.flush(MAX_RESPONSE_BYTES - total + 1)
    total += len(tail)
    require(total <= MAX_RESPONSE_BYTES and decompressor.eof, "vba_vision_response_too_large")
    chunks.append(tail)
    return b"".join(chunks)


def _parse_retry_delay(header_value, default_seconds):
    if header_value is None:
        return default_seconds
    try:
        return retry_delay(header_value)
    except ValueError as error:
        raise VbaVisionDirectoryError("vba_vision_retry_after_invalid") from error


def _boundary_from_delay(seconds):
    return (datetime.now(UTC) + timedelta(seconds=seconds)).isoformat().replace("+00:00", "Z")


def _pool_wait_seconds(retry_not_before):
    if not retry_not_before:
        return PROXY_429_COOLDOWN_SECONDS
    try:
        remaining = (datetime.fromisoformat(retry_not_before) - datetime.now(UTC)).total_seconds()
    except ValueError:
        return PROXY_429_COOLDOWN_SECONDS
    return max(_MIN_POOL_WAIT_SECONDS, min(_MAX_POOL_WAIT_SECONDS, remaining))


class VbaVisionHTTP:
    """Execute VBA Vision GET HTML searches via rotating US proxies with AIMD pacing."""

    request_headers = MappingProxyType(
        {
            "User-Agent": BROWSER_USER_AGENT,
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            "Accept-Encoding": "gzip, deflate",
            "Referer": REFERER_URL,
        }
    )

    def __init__(
        self,
        session,
        proxy_binding,
        *,
        pause,
        max_requests=5000,
        min_interval=MIN_REQUEST_INTERVAL,
        sleep=asyncio.sleep,
        cancel_check=_noop,
    ):
        require(
            proxy_binding is not None and callable(getattr(proxy_binding, "select", None)),
            "vba_vision_proxy_invalid",
        )
        require(
            callable(pause) and type(max_requests) is int and max_requests > 0,
            "vba_vision_http_config_invalid",
        )
        self.session = session
        self.binding = proxy_binding
        self.pause = pause
        self.max_requests = max_requests
        self.request_timeout = _REQUEST_TIMEOUT_SECONDS
        self.sleep = sleep
        self.cancel_check = cancel_check
        self.requests = 0
        self.proxy_deferrals = 0
        self.proxy_pool_waits = 0
        self._consecutive_denials = 0
        self.slots = BeamAdaptiveSlots(
            capacity=MAX_PROXY_CONCURRENCY,
            initial_limit=INITIAL_PROXY_CONCURRENCY,
            max_rps=MAX_REQUESTS_PER_SECOND,
            rate_per_slot=PROXY_RATE_PER_SLOT,
            fixed_interval=None if min_interval == MIN_REQUEST_INTERVAL else min_interval,
            clock=time.monotonic,
        )

    @property
    def max_concurrency(self):
        """Return the ceiling on concurrent in-flight origin requests."""
        return self.slots.capacity

    def transport_snapshot(self):
        """Return bounded adaptive transport counters without secrets or URLs."""
        return {
            **self.slots.snapshot(),
            "origin_requests": self.requests,
            "proxy_deferrals": self.proxy_deferrals,
            "proxy_pool_waits": self.proxy_pool_waits,
        }

    async def wait(self, seconds):
        """Honor pacing or backoff delays while polling cancellation."""
        while seconds > 0:
            await self.cancel_check()
            step = min(15.0, seconds)
            await self.sleep(step)
            seconds -= step
        await self.cancel_check()

    def _request_options(self, selection):
        require(selection is not None, "vba_vision_proxy_invalid")
        options_by_name = dict(selection.request_options)
        context = options_by_name.get("ssl")
        require(
            bool(options_by_name.get("proxy"))
            and isinstance(context, ssl.SSLContext)
            and context.check_hostname
            and context.verify_mode == ssl.CERT_REQUIRED,
            "vba_vision_proxy_invalid",
        )
        return options_by_name

    def _select_proxy(self, url, cursor_key, attempt, excluded_ids):
        cursor = cursor_key if attempt == 0 else f"{cursor_key}:{attempt}"
        excluded = frozenset(excluded_ids)
        try:
            return self.binding.select(url, cursor, exclude_ids=excluded)
        except TypeError:
            return self.binding.select(url, cursor)

    async def _read_body(self, response):
        chunks = []
        total = 0
        async for chunk in response.content.iter_chunked(65536):
            total += len(chunk)
            require(total <= MAX_RESPONSE_BYTES, "vba_vision_response_too_large")
            chunks.append(chunk)
        encoding = str(response.headers.get("Content-Encoding") or "").strip().lower()
        return _decode_compressed(b"".join(chunks), encoding)

    async def _get_once(self, url, selection):
        options_by_name = self._request_options(selection)
        async with self.slots.acquire_slot() as (send_epoch, send_limit):
            wait_for = await self.slots.reserve_send_delay()
            if wait_for > 0.0:
                await self.wait(wait_for)
            self.requests += 1
            require(self.requests <= self.max_requests, "vba_vision_request_budget_exceeded")
            try:
                async with self.session.get(
                    url,
                    headers=self.request_headers,
                    allow_redirects=False,
                    auto_decompress=False,
                    timeout=aiohttp.ClientTimeout(total=self.request_timeout),
                    **options_by_name,
                ) as response:
                    status = int(response.status)
                    if status == 200:
                        raw_bytes = await self._read_body(response)
                        self._consecutive_denials = 0
                        self.slots.observe_outcome("ok", send_epoch=send_epoch, send_limit=send_limit)
                        return 200, raw_bytes, None, False
                    retry_header = response.headers.get("Retry-After")
            except TimeoutError:
                self.slots.observe_outcome("transient", send_epoch=send_epoch, send_limit=send_limit)
                return 0, None, None, True
            except aiohttp.ClientError:
                self.slots.observe_outcome("transient", send_epoch=send_epoch, send_limit=send_limit)
                return 0, None, None, False
            outcome = "throttled" if status in {401, 403, 429} else "transient"
            self.slots.observe_outcome(outcome, send_epoch=send_epoch, send_limit=send_limit)
            return status, None, retry_header, False

    async def _get_with_retries(self, url, cursor_key, *, can_shrink_on_timeout=False):
        excluded_ids = set()
        last_status = 0
        timeout_count = 0
        for attempt in range(_MAX_PROXY_ATTEMPTS):
            await self.cancel_check()
            selection = await self._select_proxy_or_wait(url, cursor_key, attempt, excluded_ids)
            status, raw_bytes, retry_header, is_timeout = await self._get_once(url, selection)
            if status == 200 and raw_bytes is not None:
                return raw_bytes
            last_status = status
            if is_timeout:
                timeout_count += 1
                if can_shrink_on_timeout and timeout_count >= 2:
                    raise VbaWindowTimeout("vba_vision_window_timeout")
            await self._record_failure_and_backoff(selection, status, retry_header, excluded_ids, attempt)
        if can_shrink_on_timeout and timeout_count > 0:
            raise VbaWindowTimeout("vba_vision_window_timeout")
        code = "vba_vision_access_denied" if last_status in {401, 403} else "vba_vision_retry_exhausted"
        raise VbaVisionDirectoryError(code)

    async def _select_proxy_or_wait(self, url, cursor_key, attempt, excluded_ids):
        while True:
            try:
                return self._select_proxy(url, cursor_key, attempt, excluded_ids)
            except SourceProxyUnavailable as error:
                self.proxy_pool_waits += 1
                wait_seconds = _pool_wait_seconds(getattr(error, "retry_not_before", None))
                await self.pause(
                    getattr(error, "retry_not_before", None) or _boundary_from_delay(wait_seconds),
                    self.binding.cooldown_snapshot(),
                )
                excluded_ids.clear()
                await self.wait(wait_seconds)

    async def _record_failure_and_backoff(self, selection, status, retry_header, excluded_ids, attempt):
        proxy_id = getattr(selection, "proxy_id", None)
        if proxy_id:
            excluded_ids.add(proxy_id)
        if status in {401, 403}:
            self._consecutive_denials += 1
            delay = _parse_retry_delay(retry_header, PROXY_403_COOLDOWN_SECONDS)
            self._defer_proxy(selection, delay)
            if self._consecutive_denials >= _MAX_CONSECUTIVE_DENIALS:
                await self.pause(_boundary_from_delay(delay), self.binding.cooldown_snapshot())
                raise VbaVisionDirectoryError("vba_vision_access_denied")
            await self.wait(min(5.0, 0.5 * (attempt + 1)))
            return
        if status == 429:
            delay = _parse_retry_delay(retry_header, PROXY_429_COOLDOWN_SECONDS)
            self._defer_proxy(selection, delay)
            await self.pause(_boundary_from_delay(delay), self.binding.cooldown_snapshot())
            await self.wait(min(15.0, max(1.0, delay / 4.0)))
            return
        if status == 0 or status in _TRANSIENT_STATUSES:
            self._defer_proxy(selection, 15.0)
            await self.wait(min(10.0, 0.5 * (2**attempt)))
            return
        raise VbaVisionDirectoryError("vba_vision_response_status_invalid")

    def _defer_proxy(self, selection, delay_seconds):
        self.proxy_deferrals += 1
        proxy_id = getattr(selection, "proxy_id", None)
        defer_fn = getattr(self.binding, "defer", None)
        if proxy_id and callable(defer_fn):
            defer_fn(proxy_id, _boundary_from_delay(delay_seconds))

    async def fetch_window(self, zip_code, radius_miles, *, can_shrink_on_timeout=False):
        """Fetch and parse one SoloDocs ZIP-radius HTML page, returning (entries, raw_bytes, sha256)."""
        url = search_request_url(zip_code, radius_miles)
        raw_bytes = await self._get_with_retries(
            url,
            f"win:{zip_code}:{radius_miles}",
            can_shrink_on_timeout=can_shrink_on_timeout,
        )
        entries = parse_search_html(decode_html_bytes(raw_bytes))
        return entries, raw_bytes, hashlib.sha256(raw_bytes).hexdigest()

    async def fetch_liveness_probe(self, zip_code):
        """Query D=5000 to verify whether VBA recognizes a zero-result ZIP in its geocode table."""
        url = search_request_url(zip_code, LIVENESS_RADIUS)
        raw_bytes = await self._get_with_retries(url, f"live:{zip_code}")
        entries = parse_search_html(decode_html_bytes(raw_bytes))
        return entries, hashlib.sha256(raw_bytes).hexdigest()

    async def fetch_off_plan_zip(self, zip_code, radius_miles):
        """Fetch one independent off-plan completeness check page."""
        url = search_request_url(zip_code, radius_miles)
        raw_bytes = await self._get_with_retries(url, f"verify:{zip_code}:{radius_miles}")
        entries = parse_search_html(decode_html_bytes(raw_bytes))
        return entries, hashlib.sha256(raw_bytes).hexdigest()

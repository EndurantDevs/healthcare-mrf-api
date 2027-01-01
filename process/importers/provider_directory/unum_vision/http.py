# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Bounded adaptive HTTPS POST transport for Unum First Look Vision."""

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
from process.importers.provider_directory.unum_vision.contract import (
    BROWSER_USER_AGENT,
    ENDPOINT_SCOPE,
    INITIAL_PROXY_CONCURRENCY,
    MAX_ORIGIN_REQUESTS,
    MAX_PROXY_CONCURRENCY,
    MAX_REQUESTS_PER_SECOND,
    MAX_RESPONSE_BYTES,
    MIN_REQUEST_INTERVAL,
    PROXY_403_COOLDOWN_SECONDS,
    PROXY_429_COOLDOWN_SECONDS,
    PROXY_RATE_PER_SLOT,
    TOKEN_TTL_SECONDS,
    UnumVisionDirectoryError,
    detail_request_url,
    member_request_url,
    require,
    token_request_url,
    validate_member_response,
    validate_provider_detail_response,
)
from process.vsp_directory_http import retry_delay, strict_json

_TRANSIENT_STATUSES = frozenset({408, 423, 425, 500, 502, 503, 504})
_REQUEST_TIMEOUT_SECONDS = 25.0
_MAX_PROXY_ATTEMPTS = 8
_MIN_POOL_WAIT_SECONDS = 5.0
_MAX_POOL_WAIT_SECONDS = 300.0
_MAX_CONSECUTIVE_DENIALS = 5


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
        raise UnumVisionDirectoryError("unum_vision_response_encoding_invalid")
    decompressor = zlib.decompressobj(wbits)
    chunks = []
    total = 0
    for offset in range(0, len(raw_bytes), 65536):
        piece = decompressor.decompress(raw_bytes[offset : offset + 65536], MAX_RESPONSE_BYTES - total + 1)
        total += len(piece)
        require(total <= MAX_RESPONSE_BYTES, "unum_vision_response_too_large")
        chunks.append(piece)
    tail = decompressor.flush(MAX_RESPONSE_BYTES - total + 1)
    total += len(tail)
    require(total <= MAX_RESPONSE_BYTES and decompressor.eof, "unum_vision_response_too_large")
    chunks.append(tail)
    return b"".join(chunks)


def _parse_retry_delay(header_value, default_seconds):
    if header_value is None:
        return default_seconds
    try:
        return retry_delay(header_value)
    except ValueError as error:
        raise UnumVisionDirectoryError("unum_vision_retry_after_invalid") from error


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


class UnumVisionHTTP:
    """Execute Unum First Look Vision POST JSON requests with token refresh and adaptive pacing."""

    def __init__(
        self,
        session,
        proxy_binding,
        *,
        pause,
        max_requests=MAX_ORIGIN_REQUESTS,
        min_interval=MIN_REQUEST_INTERVAL,
        sleep=asyncio.sleep,
        cancel_check=_noop,
    ):
        require(
            proxy_binding is not None and callable(getattr(proxy_binding, "select", None)), "unum_vision_proxy_invalid"
        )
        require(callable(pause) and type(max_requests) is int and max_requests > 0, "unum_vision_http_config_invalid")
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
        self.token_refreshes = 0
        self._cached_token = ""
        self._token_expires_at = 0.0
        self._token_lock = asyncio.Lock()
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
            "token_refreshes": self.token_refreshes,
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
        require(selection is not None, "unum_vision_proxy_invalid")
        options_by_name = dict(selection.request_options)
        context = options_by_name.get("ssl")
        require(
            bool(options_by_name.get("proxy"))
            and isinstance(context, ssl.SSLContext)
            and context.check_hostname
            and context.verify_mode == ssl.CERT_REQUIRED,
            "unum_vision_proxy_invalid",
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
            require(total <= MAX_RESPONSE_BYTES, "unum_vision_response_too_large")
            chunks.append(chunk)
        encoding = str(response.headers.get("Content-Encoding") or "").strip().lower()
        return _decode_compressed(b"".join(chunks), encoding)

    async def _post_once(self, url, selection):
        headers_by_name = {
            "User-Agent": BROWSER_USER_AGENT,
            "Accept": "application/json, text/plain, */*",
            "Accept-Encoding": "gzip, deflate",
            "Content-Length": "0",
            "Origin": ENDPOINT_SCOPE,
            "Referer": ENDPOINT_SCOPE + "/search/",
        }
        options_by_name = self._request_options(selection)
        async with self.slots.acquire_slot() as (send_epoch, send_limit):
            wait_for = await self.slots.reserve_send_delay()
            if wait_for > 0.0:
                await self.wait(wait_for)
            self.requests += 1
            require(self.requests <= self.max_requests, "unum_vision_request_budget_exceeded")
            try:
                async with self.session.post(
                    url,
                    data=b"",
                    headers=headers_by_name,
                    allow_redirects=False,
                    auto_decompress=False,
                    timeout=aiohttp.ClientTimeout(total=self.request_timeout),
                    **options_by_name,
                ) as response:
                    status = int(response.status)
                    if status == 200:
                        raw_bytes = await self._read_body(response)
                        self._consecutive_denials = 0
                        self.slots.observe_outcome("healthy", send_epoch=send_epoch, send_limit=send_limit)
                        return 200, raw_bytes, None
                    retry_header = response.headers.get("Retry-After")
            except TimeoutError, aiohttp.ClientError:
                self.slots.observe_outcome("transient", send_epoch=send_epoch, send_limit=send_limit)
                return 0, None, None
            outcome = "throttle" if status in {401, 403, 429} else "transient"
            self.slots.observe_outcome(outcome, send_epoch=send_epoch, send_limit=send_limit)
            return status, None, retry_header

    async def _post_with_retries(self, url_or_builder, cursor_key):
        excluded_ids = set()
        last_status = 0
        for attempt in range(_MAX_PROXY_ATTEMPTS):
            await self.cancel_check()
            url = url_or_builder(await self.active_token()) if callable(url_or_builder) else url_or_builder
            selection = await self._select_proxy_or_wait(url, cursor_key, attempt, excluded_ids)
            status, raw_bytes, retry_header = await self._post_once(url, selection)
            if status == 200 and raw_bytes is not None:
                return raw_bytes
            last_status = status
            if status == 401 and callable(url_or_builder):
                self._cached_token = ""
                self._token_expires_at = 0.0
            await self._record_failure_and_backoff(selection, status, retry_header, excluded_ids, attempt)
        code = "unum_vision_access_denied" if last_status in {401, 403} else "unum_vision_retry_exhausted"
        raise UnumVisionDirectoryError(code)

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
                raise UnumVisionDirectoryError("unum_vision_access_denied")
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
        raise UnumVisionDirectoryError("unum_vision_response_status_invalid")

    def _defer_proxy(self, selection, delay_seconds):
        self.proxy_deferrals += 1
        proxy_id = getattr(selection, "proxy_id", None)
        defer_fn = getattr(self.binding, "defer", None)
        if proxy_id and callable(defer_fn):
            defer_fn(proxy_id, _boundary_from_delay(delay_seconds))

    async def active_token(self, *, force_refresh=False):
        """Fetch or reuse the short-lived public access token."""
        now = time.monotonic()
        if not force_refresh and self._cached_token and now < self._token_expires_at:
            return self._cached_token
        async with self._token_lock:
            now = time.monotonic()
            if not force_refresh and self._cached_token and now < self._token_expires_at:
                return self._cached_token
            raw_bytes = await self._post_with_retries(token_request_url(), f"token:{self.token_refreshes}")
            try:
                parsed_token = json.loads(raw_bytes.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as error:
                raise UnumVisionDirectoryError("unum_vision_token_invalid") from error
            require(isinstance(parsed_token, str) and bool(parsed_token.strip()), "unum_vision_token_invalid")
            self._cached_token = parsed_token.strip()
            self._token_expires_at = time.monotonic() + TOKEN_TTL_SECONDS
            self.token_refreshes += 1
            return self._cached_token

    async def fetch_member_window(self, cursor_key, latitude, longitude):
        """Fetch and validate one getMember JSON window, returning (entries, raw_bytes, sha256)."""
        raw_bytes = await self._post_with_retries(
            lambda token: member_request_url(token, latitude, longitude), cursor_key
        )
        parsed = strict_json(raw_bytes)
        entries = validate_member_response(parsed)
        return entries, raw_bytes, hashlib.sha256(raw_bytes).hexdigest()

    async def fetch_provider_detail(self, provider_id, practice_id):
        """Fetch and validate one getProviderInfo JSON response, returning (detail_or_none, sha256)."""
        raw_bytes = await self._post_with_retries(
            lambda token: detail_request_url(token, provider_id, practice_id),
            f"detail:{practice_id}:{provider_id}",
        )
        parsed = strict_json(raw_bytes)
        detail = validate_provider_detail_response(parsed)
        return detail, hashlib.sha256(raw_bytes).hexdigest()

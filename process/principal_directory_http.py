# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Bounded adaptive HTTPS POST transport for Principal Dental's public directory."""

from __future__ import annotations

import asyncio
import hashlib
import ssl
import time
import zlib
from datetime import UTC, datetime, timedelta

import aiohttp

from process.beam_directory_pacing import BeamAdaptiveSlots
from process.ext.source_http_proxy import SourceProxyUnavailable
from process.principal_directory_contract import (
    BROWSER_USER_AGENT,
    DIRECT_CONCURRENCY,
    INITIAL_PROXY_CONCURRENCY,
    MAX_PROXY_CONCURRENCY,
    MAX_REQUESTS_PER_SECOND,
    MAX_RESPONSE_BYTES,
    MIN_REQUEST_INTERVAL,
    PROXY_403_COOLDOWN_SECONDS,
    PROXY_429_COOLDOWN_SECONDS,
    PROXY_RATE_PER_SLOT,
    REFERER_URL,
    SEARCH_URL,
    PrincipalDirectoryError,
    decode_html_bytes,
    encoded_search_body,
    request_key,
    request_signature,
    require,
)
from process.vsp_directory_http import retry_delay

_TRANSIENT_STATUSES = frozenset({408, 423, 425, 500, 502, 503, 504})
_REQUEST_TIMEOUT_SECONDS = 25.0
_MAX_DIRECT_ATTEMPTS = 3
_MAX_PROXY_ATTEMPTS = 8
_MIN_POOL_WAIT_SECONDS = 5.0
_MAX_POOL_WAIT_SECONDS = 300.0


class PrincipalWindowTimeout(PrincipalDirectoryError):
    """Signal that a large-radius window timed out and should shrink before retrying."""


async def _noop():
    return None


def _decode_compressed(raw_bytes: bytes, encoding: str) -> bytes:
    if encoding in {"", "identity"}:
        return raw_bytes
    if encoding == "gzip":
        wbits = 16 + zlib.MAX_WBITS
    elif encoding == "deflate":
        wbits = zlib.MAX_WBITS
    else:
        raise PrincipalDirectoryError("principal_response_encoding_invalid")
    decompressor = zlib.decompressobj(wbits)
    chunks: list[bytes] = []
    total = 0
    for offset in range(0, len(raw_bytes), 65536):
        piece = decompressor.decompress(raw_bytes[offset : offset + 65536], MAX_RESPONSE_BYTES - total + 1)
        total += len(piece)
        require(total <= MAX_RESPONSE_BYTES, "principal_response_length_invalid")
        chunks.append(piece)
    tail = decompressor.flush(MAX_RESPONSE_BYTES - total + 1)
    total += len(tail)
    require(total <= MAX_RESPONSE_BYTES and decompressor.eof, "principal_response_length_invalid")
    chunks.append(tail)
    return b"".join(chunks)


def _parse_retry_delay(header: str | None, default_seconds: float) -> float:
    if header is None:
        return default_seconds
    try:
        return retry_delay(header)
    except ValueError as error:
        raise PrincipalDirectoryError("principal_retry_after_invalid") from error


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


class PrincipalHTTP:
    """Execute Principal directory POST searches with adaptive pacing over direct TLS or proxies."""

    def __init__(
        self,
        session,
        proxy_binding=None,
        *,
        pause,
        max_requests: int = 20000,
        min_interval: float = MIN_REQUEST_INTERVAL,
        sleep=asyncio.sleep,
        cancel_check=_noop,
    ):
        require(
            proxy_binding is None or callable(getattr(proxy_binding, "select", None)),
            "principal_source_proxy_invalid",
        )
        require(
            callable(pause) and type(max_requests) is int and max_requests > 0,
            "principal_http_configuration_invalid",
        )
        self.session = session
        self.binding = proxy_binding
        self._direct_tls = ssl.create_default_context() if proxy_binding is None else None
        self.pause = pause
        self.max_requests = max_requests
        self.min_interval = min_interval
        self.request_timeout = _REQUEST_TIMEOUT_SECONDS
        self.sleep = sleep
        self.cancel_check = cancel_check
        self.requests = 0
        self.proxy_deferrals = 0
        self.proxy_pool_waits = 0
        if proxy_binding is None:
            capacity = DIRECT_CONCURRENCY
            initial = DIRECT_CONCURRENCY
            fixed_interval = min_interval
        else:
            capacity = MAX_PROXY_CONCURRENCY
            initial = INITIAL_PROXY_CONCURRENCY
            fixed_interval = None if min_interval == MIN_REQUEST_INTERVAL else min_interval
        self.slots = BeamAdaptiveSlots(
            capacity=capacity,
            initial_limit=initial,
            max_rps=MAX_REQUESTS_PER_SECOND,
            rate_per_slot=PROXY_RATE_PER_SLOT,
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
    def pipeline_concurrency(self) -> int:
        """Return the bounded pipeline depth for concurrent cover execution."""
        return self.slots.pipeline_concurrency

    def transport_snapshot(self) -> dict[str, int | float]:
        """Return bounded adaptive transport counters for progress and completion proofs."""
        return {
            **self.slots.snapshot(),
            "proxy_deferrals": self.proxy_deferrals,
            "proxy_pool_waits": self.proxy_pool_waits,
        }

    async def wait(self, seconds: float) -> None:
        """Honor pacing or backoff delays while polling cancellation."""
        while seconds > 0:
            await self.cancel_check()
            interval = min(15.0, seconds)
            await self.sleep(interval)
            seconds -= interval
        await self.cancel_check()

    def _request_options(self, selection) -> dict:
        if self.binding is None:
            return {"ssl": self._direct_tls}
        require(selection is not None, "principal_source_proxy_invalid")
        options_by_name = dict(selection.request_options)
        context = options_by_name.get("ssl")
        require(
            bool(options_by_name.get("proxy"))
            and isinstance(context, ssl.SSLContext)
            and context.check_hostname
            and context.verify_mode == ssl.CERT_REQUIRED,
            "principal_source_proxy_invalid",
        )
        return options_by_name

    def _select_proxy(self, url: str, key: str, attempt: int, excluded_ids: set[str]):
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

    async def _read_body(self, response) -> bytes:
        chunks: list[bytes] = []
        total = 0
        async for chunk in response.content.iter_chunked(65536):
            total += len(chunk)
            require(total <= MAX_RESPONSE_BYTES, "principal_response_length_invalid")
            chunks.append(chunk)
        encoding = str(response.headers.get("Content-Encoding") or "").strip().lower()
        return _decode_compressed(b"".join(chunks), encoding)

    async def _attempt_once(self, form_body: str, signature: str, selection):
        headers_by_name = {
            "User-Agent": BROWSER_USER_AGENT,
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            "Accept-Encoding": "gzip, deflate",
            "Content-Type": "application/x-www-form-urlencoded",
            "Origin": SEARCH_URL.split("/member/")[0],
            "Referer": REFERER_URL,
        }
        options_by_name = self._request_options(selection)
        async with self.slots.acquire_slot() as (send_epoch, send_limit):
            wait_for = await self.slots.reserve_send_delay()
            if wait_for > 0.0:
                await self.wait(wait_for)
            self.requests += 1
            require(self.requests <= self.max_requests, "principal_http_request_budget_exceeded")
            try:
                async with self.session.post(
                    SEARCH_URL,
                    data=form_body.encode("utf-8"),
                    headers=headers_by_name,
                    allow_redirects=False,
                    auto_decompress=False,
                    timeout=aiohttp.ClientTimeout(total=self.request_timeout),
                    **options_by_name,
                ) as response:
                    status = int(response.status)
                    if status == 200:
                        raw_bytes = await self._read_body(response)
                        html_text = decode_html_bytes(raw_bytes)
                        self.slots.observe_outcome("ok", send_epoch=send_epoch, send_limit=send_limit)
                        provenance_by_field = {
                            "request_key": request_key(signature),
                            "url": signature,
                            "http_status": status,
                            "sha256": hashlib.sha256(raw_bytes).hexdigest(),
                            "byte_count": len(raw_bytes),
                            "observed_at": datetime.now(UTC).isoformat(),
                        }
                        return "ok", (html_text, raw_bytes, provenance_by_field)
                    if status in {401, 403}:
                        delay = _parse_retry_delay(response.headers.get("Retry-After"), PROXY_403_COOLDOWN_SECONDS)
                        self.slots.observe_outcome("throttled", send_epoch=send_epoch, send_limit=send_limit)
                        return ("throttled", (status, delay)) if self.binding is not None else ("auth_denied", delay)
                    if status == 429:
                        delay = _parse_retry_delay(response.headers.get("Retry-After"), PROXY_429_COOLDOWN_SECONDS)
                        self.slots.observe_outcome("throttled", send_epoch=send_epoch, send_limit=send_limit)
                        return "throttled", (status, delay)
                    if status in _TRANSIENT_STATUSES:
                        delay = _parse_retry_delay(response.headers.get("Retry-After"), 5.0)
                        self.slots.observe_outcome("transient", send_epoch=send_epoch, send_limit=send_limit)
                        return "transient", delay
                    raise PrincipalDirectoryError("principal_http_status_invalid")
            except TimeoutError:
                self.slots.observe_outcome("transient", send_epoch=send_epoch, send_limit=send_limit)
                return "timeout", None
            except aiohttp.ClientError:
                self.slots.observe_outcome("transient", send_epoch=send_epoch, send_limit=send_limit)
                return "transport_error", None

    async def _handle_pool_unavailable(
        self, unavailable, excluded_ids: set[str], attempt: int, max_attempts: int
    ) -> None:
        self.proxy_pool_waits += 1
        wait_seconds = _pool_wait_seconds(getattr(unavailable, "retry_not_before", None))
        boundary = getattr(unavailable, "retry_not_before", None) or _boundary_from_delay(wait_seconds)
        await self.pause(boundary, self._cooldowns())
        require(attempt < max_attempts - 1, "principal_http_proxy_pool_exhausted")
        excluded_ids.clear()
        await self.wait(wait_seconds)

    async def _handle_throttled(
        self, status: int, delay: float, selection, excluded_ids: set[str], attempt: int, max_attempts: int
    ) -> None:
        boundary = _boundary_from_delay(delay)
        if self.binding is not None:
            self.binding.defer(selection.proxy_id, boundary)
            self.proxy_deferrals += 1
            excluded_ids.add(selection.proxy_id)
            if attempt < max_attempts - 1:
                return
            await self.pause(boundary, self._cooldowns())
            raise PrincipalDirectoryError(
                "principal_http_access_denied" if status in {401, 403} else "principal_http_retry_exhausted"
            )
        await self.pause(boundary, self._cooldowns())
        require(attempt < max_attempts - 1, "principal_http_retry_exhausted")
        await self.wait(delay)

    async def post_search(
        self,
        zip_code: str,
        radius: int,
        *,
        pagenum: int = 1,
        pagelimit: int = 2000,
        can_shrink_on_timeout: bool = False,
    ) -> tuple[str, bytes, dict]:
        """POST one search page and return (html_text, raw_bytes, provenance_by_field)."""
        signature = request_signature(zip_code, radius, pagenum=pagenum, pagelimit=pagelimit)
        form_body = encoded_search_body(zip_code, radius, pagenum=pagenum, pagelimit=pagelimit)
        key = request_key(signature)
        max_attempts = _MAX_PROXY_ATTEMPTS if self.binding is not None else _MAX_DIRECT_ATTEMPTS
        excluded_ids: set[str] = set()
        for attempt in range(max_attempts):
            await self.cancel_check()
            try:
                selection = self._select_proxy(SEARCH_URL, key, attempt, excluded_ids)
                self._request_options(selection)
            except SourceProxyUnavailable as unavailable:
                await self._handle_pool_unavailable(unavailable, excluded_ids, attempt, max_attempts)
                continue
            kind, outcome_detail = await self._attempt_once(form_body, signature, selection)
            if kind == "ok":
                return outcome_detail
            if kind == "auth_denied":
                await self.pause(_boundary_from_delay(outcome_detail), self._cooldowns())
                raise PrincipalDirectoryError("principal_http_access_denied")
            if kind == "throttled":
                status, delay = outcome_detail
                await self._handle_throttled(status, delay, selection, excluded_ids, attempt, max_attempts)
                continue
            if kind == "timeout":
                if can_shrink_on_timeout:
                    raise PrincipalWindowTimeout("principal_window_timeout_shrink")
                require(attempt < max_attempts - 1, "principal_http_timeout_exhausted")
                await self.wait(5.0 * (attempt + 1))
                continue
            if kind == "transport_error":
                require(attempt < max_attempts - 1, "principal_http_transport_failed")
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
            require(attempt < max_attempts - 1, "principal_http_retry_exhausted")
            await self.wait(backoff)
        raise PrincipalDirectoryError("principal_http_retry_exhausted")

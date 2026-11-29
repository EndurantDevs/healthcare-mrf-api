# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Bounded HTTP transport for the Beam Benefits public dentist search API."""

from __future__ import annotations

import asyncio
import hashlib
import ssl
import time
import zlib
from datetime import UTC, datetime, timedelta

import aiohttp

from process.beam_directory_contract import (
    MAX_RESPONSE_BYTES,
    MIN_REQUEST_INTERVAL,
    BeamDirectoryError,
    is_ungeocodable_response,
    request_key,
    require,
    validated_url,
)
from process.vsp_directory_http import retry_delay, strict_json

_TRANSIENT_STATUSES = frozenset({408, 423, 425, 500, 502, 503, 504})
_REQUEST_TIMEOUT_SECONDS = 30.0
_MAX_ATTEMPTS = 3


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


class BeamHTTP:
    """Serialize dentist search requests with direct TLS or an optional verified proxy."""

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
        self.clock = time.monotonic
        self.sleep = sleep
        self.cancel_check = cancel_check
        self.requests = 0
        self._last_request = -float("inf")
        self._lock = asyncio.Lock()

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
            if response.status in {401, 403, 429}:
                default_hold = 60.0 if response.status == 429 else 300.0
                delay = _parse_retry_delay(response.headers.get("Retry-After"), default_hold)
                boundary = (datetime.now(UTC) + timedelta(seconds=delay)).isoformat()
                await self.pause(boundary, self._cooldowns())
                code = "beam_http_rate_limited" if response.status == 429 else "beam_http_access_denied"
                raise BeamDirectoryError(code)
            if response.status in _TRANSIENT_STATUSES:
                return None, _parse_retry_delay(response.headers.get("Retry-After"), 5.0)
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
            return (decoded, raw, provenance_map), None

    async def get_json(self, url):
        """Fetch one validated Beam search URL with bounded retries and strict pacing."""
        validated_url(url)
        key = request_key(url)
        async with self._lock:
            for attempt in range(_MAX_ATTEMPTS):
                require(self.requests < self.max_requests, "beam_request_budget_exhausted")
                await self.wait(max(0.0, self._last_request + self.min_interval - self.clock()))
                selection = self.binding.select(url, key) if self.binding is not None else None
                self._request_options(selection)
                self._last_request = self.clock()
                self.requests += 1
                try:
                    reply, delay = await self._exchange(url, selection)
                    if reply is not None:
                        return reply
                    backoff = max(delay, 5.0 * (attempt + 1))
                    boundary = (datetime.now(UTC) + timedelta(seconds=backoff)).isoformat()
                    await self.pause(boundary, self._cooldowns())
                    require(attempt < _MAX_ATTEMPTS - 1, "beam_http_retry_exhausted")
                    await self.wait(backoff)
                except aiohttp.ClientError, TimeoutError:
                    require(attempt < _MAX_ATTEMPTS - 1, "beam_http_transport_failed")
                    backoff = 5.0 * (attempt + 1)
                    boundary = (datetime.now(UTC) + timedelta(seconds=backoff)).isoformat()
                    if self.binding is not None:
                        self.binding.defer(selection.proxy_id, boundary)
                    await self.pause(boundary, self._cooldowns())
                    await self.wait(backoff)
        raise BeamDirectoryError("beam_http_retry_exhausted")

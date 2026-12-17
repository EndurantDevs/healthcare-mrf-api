# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Proxy-pool loading, egress rotation, and per-host throttling for hospital prices."""

from __future__ import annotations

import asyncio
import itertools
import json
import os
import time
import weakref
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from urllib.parse import urlsplit

from process.hospital_price_transport import parse_retry_after_seconds
from process.ptg_parts.source_download import validated_http_proxy_url

HOSPITAL_PROXY_POOL_ENV = "HLTHPRT_HTTP_PROXY_POOL_JSON"
DEFAULT_HOSPITAL_POOL_MAX_ATTEMPTS = 3
DEFAULT_MAX_CONCURRENT_PER_HOST = 2
_PROXY_SLOT_COOLDOWN_SECONDS = 60.0
_DIRECT_RATE_LIMIT_TTL_SECONDS = 300.0
_MIN_RATE_LIMIT_BACKOFF_SECONDS = 0.5
_BASE_RATE_LIMIT_BACKOFF_SECONDS = 1.0
_MAX_RATE_LIMIT_BACKOFF_SECONDS = 15.0

_THROTTLE_BY_LOOP: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, HospitalEgressThrottle] = (
    weakref.WeakKeyDictionary()
)


def _extract_pool_entries(parsed_document: object) -> list[object]:
    if isinstance(parsed_document, dict):
        raw_entries = parsed_document.get("proxies")
    elif isinstance(parsed_document, list):
        raw_entries = parsed_document
    else:
        raw_entries = None
    if not isinstance(raw_entries, list) or not raw_entries:
        raise RuntimeError("hospital egress proxy pool must contain at least one proxy")
    return raw_entries


def configured_proxy_pool() -> tuple[str, ...]:
    """Parse and validate the optional hospital egress proxy pool from environment."""

    raw_pool_json = os.getenv(HOSPITAL_PROXY_POOL_ENV, "").strip()
    if not raw_pool_json:
        return ()
    try:
        parsed_document = json.loads(raw_pool_json)
    except json.JSONDecodeError:
        raise RuntimeError("hospital egress proxy pool JSON is invalid") from None
    validated_urls: list[str] = []
    for entry in _extract_pool_entries(parsed_document):
        raw_url = entry.get("url") if isinstance(entry, dict) else None
        if not isinstance(raw_url, str) or not raw_url.strip():
            raise RuntimeError("hospital egress proxy pool entry is missing a URL")
        validated_urls.append(validated_http_proxy_url(raw_url.strip(), allow_https=True))
    return tuple(validated_urls)


def extract_retry_after_seconds(error: BaseException) -> float | None:
    """Extract a bounded Retry-After duration from aiohttp or curl error objects."""

    direct_retry_after = getattr(error, "retry_after", None)
    if isinstance(direct_retry_after, (int, float)) and direct_retry_after >= 0:
        return float(direct_retry_after)
    headers = getattr(error, "headers", None)
    if headers is None or not hasattr(headers, "items"):
        return None
    for header_name, header_value in headers.items():
        if str(header_name).lower() == "retry-after":
            return parse_retry_after_seconds(header_value)
    return None


def normalized_request_hostname(url: str) -> str:
    """Return the normalized lowercase hostname for per-host throttling."""

    return (urlsplit(url).hostname or "").strip().lower()


class HospitalEgressThrottle:
    """Coordinate per-host concurrency, 429 cooldowns, and round-robin pool slots."""

    def __init__(
        self,
        *,
        max_concurrent_per_host: int = DEFAULT_MAX_CONCURRENT_PER_HOST,
        clock: type[time] | object | None = None,
    ) -> None:
        self._max_concurrent_per_host = max(1, max_concurrent_per_host)
        self._monotonic = getattr(clock, "monotonic", time.monotonic)
        self._semaphores: dict[str, asyncio.Semaphore] = {}
        self._host_cooldown_until: dict[str, float] = {}
        self._direct_rate_limited_until: dict[str, float] = {}
        self._proxy_cooldown_until: dict[tuple[str, int], float] = {}
        self._cursor = itertools.count()

    @asynccontextmanager
    async def host_slot(self, hostname: str) -> AsyncIterator[None]:
        """Acquire a per-host slot and honor any active 429 cooldown window."""

        if not hostname:
            yield
            return
        semaphore = self._semaphores.setdefault(hostname, asyncio.Semaphore(self._max_concurrent_per_host))
        async with semaphore:
            while True:
                cooldown_until = self._host_cooldown_until.get(hostname, 0.0)
                wait_seconds = cooldown_until - self._monotonic()
                if wait_seconds <= 0:
                    break
                await asyncio.sleep(wait_seconds)
            yield

    def mark_direct_rate_limited(self, hostname: str) -> None:
        """Remember that direct egress hit 429 for hostname during this worker run."""

        if hostname:
            self._direct_rate_limited_until[hostname] = self._monotonic() + _DIRECT_RATE_LIMIT_TTL_SECONDS

    def should_skip_direct(self, hostname: str) -> bool:
        """Return True while hostname is known to rate-limit direct egress."""

        if not hostname:
            return False
        return self._direct_rate_limited_until.get(hostname, 0.0) > self._monotonic()

    def record_proxy_failure(self, hostname: str, proxy_index: int) -> None:
        """Cool down one failing egress slot for hostname."""

        if hostname:
            self._proxy_cooldown_until[(hostname, proxy_index)] = self._monotonic() + _PROXY_SLOT_COOLDOWN_SECONDS

    def record_rate_limit(
        self,
        hostname: str,
        *,
        retry_after_seconds: float | None,
        proxy_index: int | None,
        attempt_index: int,
    ) -> float:
        """Compute bounded 429 backoff and update per-host and per-slot cooldowns."""

        exponential_delay = _BASE_RATE_LIMIT_BACKOFF_SECONDS * (2**attempt_index)
        raw_delay = retry_after_seconds if retry_after_seconds is not None else exponential_delay
        bounded_delay = min(max(raw_delay, _MIN_RATE_LIMIT_BACKOFF_SECONDS), _MAX_RATE_LIMIT_BACKOFF_SECONDS)
        now = self._monotonic()
        if hostname:
            self._host_cooldown_until[hostname] = max(
                self._host_cooldown_until.get(hostname, 0.0),
                now + bounded_delay,
            )
            if proxy_index is not None:
                self._proxy_cooldown_until[(hostname, proxy_index)] = now + _PROXY_SLOT_COOLDOWN_SECONDS
        return bounded_delay

    def select_proxy_indices(
        self,
        hostname: str,
        pool_size: int,
        *,
        max_attempts: int = DEFAULT_HOSPITAL_POOL_MAX_ATTEMPTS,
    ) -> tuple[int, ...]:
        """Pick up to max_attempts distinct round-robin proxy indices, favoring healthy slots."""

        if pool_size <= 0 or max_attempts <= 0:
            return ()
        attempt_count = min(pool_size, max_attempts)
        start_offset = next(self._cursor) % pool_size
        now = self._monotonic()
        ordered_indices = [(start_offset + step) % pool_size for step in range(pool_size)]
        healthy_indices = [
            slot_index
            for slot_index in ordered_indices
            if self._proxy_cooldown_until.get((hostname, slot_index), 0.0) <= now
        ]
        cooled_indices = [
            slot_index
            for slot_index in ordered_indices
            if self._proxy_cooldown_until.get((hostname, slot_index), 0.0) > now
        ]
        return tuple((healthy_indices + cooled_indices)[:attempt_count])


def active_egress_throttle() -> HospitalEgressThrottle:
    """Return the event-loop-scoped hospital egress throttle coordinator."""

    running_loop = asyncio.get_running_loop()
    throttle = _THROTTLE_BY_LOOP.get(running_loop)
    if throttle is None:
        throttle = HospitalEgressThrottle()
        _THROTTLE_BY_LOOP[running_loop] = throttle
    return throttle

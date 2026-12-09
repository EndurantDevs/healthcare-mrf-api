# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Adaptive 50-egress proxy pool and direct HTTPS JSON transport for PHP KC."""

from __future__ import annotations

import asyncio
import json
import ssl
import time
from datetime import UTC, datetime, timedelta
from typing import Any

import aiohttp

from process.ext.source_http_proxy import SourceProxyUnavailable
from process.first_health_directory_pacing import FirstHealthAdaptiveSlots
from process.phpkc_directory_contract import (
    ALLOWED_HOSTS,
    ENDPOINT_SCOPE,
    MAX_RESPONSE_BYTES,
    PROVIDER_SEARCH_URL,
    REQUEST_TIMEOUT_SECONDS,
    SPECIALTY_LIST_URL,
    USER_AGENT,
    PhpkcDirectoryError,
    PhpkcSliceOversizedError,
    build_search_request_body,
    build_specialty_request_body,
    require,
    validated_url,
)
from process.vsp_directory_http import retry_delay

PROXY_MAX_CONCURRENCY = 6
PROXY_INITIAL_CONCURRENCY = 3
PROXY_MAX_RPS = 4.0
PROXY_RATE_PER_SLOT = 1.0
DIRECT_MAX_CONCURRENCY = 3
DIRECT_MAX_RPS = 3.0
PROXY_403_COOLDOWN_SECONDS = 300.0
PROXY_429_COOLDOWN_SECONDS = 60.0

_TRANSIENT_STATUSES = frozenset({408, 423, 425, 500, 502, 503, 504})
_TIMEOUT_STATUSES = frozenset({408, 504})
_PROXY_ERROR_TYPES = (aiohttp.ClientProxyConnectionError, aiohttp.ClientConnectorError)
_OVERSIZE_CLIENT_ERROR_TYPES = (
    aiohttp.ServerDisconnectedError,
    aiohttp.ClientPayloadError,
    aiohttp.ClientOSError,
)
_CHUNK_BYTES = 256 * 1024
_DEFAULT_MAX_ATTEMPTS = 6
_PROXY_MAX_ATTEMPTS = 12
_MAX_EXCLUDED_PROXIES = 10
_MAX_CONSECUTIVE_DENIALS = 8
_MIN_POOL_WAIT_SECONDS = 5.0
_MAX_POOL_WAIT_SECONDS = 300.0
_DIRECT_RETRY_POLL_SECONDS = 5.0


async def _noop_async(*_args: Any, **_kwargs: Any) -> None:
    return None


def _boundary_from_delay(seconds: float) -> str:
    return (datetime.now(UTC) + timedelta(seconds=seconds)).isoformat().replace("+00:00", "Z")


def _parse_optional_retry_after(header_value: str | None) -> float | None:
    if header_value is None:
        return None
    try:
        return retry_delay(header_value)
    except ValueError:
        return None


def _parse_retry_after(header_value: str | None, default_seconds: float) -> float:
    parsed = _parse_optional_retry_after(header_value)
    return default_seconds if parsed is None else parsed


def _pool_wait_seconds(retry_not_before: str | None) -> float:
    if not retry_not_before:
        return PROXY_429_COOLDOWN_SECONDS
    try:
        remaining = (datetime.fromisoformat(retry_not_before) - datetime.now(UTC)).total_seconds()
    except ValueError:
        return PROXY_429_COOLDOWN_SECONDS
    return max(_MIN_POOL_WAIT_SECONDS, min(_MAX_POOL_WAIT_SECONDS, remaining))


def _json_request_headers() -> dict[str, str]:
    return {
        "User-Agent": USER_AGENT,
        "Accept": "application/json, text/javascript, */*; q=0.01",
        "Content-Type": "application/json; charset=UTF-8",
        "Origin": ENDPOINT_SCOPE,
        "Referer": f"{ENDPOINT_SCOPE}/",
        "X-Requested-With": "XMLHttpRequest",
    }


def _is_oversize_disconnect(error: aiohttp.ClientError) -> bool:
    if isinstance(error, aiohttp.ClientConnectorError):
        return False
    return isinstance(error, _OVERSIZE_CLIENT_ERROR_TYPES)


class _RetryableHttpError(Exception):
    """Internal signal to retry an HTTP request after backoff or proxy rotation."""

    def __init__(
        self,
        code: str,
        *,
        is_timeout: bool = False,
        exclude_proxy: bool = False,
        proxy_id: str | None = None,
        has_retry_boundary: bool = False,
        waited_direct_epoch: int = 0,
    ):
        super().__init__(code)
        self.code = code
        self.is_timeout = is_timeout
        self.exclude_proxy = exclude_proxy
        self.proxy_id = proxy_id
        self.has_retry_boundary = has_retry_boundary
        self.waited_direct_epoch = waited_direct_epoch


class PhpkcHTTPTransport:
    """Bounded HTTPS JSON client supporting 50-egress proxy pooling and direct fallback."""

    def __init__(
        self,
        session: aiohttp.ClientSession,
        proxy_binding: Any = None,
        *,
        pause: Any = None,
        cancel_check: Any = None,
        max_requests: int = 50_000,
        overrides_by_key: dict[str, Any] | None = None,
    ):
        overrides = overrides_by_key or {}
        self._session = session
        self.proxy_binding = proxy_binding
        self.pause = pause or _noop_async
        self.cancel_check = cancel_check or _noop_async
        self.max_requests = int(max_requests)
        self.wait = overrides.get("wait", asyncio.sleep)
        self.clock = overrides.get("clock", time.monotonic)
        self.request_timeout = float(overrides.get("request_timeout", REQUEST_TIMEOUT_SECONDS))
        self.max_attempts = int(
            overrides.get("max_attempts", _PROXY_MAX_ATTEMPTS if proxy_binding is not None else _DEFAULT_MAX_ATTEMPTS)
        )
        self._ssl_context = ssl.create_default_context()
        self.slots = self._build_slots(proxy_binding is not None, overrides)
        self.origin_requests = 0
        self.proxy_deferrals = 0
        self.distinct_proxies_used: set[str] = set()
        self._consecutive_denials = 0
        self._direct_retry_not_before = -float("inf")
        self._direct_retry_epoch = 0

    def _build_slots(self, has_proxy: bool, overrides: dict[str, Any]) -> FirstHealthAdaptiveSlots:
        default_cap = PROXY_MAX_CONCURRENCY if has_proxy else DIRECT_MAX_CONCURRENCY
        default_init = PROXY_INITIAL_CONCURRENCY if has_proxy else DIRECT_MAX_CONCURRENCY
        default_rps = PROXY_MAX_RPS if has_proxy else DIRECT_MAX_RPS
        capacity = max(
            1, min(int(overrides.get("max_concurrency", default_cap)), FirstHealthAdaptiveSlots.MAX_CAPACITY)
        )
        initial_limit = min(capacity, max(1, int(overrides.get("initial_concurrency", default_init))))
        fixed_interval = overrides.get("min_interval")
        return FirstHealthAdaptiveSlots(
            capacity=capacity,
            initial_limit=initial_limit,
            max_rps=float(overrides.get("max_rps", default_rps)),
            rate_per_slot=float(overrides.get("rate_per_slot", PROXY_RATE_PER_SLOT)),
            fixed_interval=None if fixed_interval is None else float(fixed_interval),
            clock=self.clock,
        )

    @property
    def is_proxied(self) -> bool:
        """Return True when egress is routed through a proxy pool binding."""
        return self.proxy_binding is not None

    @property
    def recommended_concurrency(self) -> int:
        """Return the worker concurrency ceiling matched to proxy or direct mode."""
        return self.slots.capacity

    def transport_snapshot(self) -> dict[str, Any]:
        """Return bounded transport and proxy-pool telemetry for capture proofs."""
        return {
            "is_proxied": self.is_proxied,
            "origin_requests": self.origin_requests,
            "proxy_deferrals": self.proxy_deferrals,
            "distinct_proxies_used": len(self.distinct_proxies_used),
            **self.slots.snapshot(),
        }

    def _record_direct_retry_after(self, delay_seconds: float, *, send_retry_epoch: int) -> None:
        deadline = self.clock() + delay_seconds
        if deadline > self._direct_retry_not_before or (
            send_retry_epoch == self._direct_retry_epoch and delay_seconds > 0.0
        ):
            self._direct_retry_not_before = deadline
            self._direct_retry_epoch += 1

    def _has_pending_direct_boundary(self, waited_direct_epoch: int) -> bool:
        return self._direct_retry_epoch != waited_direct_epoch and self._direct_retry_not_before > self.clock()

    async def _wait_direct_retry_boundary(self, waited_direct_epoch: int) -> int:
        active_epoch = self._direct_retry_epoch
        unadvanced_waited = 0.0
        while self._has_pending_direct_boundary(waited_direct_epoch):
            await self.cancel_check()
            if self._direct_retry_epoch != active_epoch:
                active_epoch = self._direct_retry_epoch
                unadvanced_waited = 0.0
            remaining = (self._direct_retry_not_before - self.clock()) - unadvanced_waited
            if remaining <= 0.0:
                waited_direct_epoch = active_epoch
                continue
            sleep_slice = min(remaining, _DIRECT_RETRY_POLL_SECONDS)
            before = self.clock()
            await self.wait(sleep_slice)
            elapsed = max(0.0, self.clock() - before)
            if elapsed < sleep_slice * 0.5:
                unadvanced_waited += sleep_slice - elapsed
        await self.cancel_check()
        return waited_direct_epoch

    def _try_select_proxy(self, target_url: str, cursor_key: str, excluded_ids: set[str]) -> Any:
        if self.proxy_binding is None:
            return None
        select_fn = getattr(self.proxy_binding, "select", None)
        if not callable(select_fn):
            return self.proxy_binding
        try:
            selection = select_fn(target_url, cursor_key, frozenset(excluded_ids))
        except SourceProxyUnavailable:
            if not excluded_ids:
                raise
            excluded_ids.clear()
            selection = select_fn(target_url, cursor_key, frozenset())
        proxy_id = getattr(selection, "proxy_id", None)
        if proxy_id:
            self.distinct_proxies_used.add(proxy_id)
        return selection

    async def _wait_for_proxy_pool(self, error: SourceProxyUnavailable, excluded_ids: set[str]) -> None:
        wait_seconds = _pool_wait_seconds(getattr(error, "retry_not_before", None))
        boundary = getattr(error, "retry_not_before", None) or _boundary_from_delay(wait_seconds)
        cooldown_fn = getattr(self.proxy_binding, "cooldown_snapshot", None)
        await self.pause(boundary, cooldown_fn() if callable(cooldown_fn) else {})
        excluded_ids.clear()
        await self.wait(wait_seconds)

    def _request_options(self, target_url: str, proxy_selection: Any) -> dict[str, Any]:
        if proxy_selection is None:
            return {"ssl": self._ssl_context}
        raw_options = getattr(proxy_selection, "request_options", None)
        if isinstance(raw_options, dict):
            options_by_name = dict(raw_options)
            options_by_name.setdefault("ssl", self._ssl_context)
            return options_by_name
        proxy_url_fn = getattr(proxy_selection, "proxy_url", None)
        if callable(proxy_url_fn):
            proxy_url = proxy_url_fn(target_url)
            return {"proxy": proxy_url, "ssl": self._ssl_context} if proxy_url else {"ssl": self._ssl_context}
        return {"ssl": self._ssl_context}

    def _defer_proxy(self, proxy_selection: Any, delay_seconds: float) -> None:
        self.proxy_deferrals += 1
        proxy_id = getattr(proxy_selection, "proxy_id", None)
        defer_fn = getattr(self.proxy_binding, "defer", None)
        if proxy_id and callable(defer_fn):
            defer_fn(proxy_id, _boundary_from_delay(delay_seconds))

    def _observe_proxy_latency(self, proxy_selection: Any, elapsed_ms: float) -> None:
        proxy_id = getattr(proxy_selection, "proxy_id", None)
        observe_fn = getattr(self.proxy_binding, "observe_latency", None)
        if proxy_id and callable(observe_fn):
            observe_fn(proxy_id, elapsed_ms)

    async def _read_bounded_body(self, response: aiohttp.ClientResponse) -> bytes:
        chunks: list[bytes] = []
        total_bytes = 0
        async for chunk in response.content.iter_chunked(_CHUNK_BYTES):
            await self.cancel_check()
            total_bytes += len(chunk)
            if total_bytes > MAX_RESPONSE_BYTES:
                raise PhpkcSliceOversizedError("phpkc_directory_response_too_large")
            chunks.append(chunk)
        return b"".join(chunks)

    async def _handle_rate_limit(
        self,
        retry_after: str | None,
        proxy_selection: Any,
        send_epoch: int,
        send_limit: int,
        send_retry_epoch: int,
    ) -> None:
        proxy_id = getattr(proxy_selection, "proxy_id", None) if proxy_selection is not None else None
        delay = _parse_retry_after(retry_after, PROXY_429_COOLDOWN_SECONDS)
        self.slots.observe_outcome("throttle", send_epoch=send_epoch, send_limit=send_limit)
        if self.proxy_binding is not None:
            self._defer_proxy(proxy_selection, delay)
            cooldown_fn = getattr(self.proxy_binding, "cooldown_snapshot", None)
            if callable(cooldown_fn):
                await self.pause(_boundary_from_delay(delay), cooldown_fn())
            raise _RetryableHttpError(
                "phpkc_directory_proxy_deferred_429",
                exclude_proxy=True,
                proxy_id=proxy_id,
                waited_direct_epoch=send_retry_epoch,
            )
        self._record_direct_retry_after(delay, send_retry_epoch=send_retry_epoch)
        raise _RetryableHttpError(
            "phpkc_directory_http_429",
            has_retry_boundary=True,
            waited_direct_epoch=send_retry_epoch,
        )

    async def _handle_non_200(
        self,
        status_code: int,
        retry_after: str | None,
        proxy_selection: Any,
        send_epoch: int,
        send_limit: int,
        send_retry_epoch: int,
    ) -> None:
        proxy_id = getattr(proxy_selection, "proxy_id", None) if proxy_selection is not None else None
        if status_code in {401, 403}:
            if self.proxy_binding is None:
                raise PhpkcDirectoryError(f"phpkc_directory_publisher_hold:http_{status_code}")
            delay = _parse_retry_after(retry_after, PROXY_403_COOLDOWN_SECONDS)
            self._defer_proxy(proxy_selection, delay)
            self.slots.observe_outcome("throttle", send_epoch=send_epoch, send_limit=send_limit)
            self._consecutive_denials += 1
            require(
                self._consecutive_denials < _MAX_CONSECUTIVE_DENIALS,
                f"phpkc_directory_publisher_hold:http_{status_code}",
            )
            raise _RetryableHttpError(
                f"phpkc_directory_proxy_deferred_{status_code}",
                exclude_proxy=True,
                proxy_id=proxy_id,
                waited_direct_epoch=send_retry_epoch,
            )
        if status_code == 429:
            await self._handle_rate_limit(retry_after, proxy_selection, send_epoch, send_limit, send_retry_epoch)
        if status_code in _TRANSIENT_STATUSES:
            self.slots.observe_outcome("transient", send_epoch=send_epoch, send_limit=send_limit)
            has_retry_boundary = False
            if self.proxy_binding is None and (parsed_delay := _parse_optional_retry_after(retry_after)) is not None:
                self._record_direct_retry_after(parsed_delay, send_retry_epoch=send_retry_epoch)
                has_retry_boundary = True
            raise _RetryableHttpError(
                f"phpkc_directory_http_{status_code}",
                is_timeout=status_code in _TIMEOUT_STATUSES,
                exclude_proxy=self.proxy_binding is not None,
                proxy_id=proxy_id,
                has_retry_boundary=has_retry_boundary,
                waited_direct_epoch=send_retry_epoch,
            )
        raise PhpkcDirectoryError(f"phpkc_directory_http_{status_code}")

    def _record_healthy_send(
        self,
        proxy_selection: Any,
        *,
        started_at: float,
        send_epoch: int,
        send_limit: int,
        send_retry_epoch: int,
    ) -> None:
        elapsed_ms = (self.clock() - started_at) * 1000.0
        self._consecutive_denials = 0
        if self.proxy_binding is None and self._direct_retry_epoch == send_retry_epoch:
            self._direct_retry_not_before = -float("inf")
        self.slots.observe_outcome("healthy", send_epoch=send_epoch, send_limit=send_limit)
        self._observe_proxy_latency(proxy_selection, elapsed_ms)

    async def _execute_post(
        self,
        target_url: str,
        body_bytes: bytes,
        proxy_selection: Any,
        *,
        send_epoch: int,
        send_limit: int,
        send_retry_epoch: int,
    ) -> bytes:
        timeout = aiohttp.ClientTimeout(total=self.request_timeout, sock_read=self.request_timeout)
        async with self._session.post(
            target_url,
            data=body_bytes,
            headers=_json_request_headers(),
            allow_redirects=False,
            timeout=timeout,
            **self._request_options(target_url, proxy_selection),
        ) as response:
            status_code = int(response.status)
            if status_code != 200:
                await self._handle_non_200(
                    status_code,
                    response.headers.get("Retry-After"),
                    proxy_selection,
                    send_epoch,
                    send_limit,
                    send_retry_epoch,
                )
            content_type = (response.headers.get("Content-Type") or "").lower()
            require("json" in content_type, "phpkc_directory_response_not_json")
            return await self._read_bounded_body(response)

    async def _post_and_read(
        self,
        target_url: str,
        body_bytes: bytes,
        proxy_selection: Any,
        *,
        send_epoch: int,
        send_limit: int,
        send_retry_epoch: int,
    ) -> bytes:
        self.origin_requests += 1
        require(self.origin_requests <= self.max_requests, "phpkc_directory_request_budget_exceeded")
        started_at = self.clock()
        proxy_id = getattr(proxy_selection, "proxy_id", None) if proxy_selection is not None else None
        try:
            response_bytes = await self._execute_post(
                target_url,
                body_bytes,
                proxy_selection,
                send_epoch=send_epoch,
                send_limit=send_limit,
                send_retry_epoch=send_retry_epoch,
            )
        except TimeoutError as error:
            self.slots.observe_outcome("transient", send_epoch=send_epoch, send_limit=send_limit)
            raise _RetryableHttpError(
                "phpkc_directory_timeout",
                is_timeout=True,
                exclude_proxy=self.proxy_binding is not None,
                proxy_id=proxy_id,
                waited_direct_epoch=send_retry_epoch,
            ) from error
        except aiohttp.ClientError as error:
            if self.proxy_binding is not None and isinstance(error, _PROXY_ERROR_TYPES):
                self._defer_proxy(proxy_selection, 15.0)
            self.slots.observe_outcome("transient", send_epoch=send_epoch, send_limit=send_limit)
            raise _RetryableHttpError(
                "phpkc_directory_transport_failed",
                is_timeout=_is_oversize_disconnect(error),
                exclude_proxy=self.proxy_binding is not None,
                proxy_id=proxy_id,
                waited_direct_epoch=send_retry_epoch,
            ) from error
        self._record_healthy_send(
            proxy_selection,
            started_at=started_at,
            send_epoch=send_epoch,
            send_limit=send_limit,
            send_retry_epoch=send_retry_epoch,
        )
        return response_bytes

    async def _send_once(
        self,
        target_url: str,
        body_bytes: bytes,
        cursor_key: str,
        excluded_ids: set[str],
        waited_direct_epoch: int,
    ) -> bytes:
        while True:
            await self.cancel_check()
            if self.proxy_binding is None:
                waited_direct_epoch = await self._wait_direct_retry_boundary(waited_direct_epoch)
            await self.slots.wait_outage_probe(self.wait)
            pool_unavailable: SourceProxyUnavailable | None = None
            async with self.slots.acquire_slot() as (send_epoch, send_limit):
                wait_for = await self.slots.reserve_send_delay()
                if wait_for > 0.0:
                    await self.wait(wait_for)
                await self.cancel_check()
                if self.proxy_binding is None and self._has_pending_direct_boundary(waited_direct_epoch):
                    continue
                try:
                    proxy_selection = self._try_select_proxy(target_url, cursor_key, excluded_ids)
                except SourceProxyUnavailable as error:
                    pool_unavailable = error
                if pool_unavailable is None:
                    return await self._post_and_read(
                        target_url,
                        body_bytes,
                        proxy_selection,
                        send_epoch=send_epoch,
                        send_limit=send_limit,
                        send_retry_epoch=waited_direct_epoch,
                    )
            await self._wait_for_proxy_pool(pool_unavailable, excluded_ids)

    def _exclude_proxy_id(self, excluded_ids: set[str], proxy_id: str | None) -> None:
        if not proxy_id:
            return
        if len(excluded_ids) >= _MAX_EXCLUDED_PROXIES:
            excluded_ids.clear()
        excluded_ids.add(proxy_id)

    async def post_json(
        self,
        raw_url: str,
        request_body_by_field: dict[str, Any],
        *,
        cursor_key: str,
        allow_timeout_subdivide: bool = False,
    ) -> bytes:
        """POST a JSON payload with adaptive concurrency, proxy rotation, and bounded retries."""
        target_url = validated_url(raw_url, allowed_hosts=ALLOWED_HOSTS)
        body_bytes = json.dumps(request_body_by_field, separators=(",", ":")).encode("utf-8")
        excluded_ids: set[str] = set()
        last_error: _RetryableHttpError | None = None
        timeout_failures = 0
        waited_direct_epoch = 0

        for attempt in range(1, self.max_attempts + 1):
            await self.cancel_check()
            try:
                return await self._send_once(target_url, body_bytes, cursor_key, excluded_ids, waited_direct_epoch)
            except _RetryableHttpError as error:
                last_error = error
                waited_direct_epoch = error.waited_direct_epoch
                timeout_failures += int(error.is_timeout)
                if allow_timeout_subdivide and timeout_failures >= 2:
                    raise PhpkcSliceOversizedError("phpkc_directory_slice_timeout") from error
                if error.exclude_proxy:
                    self._exclude_proxy_id(excluded_ids, error.proxy_id)
                if attempt < self.max_attempts and not error.has_retry_boundary:
                    backoff = (
                        min(30.0, 1.0 * (1.5 ** (attempt - 1)))
                        if self.proxy_binding is None
                        else min(10.0, 0.5 * (1.5 ** (attempt - 1)))
                    )
                    await self.wait(backoff)
        raise PhpkcDirectoryError(last_error.code if last_error else "phpkc_directory_transport_failed")

    async def fetch_specialties(self, provider_type_id: str) -> bytes:
        """Fetch Home/GetProviderSpecialtyList for one ProviderTypeID ('Z' or 'D')."""
        return await self.post_json(
            SPECIALTY_LIST_URL,
            build_specialty_request_body(provider_type_id),
            cursor_key=f"specialties:{provider_type_id}",
            allow_timeout_subdivide=False,
        )

    async def fetch_search_slice(
        self,
        *,
        directory_id: str,
        provider_type_id: str,
        specialty_id: str,
        last_or_facility_name: str,
        anchor: Any,
        slice_key: str,
        allow_timeout_subdivide: bool = True,
    ) -> bytes:
        """Fetch one Home/ProviderSearchX query slice."""
        body_by_field = build_search_request_body(
            directory_id,
            provider_type_id,
            specialty_id=specialty_id,
            last_or_facility_name=last_or_facility_name,
            anchor=anchor,
        )
        return await self.post_json(
            PROVIDER_SEARCH_URL,
            body_by_field,
            cursor_key=f"slice:{slice_key}",
            allow_timeout_subdivide=allow_timeout_subdivide,
        )

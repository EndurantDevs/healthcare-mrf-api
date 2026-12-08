# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Adaptive 50-egress proxy and direct HTTPS session transport for Trilogy directory capture."""

from __future__ import annotations

import asyncio
import hashlib
import ssl
import time
from datetime import UTC, datetime, timedelta
from typing import Any
from urllib.parse import urlencode

import aiohttp

from process.ext.source_http_proxy import SourceProxyUnavailable
from process.first_health_directory_pacing import FirstHealthAdaptiveSlots
from process.trilogy_directory_contract import (
    ALLOWED_HOSTS,
    AUTOCOMPLETE_PATH,
    DIRECT_CONCURRENCY,
    DIRECT_RATE_PER_SLOT,
    ENDPOINT_SCOPE,
    INITIAL_PROXY_CONCURRENCY,
    MAX_ORIGIN_REQUESTS,
    MAX_PROXY_CONCURRENCY,
    MAX_REQUESTS_PER_SECOND,
    MAX_RESPONSE_BYTES,
    NETWORK_SPECS,
    PAGE_LENGTH,
    PROVIDER_DATA_PATH,
    PROXY_403_COOLDOWN_SECONDS,
    PROXY_429_COOLDOWN_SECONDS,
    PROXY_RATE_PER_SLOT,
    REQUEST_TIMEOUT_SECONDS,
    USER_AGENT,
    TrilogyDirectoryError,
    TrilogyProviderPage,
    TrilogySearchSlice,
    TrilogySearchTabSpec,
    TrilogySessionExpired,
    build_autocomplete_form,
    build_provider_query_params,
    extract_csrf_token,
    network_spec_for_owner,
    parse_autocomplete_options,
    parse_provider_data_page,
    require,
    validated_url,
)
from process.vsp_directory_http import retry_delay

_TRANSIENT_STATUSES = frozenset({408, 423, 425, 500, 502, 503, 504})
_REDIRECT_STATUSES = frozenset({301, 302, 303, 307, 308})
_PROXY_ERROR_TYPES = (aiohttp.ClientProxyConnectionError, aiohttp.ClientConnectorError)
_CHUNK_BYTES = 65536
_MAX_ATTEMPTS = 12
_MAX_EXCLUDED_PROXIES_PER_WORKER = 10
_MIN_POOL_WAIT_SECONDS = 5.0
_MAX_POOL_WAIT_SECONDS = 300.0
_MAX_CONSECUTIVE_DENIALS = 8


async def _noop(*_args: Any, **_kwargs: Any) -> None:
    return None


def _parse_retry_delay(header_value: str | None, default_seconds: float) -> float:
    if header_value is None:
        return default_seconds
    try:
        return float(retry_delay(header_value))
    except ValueError:
        return default_seconds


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


def _page_headers(referer_url: str) -> dict[str, str]:
    return {
        "User-Agent": USER_AGENT,
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "en-US,en;q=0.9",
        "Referer": referer_url,
    }


def _ajax_headers(csrf_token: str, referer_url: str, *, is_form_post: bool = False) -> dict[str, str]:
    headers_by_name = {
        "User-Agent": USER_AGENT,
        "Accept": "application/json, text/javascript, */*; q=0.01",
        "Accept-Language": "en-US,en;q=0.9",
        "Origin": ENDPOINT_SCOPE,
        "Referer": referer_url,
        "X-CSRF-Token": csrf_token,
        "X-Requested-With": "XMLHttpRequest",
    }
    if is_form_post:
        headers_by_name["Content-Type"] = "application/x-www-form-urlencoded; charset=UTF-8"
    return headers_by_name


class TrilogyWorkerSession:
    """Isolated Laravel cookie and CSRF session bound to direct HTTPS or one egress proxy."""

    def __init__(self, transport: TrilogyHTTPTransport, *, worker_id: str, session_factory: Any = None):
        self.transport = transport
        self.worker_id = worker_id
        self._session_factory = session_factory
        self._session: aiohttp.ClientSession | None = None
        self._proxy_selection: Any = None
        self._excluded_proxy_ids: set[str] = set()
        self.csrf_token = ""
        self.referer_url = ENDPOINT_SCOPE + NETWORK_SPECS[0].landing_path

    async def close(self) -> None:
        """Close the worker aiohttp session when owned locally."""
        if self._session is not None and self._session_factory is None:
            await self._session.close()
        self._session = None
        self._proxy_selection = None
        self.csrf_token = ""

    async def reset(self, *, exclude_current_proxy: bool = False) -> None:
        """Discard session cookies and optionally rotate away from the current proxy."""
        if exclude_current_proxy and self._proxy_selection is not None:
            proxy_id = getattr(self._proxy_selection, "proxy_id", None)
            if proxy_id:
                if len(self._excluded_proxy_ids) >= _MAX_EXCLUDED_PROXIES_PER_WORKER:
                    self._excluded_proxy_ids.clear()
                self._excluded_proxy_ids.add(proxy_id)
        await self.close()

    async def _ensure_session_ready(self) -> None:
        if self.transport.has_proxy_pool and self._proxy_selection is None:
            self._proxy_selection = await self.transport.acquire_proxy(
                f"worker:{self.worker_id}",
                self._excluded_proxy_ids,
            )
        if self._session is None:
            if self._session_factory is not None:
                self._session = self._session_factory()
            else:
                connector = aiohttp.TCPConnector(limit=4, keepalive_timeout=60.0, ttl_dns_cache=300)
                self._session = aiohttp.ClientSession(
                    connector=connector,
                    cookie_jar=aiohttp.CookieJar(unsafe=False),
                )

    async def _send(
        self,
        method: str,
        target_url: str,
        *,
        headers_by_name: dict[str, str],
        body_bytes: bytes | None = None,
        track_latency: bool = False,
    ) -> tuple[int, bytes]:
        await self._ensure_session_ready()
        safe_url = validated_url(target_url, allowed_hosts=ALLOWED_HOSTS)
        return await self.transport.send_on_session(
            self._session,
            self._proxy_selection,
            method,
            safe_url,
            headers_by_name=headers_by_name,
            body_bytes=body_bytes,
            track_latency=track_latency,
        )

    async def _init_csrf_session(self, owner_id: str) -> None:
        network_spec = network_spec_for_owner(owner_id)
        landing_url = ENDPOINT_SCOPE + network_spec.landing_path
        status_code, body_bytes = await self._send(
            "GET",
            landing_url,
            headers_by_name=_page_headers(landing_url),
        )
        if status_code != 200:
            raise TrilogySessionExpired(f"trilogy_directory_init_status_{status_code}")
        self.csrf_token = extract_csrf_token(body_bytes.decode("utf-8", errors="replace"))
        self.referer_url = landing_url

    async def _run_with_retries(self, operation: Any) -> Any:
        last_error: Exception | None = None
        for attempt in range(1, _MAX_ATTEMPTS + 1):
            await self.transport.cancel_check()
            try:
                outcome = await operation()
                self._excluded_proxy_ids.clear()
                return outcome
            except (TrilogySessionExpired, aiohttp.ClientError, TimeoutError) as error:
                last_error = error
                error_code = str(error)
                should_rotate = not error_code.startswith("trilogy_directory_csrf_")
                await self.reset(exclude_current_proxy=should_rotate)
                if attempt == _MAX_ATTEMPTS:
                    break
                if error_code == "trilogy_directory_proxy_route_deferred":
                    continue
                if self.transport.slots.is_in_outage:
                    await self.transport.slots.wait_outage_probe(self.transport.wait)
                elif self.transport.has_direct_cooldown():
                    await self.transport.wait_direct_cooldown()
                else:
                    await self.transport.wait(min(60.0, 1.5 * (1.5 ** (attempt - 1))))
        raise TrilogyDirectoryError("trilogy_directory_request_retries_exhausted") from last_error

    async def fetch_autocomplete_options(
        self,
        tab_spec: TrilogySearchTabSpec,
        owner_id: str,
    ) -> tuple[tuple[TrilogySearchSlice, ...], str]:
        """Fetch and validate specialty or facility options for one network tab."""
        network_spec = network_spec_for_owner(owner_id)
        referer_url = ENDPOINT_SCOPE + network_spec.landing_path
        form_bytes = urlencode(build_autocomplete_form(tab_spec, owner_id)).encode("utf-8")

        async def _once() -> tuple[tuple[TrilogySearchSlice, ...], str]:
            if not self.csrf_token:
                await self._init_csrf_session(owner_id)
            status_code, body_bytes = await self._send(
                "POST",
                ENDPOINT_SCOPE + AUTOCOMPLETE_PATH,
                headers_by_name=_ajax_headers(self.csrf_token, referer_url, is_form_post=True),
                body_bytes=form_bytes,
            )
            if status_code == 419:
                raise TrilogySessionExpired("trilogy_directory_csrf_expired")
            if status_code != 200:
                raise TrilogySessionExpired(f"trilogy_directory_autocomplete_status_{status_code}")
            slices = parse_autocomplete_options(body_bytes, tab_spec, owner_id)
            return slices, hashlib.sha256(body_bytes).hexdigest()

        return await self._run_with_retries(_once)

    async def fetch_provider_page(
        self,
        search_slice: TrilogySearchSlice,
        *,
        draw: int,
        start: int,
        length: int = PAGE_LENGTH,
    ) -> tuple[TrilogyProviderPage, str]:
        """Fetch one DataTables JSON page for a validated Trilogy search slice."""
        network_spec = network_spec_for_owner(search_slice.owner_id)
        referer_url = ENDPOINT_SCOPE + network_spec.landing_path
        query_string = urlencode(build_provider_query_params(search_slice, draw=draw, start=start, length=length))
        page_url = f"{ENDPOINT_SCOPE}{PROVIDER_DATA_PATH}?{query_string}"

        async def _once() -> tuple[TrilogyProviderPage, str]:
            if not self.csrf_token:
                await self._init_csrf_session(search_slice.owner_id)
            status_code, body_bytes = await self._send(
                "GET",
                page_url,
                headers_by_name=_ajax_headers(self.csrf_token, referer_url),
                track_latency=True,
            )
            if status_code == 419:
                raise TrilogySessionExpired("trilogy_directory_csrf_expired")
            if status_code != 200:
                raise TrilogySessionExpired(f"trilogy_directory_page_status_{status_code}")
            page = parse_provider_data_page(body_bytes, search_slice)
            if page.records_filtered < start + len(page.entries):
                raise TrilogySessionExpired("trilogy_directory_page_count_regressed")
            if not page.entries and start < page.records_filtered:
                raise TrilogySessionExpired("trilogy_directory_page_incomplete_empty")
            return page, hashlib.sha256(body_bytes).hexdigest()

        return await self._run_with_retries(_once)


class TrilogyHTTPTransport:
    """Shared adaptive AIMD concurrency coordinator supporting proxy pools and direct HTTPS."""

    def __init__(
        self,
        proxy_binding: Any = None,
        *,
        pause: Any = None,
        max_requests: int = MAX_ORIGIN_REQUESTS,
        max_concurrency: int | None = None,
        cancel_check: Any = None,
        overrides_by_key: dict[str, Any] | None = None,
    ):
        overrides = overrides_by_key or {}
        self.proxy_binding = proxy_binding
        self.pause = pause or _noop
        self.max_requests = int(max_requests)
        self.cancel_check = cancel_check or _noop
        self.wait = overrides.get("wait", asyncio.sleep)
        self.clock = overrides.get("clock", time.monotonic)
        self._session_factory = overrides.get("session_factory")
        self._worker_counter = 0
        self.request_timeout = float(overrides.get("request_timeout", REQUEST_TIMEOUT_SECONDS))

        default_capacity = MAX_PROXY_CONCURRENCY if self.has_proxy_pool else DIRECT_CONCURRENCY
        resolved_capacity = default_capacity if max_concurrency is None else int(max_concurrency)
        capacity = max(1, min(resolved_capacity, FirstHealthAdaptiveSlots.MAX_CAPACITY))
        default_initial = INITIAL_PROXY_CONCURRENCY if self.has_proxy_pool else DIRECT_CONCURRENCY
        initial_limit = min(capacity, int(overrides.get("initial_concurrency", default_initial)))
        default_rate = PROXY_RATE_PER_SLOT if self.has_proxy_pool else DIRECT_RATE_PER_SLOT
        fixed_interval = overrides.get("min_interval")
        self.slots = FirstHealthAdaptiveSlots(
            capacity=capacity,
            initial_limit=initial_limit,
            max_rps=float(overrides.get("max_rps", MAX_REQUESTS_PER_SECOND)),
            rate_per_slot=float(overrides.get("rate_per_slot", default_rate)),
            fixed_interval=None if fixed_interval is None else float(fixed_interval),
            clock=self.clock,
        )
        self._default_ssl = ssl.create_default_context()
        self.origin_requests = 0
        self.proxy_deferrals = 0
        self.distinct_proxies_used: set[str] = set()
        self._consecutive_denials = 0
        self._direct_cooldown_until = 0.0
        self._deferred_until_by_proxy: dict[str, float] = {}

    @property
    def has_proxy_pool(self) -> bool:
        """Report whether a multi-egress source proxy binding is active."""
        return self.proxy_binding is not None

    def make_worker_session(self, *, worker_id: str | None = None) -> TrilogyWorkerSession:
        """Create one isolated session distributed across the active egress pool or direct HTTPS."""
        resolved_id = worker_id
        if resolved_id is None:
            resolved_id = f"trilogy-worker-{self._worker_counter:03d}"
            self._worker_counter += 1
        return TrilogyWorkerSession(self, worker_id=resolved_id, session_factory=self._session_factory)

    def transport_snapshot(self) -> dict[str, Any]:
        """Return bounded transport and proxy-pool telemetry for manifests."""
        return {
            "egress_mode": "proxy_pool" if self.has_proxy_pool else "direct_https",
            "origin_requests": self.origin_requests,
            "proxy_deferrals": self.proxy_deferrals,
            "distinct_proxies_used": len(self.distinct_proxies_used),
            **self.slots.snapshot(),
        }

    def _request_options(self, proxy_selection: Any) -> dict[str, Any]:
        if proxy_selection is None:
            return {"ssl": self._default_ssl}
        options_by_name = dict(getattr(proxy_selection, "request_options", {}) or {})
        if "ssl" not in options_by_name:
            options_by_name["ssl"] = self._default_ssl
        return options_by_name

    async def acquire_proxy(self, cursor_key: str, excluded_ids: set[str]) -> Any:
        """Lease an eligible HTTPS proxy route, waiting if the pool is cooled down."""
        target_url = ENDPOINT_SCOPE + NETWORK_SPECS[0].landing_path
        while True:
            await self.cancel_check()
            try:
                selection = self.proxy_binding.select(target_url, cursor_key, frozenset(excluded_ids))
                proxy_id = getattr(selection, "proxy_id", None)
                if proxy_id:
                    self.distinct_proxies_used.add(proxy_id)
                return selection
            except SourceProxyUnavailable as error:
                wait_seconds = _pool_wait_seconds(getattr(error, "retry_not_before", None))
                boundary = getattr(error, "retry_not_before", None) or _boundary_from_delay(wait_seconds)
                cooldown_fn = getattr(self.proxy_binding, "cooldown_snapshot", None)
                cooldowns = cooldown_fn() if callable(cooldown_fn) else {}
                await self.pause(boundary, cooldowns)
                excluded_ids.clear()
                await self.wait(wait_seconds)

    def has_direct_cooldown(self) -> bool:
        """Report whether direct HTTPS mode currently has an active Retry-After cooldown."""
        return not self.has_proxy_pool and self._direct_cooldown_until > self.clock()

    def _set_direct_cooldown(self, delay_seconds: float) -> None:
        if not self.has_proxy_pool and delay_seconds > 0.0:
            self._direct_cooldown_until = max(self._direct_cooldown_until, self.clock() + delay_seconds)

    async def wait_direct_cooldown(self) -> None:
        """Wait until any shared direct-origin Retry-After cooldown has expired."""
        if self.has_proxy_pool:
            return
        while True:
            deadline = self._direct_cooldown_until
            remaining = deadline - self.clock()
            if remaining <= 0.0:
                return
            await self.cancel_check()
            started = self.clock()
            await self.wait(remaining)
            if self._direct_cooldown_until > deadline:
                continue
            if self.clock() < deadline and self.clock() - started < min(remaining, 0.05):
                self._direct_cooldown_until = 0.0
                return

    def _is_proxy_deferred(self, selection: Any) -> bool:
        if selection is None or self.proxy_binding is None:
            return False
        proxy_id = getattr(selection, "proxy_id", None)
        if not proxy_id:
            return False
        if self._deferred_until_by_proxy.get(proxy_id, 0.0) > self.clock():
            return True
        cooldown_fn = getattr(self.proxy_binding, "cooldown_snapshot", None)
        if not callable(cooldown_fn):
            return False
        snapshot = cooldown_fn()
        now_utc = datetime.now(UTC)
        for entry in snapshot.get("cooldowns") or ():
            if entry.get("proxy_id") != proxy_id:
                continue
            retry_not_before = entry.get("retry_not_before")
            if retry_not_before is None:
                return True
            try:
                if datetime.fromisoformat(retry_not_before) > now_utc:
                    return True
            except ValueError:
                return True
        return False

    def _defer_proxy(self, selection: Any, delay_seconds: float) -> None:
        if selection is None or self.proxy_binding is None:
            return
        self.proxy_deferrals += 1
        proxy_id = getattr(selection, "proxy_id", None)
        if proxy_id and delay_seconds > 0.0:
            self._deferred_until_by_proxy[proxy_id] = max(
                self._deferred_until_by_proxy.get(proxy_id, 0.0),
                self.clock() + delay_seconds,
            )
        defer_fn = getattr(self.proxy_binding, "defer", None)
        if proxy_id and callable(defer_fn):
            defer_fn(proxy_id, _boundary_from_delay(delay_seconds))

    def _observe_proxy_latency(self, selection: Any, elapsed_ms: float) -> None:
        if selection is None or self.proxy_binding is None:
            return
        proxy_id = getattr(selection, "proxy_id", None)
        observe_fn = getattr(self.proxy_binding, "observe_latency", None)
        if proxy_id and callable(observe_fn):
            observe_fn(proxy_id, elapsed_ms)

    async def _read_bounded_response(self, response: aiohttp.ClientResponse) -> bytes:
        chunks: list[bytes] = []
        total_read = 0
        async for chunk in response.content.iter_chunked(_CHUNK_BYTES):
            await self.cancel_check()
            total_read += len(chunk)
            require(total_read <= MAX_RESPONSE_BYTES, "trilogy_directory_response_too_large")
            chunks.append(chunk)
        return b"".join(chunks)

    async def _handle_non_200_status(
        self,
        status_code: int,
        retry_after: str | None,
        proxy_selection: Any,
        send_epoch: int,
        send_limit: int,
    ) -> tuple[int, bytes]:
        if status_code in {401, 403, 429}:
            if not self.has_proxy_pool and status_code in {401, 403}:
                raise TrilogyDirectoryError(f"trilogy_directory_publisher_hold:http_{status_code}")
            delay = _parse_retry_delay(
                retry_after,
                PROXY_429_COOLDOWN_SECONDS if status_code == 429 else PROXY_403_COOLDOWN_SECONDS,
            )
            if self.has_proxy_pool:
                self._defer_proxy(proxy_selection, delay)
            elif status_code == 429:
                self._set_direct_cooldown(delay)
            self.slots.observe_outcome("throttle", send_epoch=send_epoch, send_limit=send_limit)
            cooldown_fn = getattr(self.proxy_binding, "cooldown_snapshot", None)
            if callable(cooldown_fn) and status_code == 429:
                await self.pause(_boundary_from_delay(delay), cooldown_fn())
            if status_code in {401, 403}:
                self._consecutive_denials += 1
                require(
                    self._consecutive_denials < _MAX_CONSECUTIVE_DENIALS,
                    f"trilogy_directory_http_{status_code}_blocked",
                )
            raise TrilogySessionExpired(f"trilogy_directory_proxy_deferred_{status_code}")
        if status_code == 419:
            return status_code, b""
        if status_code in _REDIRECT_STATUSES:
            self.slots.observe_outcome("transient", send_epoch=send_epoch, send_limit=send_limit)
            raise TrilogySessionExpired(f"trilogy_directory_session_redirect_{status_code}")
        if status_code in _TRANSIENT_STATUSES:
            self.slots.observe_outcome("transient", send_epoch=send_epoch, send_limit=send_limit)
            raise TrilogySessionExpired(f"trilogy_directory_transient_http_{status_code}")
        self.slots.observe_outcome("transient", send_epoch=send_epoch, send_limit=send_limit)
        return status_code, b""

    async def send_on_session(
        self,
        session: Any,
        proxy_selection: Any,
        method: str,
        target_url: str,
        *,
        headers_by_name: dict[str, str],
        body_bytes: bytes | None = None,
        track_latency: bool = False,
    ) -> tuple[int, bytes]:
        """Execute one bounded HTTPS request under adaptive AIMD pacing."""
        options_by_name = self._request_options(proxy_selection)
        if self._is_proxy_deferred(proxy_selection):
            raise TrilogySessionExpired("trilogy_directory_proxy_route_deferred")
        await self.wait_direct_cooldown()
        await self.slots.wait_outage_probe(self.wait)
        async with self.slots.acquire_slot() as (send_epoch, send_limit):
            wait_for = await self.slots.reserve_send_delay()
            if wait_for > 0.0:
                await self.wait(wait_for)
            await self.wait_direct_cooldown()
            if self._is_proxy_deferred(proxy_selection):
                raise TrilogySessionExpired("trilogy_directory_proxy_route_deferred")
            self.origin_requests += 1
            require(self.origin_requests <= self.max_requests, "trilogy_directory_request_budget_exceeded")
            request_options_by_name: dict[str, Any] = {
                "headers": headers_by_name,
                "allow_redirects": False,
                "timeout": aiohttp.ClientTimeout(total=self.request_timeout),
                **options_by_name,
            }
            if body_bytes is not None:
                request_options_by_name["data"] = body_bytes
            started_at = self.clock()
            try:
                async with session.request(method, target_url, **request_options_by_name) as response:
                    status_code = int(response.status)
                    retry_after = response.headers.get("Retry-After")
                    if status_code != 200:
                        return await self._handle_non_200_status(
                            status_code, retry_after, proxy_selection, send_epoch, send_limit
                        )
                    response_bytes = await self._read_bounded_response(response)
            except (aiohttp.ClientError, TimeoutError) as error:
                if isinstance(error, _PROXY_ERROR_TYPES):
                    self._defer_proxy(proxy_selection, 15.0)
                self.slots.observe_outcome("transient", send_epoch=send_epoch, send_limit=send_limit)
                raise
            elapsed_ms = (self.clock() - started_at) * 1000.0
            self._consecutive_denials = 0
            self.slots.observe_outcome("healthy", send_epoch=send_epoch, send_limit=send_limit)
            if track_latency:
                self._observe_proxy_latency(proxy_selection, elapsed_ms)
            return status_code, response_bytes

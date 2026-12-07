# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Bounded 50-egress adaptive HTTPS session transport for First Health multi-network capture."""

from __future__ import annotations

import asyncio
import hashlib
import json
import ssl
import time
import zlib
from datetime import UTC, datetime, timedelta

import aiohttp

from process.ext.source_http_proxy import SourceProxyUnavailable
from process.first_health_directory_contract import (
    BROWSER_USER_AGENT,
    ENDPOINT_ORIGIN,
    GET_DETAIL_PATH,
    GET_STATE_PATH,
    INITIAL_PROXY_CONCURRENCY,
    MAX_PROXY_CONCURRENCY,
    MAX_REQUESTS_PER_SECOND,
    MAX_RESPONSE_BYTES,
    NETWORK_SPECS,
    PROXY_403_COOLDOWN_SECONDS,
    PROXY_429_COOLDOWN_SECONDS,
    PROXY_RATE_PER_SLOT,
    SAVE_REFINE_PATH,
    SAVE_SEARCH_PATH,
    SAVE_SORTING_PATH,
    SEARCH_RESULT_PATH,
    SELECT_NETWORK_PATH,
    FirstHealthDetailControlPending,
    FirstHealthDetailErrorJson,
    FirstHealthDetailUnavailable,
    FirstHealthDirectoryError,
    FirstHealthSearchSlice,
    FirstHealthSessionExpired,
    build_base_network_search,
    build_paging_body,
    build_slice_search_body,
    build_zip_probe_search_body,
    extract_forgery_value,
    network_spec_for_slug,
    parse_detail_html,
    parse_search_result_html,
    require,
    validate_states_response,
)
from process.first_health_directory_pacing import FirstHealthAdaptiveSlots
from process.vsp_directory_http import retry_delay

_TRANSIENT_STATUSES = frozenset({408, 423, 425, 500, 502, 503, 504})
_REDIRECT_STATUSES = frozenset({301, 302, 303, 307, 308})
_PROXY_ERROR_TYPES = (aiohttp.ClientProxyConnectionError, aiohttp.ClientConnectorError)
_REQUEST_TIMEOUT_SECONDS = 90.0
_MAX_ATTEMPTS = 24
_DETAIL_ERROR_JSON_CONFIRM_ATTEMPTS = 2
_DETAIL_ERROR_JSON_RETRY_DELAY_SECONDS = 1.0
_MAX_EXCLUDED_PROXIES_PER_WORKER = 10
_MIN_POOL_WAIT_SECONDS = 5.0
_MAX_POOL_WAIT_SECONDS = 300.0
_MAX_CONSECUTIVE_DENIALS = 8
_DETAIL_INIT_SLICE = FirstHealthSearchSlice(
    slice_key="first-health|WY",
    network_slug="first-health",
    state_code="WY",
)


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
        raise FirstHealthDirectoryError("first_health_response_encoding_invalid")
    decompressor = zlib.decompressobj(wbits)
    chunks = []
    total = 0
    for offset in range(0, len(raw_bytes), 65536):
        piece = decompressor.decompress(raw_bytes[offset : offset + 65536], MAX_RESPONSE_BYTES - total + 1)
        total += len(piece)
        require(total <= MAX_RESPONSE_BYTES, "first_health_response_too_large")
        chunks.append(piece)
    tail = decompressor.flush(MAX_RESPONSE_BYTES - total + 1)
    total += len(tail)
    require(total <= MAX_RESPONSE_BYTES and decompressor.eof, "first_health_response_too_large")
    chunks.append(tail)
    return b"".join(chunks)


def _parse_retry_delay(header_value, default_seconds):
    if header_value is None:
        return default_seconds
    try:
        return retry_delay(header_value)
    except ValueError as error:
        raise FirstHealthDirectoryError("first_health_retry_after_invalid") from error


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


def _base_headers(*, referer=ENDPOINT_ORIGIN + SELECT_NETWORK_PATH):
    return {
        "User-Agent": BROWSER_USER_AGENT,
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "en-US,en;q=0.9",
        "Accept-Encoding": "gzip, deflate",
        "Referer": referer,
    }


def _ajax_headers(forgery_value, *, referer=ENDPOINT_ORIGIN + SEARCH_RESULT_PATH):
    return {
        "User-Agent": BROWSER_USER_AGENT,
        "Accept": "application/json, text/javascript, */*; q=0.01",
        "Accept-Language": "en-US,en;q=0.9",
        "Accept-Encoding": "gzip, deflate",
        "Content-Type": "application/json; charset=utf-8",
        "Origin": ENDPOINT_ORIGIN,
        "Referer": referer,
        "X-Requested-With": "XMLHttpRequest",
        "VerificationToken": forgery_value,
    }


class FirstHealthWorkerSession:
    """Isolated ASP.NET cookie session bound round-robin to one egress proxy."""

    def __init__(self, transport, *, worker_id, session_factory=None):
        self.transport = transport
        self.worker_id = worker_id
        self._session_factory = session_factory
        self._session = None
        self._proxy_selection = None
        self._excluded_proxy_ids = set()
        self.forgery_value = ""
        self.active_network_slug = None
        self.active_slice_key = None
        self.is_detail_initialized = False

    async def close(self):
        """Release the underlying keep-alive aiohttp session if owned by this worker."""
        if self._session is not None and self._session_factory is None:
            await self._session.close()
        self._session = None
        self._proxy_selection = None
        self.forgery_value = ""
        self.active_network_slug = None
        self.active_slice_key = None
        self.is_detail_initialized = False

    async def reset(self, *, exclude_current_proxy=False):
        """Discard expired cookies and rotate to another egress proxy on next request."""
        if exclude_current_proxy and self._proxy_selection is not None:
            proxy_id = getattr(self._proxy_selection, "proxy_id", None)
            if proxy_id:
                if len(self._excluded_proxy_ids) >= _MAX_EXCLUDED_PROXIES_PER_WORKER:
                    self._excluded_proxy_ids.clear()
                self._excluded_proxy_ids.add(proxy_id)
        await self.close()

    async def _ensure_client_and_proxy(self):
        if self._proxy_selection is None:
            self._proxy_selection = await self.transport.acquire_proxy(
                f"worker:{self.worker_id}", self._excluded_proxy_ids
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

    async def _raw_request(self, method, path, *, headers, json_body=None, track_latency=False):
        await self._ensure_client_and_proxy()
        url = ENDPOINT_ORIGIN + path
        request_body = json.dumps(json_body).encode("utf-8") if json_body is not None else None
        return await self.transport.send_on_session(
            self._session,
            self._proxy_selection,
            method,
            url,
            headers=headers,
            body_bytes=request_body,
            track_latency=track_latency,
        )

    async def _init_network_session(self, network_spec, *, initial_body=None, initial_slice_key=None):
        status_code, body_bytes = await self._raw_request(
            "GET",
            SELECT_NETWORK_PATH,
            headers=_base_headers(),
        )
        if status_code != 200:
            raise FirstHealthSessionExpired(f"first_health_init_status_{status_code}")
        html_text = body_bytes.decode("utf-8", errors="replace")
        self.forgery_value = extract_forgery_value(html_text)
        init_body = build_base_network_search(network_spec) if initial_body is None else initial_body
        for path in (SAVE_SEARCH_PATH, SAVE_REFINE_PATH):
            st_code, _resp_bytes = await self._raw_request(
                "POST",
                path,
                headers=_ajax_headers(self.forgery_value, referer=ENDPOINT_ORIGIN + SELECT_NETWORK_PATH),
                json_body=init_body,
            )
            if st_code != 200:
                raise FirstHealthSessionExpired(f"first_health_save_base_status_{st_code}")
        self.active_network_slug = network_spec.slug
        self.active_slice_key = initial_slice_key
        self.is_detail_initialized = False

    async def _save_search_body(self, search_body, *, network_slug, force_refine=False):
        """Save search criteria; send SaveRefine only when switching network context."""
        paths = (
            (SAVE_SEARCH_PATH, SAVE_REFINE_PATH)
            if force_refine or self.active_network_slug != network_slug
            else (SAVE_SEARCH_PATH,)
        )
        for path in paths:
            st_code, _resp_bytes = await self._raw_request(
                "POST",
                path,
                headers=_ajax_headers(self.forgery_value),
                json_body=search_body,
            )
            if st_code != 200:
                raise FirstHealthSessionExpired(f"first_health_save_search_status_{st_code}")
        self.active_network_slug = network_slug

    async def fetch_states(self):
        """Fetch all published US jurisdiction codes once from GetState."""

        async def _once():
            default_spec = NETWORK_SPECS[0]
            if not self.forgery_value:
                await self._init_network_session(default_spec)
            st_code, body_bytes = await self._raw_request(
                "POST",
                GET_STATE_PATH,
                headers=_ajax_headers(self.forgery_value),
                json_body={"networkId": default_spec.network_id, "cutomerType": ""},
            )
            if st_code != 200:
                raise FirstHealthSessionExpired(f"first_health_states_status_{st_code}")
            decoded = json.loads(body_bytes.decode("utf-8"))
            return validate_states_response(decoded), hashlib.sha256(body_bytes).hexdigest()

        return await self._run_with_retries(_once)

    async def fetch_slice_page(self, search_slice, page_index, *, total_records=None, page_count=None):
        """Fetch one page of a (network, state) slice, skipping SaveRefine and page-0 paging POSTs."""
        network_spec = network_spec_for_slug(search_slice.network_slug)

        async def _once():
            if not self.forgery_value:
                await self._init_network_session(
                    network_spec,
                    initial_body=build_slice_search_body(search_slice),
                    initial_slice_key=search_slice.slice_key,
                )
            elif (page_index == 0 and total_records is None) or (self.active_slice_key != search_slice.slice_key):
                await self._save_search_body(
                    build_slice_search_body(search_slice),
                    network_slug=search_slice.network_slug,
                )
                self.active_slice_key = search_slice.slice_key
            if page_index > 0:
                paging_body = build_paging_body(page_index, total_records or 0, page_count or 1)
                st_paging, _pb = await self._raw_request(
                    "POST",
                    SAVE_SORTING_PATH,
                    headers=_ajax_headers(self.forgery_value),
                    json_body=paging_body,
                )
                if st_paging != 200:
                    raise FirstHealthSessionExpired(f"first_health_paging_status_{st_paging}")
            st_code, body_bytes = await self._raw_request(
                "GET",
                SEARCH_RESULT_PATH,
                headers=_base_headers(referer=ENDPOINT_ORIGIN + SEARCH_RESULT_PATH),
            )
            if st_code != 200:
                raise FirstHealthSessionExpired(f"first_health_page_status_{st_code}")
            html_text = body_bytes.decode("utf-8", errors="replace")
            page = parse_search_result_html(html_text, expected_state=search_slice.state_code)
            self.forgery_value = extract_forgery_value(html_text)
            return page, hashlib.sha256(body_bytes).hexdigest()

        return await self._run_with_retries(_once)

    async def _post_detail_once(self, composite_key, provider_id, virtual_check, *, track_latency=True):
        if not self.forgery_value or not self.is_detail_initialized:
            await self._init_network_session(
                NETWORK_SPECS[0],
                initial_body=build_slice_search_body(_DETAIL_INIT_SLICE),
                initial_slice_key=_DETAIL_INIT_SLICE.slice_key,
            )
            self.is_detail_initialized = True
        st_code, body_bytes = await self._raw_request(
            "POST",
            GET_DETAIL_PATH,
            headers=_ajax_headers(self.forgery_value),
            json_body={"providerNumber": composite_key, "virtualCheck": virtual_check or ""},
            track_latency=track_latency,
        )
        if st_code != 200:
            raise FirstHealthSessionExpired(f"first_health_detail_status_{st_code}")
        detail_html = body_bytes.decode("utf-8", errors="replace")
        body_sha256 = hashlib.sha256(body_bytes).hexdigest()
        try:
            parsed = parse_detail_html(detail_html, expected_provider_id=provider_id)
        except FirstHealthDetailErrorJson as error:
            raise FirstHealthDetailErrorJson(str(error), response_sha256=body_sha256) from error
        return parsed, body_sha256

    async def _is_detail_session_healthy(self, control_provider_fn, failed_provider_id):
        if control_provider_fn is None:
            return False
        control_spec = control_provider_fn()
        if control_spec is None or control_spec[0] == failed_provider_id:
            return False
        ctrl_pid, ctrl_key, ctrl_vc = control_spec
        try:
            await self._post_detail_once(ctrl_key, ctrl_pid, ctrl_vc, track_latency=False)
        except FirstHealthDirectoryError as error:
            if str(error) == "first_health_request_budget_exceeded":
                raise
            return False
        except aiohttp.ClientError, TimeoutError, json.JSONDecodeError:
            return False
        return True

    async def _pause_before_retry(self, attempt, *, use_short_delay=False):
        if use_short_delay:
            await self.transport.wait(_DETAIL_ERROR_JSON_RETRY_DELAY_SECONDS)
            return
        if self.transport.slots.is_in_outage:
            await self.transport.slots.wait_outage_probe(self.transport.wait)
            return
        await self.transport.wait(min(60.0, 2.0 * (1.5 ** (attempt - 1))))

    async def _confirm_detail_error_json(self, error, provider_id, control_provider_fn, confirmed_count):
        if not await self._is_detail_session_healthy(control_provider_fn, provider_id):
            return 0
        next_count = confirmed_count + 1
        if next_count >= _DETAIL_ERROR_JSON_CONFIRM_ATTEMPTS:
            self._excluded_proxy_ids.clear()
            raise FirstHealthDetailUnavailable(
                "first_health_detail_unavailable",
                response_sha256=error.response_sha256,
            ) from error
        return next_count

    async def fetch_provider_detail(
        self,
        composite_key,
        provider_id,
        virtual_check,
        *,
        control_provider_fn=None,
        can_defer_cold_start=False,
    ):
        """Fetch GetDetailedProviderInfo once per unique provider_id across all networks."""
        last_error = None
        confirmed_sessions = 0
        for attempt in range(1, _MAX_ATTEMPTS + 1):
            await self.transport.cancel_check()
            try:
                outcome = await self._post_detail_once(composite_key, provider_id, virtual_check)
                self._excluded_proxy_ids.clear()
                return outcome
            except FirstHealthDetailErrorJson as error:
                last_error = error
                has_control = control_provider_fn is not None and control_provider_fn() is not None
                if can_defer_cold_start and not has_control:
                    await self.reset(exclude_current_proxy=True)
                    raise FirstHealthDetailControlPending("first_health_detail_control_pending") from error
                confirmed_sessions = await self._confirm_detail_error_json(
                    error, provider_id, control_provider_fn, confirmed_sessions
                )
                await self.reset(exclude_current_proxy=True)
                if attempt == _MAX_ATTEMPTS:
                    break
                await self._pause_before_retry(attempt, use_short_delay=(confirmed_sessions > 0))
            except (FirstHealthSessionExpired, aiohttp.ClientError, TimeoutError, json.JSONDecodeError) as error:
                last_error = error
                confirmed_sessions = 0
                await self.reset(exclude_current_proxy=True)
                if attempt == _MAX_ATTEMPTS:
                    break
                await self._pause_before_retry(attempt)
        raise FirstHealthDirectoryError("first_health_request_retries_exhausted") from last_error

    async def fetch_zip_probe_page(
        self,
        network_slug,
        zip_code,
        page_index=0,
        *,
        expected_state,
        radius_miles=5,
        total_records=None,
        page_count=None,
    ):
        """Fetch one radius-search page around a ZCTA for off-plan completeness verification."""
        network_spec = network_spec_for_slug(network_slug)

        async def _once():
            zip_slice_key = f"ZIP|{network_slug}|{zip_code}|{radius_miles}"
            if not self.forgery_value:
                await self._init_network_session(network_spec)
            if page_index == 0 or self.active_slice_key != zip_slice_key:
                await self._save_search_body(
                    build_zip_probe_search_body(network_spec, zip_code, radius_miles),
                    network_slug=network_slug,
                    force_refine=True,
                )
                self.active_slice_key = zip_slice_key
            if page_index > 0:
                paging_body = build_paging_body(page_index, total_records or 0, page_count or 1)
                st_paging, _pb = await self._raw_request(
                    "POST",
                    SAVE_SORTING_PATH,
                    headers=_ajax_headers(self.forgery_value),
                    json_body=paging_body,
                )
                if st_paging != 200:
                    raise FirstHealthSessionExpired(f"first_health_zip_paging_status_{st_paging}")
            st_code, body_bytes = await self._raw_request(
                "GET",
                SEARCH_RESULT_PATH,
                headers=_base_headers(referer=ENDPOINT_ORIGIN + SEARCH_RESULT_PATH),
            )
            if st_code != 200:
                raise FirstHealthSessionExpired(f"first_health_zip_probe_status_{st_code}")
            html_text = body_bytes.decode("utf-8", errors="replace")
            page = parse_search_result_html(html_text, expected_state=expected_state)
            self.forgery_value = extract_forgery_value(html_text)
            return page, hashlib.sha256(body_bytes).hexdigest()

        return await self._run_with_retries(_once)

    async def _run_with_retries(self, operation):
        last_error = None
        for attempt in range(1, _MAX_ATTEMPTS + 1):
            await self.transport.cancel_check()
            try:
                outcome = await operation()
                self._excluded_proxy_ids.clear()
                return outcome
            except (FirstHealthSessionExpired, aiohttp.ClientError, TimeoutError, json.JSONDecodeError) as error:
                last_error = error
                await self.reset(exclude_current_proxy=True)
                if attempt == _MAX_ATTEMPTS:
                    break
                if self.transport.slots.is_in_outage:
                    await self.transport.slots.wait_outage_probe(self.transport.wait)
                else:
                    delay_seconds = min(60.0, 2.0 * (1.5 ** (attempt - 1)))
                    await self.transport.wait(delay_seconds)
        raise FirstHealthDirectoryError("first_health_request_retries_exhausted") from last_error


class FirstHealthHTTPTransport:
    """Shared adaptive AIMD concurrency and 50-egress round-robin coordinator."""

    def __init__(
        self,
        binding,
        *,
        pause,
        max_requests=3_500_000,
        max_concurrency=MAX_PROXY_CONCURRENCY,
        cancel_check=None,
        overrides_by_key=None,
    ):
        overrides = overrides_by_key or {}
        self.binding = binding
        self.pause = pause
        self.max_requests = int(max_requests)
        self.cancel_check = cancel_check or _noop
        self.wait = overrides.get("wait", asyncio.sleep)
        self.clock = overrides.get("clock", time.monotonic)
        self._session_factory = overrides.get("session_factory")
        self._worker_counter = 0
        self.request_timeout = float(overrides.get("request_timeout", _REQUEST_TIMEOUT_SECONDS))
        capacity = max(1, min(int(max_concurrency), FirstHealthAdaptiveSlots.MAX_CAPACITY))
        initial_limit = min(capacity, int(overrides.get("initial_concurrency", INITIAL_PROXY_CONCURRENCY)))
        max_rps = float(overrides.get("max_rps", MAX_REQUESTS_PER_SECOND))
        rate_per_slot = float(overrides.get("rate_per_slot", PROXY_RATE_PER_SLOT))
        fixed_interval = overrides.get("min_interval")
        self.slots = FirstHealthAdaptiveSlots(
            capacity=capacity,
            initial_limit=initial_limit,
            max_rps=max_rps,
            rate_per_slot=rate_per_slot,
            fixed_interval=None if fixed_interval is None else float(fixed_interval),
            clock=self.clock,
        )
        self._default_ssl = ssl.create_default_context()
        self.requests = 0
        self.proxy_deferrals = 0
        self.distinct_proxies_used: set[str] = set()
        self._consecutive_denials = 0

    def make_worker_session(self, *, worker_id=None):
        """Create one isolated session assigned round-robin across the egress pool."""
        resolved_id = worker_id
        if resolved_id is None:
            resolved_id = f"fh-worker-{self._worker_counter:03d}"
            self._worker_counter += 1
        return FirstHealthWorkerSession(self, worker_id=resolved_id, session_factory=self._session_factory)

    def transport_snapshot(self):
        """Return bounded transport and 50-egress proxy utilization metrics."""
        return {
            "origin_requests": self.requests,
            "proxy_deferrals": self.proxy_deferrals,
            "distinct_proxies_used": len(self.distinct_proxies_used),
            **self.slots.snapshot(),
        }

    def _request_options(self, proxy_selection):
        options_by_name = dict(getattr(proxy_selection, "request_options", {}) or {})
        if "ssl" not in options_by_name:
            options_by_name["ssl"] = self._default_ssl
        return options_by_name

    async def acquire_proxy(self, cursor_key, excluded_ids):
        """Lease an eligible HTTPS proxy route in round-robin order, pausing if the pool is cooled down."""
        target_url = ENDPOINT_ORIGIN + SELECT_NETWORK_PATH
        while True:
            await self.cancel_check()
            try:
                selection = self.binding.select(target_url, cursor_key, frozenset(excluded_ids))
                proxy_id = getattr(selection, "proxy_id", None)
                if proxy_id:
                    self.distinct_proxies_used.add(proxy_id)
                return selection
            except SourceProxyUnavailable as error:
                wait_seconds = _pool_wait_seconds(getattr(error, "retry_not_before", None))
                boundary = getattr(error, "retry_not_before", None) or _boundary_from_delay(wait_seconds)
                cooldown_fn = getattr(self.binding, "cooldown_snapshot", None)
                cooldowns = cooldown_fn() if callable(cooldown_fn) else {}
                await self.pause(boundary, cooldowns)
                excluded_ids.clear()
                await self.wait(wait_seconds)

    def _defer_proxy(self, selection, delay_seconds):
        self.proxy_deferrals += 1
        proxy_id = getattr(selection, "proxy_id", None)
        defer_fn = getattr(self.binding, "defer", None)
        if proxy_id and callable(defer_fn):
            defer_fn(proxy_id, _boundary_from_delay(delay_seconds))

    def _observe_proxy_latency(self, selection, elapsed_ms):
        proxy_id = getattr(selection, "proxy_id", None)
        observe_fn = getattr(self.binding, "observe_latency", None)
        if proxy_id and callable(observe_fn):
            observe_fn(proxy_id, elapsed_ms)

    async def _read_bounded_response(self, response):
        raw_chunks = []
        total_read = 0
        async for chunk in response.content.iter_chunked(65536):
            total_read += len(chunk)
            require(total_read <= MAX_RESPONSE_BYTES, "first_health_response_too_large")
            raw_chunks.append(chunk)
        return b"".join(raw_chunks)

    async def _handle_non_200_status(self, status_code, retry_after, proxy_selection, send_epoch, send_limit):
        if status_code in {401, 403, 429}:
            delay = _parse_retry_delay(
                retry_after,
                PROXY_429_COOLDOWN_SECONDS if status_code == 429 else PROXY_403_COOLDOWN_SECONDS,
            )
            self._defer_proxy(proxy_selection, delay)
            self.slots.observe_outcome("throttle", send_epoch=send_epoch, send_limit=send_limit)
            cooldown_fn = getattr(self.binding, "cooldown_snapshot", None)
            if callable(cooldown_fn) and status_code == 429:
                await self.pause(_boundary_from_delay(delay), cooldown_fn())
            if status_code in {401, 403}:
                self._consecutive_denials += 1
                require(
                    self._consecutive_denials < _MAX_CONSECUTIVE_DENIALS,
                    f"first_health_http_{status_code}_blocked",
                )
            raise FirstHealthSessionExpired(f"first_health_proxy_deferred_{status_code}")
        if status_code in _REDIRECT_STATUSES:
            self.slots.observe_outcome("transient", send_epoch=send_epoch, send_limit=send_limit)
            raise FirstHealthSessionExpired(f"first_health_session_redirect_{status_code}")
        if status_code in _TRANSIENT_STATUSES:
            self.slots.observe_outcome("transient", send_epoch=send_epoch, send_limit=send_limit)
            raise FirstHealthSessionExpired(f"first_health_transient_http_{status_code}")
        self.slots.observe_outcome("transient", send_epoch=send_epoch, send_limit=send_limit)
        return status_code, b""

    async def send_on_session(
        self,
        session,
        proxy_selection,
        method,
        url,
        *,
        headers,
        body_bytes=None,
        track_latency=False,
    ):
        """Execute one bounded proxied HTTP call under adaptive 50-egress AIMD pacing."""
        options_by_name = self._request_options(proxy_selection)
        await self.slots.wait_outage_probe(self.wait)
        async with self.slots.acquire_slot() as (send_epoch, send_limit):
            wait_for = await self.slots.reserve_send_delay()
            if wait_for > 0.0:
                await self.wait(wait_for)
            self.requests += 1
            require(self.requests <= self.max_requests, "first_health_request_budget_exceeded")
            request_options_by_name = {
                "headers": headers,
                "allow_redirects": False,
                "auto_decompress": False,
                "timeout": aiohttp.ClientTimeout(total=self.request_timeout),
                **options_by_name,
            }
            if body_bytes is not None:
                request_options_by_name["data"] = body_bytes
            started_at = self.clock()
            try:
                async with session.request(method, url, **request_options_by_name) as response:
                    status_code = int(response.status)
                    retry_after = response.headers.get("Retry-After")
                    encoding = str(response.headers.get("Content-Encoding") or "").strip().lower()
                    if status_code != 200:
                        return await self._handle_non_200_status(
                            status_code, retry_after, proxy_selection, send_epoch, send_limit
                        )
                    raw_bytes = await self._read_bounded_response(response)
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
            return status_code, _decode_compressed(raw_bytes, encoding)

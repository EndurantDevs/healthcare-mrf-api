# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Bounded adaptive HTTPS session transport for Cofinity via rotating US proxies."""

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
from process.cofinity_directory_contract import (
    BROWSER_USER_AGENT,
    ENDPOINT_SCOPE,
    GET_COUNTIES_PATH,
    GET_DETAIL_PATH,
    GET_STATE_PATH,
    INITIAL_PROXY_CONCURRENCY,
    LOCATION_TYPE_ALL,
    MAX_PROXY_CONCURRENCY,
    MAX_REQUESTS_PER_SECOND,
    MAX_RESPONSE_BYTES,
    MIN_REQUEST_INTERVAL,
    NETWORK_ID,
    PROXY_403_COOLDOWN_SECONDS,
    PROXY_429_COOLDOWN_SECONDS,
    PROXY_RATE_PER_SLOT,
    SAVE_REFINE_PATH,
    SAVE_SEARCH_PATH,
    SAVE_SORTING_PATH,
    SEARCH_RESULT_PATH,
    SELECT_NETWORK_PATH,
    CofinityDirectoryError,
    CofinitySearchSlice,
    CofinitySessionExpired,
    build_base_network_search,
    build_paging_body,
    build_slice_search_body,
    build_zip_probe_search_body,
    extract_forgery_value,
    parse_detail_html,
    parse_search_result_html,
    require,
    validate_counties_response,
    validate_states_response,
)
from process.ext.source_http_proxy import SourceProxyUnavailable
from process.vsp_directory_http import retry_delay

_TRANSIENT_STATUSES = frozenset({408, 423, 425, 500, 502, 503, 504})
_REDIRECT_STATUSES = frozenset({301, 302, 303, 307, 308})
_REQUEST_TIMEOUT_SECONDS = 75.0
_MAX_ATTEMPTS = 8
_MIN_POOL_WAIT_SECONDS = 5.0
_MAX_POOL_WAIT_SECONDS = 300.0
_MAX_CONSECUTIVE_DENIALS = 6
_DETAIL_INIT_SLICE = CofinitySearchSlice(
    slice_key="WY|*|ALL",
    state_code="WY",
    county_name="",
    location_type=LOCATION_TYPE_ALL,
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
        raise CofinityDirectoryError("cofinity_response_encoding_invalid")
    decompressor = zlib.decompressobj(wbits)
    chunks = []
    total = 0
    for offset in range(0, len(raw_bytes), 65536):
        piece = decompressor.decompress(raw_bytes[offset : offset + 65536], MAX_RESPONSE_BYTES - total + 1)
        total += len(piece)
        require(total <= MAX_RESPONSE_BYTES, "cofinity_response_too_large")
        chunks.append(piece)
    tail = decompressor.flush(MAX_RESPONSE_BYTES - total + 1)
    total += len(tail)
    require(total <= MAX_RESPONSE_BYTES and decompressor.eof, "cofinity_response_too_large")
    chunks.append(tail)
    return b"".join(chunks)


def _parse_retry_delay(header_value, default_seconds):
    if header_value is None:
        return default_seconds
    try:
        return retry_delay(header_value)
    except ValueError as error:
        raise CofinityDirectoryError("cofinity_retry_after_invalid") from error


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


def _base_headers(*, referer=ENDPOINT_SCOPE + SELECT_NETWORK_PATH):
    return {
        "User-Agent": BROWSER_USER_AGENT,
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "en-US,en;q=0.9",
        "Accept-Encoding": "gzip, deflate",
        "Referer": referer,
    }


def _ajax_headers(forgery_value, *, referer=ENDPOINT_SCOPE + SEARCH_RESULT_PATH):
    return {
        "User-Agent": BROWSER_USER_AGENT,
        "Accept": "application/json, text/javascript, */*; q=0.01",
        "Accept-Language": "en-US,en;q=0.9",
        "Accept-Encoding": "gzip, deflate",
        "Content-Type": "application/json; charset=utf-8",
        "Origin": ENDPOINT_SCOPE,
        "Referer": referer,
        "X-Requested-With": "XMLHttpRequest",
        "VerificationToken": forgery_value,
    }


class CofinityWorkerSession:
    """Isolated ASP.NET cookie session bound to one leased proxy for sequential worker operations."""

    def __init__(self, transport, *, session_factory=None):
        self.transport = transport
        self._session_factory = session_factory
        self._session = None
        self._proxy_selection = None
        self._excluded_proxy_ids = set()
        self.forgery_value = ""
        self.active_slice_key = None
        self.is_detail_initialized = False

    async def close(self):
        """Release the underlying aiohttp session if owned by this worker."""
        if self._session is not None and self._session_factory is None:
            await self._session.close()
        self._session = None
        self._proxy_selection = None
        self.forgery_value = ""
        self.active_slice_key = None
        self.is_detail_initialized = False

    async def reset(self, *, exclude_current_proxy=False):
        """Discard expired cookies and acquire a fresh proxy selection on next request."""
        if exclude_current_proxy and self._proxy_selection is not None:
            proxy_id = getattr(self._proxy_selection, "proxy_id", None)
            if proxy_id:
                self._excluded_proxy_ids.add(proxy_id)
        await self.close()

    async def _ensure_client_and_proxy(self, cursor_key):
        if self._proxy_selection is None:
            self._proxy_selection = await self.transport.acquire_proxy(cursor_key, self._excluded_proxy_ids)
        if self._session is None:
            if self._session_factory is not None:
                self._session = self._session_factory()
            else:
                self._session = aiohttp.ClientSession(cookie_jar=aiohttp.CookieJar(unsafe=False))

    async def _raw_request(self, method, path, *, headers, cursor_key, json_body=None):
        await self._ensure_client_and_proxy(cursor_key)
        url = ENDPOINT_SCOPE + path
        request_body = json.dumps(json_body).encode("utf-8") if json_body is not None else None
        status_code, body_bytes = await self.transport.send_on_session(
            self._session,
            self._proxy_selection,
            method,
            url,
            headers=headers,
            body_bytes=request_body,
        )
        return status_code, body_bytes

    async def _init_network_session(self, cursor_key):
        status_code, body_bytes = await self._raw_request(
            "GET",
            SELECT_NETWORK_PATH,
            headers=_base_headers(),
            cursor_key=cursor_key,
        )
        if status_code != 200:
            raise CofinitySessionExpired(f"cofinity_init_status_{status_code}")
        html_text = body_bytes.decode("utf-8", errors="replace")
        self.forgery_value = extract_forgery_value(html_text)
        base_body = build_base_network_search()
        for path in (SAVE_SEARCH_PATH, SAVE_REFINE_PATH):
            st_code, _resp_bytes = await self._raw_request(
                "POST",
                path,
                headers=_ajax_headers(self.forgery_value, referer=ENDPOINT_SCOPE + SELECT_NETWORK_PATH),
                cursor_key=cursor_key,
                json_body=base_body,
            )
            if st_code != 200:
                raise CofinitySessionExpired(f"cofinity_save_base_status_{st_code}")

    async def _save_search_body(self, search_body, cursor_key):
        for path in (SAVE_SEARCH_PATH, SAVE_REFINE_PATH):
            st_code, _resp_bytes = await self._raw_request(
                "POST",
                path,
                headers=_ajax_headers(self.forgery_value),
                cursor_key=cursor_key,
                json_body=search_body,
            )
            if st_code != 200:
                raise CofinitySessionExpired(f"cofinity_save_search_status_{st_code}")

    async def _open_slice_page_zero(self, search_slice):
        cursor_key = f"slice:{search_slice.slice_key}:0"
        if not self.forgery_value:
            await self._init_network_session(cursor_key)
        await self._save_search_body(build_slice_search_body(search_slice), cursor_key)
        st_code, body_bytes = await self._raw_request(
            "GET",
            SEARCH_RESULT_PATH,
            headers=_base_headers(referer=ENDPOINT_SCOPE + SEARCH_RESULT_PATH),
            cursor_key=cursor_key,
        )
        if st_code != 200:
            raise CofinitySessionExpired(f"cofinity_result_status_{st_code}")
        html_text = body_bytes.decode("utf-8", errors="replace")
        page = parse_search_result_html(html_text, expected_state=search_slice.state_code)
        self.forgery_value = extract_forgery_value(html_text)
        self.active_slice_key = search_slice.slice_key
        return page, body_bytes, hashlib.sha256(body_bytes).hexdigest()

    async def fetch_states(self):
        """Fetch all valid US state codes from GetState with session/proxy retries."""

        async def _once():
            cursor_key = "states"
            if not self.forgery_value:
                await self._init_network_session(cursor_key)
            st_code, body_bytes = await self._raw_request(
                "POST",
                GET_STATE_PATH,
                headers=_ajax_headers(self.forgery_value),
                cursor_key=cursor_key,
                json_body={"networkId": NETWORK_ID, "cutomerType": ""},
            )
            if st_code != 200:
                raise CofinitySessionExpired(f"cofinity_states_status_{st_code}")
            decoded = json.loads(body_bytes.decode("utf-8"))
            return validate_states_response(decoded), hashlib.sha256(body_bytes).hexdigest()

        return await self._run_with_retries(_once)

    async def fetch_counties(self, state_code):
        """Fetch all counties for one jurisdiction from GetCountiesByState."""

        async def _once():
            cursor_key = f"counties:{state_code}"
            if not self.forgery_value:
                await self._init_network_session(cursor_key)
            st_code, body_bytes = await self._raw_request(
                "POST",
                GET_COUNTIES_PATH,
                headers=_ajax_headers(self.forgery_value),
                cursor_key=cursor_key,
                json_body={"stateCode": state_code},
            )
            if st_code != 200:
                raise CofinitySessionExpired(f"cofinity_counties_status_{st_code}")
            decoded = json.loads(body_bytes.decode("utf-8"))
            return validate_counties_response(decoded, state_code), hashlib.sha256(body_bytes).hexdigest()

        return await self._run_with_retries(_once)

    async def fetch_slice_page(self, search_slice, page_index, *, total_records=None, page_count=None):
        """Fetch one page of a Cofinity search slice, reusing active session state across consecutive pages."""

        async def _once():
            if page_index == 0 and total_records is None:
                return await self._open_slice_page_zero(search_slice)
            cursor_key = f"slice:{search_slice.slice_key}:{page_index}"
            if not self.forgery_value:
                await self._init_network_session(cursor_key)
            if self.active_slice_key != search_slice.slice_key:
                await self._save_search_body(build_slice_search_body(search_slice), cursor_key)
                self.active_slice_key = search_slice.slice_key
            if page_index > 0 or total_records is not None:
                paging_body = build_paging_body(page_index, total_records or 0, page_count or 1)
                st_paging, _pb = await self._raw_request(
                    "POST",
                    SAVE_SORTING_PATH,
                    headers=_ajax_headers(self.forgery_value),
                    cursor_key=cursor_key,
                    json_body=paging_body,
                )
                if st_paging != 200:
                    raise CofinitySessionExpired(f"cofinity_paging_status_{st_paging}")
            st_code, body_bytes = await self._raw_request(
                "GET",
                SEARCH_RESULT_PATH,
                headers=_base_headers(referer=ENDPOINT_SCOPE + SEARCH_RESULT_PATH),
                cursor_key=cursor_key,
            )
            if st_code != 200:
                raise CofinitySessionExpired(f"cofinity_page_status_{st_code}")
            html_text = body_bytes.decode("utf-8", errors="replace")
            page = parse_search_result_html(html_text, expected_state=search_slice.state_code)
            self.forgery_value = extract_forgery_value(html_text)
            return page, body_bytes, hashlib.sha256(body_bytes).hexdigest()

        return await self._run_with_retries(_once)

    async def fetch_provider_detail(self, composite_key, provider_id, virtual_check):
        """Fetch GetDetailedProviderInfo for one unique provider using a lightweight initialized COFI session."""

        async def _once():
            cursor_key = f"detail:{provider_id}"
            if not self.forgery_value or not self.is_detail_initialized:
                await self._init_network_session(cursor_key)
                await self._save_search_body(build_slice_search_body(_DETAIL_INIT_SLICE), cursor_key)
                self.is_detail_initialized = True
                self.active_slice_key = _DETAIL_INIT_SLICE.slice_key
            st_code, body_bytes = await self._raw_request(
                "POST",
                GET_DETAIL_PATH,
                headers=_ajax_headers(self.forgery_value),
                cursor_key=cursor_key,
                json_body={"providerNumber": composite_key, "virtualCheck": virtual_check or ""},
            )
            if st_code != 200:
                raise CofinitySessionExpired(f"cofinity_detail_status_{st_code}")
            detail_html = body_bytes.decode("utf-8", errors="replace")
            parsed = parse_detail_html(detail_html, expected_provider_id=provider_id)
            return parsed, body_bytes, hashlib.sha256(body_bytes).hexdigest()

        return await self._run_with_retries(_once)

    async def fetch_zip_probe_page(
        self, zip_code, page_index=0, *, expected_state="MI", radius_miles=5, total_records=None, page_count=None
    ):
        """Fetch one page of a radius search around a Census ZCTA for off-plan completeness verification."""

        async def _once():
            zip_slice_key = f"ZIP|{zip_code}|{radius_miles}"
            cursor_key = f"zip:{zip_code}:{page_index}"
            if not self.forgery_value:
                await self._init_network_session(cursor_key)
            if page_index == 0 or self.active_slice_key != zip_slice_key:
                await self._save_search_body(build_zip_probe_search_body(zip_code, radius_miles), cursor_key)
                self.active_slice_key = zip_slice_key
            if page_index > 0:
                paging_body = build_paging_body(page_index, total_records or 0, page_count or 1)
                st_paging, _pb = await self._raw_request(
                    "POST",
                    SAVE_SORTING_PATH,
                    headers=_ajax_headers(self.forgery_value),
                    cursor_key=cursor_key,
                    json_body=paging_body,
                )
                if st_paging != 200:
                    raise CofinitySessionExpired(f"cofinity_zip_paging_status_{st_paging}")
            st_code, body_bytes = await self._raw_request(
                "GET",
                SEARCH_RESULT_PATH,
                headers=_base_headers(referer=ENDPOINT_SCOPE + SEARCH_RESULT_PATH),
                cursor_key=cursor_key,
            )
            if st_code != 200:
                raise CofinitySessionExpired(f"cofinity_zip_probe_status_{st_code}")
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
            except (CofinitySessionExpired, aiohttp.ClientError, TimeoutError, json.JSONDecodeError) as error:
                last_error = error
                await self.reset(exclude_current_proxy=True)
                if attempt == _MAX_ATTEMPTS:
                    break
                await self.transport.wait(min(20.0, 1.5 * attempt))
        raise CofinityDirectoryError("cofinity_request_retries_exhausted") from last_error


class CofinityHTTPTransport:
    """Shared adaptive AIMD concurrency and US proxy rotation coordinator for Cofinity workers."""

    def __init__(
        self,
        proxy_binding,
        *,
        pause,
        max_requests=300_000,
        max_concurrency=MAX_PROXY_CONCURRENCY,
        cancel_check=_noop,
        overrides_by_key=None,
    ):
        require(
            proxy_binding is not None and callable(getattr(proxy_binding, "select", None)),
            "cofinity_proxy_invalid",
        )
        require(
            callable(pause) and type(max_requests) is int and max_requests > 0,
            "cofinity_http_config_invalid",
        )
        runtime_by_key = overrides_by_key or {}
        min_interval = runtime_by_key.get("min_interval", MIN_REQUEST_INTERVAL)
        self.binding = proxy_binding
        self.pause = pause
        self.max_requests = max_requests
        self.request_timeout = _REQUEST_TIMEOUT_SECONDS
        self.sleep = runtime_by_key.get("sleep", asyncio.sleep)
        self.cancel_check = cancel_check
        self._session_factory = runtime_by_key.get("session_factory")
        self.requests = 0
        self.proxy_deferrals = 0
        self.proxy_pool_waits = 0
        self._consecutive_denials = 0
        self._selection_seq = 0
        self.slots = BeamAdaptiveSlots(
            capacity=max_concurrency,
            initial_limit=min(INITIAL_PROXY_CONCURRENCY, max_concurrency),
            max_rps=MAX_REQUESTS_PER_SECOND,
            rate_per_slot=PROXY_RATE_PER_SLOT,
            fixed_interval=None if min_interval == MIN_REQUEST_INTERVAL else min_interval,
            clock=time.monotonic,
        )

    def make_worker_session(self):
        """Create one isolated cookie-bearing worker session backed by this transport."""
        return CofinityWorkerSession(self, session_factory=self._session_factory)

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
        require(selection is not None, "cofinity_proxy_invalid")
        options_by_name = dict(selection.request_options)
        context = options_by_name.get("ssl")
        require(
            bool(options_by_name.get("proxy"))
            and isinstance(context, ssl.SSLContext)
            and context.check_hostname
            and context.verify_mode == ssl.CERT_REQUIRED,
            "cofinity_proxy_invalid",
        )
        return options_by_name

    def _select_proxy(self, cursor_key, excluded_ids):
        self._selection_seq += 1
        cursor = f"{cursor_key}:{self._selection_seq}"
        excluded = frozenset(excluded_ids)
        url = ENDPOINT_SCOPE + SELECT_NETWORK_PATH
        try:
            return self.binding.select(url, cursor, exclude_ids=excluded)
        except TypeError:
            return self.binding.select(url, cursor)

    async def acquire_proxy(self, cursor_key, excluded_ids):
        """Lease one healthy egress proxy, waiting and recording pool holds when all proxies are cooling down."""
        while True:
            await self.cancel_check()
            try:
                return self._select_proxy(cursor_key, excluded_ids)
            except SourceProxyUnavailable as error:
                self.proxy_pool_waits += 1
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

    async def _read_bounded_response(self, response):
        raw_chunks = []
        total_read = 0
        async for chunk in response.content.iter_chunked(65536):
            total_read += len(chunk)
            require(total_read <= MAX_RESPONSE_BYTES, "cofinity_response_too_large")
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
                    f"cofinity_http_{status_code}_blocked",
                )
            raise CofinitySessionExpired(f"cofinity_proxy_deferred_{status_code}")
        if status_code in _REDIRECT_STATUSES:
            self.slots.observe_outcome("transient", send_epoch=send_epoch, send_limit=send_limit)
            raise CofinitySessionExpired(f"cofinity_session_redirect_{status_code}")
        if status_code in _TRANSIENT_STATUSES:
            self._defer_proxy(proxy_selection, 15.0)
            self.slots.observe_outcome("transient", send_epoch=send_epoch, send_limit=send_limit)
            raise CofinitySessionExpired(f"cofinity_transient_http_{status_code}")
        self.slots.observe_outcome("transient", send_epoch=send_epoch, send_limit=send_limit)
        return status_code, b""

    async def send_on_session(self, session, proxy_selection, method, url, *, headers, body_bytes=None):
        """Execute one bounded proxied HTTP call under adaptive AIMD slot pacing."""
        options_by_name = self._request_options(proxy_selection)
        async with self.slots.acquire_slot() as (send_epoch, send_limit):
            wait_for = await self.slots.reserve_send_delay()
            if wait_for > 0.0:
                await self.wait(wait_for)
            self.requests += 1
            require(self.requests <= self.max_requests, "cofinity_request_budget_exceeded")
            request_options_by_name = {
                "headers": headers,
                "allow_redirects": False,
                "auto_decompress": False,
                "timeout": aiohttp.ClientTimeout(total=self.request_timeout),
                **options_by_name,
            }
            if body_bytes is not None:
                request_options_by_name["data"] = body_bytes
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
            except aiohttp.ClientError, TimeoutError:
                self._defer_proxy(proxy_selection, 15.0)
                self.slots.observe_outcome("transient", send_epoch=send_epoch, send_limit=send_limit)
                raise
            self._consecutive_denials = 0
            self.slots.observe_outcome("healthy", send_epoch=send_epoch, send_limit=send_limit)
            return status_code, _decode_compressed(raw_bytes, encoding)

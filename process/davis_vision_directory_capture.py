# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Acquire Davis Vision directory windows and details via rotating US proxies and session slots."""

import asyncio
import contextlib
import csv
import json
import math
import os
import re
import sqlite3
import ssl
from collections import defaultdict
from contextlib import asynccontextmanager, closing
from dataclasses import dataclass
from datetime import UTC, datetime
from functools import cache
from pathlib import Path
from tempfile import gettempdir
from urllib.parse import urljoin, urlsplit

import aiohttp

from process.davis_vision_directory_normalization import normalize_and_stage, parse_disclaimer_date
from process.davis_vision_directory_store import (
    DavisVisionCapture,
    clean_text,
    is_initialized_capture,
    sanitize_search_row,
)
from process.delta_dental_directory_http import _json_body, _retry_boundary
from process.delta_dental_directory_worker import FinderAdmission
from process.ext.source_http_proxy import SourceProxyError, SourceProxyUnavailable
from process.guardian_directory_geography import JURISDICTIONS
from process.provider_directory_fhir_response import decode_bounded_response_body
from process.provider_directory_generic_source_policy import source_transaction as candidate_write_scope
from process.ptg_parts.artifacts import PTG2ArtifactStore
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_http import strict_json
from process.vsp_directory_store import _directory

ORG_NAME = "Davis Vision"
PREFIX = "davis_vision_directory"
URN = "davis-vision"
COVERAGE_MODE = "first_party_vision_state_windows"
SOURCE_ID = "davis-vision-directory"
ENTRY_ID = "davis-vision-provider-directory"
ADAPTER_ID = "davis-vision-directory-json-v1"
TRANSPORT = "davis_vision_directory_json"
ENDPOINT_SCOPE = "https://idoc.davisvision.com"
RESOURCE_TYPES = ("Location", "Organization", "OrganizationAffiliation", "Practitioner", "PractitionerRole")

_HANDOFF_URL = (
    ENDPOINT_SCOPE
    + "/members/Authentication/MemberHandoff/?GroupMember=3572&Group=NET&lang=1&DestinationURL=FindAProvider/Index"
)
_ACTION_URLS = {
    "search": ENDPOINT_SCOPE + "/members/FindAProvider/PopulateTableResult",
    "detail": ENDPOINT_SCOPE + "/members/FindAProvider/GetDoctorDetails",
    "columns": ENDPOINT_SCOPE + "/members/FindAProvider/GetTableColumnData",
    "filters": ENDPOINT_SCOPE + "/members/FindAProvider/PopulateFilters",
}
_MANIFEST = Path("/var/run/provider-directory/davis-vision/plan.json")
_ZIP_CSV = Path(__file__).resolve().parents[1] / "support" / "zip" / "zip_codes_list.csv"
_MAX_PLAN_BYTES = 1024 * 1024
_SEARCH_MAX_BYTES = 64 * 1024 * 1024
_DEFAULT_MAX_BYTES = 4 * 1024 * 1024
_MAX_ROWS_PER_WINDOW = 25_000
_MAX_TRANSIENT_ATTEMPTS = 10
_MAX_CONSECUTIVE_AUTH_DENIALS = 5
_DETAIL_BATCH_SIZE = 256
_MAX_SQLITE_INT = (1 << 63) - 1
_USER_AGENT = "Mozilla/5.0"
_ENDPOINT_PARTS = urlsplit(ENDPOINT_SCOPE)
_RECOVERABLE_SEARCH_ERRORS = frozenset(
    {
        "davis_vision_directory_response_too_large",
        "davis_vision_directory_search_invalid",
        "davis_vision_directory_response_content_invalid",
        "davis_vision_directory_response_status_invalid",
    }
)
_RECOVERABLE_FILTER_ERRORS = frozenset(
    {
        "davis_vision_directory_filters_invalid",
        "davis_vision_directory_response_too_large",
        "davis_vision_directory_response_content_invalid",
        "davis_vision_directory_response_status_invalid",
    }
)


class _RetryableProxyFailure(SourceProxyError):
    """Signal a transient per-route failure that should rotate to another proxy."""

    def __init__(self, message, *, is_rate_limit=False):
        super().__init__(message)
        self.is_rate_limit = is_rate_limit


class _ProxyAccessDenied(SourceProxyError):
    """Signal a 401/403 on one egress proxy before escalating to a global hold."""


class _SessionTimeoutError(Exception):
    """Signal a 302 redirect to the ASP.NET session timeout page."""


class _InternalServerFailure(Exception):
    """Signal a 302 redirect to the publisher InternalError page (timeout or bad criteria)."""


class _WindowSplitRequired(Exception):
    """Signal that a search window hit a server cap, timeout, size limit, or count mismatch."""


@dataclass(frozen=True)
class SearchPlan:
    root: Path
    version: int
    detail_requests_per_second: float
    detail_max_requests_per_second: float
    max_concurrency: int
    jurisdictions: tuple[str, ...]
    max_origin_requests: int
    off_plan_zip_sample_size: int
    identity: str

    @property
    def requests_per_second(self):
        """Expose initial detail request rate for FinderAdmission pacing."""
        return self.detail_requests_per_second


@dataclass
class _SessionSlot:
    cookie_header: str
    init_dlsr: dict | None


def _artifact_root():
    configured = Path(os.environ.get("HLTHPRT_PROVIDER_DIRECTORY_ARTIFACT_ROOT", ""))
    resolved = configured.resolve()
    if not configured.is_absolute() or resolved == Path("/") or resolved.is_relative_to(Path(gettempdir()).resolve()):
        raise ValueError("davis_vision_directory_artifact_root_invalid")
    return _directory(resolved / SOURCE_ID)


def _validate_plan_jurisdictions(raw_jurisdictions):
    if raw_jurisdictions is None:
        return tuple(sorted(JURISDICTIONS))
    if not isinstance(raw_jurisdictions, list) or not raw_jurisdictions:
        raise ValueError("davis_vision_directory_jurisdictions_invalid")
    jurisdiction_list = []
    for code in raw_jurisdictions:
        if type(code) is not str or code not in JURISDICTIONS:
            raise ValueError("davis_vision_directory_jurisdictions_invalid")
        jurisdiction_list.append(code)
    if len(set(jurisdiction_list)) != len(jurisdiction_list):
        raise ValueError("davis_vision_directory_jurisdictions_duplicate")
    return tuple(jurisdiction_list)


def load_plan(path, root):
    """Validate the bounded Davis Vision worker plan."""
    with path.open("rb") as stream:
        raw_bytes = stream.read(_MAX_PLAN_BYTES + 1)
    if len(raw_bytes) > _MAX_PLAN_BYTES:
        raise ValueError("davis_vision_directory_plan_too_large")
    plan_by_field = strict_json(raw_bytes)
    required_keys = {"version", "detail_requests_per_second", "detail_max_requests_per_second", "max_concurrency"}
    optional_keys = {"jurisdictions", "max_origin_requests", "off_plan_zip_sample_size"}
    if (
        type(plan_by_field) is not dict
        or not required_keys <= plan_by_field.keys()
        or plan_by_field.keys() - (required_keys | optional_keys)
    ):
        raise ValueError("davis_vision_directory_plan_invalid")
    if plan_by_field["version"] != 1:
        raise ValueError("davis_vision_directory_plan_version_invalid")
    rate = plan_by_field["detail_requests_per_second"]
    max_rate = plan_by_field["detail_max_requests_per_second"]
    concurrency = plan_by_field["max_concurrency"]
    if (
        type(rate) not in (int, float)
        or type(max_rate) not in (int, float)
        or not (math.isfinite(rate) and math.isfinite(max_rate))
        or not (0 < rate <= max_rate <= 25.0)
    ):
        raise ValueError("davis_vision_directory_rate_invalid")
    if type(concurrency) is not int or not (1 <= concurrency <= 32):
        raise ValueError("davis_vision_directory_concurrency_invalid")
    jurisdictions = _validate_plan_jurisdictions(plan_by_field.get("jurisdictions"))
    budget = plan_by_field.get("max_origin_requests", 500_000)
    if type(budget) is not int or not (len(jurisdictions) + 2 <= budget <= _MAX_SQLITE_INT):
        raise ValueError("davis_vision_directory_budget_invalid")
    sample_size = plan_by_field.get("off_plan_zip_sample_size", 60)
    if type(sample_size) is not int or not (0 <= sample_size <= 200):
        raise ValueError("davis_vision_directory_sample_size_invalid")
    identity = canonical_json(
        {"version": 1, "jurisdictions": list(jurisdictions), "off_plan_zip_sample_size": sample_size}
    )
    return SearchPlan(
        root=root,
        version=1,
        detail_requests_per_second=float(rate),
        detail_max_requests_per_second=float(max_rate),
        max_concurrency=concurrency,
        jurisdictions=jurisdictions,
        max_origin_requests=budget,
        off_plan_zip_sample_size=sample_size,
        identity=identity,
    )


def load_search_plan():
    """Read the mounted Davis Vision configuration plan."""
    return load_plan(_MANIFEST, _artifact_root())


@cache
def _load_zip_inventory_by_state():
    zips_by_state = defaultdict(list)
    with _ZIP_CSV.open(encoding="utf-8", newline="") as stream:
        for row_entry in csv.DictReader(stream):
            state = (row_entry.get("PHYSICAL STATE") or "").strip().upper()
            zip5 = (row_entry.get("PHYSICAL ZIP") or "").strip()[:5]
            lat_raw = (row_entry.get("latitude") or "").strip()
            lon_raw = (row_entry.get("longitude") or "").strip()
            if state in JURISDICTIONS and re.fullmatch(r"[0-9]{5}", zip5) and lat_raw and lon_raw:
                with contextlib.suppress(ValueError):
                    zips_by_state[state].append((zip5, float(lat_raw), float(lon_raw)))
    deduped_by_state = {}
    for state, entries in zips_by_state.items():
        unique_by_zip = {}
        for zip5, lat, lon in entries:
            unique_by_zip.setdefault(zip5, (zip5, lat, lon))
        deduped_by_state[state] = tuple(sorted(unique_by_zip.values()))
    return deduped_by_state


def _select_proxy_route(binding, url, cursor=None, exclude_ids=frozenset()):
    if binding is None:
        raise SourceProxyError("davis_vision_directory_authenticated_proxy_required")
    route = (
        binding.select_random_https(url, exclude_ids) if cursor is None else binding.select(url, cursor, exclude_ids)
    )
    options_by_name = route.request_options
    trust = options_by_name.get("ssl")
    if not (
        urlsplit(options_by_name.get("proxy", "")).scheme == "https"
        and options_by_name.get("proxy_auth")
        and isinstance(trust, ssl.SSLContext)
        and trust.check_hostname
        and trust.verify_mode == ssl.CERT_REQUIRED
    ):
        raise SourceProxyError("davis_vision_directory_authenticated_proxy_required")
    return route


def _merge_set_cookies(cookies_by_name, response):
    for header_val in response.headers.getall("Set-Cookie", ()):
        pair = header_val.split(";", 1)[0].strip()
        if "=" in pair:
            name, cookie_val = pair.split("=", 1)
            cookies_by_name[name.strip()] = cookie_val.strip()


def _extract_initial_dlsr(html_text):
    matched = re.search(r'"DoctorLocateServiceResult"\s*:\s*(\{)', html_text)
    if not matched:
        return None
    start = matched.start(1)
    try:
        parsed, _end = json.JSONDecoder().raw_decode(html_text, start)
    except ValueError:
        return None
    return parsed if isinstance(parsed, dict) else None


def _base_criteria(*, state=None, county=None, city=None, zip_code="", miles=None, lat=None, lon=None):
    return {
        "Zip": zip_code,
        "Miles": miles,
        "State": state,
        "County": county,
        "City": city,
        "FullName": None,
        "LabNetworkProviders": False,
        "ServiceFilter": [],
        "GenderFilter": None,
        "LanguageFilter": None,
        "SortBy": None,
        "ContactPhone": None,
        "CopayFilter": -1,
        "Latitude": lat,
        "Longitude": lon,
    }


def _search_payload(criteria):
    return {
        "draw": 1,
        "columns": [],
        "order": [],
        "start": 0,
        "length": _MAX_ROWS_PER_WINDOW,
        "search": {"value": "", "regex": False},
        "RequestData": criteria,
    }


async def _read_html_body(response):
    raw = bytearray()
    async for chunk in response.content.iter_chunked(65536):
        raw.extend(chunk)
        if len(raw) > _DEFAULT_MAX_BYTES:
            raise SourceProxyError("davis_vision_directory_handoff_too_large")
    encoding = response.headers.get("Content-Encoding", "identity")
    decoded = decode_bounded_response_body(bytes(raw), encoding, _DEFAULT_MAX_BYTES)
    return decoded.decode("utf-8", errors="replace")


def _classify_response_status(response, binding, route):
    if response.status in {301, 302, 303, 307, 308}:
        location = response.headers.get("Location", "")
        if "SessionTimeout" in location:
            raise _SessionTimeoutError()
        if "InternalError" in location:
            raise _InternalServerFailure("davis_vision_directory_internal_error")
        raise SourceProxyError("davis_vision_directory_unexpected_redirect")
    if response.status in {401, 403, 429, 503}:
        is_transient = response.status in {429, 503}
        boundary = _retry_boundary(response.headers.get("Retry-After")) if is_transient else None
        binding.defer(route.proxy_id, boundary)
        if is_transient:
            raise _RetryableProxyFailure(
                f"davis_vision_directory_http_{response.status}",
                is_rate_limit=response.status == 429,
            )
        raise _ProxyAccessDenied(f"davis_vision_directory_http_{response.status}")
    if response.status in {500, 502, 504}:
        raise _RetryableProxyFailure(f"davis_vision_directory_http_{response.status}")
    if response.status != 200:
        raise SourceProxyError("davis_vision_directory_response_status_invalid")


def _validate_handoff_destination(next_url):
    parts = urlsplit(next_url)
    expected_port = _ENDPOINT_PARTS.port or 443
    actual_port = parts.port or (443 if parts.scheme == "https" else None)
    if (
        parts.scheme != _ENDPOINT_PARTS.scheme
        or (parts.hostname or "").lower() != (_ENDPOINT_PARTS.hostname or "").lower()
        or actual_port != expected_port
        or parts.username is not None
        or parts.password is not None
    ):
        raise SourceProxyError("davis_vision_directory_handoff_redirect_invalid")


def _detail_matches_pair(detail_by_field, expected_by_field):
    return (
        isinstance(detail_by_field, dict)
        and clean_text(detail_by_field, "ProviderNumber") == clean_text(expected_by_field, "ProviderNumber")
        and clean_text(detail_by_field, "ProviderAssociateNumber")
        == clean_text(expected_by_field, "ProviderAssociateNumber")
    )


def _is_recoverable_split_error(kind, err, held=False):
    if held or isinstance(err, SourceProxyUnavailable):
        return False
    if kind == "search":
        return isinstance(err, (_InternalServerFailure, _WindowSplitRequired, _RetryableProxyFailure)) or (
            isinstance(err, SourceProxyError) and str(err) in _RECOVERABLE_SEARCH_ERRORS
        )
    if kind == "filters":
        return isinstance(err, (_InternalServerFailure, _RetryableProxyFailure)) or (
            isinstance(err, SourceProxyError) and str(err) in _RECOVERABLE_FILTER_ERRORS
        )
    return False


def _sanitize_envelope(kind, raw_bytes, expected=None):
    try:
        parsed_by_field = strict_json(raw_bytes)
    except ValueError:
        raise SourceProxyError("davis_vision_directory_response_content_invalid") from None
    envelope_data = parsed_by_field.get("data") if isinstance(parsed_by_field, dict) else None
    if not isinstance(envelope_data, dict):
        raise SourceProxyError("davis_vision_directory_response_content_invalid")
    if kind == "detail":
        if not clean_text(envelope_data, "ProviderNumber") or not clean_text(envelope_data, "ProviderAssociateNumber"):
            raise SourceProxyError("davis_vision_directory_detail_invalid")
        if expected is not None and not _detail_matches_pair(envelope_data, expected):
            raise SourceProxyError("davis_vision_directory_detail_identity_mismatch")
        return canonical_json(envelope_data).encode()
    if kind == "columns":
        model = envelope_data.get("findAProviderModel")
        if not isinstance(model, dict):
            raise SourceProxyError("davis_vision_directory_columns_invalid")
        return canonical_json({"ProviderDisclaimerMessage": model.get("ProviderDisclaimerMessage")}).encode()
    if kind == "filters":
        dlsr = envelope_data.get("DoctorLocateServiceResult")
        if not isinstance(dlsr, dict):
            raise SourceProxyError("davis_vision_directory_filters_invalid")
        return canonical_json(
            {"CountyList": dlsr.get("CountyList") or [], "CityList": dlsr.get("CityList") or []}
        ).encode()
    if kind == "search":
        table_rows = envelope_data.get("TableResult")
        total = envelope_data.get("recordsTotal")
        if not isinstance(table_rows, list) or type(total) is not int or total < 0:
            raise SourceProxyError("davis_vision_directory_search_invalid")
        return raw_bytes
    return raw_bytes


class DavisVisionRequests:
    """Manage session slots, rotating HTTPS proxy routes, and durable request caching."""

    def __init__(self, plan, capture, binding, cancel_check, progress, http):
        self.plan = plan
        self.capture = capture
        self.binding = binding
        self.progress = progress
        self.http = http
        self.admission = FinderAdmission(plan, cancel_check)
        self.min_interval = 1.0 / plan.detail_max_requests_per_second
        self.max_backoff_interval = max(1.0, (1.0 / plan.detail_requests_per_second) * 2.0)
        self.pending_by_key = {}
        self.route_ids = set()
        self.denied_route_ids = set()
        self.transient_retries = 0
        self.session_renews = 0
        self.failure: BaseException | None = None
        self.slots = asyncio.Queue()
        self.slots_created = 0
        self.slot_lock = asyncio.Lock()

    def stats(self):
        """Report transport metrics without exposing any cookies or secrets."""
        return {
            "requested_concurrency": self.plan.max_concurrency,
            "worker_distinct_proxy_routes": len(self.route_ids),
            "worker_transient_retries": self.transient_retries,
            "worker_session_renews": self.session_renews,
            "final_detail_rate_rps": round(1.0 / self.admission.interval, 3) if self.admission.interval > 0 else None,
        }

    def _choose_route(self, url, tried_ids):
        try:
            return _select_proxy_route(self.binding, url, None, frozenset(tried_ids))
        except SourceProxyUnavailable:
            if not tried_ids:
                raise
            return _select_proxy_route(self.binding, url, None, frozenset())

    async def _perform_handoff(self, route):
        cookies_by_name = {}
        handoff_headers_by_name = {"User-Agent": _USER_AGENT, "Accept-Encoding": "gzip, identity"}
        async with self.http.get(
            _HANDOFF_URL, headers=handoff_headers_by_name, allow_redirects=False, **route.request_options
        ) as resp:
            if resp.status in {401, 403, 429, 503}:
                _classify_response_status(resp, self.binding, route)
            if resp.status not in {200, 302}:
                raise SourceProxyError("davis_vision_directory_handoff_status_invalid")
            _merge_set_cookies(cookies_by_name, resp)
            next_url = _HANDOFF_URL
            if resp.status == 302:
                location = resp.headers.get("Location", "").strip()
                if not location:
                    raise SourceProxyError("davis_vision_directory_handoff_redirect_invalid")
                next_url = urljoin(_HANDOFF_URL, location)
                _validate_handoff_destination(next_url)
            html_text = await _read_html_body(resp) if resp.status == 200 else None
        if html_text is None:
            cookie_hdr = "; ".join(f"{name}={cookie_val}" for name, cookie_val in cookies_by_name.items())
            async with self.http.get(
                next_url,
                headers={**handoff_headers_by_name, "Cookie": cookie_hdr},
                allow_redirects=False,
                **route.request_options,
            ) as resp2:
                if resp2.status != 200:
                    _classify_response_status(resp2, self.binding, route)
                _merge_set_cookies(cookies_by_name, resp2)
                html_text = await _read_html_body(resp2)
        if not cookies_by_name:
            raise SourceProxyError("davis_vision_directory_handoff_no_cookies")
        cookie_hdr = "; ".join(f"{name}={cookie_val}" for name, cookie_val in cookies_by_name.items())
        return _SessionSlot(cookie_hdr, _extract_initial_dlsr(html_text))

    async def _open_slot(self):
        tried_ids = set()
        for attempt in range(_MAX_TRANSIENT_ATTEMPTS):
            await self.admission.check_egress()
            route = self._choose_route(_HANDOFF_URL, tried_ids)
            self.route_ids.add(route.proxy_id)
            try:
                return await self._perform_handoff(route)
            except _ProxyAccessDenied:
                tried_ids.add(route.proxy_id)
                self.denied_route_ids.add(route.proxy_id)
                if (
                    len(self.denied_route_ids) >= _MAX_CONSECUTIVE_AUTH_DENIALS
                    or attempt + 1 >= _MAX_TRANSIENT_ATTEMPTS
                ):
                    self.admission.record_hold(None, False)
                    raise SourceProxyUnavailable(None) from None
                self.transient_retries += 1
                await asyncio.sleep(min(4.0, 0.5 * (attempt + 1)))
            except _RetryableProxyFailure, aiohttp.ClientError, TimeoutError:
                tried_ids.add(route.proxy_id)
                self.transient_retries += 1
                if attempt + 1 >= _MAX_TRANSIENT_ATTEMPTS:
                    raise SourceProxyError("davis_vision_directory_handoff_failed") from None
                await asyncio.sleep(min(4.0, 0.5 * (attempt + 1)))
        raise SourceProxyError("davis_vision_directory_handoff_failed")

    async def acquire_slot(self):
        """Borrow an initialized session slot or lazily create one up to max_concurrency."""
        with contextlib.suppress(asyncio.QueueEmpty):
            return self.slots.get_nowait()
        async with self.slot_lock:
            if self.slots_created < self.plan.max_concurrency:
                self.slots_created += 1
                try:
                    return await self._open_slot()
                except BaseException:
                    self.slots_created -= 1
                    raise
        return await self.slots.get()

    async def _post_once(self, kind, body_dict, route, slot):
        url = _ACTION_URLS[kind]
        max_bytes = _SEARCH_MAX_BYTES if kind == "search" else _DEFAULT_MAX_BYTES
        headers_by_name = {
            "User-Agent": _USER_AGENT,
            "Content-Type": "application/json; charset=utf-8",
            "X-Requested-With": "XMLHttpRequest",
            "Accept-Encoding": "gzip, identity",
            "Cookie": slot.cookie_header,
        }
        try:
            async with self.http.post(
                url,
                data=json.dumps(body_dict).encode("utf-8"),
                headers=headers_by_name,
                allow_redirects=False,
                **route.request_options,
            ) as response:
                try:
                    _classify_response_status(response, self.binding, route)
                except _InternalServerFailure:
                    if kind == "detail":
                        raise _RetryableProxyFailure("davis_vision_directory_internal_error") from None
                    raise
                try:
                    raw_bytes = await _json_body(
                        response, max_bytes=max_bytes, error_prefix="davis_vision_directory", allow_gzip=True
                    )
                except ValueError as err:
                    if str(err) == "provider_directory_response_decoded_limit_exceeded":
                        raise SourceProxyError("davis_vision_directory_response_too_large") from None
                    raise
                return _sanitize_envelope(kind, raw_bytes, expected=body_dict)
        except aiohttp.ClientError, TimeoutError:
            raise _RetryableProxyFailure("davis_vision_directory_request_failed") from None

    def _adjust_rate_on_success(self):
        self.denied_route_ids.clear()
        if self.admission.interval > self.min_interval:
            self.admission.interval = max(self.min_interval, self.admission.interval * 0.99)

    def _adjust_rate_on_limit(self):
        floor = max(self.min_interval, 0.05)
        backed_off = max(floor * 2.0, self.admission.interval * 1.5)
        self.admission.interval = max(self.admission.interval, min(self.max_backoff_interval, backed_off))
        if self.admission.next_start is not None:
            delayed_start = self.admission.loop.time() + self.admission.interval
            if delayed_start > self.admission.next_start:
                self.admission.next_start = delayed_start

    def _reserve(self, kind, key):
        if self.failure is not None:
            raise self.failure
        self.capture.reserve(kind, key)

    async def _handle_attempt_error(self, error, kind, key, route, attempt, tried_ids):
        self.capture.release_transient(kind, key)
        if isinstance(error, _ProxyAccessDenied):
            tried_ids.add(route.proxy_id)
            self.denied_route_ids.add(route.proxy_id)
            if len(self.denied_route_ids) >= _MAX_CONSECUTIVE_AUTH_DENIALS or attempt + 1 >= _MAX_TRANSIENT_ATTEMPTS:
                self.admission.record_hold(None, False)
                raise SourceProxyUnavailable(None) from None
            self.transient_retries += 1
            await asyncio.sleep(min(4.0, 0.5 * (attempt + 1)))
            return
        if isinstance(error, _RetryableProxyFailure):
            if attempt + 1 >= _MAX_TRANSIENT_ATTEMPTS:
                raise error
            tried_ids.add(route.proxy_id)
            self.transient_retries += 1
            if error.is_rate_limit:
                self._adjust_rate_on_limit()
            await asyncio.sleep(min(8.0, 0.5 * (2**attempt)))
            return
        raise error

    async def _send_with_slot_attempt(self, kind, key, body_dict, route, slot, *, pace_detail):
        self.route_ids.add(route.proxy_id)
        if pace_detail:
            await self.admission.admit(lambda: self._reserve(kind, key))
        else:
            self._reserve(kind, key)
        request_by_field = dict(body_dict)
        if kind == "filters" and slot.init_dlsr is not None and not request_by_field.get("DoctorLocateServiceResult"):
            request_by_field["DoctorLocateServiceResult"] = slot.init_dlsr
        raw_bytes = await self._post_once(kind, request_by_field, route, slot)
        if pace_detail:
            self._adjust_rate_on_success()
        else:
            self.denied_route_ids.clear()
        return raw_bytes

    async def _reopen_slot_after_timeout(self):
        try:
            return await self._open_slot()
        except BaseException:
            async with self.slot_lock:
                self.slots_created -= 1
            raise

    async def _execute_with_slot(self, kind, key, body_dict, *, pace_detail):
        """Send one action using a borrowed session slot, renewing once on session timeout."""
        tried_ids = set()
        has_rehandoff = False
        slot = await self.acquire_slot()
        try:
            for attempt in range(_MAX_TRANSIENT_ATTEMPTS):
                await self.admission.check_egress()
                route = self._choose_route(_ACTION_URLS[kind], tried_ids)
                try:
                    return await self._send_with_slot_attempt(
                        kind, key, body_dict, route, slot, pace_detail=pace_detail
                    )
                except _SessionTimeoutError:
                    self.capture.release_transient(kind, key)
                    if has_rehandoff or attempt + 1 >= _MAX_TRANSIENT_ATTEMPTS:
                        raise SourceProxyError("davis_vision_directory_session_timeout") from None
                    has_rehandoff = True
                    self.session_renews += 1
                    slot = None
                    slot = await self._reopen_slot_after_timeout()
                except (_ProxyAccessDenied, _RetryableProxyFailure) as err:
                    await self._handle_attempt_error(err, kind, key, route, attempt, tried_ids)
                except BaseException:
                    self.capture.release_transient(kind, key)
                    raise
            raise SourceProxyError("davis_vision_directory_request_failed")
        finally:
            if slot is not None:
                self.slots.put_nowait(slot)

    async def __call__(self, kind, body_dict, *, cache_key=None, pace_detail=False, validate=None):
        await self.admission.cancel_check()
        key = canonical_json(cache_key if cache_key is not None else body_dict)
        if (retained := self.capture.lookup(kind, key)) is not None:
            return strict_json(retained)
        identity = (kind, key)
        if existing := self.pending_by_key.get(identity):
            return strict_json(await asyncio.shield(existing))
        task = self.pending_by_key[identity] = asyncio.create_task(
            self._fetch_and_store(kind, key, body_dict, pace_detail=pace_detail, validate=validate)
        )

        def _clear_pending(finished, ident=identity):
            if self.pending_by_key.get(ident) is finished:
                self.pending_by_key.pop(ident, None)

        task.add_done_callback(_clear_pending)
        return strict_json(await asyncio.shield(task))

    async def _fetch_and_store(self, kind, key, body_dict, *, pace_detail, validate=None):
        try:
            raw_bytes = await self._execute_with_slot(kind, key, body_dict, pace_detail=pace_detail)
            if validate is not None:
                try:
                    validate(raw_bytes)
                except Exception:
                    self.capture.release_transient(kind, key)
                    raise
            self.capture.store(kind, key, raw_bytes)
            return raw_bytes
        except Exception as err:
            if self.failure is None and not _is_recoverable_split_error(kind, err, self.admission.held.is_set()):
                self.failure = err
            raise

    async def drain(self):
        """Await in-flight tasks before closing the HTTP session."""
        while self.pending_by_key:
            await asyncio.gather(*list(self.pending_by_key.values()), return_exceptions=True)


@asynccontextmanager
async def _requester(plan, capture, binding, cancel_check, pause, progress):
    async with aiohttp.ClientSession(
        connector=aiohttp.TCPConnector(limit=max(2, plan.max_concurrency * 2), limit_per_host=0),
        cookie_jar=aiohttp.DummyCookieJar(),
        trust_env=False,
        auto_decompress=False,
        timeout=aiohttp.ClientTimeout(total=60),
    ) as http:
        request = DavisVisionRequests(plan, capture, binding, cancel_check, progress, http)
        try:
            yield request
        except BaseException as error:
            request.failure = error
            await request.drain()
            if isinstance(error, SourceProxyUnavailable) and not request.admission.held.is_set():
                await pause(error.retry_not_before, binding.cooldown_snapshot())
            await request.admission.report_hold(binding, pause, access_error="davis_vision_directory_access_denied")
            raise
        finally:
            await request.drain()
            request.admission.flush_rate()


def _validate_search_rows(payload_data, expected_state):
    table_rows = payload_data.get("TableResult")
    total = payload_data.get("recordsTotal")
    if not isinstance(table_rows, list) or type(total) is not int:
        raise _WindowSplitRequired("invalid_shape")
    if total >= _MAX_ROWS_PER_WINDOW or len(table_rows) != total:
        raise _WindowSplitRequired("count_or_cap_mismatch")
    cleaned_rows = []
    for raw_row in table_rows:
        item = sanitize_search_row(raw_row)
        if expected_state is not None and item["State"] != expected_state:
            raise _WindowSplitRequired("state_mismatch")
        cleaned_rows.append(item)
    return cleaned_rows


async def _fetch_window_with_retry(capture, request, criteria, expected_state):
    body = _search_payload(criteria)
    cache_key = canonical_json(body)
    if capture.is_superseded("search", cache_key):
        raise _WindowSplitRequired("superseded")
    last_err = None
    for _ in range(2):
        try:
            parsed = await request(
                "search",
                body,
                pace_detail=False,
                validate=lambda raw: _validate_search_rows(strict_json(raw)["data"], expected_state),
            )
            return _validate_search_rows(parsed["data"], expected_state)
        except Exception as err:
            if not _is_recoverable_split_error("search", err, request.admission.held.is_set()):
                raise
            last_err = err
    capture.mark_superseded("search", cache_key)
    raise _WindowSplitRequired(str(last_err or "window_failed"))


async def _run_zip_fallback(capture, request, state_code, cancel_check):
    zips = _load_zip_inventory_by_state().get(state_code, ())
    if not zips:
        raise ValueError(f"davis_vision_directory_no_zips_for_state:{state_code}")
    for zip5, lat, lon in zips:
        await cancel_check()
        win_key = f"zip:{state_code}:{zip5}"
        if capture.window_status(win_key) == "accepted":
            continue
        crit = _base_criteria(zip_code=zip5, miles=20, lat=lat, lon=lon)
        try:
            window_rows = await _fetch_window_with_retry(capture, request, crit, expected_state=None)
        except _WindowSplitRequired:
            crit_narrow = _base_criteria(zip_code=zip5, miles=10, lat=lat, lon=lon)
            window_rows = await _fetch_window_with_retry(capture, request, crit_narrow, expected_state=None)
        filtered_rows = [item for item in window_rows if item["State"] == state_code]
        capture.record_provider_rows(filtered_rows)
        capture.record_window(win_key, "accepted", row_count=len(filtered_rows))


async def _split_county_cities(capture, request, state_code, county_name, cancel_check):
    filter_crit = _base_criteria(state=state_code, county=county_name, miles="")
    filter_key_by_field = {"state": state_code, "county": county_name}
    filter_key_text = canonical_json(filter_key_by_field)
    if capture.is_superseded("filters", filter_key_text):
        cities = []
    else:
        try:
            filter_resp = await request("filters", filter_crit, cache_key=filter_key_by_field)
            cities = [city for city in (filter_resp.get("CityList") or []) if isinstance(city, str) and city.strip()]
        except Exception as err:
            if not _is_recoverable_split_error("filters", err, request.admission.held.is_set()):
                raise
            capture.mark_superseded("filters", filter_key_text)
            cities = []
    if not cities:
        capture.record_window(f"county:{state_code}:{county_name}", "split", reason="zip_fallback", split_into=0)
        await _run_zip_fallback(capture, request, state_code, cancel_check)
        return
    capture.record_window(f"county:{state_code}:{county_name}", "split", reason="city_split", split_into=len(cities))
    for city in cities:
        await cancel_check()
        win_key = f"city:{state_code}:{county_name}:{city}"
        if capture.window_status(win_key) == "accepted":
            continue
        crit = _base_criteria(state=state_code, county=county_name, city=city)
        city_rows = await _fetch_window_with_retry(capture, request, crit, state_code)
        capture.record_provider_rows(city_rows)
        capture.record_window(win_key, "accepted", row_count=len(city_rows))


async def _split_state_counties(capture, request, state_code, cancel_check):
    filter_crit = _base_criteria(state=state_code, miles="")
    filter_key_by_field = {"state": state_code}
    filter_key_text = canonical_json(filter_key_by_field)
    if capture.is_superseded("filters", filter_key_text):
        counties = []
    else:
        try:
            filter_resp = await request("filters", filter_crit, cache_key=filter_key_by_field)
            counties = [
                county for county in (filter_resp.get("CountyList") or []) if isinstance(county, str) and county.strip()
            ]
        except Exception as err:
            if not _is_recoverable_split_error("filters", err, request.admission.held.is_set()):
                raise
            capture.mark_superseded("filters", filter_key_text)
            counties = []
    if not counties:
        capture.record_window(f"state:{state_code}", "split", reason="zip_fallback", split_into=0)
        await _run_zip_fallback(capture, request, state_code, cancel_check)
        return
    capture.record_window(f"state:{state_code}", "split", reason="county_split", split_into=len(counties))
    for county in counties:
        await cancel_check()
        win_key = f"county:{state_code}:{county}"
        status = capture.window_status(win_key)
        if status == "accepted":
            continue
        if status == "split":
            await _split_county_cities(capture, request, state_code, county, cancel_check)
            continue
        crit = _base_criteria(state=state_code, county=county)
        try:
            county_rows = await _fetch_window_with_retry(capture, request, crit, state_code)
            capture.record_provider_rows(county_rows)
            capture.record_window(win_key, "accepted", row_count=len(county_rows))
        except _WindowSplitRequired:
            await _split_county_cities(capture, request, state_code, county, cancel_check)


def _select_off_plan_zips(jurisdictions, split_states, sample_size):
    if sample_size <= 0:
        return ()
    zips_by_state = _load_zip_inventory_by_state()
    split_set = set(split_states)
    split_zips = [zip_item for st in sorted(split_set) for zip_item in zips_by_state.get(st, ())]
    other_zips = [
        zip_item for st in sorted(jurisdictions) if st not in split_set for zip_item in zips_by_state.get(st, ())
    ]

    def _stride_pick(pool, count):
        if not pool or count <= 0:
            return []
        if len(pool) <= count:
            return list(pool)
        step = len(pool) / count
        return [pool[int(idx * step)] for idx in range(count)]

    target_split = min(len(split_zips), sample_size // 2) if split_zips else 0
    chosen = _stride_pick(split_zips, target_split)
    chosen.extend(_stride_pick(other_zips, sample_size - len(chosen)))
    if len(chosen) < sample_size and split_zips:
        seen_zips = {zip_entry[0] for zip_entry in chosen}
        for zip_entry in split_zips:
            if zip_entry[0] not in seen_zips:
                chosen.append(zip_entry)
                seen_zips.add(zip_entry[0])
                if len(chosen) >= sample_size:
                    break
    return tuple(chosen[:sample_size])


async def _run_off_plan_check(capture, request, plan, split_states, cancel_check):
    zips = _select_off_plan_zips(plan.jurisdictions, split_states, plan.off_plan_zip_sample_size)
    if not zips:
        return {"checked_zips": 0, "missing_zips": []}
    jurisdiction_set = set(plan.jurisdictions)
    missing_by_zip = {}
    for zip5, lat, lon in zips:
        await cancel_check()
        crit = _base_criteria(zip_code=zip5, miles=20, lat=lat, lon=lon)
        try:
            zip_rows = await _fetch_window_with_retry(capture, request, crit, expected_state=None)
        except _WindowSplitRequired:
            crit_10 = _base_criteria(zip_code=zip5, miles=10, lat=lat, lon=lon)
            zip_rows = await _fetch_window_with_retry(capture, request, crit_10, expected_state=None)
        for item in zip_rows:
            if item["State"] in jurisdiction_set and not capture.has_provider_pair(
                item["ProviderNumber"], item["ProviderAssociateNumber"]
            ):
                missing_by_zip[zip5] = missing_by_zip.get(zip5, 0) + 1
    if missing_by_zip:
        raise ValueError(f"davis_vision_directory_off_plan_missing_pairs:{','.join(sorted(missing_by_zip)[:10])}")
    return {"checked_zips": len(zips), "missing_zips": []}


async def _capture_search_phase(capture, plan, request, cancel_check, progress):
    col_start = await request("columns", _base_criteria(), cache_key={"phase": "start"})
    capture.set_edition_date("edition_date_start", parse_disclaimer_date(col_start.get("ProviderDisclaimerMessage")))
    split_states = []
    for state_code in plan.jurisdictions:
        await cancel_check()
        win_key = f"state:{state_code}"
        status = capture.window_status(win_key)
        if status == "accepted":
            continue
        if status == "split":
            split_states.append(state_code)
            await _split_state_counties(capture, request, state_code, cancel_check)
            continue
        crit = _base_criteria(state=state_code)
        try:
            state_rows = await _fetch_window_with_retry(capture, request, crit, state_code)
            capture.record_provider_rows(state_rows)
            capture.record_window(win_key, "accepted", row_count=len(state_rows))
        except _WindowSplitRequired:
            split_states.append(state_code)
            await _split_state_counties(capture, request, state_code, cancel_check)
        await progress(capture.progress())

    clinician_keys = set()
    office_000 = 0
    clinician_pairs = 0
    for row_entry in capture.iter_provider_rows():
        if row_entry["ProviderAssociateNumber"] == "000":
            office_000 += 1
        else:
            clinician_pairs += 1
            clinician_keys.add(
                (
                    row_entry["State"],
                    clean_text(row_entry, "StateLicense").upper(),
                    clean_text(row_entry, "Title").upper(),
                    " ".join(clean_text(row_entry, "FullName").upper().split()),
                )
            )
    total_pairs = office_000 + clinician_pairs
    await progress(
        {
            "davis_search_complete": True,
            "unique_pairs": total_pairs,
            "office_000_count": office_000,
            "clinician_pair_count": clinician_pairs,
            "unique_clinician_keys": len(clinician_keys),
            "projected_detail_seconds_start_rate": round(total_pairs / plan.detail_requests_per_second, 1),
            "projected_detail_seconds_max_rate": round(total_pairs / plan.detail_max_requests_per_second, 1),
        }
    )
    return split_states


async def _drain_detail_queue(capture, plan, request, cancel_check, progress):
    while received := capture.received_detail_batch(_DETAIL_BATCH_SIZE):
        await cancel_check()
        for (key,) in received:
            retained = capture.lookup("detail", key)
            if retained is None or not _detail_matches_pair(strict_json(retained), strict_json(key)):
                raise ValueError("davis_vision_directory_detail_identity_mismatch")
            capture.mark_detail_projected(key)
    sem = asyncio.Semaphore(plan.max_concurrency)

    async def _fetch_one(key_text):
        async with sem:
            await cancel_check()
            fields = strict_json(key_text)
            detail_by_field = await request("detail", fields, pace_detail=True)
            if not _detail_matches_pair(detail_by_field, fields):
                raise ValueError("davis_vision_directory_detail_identity_mismatch")
            capture.mark_detail_projected(key_text)

    cursor = ""
    while batch := capture.pending_detail_batch(cursor, _DETAIL_BATCH_SIZE):
        cursor = batch[-1][0]
        tasks = [asyncio.create_task(_fetch_one(key_text)) for (key_text,) in batch]
        try:
            await asyncio.gather(*tasks)
        except BaseException:
            for task in tasks:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            raise
        await progress(capture.progress())


@asynccontextmanager
async def acquire_directory(plan, root_run_id, binding, *, cancel_check, progress, pause, require_retained=False):
    """Acquire Davis Vision search windows and details inside the source-wide lock."""
    if not isinstance(root_run_id, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", root_run_id):
        raise ValueError("davis_vision_directory_acquisition_root_invalid")
    if binding is None:
        raise SourceProxyError("davis_vision_directory_authenticated_proxy_required")
    lock = PTG2ArtifactStore(plan.root).named_lock(SOURCE_ID, "source-acquisition")
    if lock.try_acquire() is None:
        raise ValueError("davis_vision_directory_capture_active")
    try:
        db_path = plan.root / root_run_id / "capture.sqlite3"
        has_file = db_path.is_file()
        if not has_file and require_retained:
            raise ValueError("davis_vision_directory_retained_capture_required")
        _directory(db_path.parent)
        mode = "rw" if has_file else "rwc"
        with closing(sqlite3.connect(f"{db_path.as_uri()}?mode={mode}", uri=True)) as connection:
            is_fresh = not has_file or not is_initialized_capture(connection)
            if is_fresh and require_retained:
                raise ValueError("davis_vision_directory_retained_capture_required")
            capture = DavisVisionCapture(
                connection, canonical_json([ADAPTER_ID, plan.identity]), plan.max_origin_requests, is_fresh=is_fresh
            )
            async with _requester(plan, capture, binding, cancel_check, pause, progress) as request:
                try:
                    split_states = await _capture_search_phase(capture, plan, request, cancel_check, progress)
                    off_plan_proof = await _run_off_plan_check(capture, request, plan, split_states, cancel_check)
                    await _drain_detail_queue(capture, plan, request, cancel_check, progress)
                    col_end = await request("columns", _base_criteria(), cache_key={"phase": "end"})
                    capture.set_edition_date(
                        "edition_date_end", parse_disclaimer_date(col_end.get("ProviderDisclaimerMessage"))
                    )
                except Exception:
                    await progress({**capture.progress(), **request.stats()})
                    raise
            if not capture.has_resource_blocks():
                telemetry_by_field = normalize_and_stage(capture)
            else:
                telemetry_by_field = capture.get_meta("normalization_telemetry") or {}
            proof_by_field = {
                **capture.summary(RESOURCE_TYPES),
                **telemetry_by_field,
                "off_plan_check": off_plan_proof,
                **request.stats(),
                "adapter_id": ADAPTER_ID,
            }
            yield capture, proof_by_field
    finally:
        lock.release()

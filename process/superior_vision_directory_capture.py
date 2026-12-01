# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Acquire Superior Vision Medimart directory windows via rotating US proxies and project M5 resources."""

import asyncio
import contextlib
import csv
import gc
import json
import math
import os
import re
import sqlite3
import ssl
from collections import defaultdict
from contextlib import asynccontextmanager, closing
from dataclasses import dataclass
from functools import cache
from pathlib import Path
from tempfile import gettempdir
from urllib.parse import urlsplit

import aiohttp

from process.delta_dental_directory_http import _json_body, _retry_boundary
from process.delta_dental_directory_worker import FinderAdmission
from process.ext.source_http_proxy import SourceProxyError, SourceProxyUnavailable
from process.guardian_directory_geography import JURISDICTIONS
from process.provider_directory_generic_source_policy import source_transaction as candidate_write_scope
from process.ptg_parts.artifacts import PTG2ArtifactStore
from process.superior_vision_directory_normalization import normalize_and_stage
from process.superior_vision_directory_npi_resolution import (
    compute_office_address_keys,
    load_reference_index_from_db,
    resolve_clinicians_from_reference_index,
)
from process.superior_vision_directory_store import (
    NETWORK_CODES,
    NETWORK_SPEC_BY_CODE,
    SuperiorVisionCapture,
    is_initialized_capture,
    sanitize_medimart_entry,
)
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_http import strict_json
from process.vsp_directory_store import _directory

ORG_NAME = "Superior Vision"
PREFIX = "superior_vision_directory"
URN = "superior-vision"
COVERAGE_MODE = "first_party_vision_network_windows"
SOURCE_ID = "superior-vision-directory"
ENTRY_ID = "superior-vision-provider-directory"
ADAPTER_ID = "superior-vision-directory-json-v1"
TRANSPORT = "superior_vision_directory_json"
ENDPOINT_SCOPE = "https://portal.superiorvision.com"
RESOURCE_TYPES = ("Location", "Organization", "OrganizationAffiliation", "Practitioner", "PractitionerRole")

_SEARCH_URL = ENDPOINT_SCOPE + "/member/locate_provider_medimart"
_OPTIONS_URL = ENDPOINT_SCOPE + "/member/provider_city_county_options"
_MANIFEST = Path("/var/run/provider-directory/superior-vision/plan.json")
_ZIP_CSV = Path(__file__).resolve().parents[1] / "support" / "zip" / "zip_codes_list.csv"
_MAX_PLAN_BYTES = 1024 * 1024
_SEARCH_MAX_BYTES = 32 * 1024 * 1024
_OPTIONS_MAX_BYTES = 4 * 1024 * 1024
_MAX_OFFICES_PER_WINDOW = 500
_MAX_TRANSIENT_ATTEMPTS = 10
_SPLITTABLE_MAX_ATTEMPTS = 2
_SPLITTABLE_TIMEOUT_SECONDS = 25
_MAX_SQLITE_INT = (1 << 63) - 1
_PROGRESS_INTERVAL = 25
_USER_AGENT = "Mozilla/5.0"
_ZIP_FALLBACK_RADII = ("10", "5", "2", "1")
_RECOVERABLE_SEARCH_ERRORS = frozenset(
    {
        "superior_vision_directory_response_too_large",
        "superior_vision_directory_search_invalid",
        "superior_vision_directory_response_content_invalid",
        "superior_vision_directory_response_status_invalid",
    }
)
_RECOVERABLE_OPTIONS_ERRORS = frozenset(
    {
        "superior_vision_directory_options_invalid",
        "superior_vision_directory_response_too_large",
        "superior_vision_directory_response_content_invalid",
        "superior_vision_directory_response_status_invalid",
    }
)


class _RetryableProxyFailure(SourceProxyError):
    """Signal a transient per-route failure that should rotate to another proxy."""


class _WindowSplitRequired(Exception):
    """Signal that a search window hit the 500-office cap, timed out, or failed state checks."""


@dataclass(frozen=True)
class SearchPlan:
    root: Path
    version: int
    requests_per_second: float
    max_requests_per_second: float
    max_concurrency: int
    networks: tuple[str, ...]
    jurisdictions: tuple[str, ...]
    max_origin_requests: int
    off_plan_zip_sample_size: int
    identity: str


def _artifact_root():
    configured = Path(os.environ.get("HLTHPRT_PROVIDER_DIRECTORY_ARTIFACT_ROOT", ""))
    resolved = configured.resolve()
    if not configured.is_absolute() or resolved == Path("/") or resolved.is_relative_to(Path(gettempdir()).resolve()):
        raise ValueError("superior_vision_directory_artifact_root_invalid")
    return _directory(resolved / SOURCE_ID)


def _validate_plan_jurisdictions(raw_jurisdictions):
    if raw_jurisdictions is None:
        return tuple(sorted(JURISDICTIONS))
    if not isinstance(raw_jurisdictions, list) or not raw_jurisdictions:
        raise ValueError("superior_vision_directory_jurisdictions_invalid")
    jurisdiction_list = []
    for code in raw_jurisdictions:
        if type(code) is not str or code not in JURISDICTIONS:
            raise ValueError("superior_vision_directory_jurisdictions_invalid")
        jurisdiction_list.append(code)
    if len(set(jurisdiction_list)) != len(jurisdiction_list):
        raise ValueError("superior_vision_directory_jurisdictions_duplicate")
    return tuple(jurisdiction_list)


def _validate_plan_networks(raw_networks):
    if raw_networks is None:
        return NETWORK_CODES
    if not isinstance(raw_networks, list) or not raw_networks:
        raise ValueError("superior_vision_directory_networks_invalid")
    network_list = []
    for code in raw_networks:
        if type(code) is not str or code not in NETWORK_SPEC_BY_CODE:
            raise ValueError("superior_vision_directory_networks_invalid")
        network_list.append(code)
    if len(set(network_list)) != len(network_list):
        raise ValueError("superior_vision_directory_networks_duplicate")
    return tuple(network_list)


def load_plan(path, root):
    """Validate the bounded Superior Vision worker plan."""
    with path.open("rb") as stream:
        raw_bytes = stream.read(_MAX_PLAN_BYTES + 1)
    if len(raw_bytes) > _MAX_PLAN_BYTES:
        raise ValueError("superior_vision_directory_plan_too_large")
    plan_by_field = strict_json(raw_bytes)
    required_keys = {"version", "requests_per_second", "max_requests_per_second", "max_concurrency"}
    optional_keys = {"networks", "jurisdictions", "max_origin_requests", "off_plan_zip_sample_size"}
    if (
        type(plan_by_field) is not dict
        or not required_keys <= plan_by_field.keys()
        or plan_by_field.keys() - (required_keys | optional_keys)
    ):
        raise ValueError("superior_vision_directory_plan_invalid")
    if plan_by_field["version"] != 1:
        raise ValueError("superior_vision_directory_plan_version_invalid")
    rate = plan_by_field["requests_per_second"]
    max_rate = plan_by_field["max_requests_per_second"]
    concurrency = plan_by_field["max_concurrency"]
    if (
        type(rate) not in (int, float)
        or type(max_rate) not in (int, float)
        or not (math.isfinite(rate) and math.isfinite(max_rate))
        or not (0 < rate <= max_rate <= 25.0)
    ):
        raise ValueError("superior_vision_directory_rate_invalid")
    if type(concurrency) is not int or not (1 <= concurrency <= 32):
        raise ValueError("superior_vision_directory_concurrency_invalid")
    networks = _validate_plan_networks(plan_by_field.get("networks"))
    jurisdictions = _validate_plan_jurisdictions(plan_by_field.get("jurisdictions"))
    min_budget = len(networks) * len(jurisdictions) + 2
    budget = plan_by_field.get("max_origin_requests", 500_000)
    if type(budget) is not int or not (min_budget <= budget <= _MAX_SQLITE_INT):
        raise ValueError("superior_vision_directory_budget_invalid")
    sample_size = plan_by_field.get("off_plan_zip_sample_size", 60)
    if type(sample_size) is not int or not (0 <= sample_size <= 200):
        raise ValueError("superior_vision_directory_sample_size_invalid")
    identity = canonical_json(
        {
            "version": 1,
            "networks": list(networks),
            "jurisdictions": list(jurisdictions),
            "off_plan_zip_sample_size": sample_size,
        }
    )
    return SearchPlan(
        root=root,
        version=1,
        requests_per_second=float(rate),
        max_requests_per_second=float(max_rate),
        max_concurrency=concurrency,
        networks=networks,
        jurisdictions=jurisdictions,
        max_origin_requests=budget,
        off_plan_zip_sample_size=sample_size,
        identity=identity,
    )


def load_search_plan():
    """Read the mounted Superior Vision configuration plan."""
    return load_plan(_MANIFEST, _artifact_root())


@cache
def _load_zip_inventory_by_state():
    zips_by_state = defaultdict(list)
    with _ZIP_CSV.open(encoding="utf-8", newline="") as stream:
        for csv_entry in csv.DictReader(stream):
            state = (csv_entry.get("PHYSICAL STATE") or "").strip().upper()
            zip5 = (csv_entry.get("PHYSICAL ZIP") or "").strip()[:5]
            city = (csv_entry.get("PHYSICAL CITY") or "").strip().upper()
            lat_raw = (csv_entry.get("latitude") or "").strip()
            lon_raw = (csv_entry.get("longitude") or "").strip()
            if state in JURISDICTIONS and re.fullmatch(r"[0-9]{5}", zip5) and lat_raw and lon_raw:
                with contextlib.suppress(ValueError):
                    zips_by_state[state].append((zip5, city, float(lat_raw), float(lon_raw)))
    deduped_by_state = {}
    for state, entries in zips_by_state.items():
        unique_by_zip = {}
        for zip5, city, lat_val, lon_val in entries:
            unique_by_zip.setdefault(zip5, (zip5, city, lat_val, lon_val))
        deduped_by_state[state] = tuple(sorted(unique_by_zip.values()))
    return deduped_by_state


def _select_proxy_route(binding, url, exclude_ids=frozenset()):
    if binding is None:
        raise SourceProxyError("superior_vision_directory_authenticated_proxy_required")
    route = binding.select_random_https(url, exclude_ids)
    options_by_name = route.request_options
    trust = options_by_name.get("ssl")
    if not (
        urlsplit(options_by_name.get("proxy", "")).scheme == "https"
        and options_by_name.get("proxy_auth")
        and isinstance(trust, ssl.SSLContext)
        and trust.check_hostname
        and trust.verify_mode == ssl.CERT_REQUIRED
    ):
        raise SourceProxyError("superior_vision_directory_authenticated_proxy_required")
    return route


def _search_body(network_code, *, state="", county="", city="", zip_code="", distance="", lat=None, lon=None):
    return {
        "ZipCode": zip_code,
        "Distance": distance,
        "City": city,
        "County": county,
        "State": state,
        "Lasik": False,
        "Basic": True,
        "Network": network_code,
        "Lat": lat,
        "Lng": lon,
        "CoverageType": "EMPLOYER",
        "GroupName": "",
        "MemberNumber": "",
        "DateOfService": "",
        "ProviderName": "",
        "ProviderPracticeName": "",
        "LabModelOnly": False,
        "Language": "",
    }


def _is_recoverable_split_error(kind, err, held=False):
    if held or isinstance(err, SourceProxyUnavailable):
        return False
    if kind == "search":
        return isinstance(err, (_WindowSplitRequired, _RetryableProxyFailure)) or (
            isinstance(err, SourceProxyError) and str(err) in _RECOVERABLE_SEARCH_ERRORS
        )
    if kind == "options":
        return isinstance(err, _RetryableProxyFailure) or (
            isinstance(err, SourceProxyError) and str(err) in _RECOVERABLE_OPTIONS_ERRORS
        )
    return False


def _sanitize_wire_response(kind, raw_bytes):
    try:
        parsed_by_field = strict_json(raw_bytes)
    except ValueError:
        raise SourceProxyError("superior_vision_directory_response_content_invalid") from None
    if not isinstance(parsed_by_field, dict) or parsed_by_field.get("success") is not True:
        raise SourceProxyError(
            "superior_vision_directory_options_invalid"
            if kind == "options"
            else "superior_vision_directory_search_invalid"
        )
    if kind == "options":
        entries = parsed_by_field.get("data")
        if not isinstance(entries, list):
            raise SourceProxyError("superior_vision_directory_options_invalid")
        cleaned_options = [
            {
                "city": (entry.get("city") or "").strip(),
                "county": (entry.get("county") or "").strip(),
            }
            for entry in entries
            if isinstance(entry, dict)
        ]
        return canonical_json({"success": True, "data": cleaned_options}).encode()
    providers = parsed_by_field.get("providers")
    if not isinstance(providers, list):
        raise SourceProxyError("superior_vision_directory_search_invalid")
    return raw_bytes


class SuperiorVisionRequests:
    """Pace stateless rotating proxy requests with immediate publisher holds and durable caching."""

    def __init__(self, plan, capture, binding, cancel_check, progress, http):
        self.plan = plan
        self.capture = capture
        self.binding = binding
        self.progress = progress
        self.http = http
        self.admission = FinderAdmission(plan, cancel_check)
        self.min_interval = 1.0 / plan.max_requests_per_second
        self.max_backoff_interval = max(1.0, (1.0 / plan.requests_per_second) * 2.0)
        self.slots = asyncio.Semaphore(plan.max_concurrency)
        self.pending_by_key = {}
        self.route_ids = set()
        self.transient_retries = 0
        self.failure: BaseException | None = None

    def stats(self):
        """Report transport telemetry without exposing proxy credentials."""
        return {
            "requested_concurrency": self.plan.max_concurrency,
            "worker_distinct_proxy_routes": len(self.route_ids),
            "worker_transient_retries": self.transient_retries,
            "final_rate_rps": round(1.0 / self.admission.interval, 3) if self.admission.interval > 0 else None,
        }

    def _choose_route(self, url, tried_ids):
        try:
            return _select_proxy_route(self.binding, url, frozenset(tried_ids))
        except SourceProxyUnavailable:
            if not tried_ids:
                raise
            return _select_proxy_route(self.binding, url, frozenset())

    def _adjust_rate_on_success(self):
        if not self.admission.held.is_set() and self.admission.interval > self.min_interval:
            self.admission.interval = max(self.min_interval, self.admission.interval * 0.98)

    def _adjust_rate_on_limit(self):
        floor = max(self.min_interval, 0.05)
        backed_off = max(floor * 2.0, self.admission.interval * 1.5)
        self.admission.interval = max(self.admission.interval, min(self.max_backoff_interval, backed_off))
        if self.admission.next_start is not None:
            delayed_start = self.admission.loop.time() + self.admission.interval
            if delayed_start > self.admission.next_start:
                self.admission.next_start = delayed_start

    def _classify_status(self, response, route):
        if response.status in {401, 403, 429, 503}:
            is_transient = response.status in {429, 503}
            boundary = _retry_boundary(response.headers.get("Retry-After")) if is_transient else None
            self.admission.record_hold(boundary, is_transient)
            self.binding.defer(route.proxy_id, boundary)
            if response.status == 429:
                self._adjust_rate_on_limit()
            raise SourceProxyUnavailable(self.admission.boundary)
        if response.status in {500, 502, 504}:
            raise _RetryableProxyFailure(f"superior_vision_directory_http_{response.status}")
        if response.status != 200:
            raise SourceProxyError("superior_vision_directory_response_status_invalid")

    async def _send_once(self, kind, request_spec, route, *, timeout_seconds=None):
        headers_by_name = {
            "User-Agent": _USER_AGENT,
            "Accept": "application/json",
            "Accept-Encoding": "gzip, identity",
            "X-Requested-With": "XMLHttpRequest",
        }
        timeout_kw = {"timeout": aiohttp.ClientTimeout(total=timeout_seconds)} if timeout_seconds is not None else {}
        try:
            if kind == "options":
                ctx_mgr = self.http.get(
                    _OPTIONS_URL,
                    params=request_spec,
                    headers=headers_by_name,
                    allow_redirects=False,
                    **timeout_kw,
                    **route.request_options,
                )
            else:
                ctx_mgr = self.http.post(
                    _SEARCH_URL,
                    data=json.dumps(request_spec).encode("utf-8"),
                    headers={**headers_by_name, "Content-Type": "application/json; charset=utf-8"},
                    allow_redirects=False,
                    **timeout_kw,
                    **route.request_options,
                )
            async with ctx_mgr as response:
                self._classify_status(response, route)
                max_bytes = _SEARCH_MAX_BYTES if kind == "search" else _OPTIONS_MAX_BYTES
                try:
                    raw_bytes = await _json_body(
                        response, max_bytes=max_bytes, error_prefix="superior_vision_directory", allow_gzip=True
                    )
                except ValueError as err:
                    if str(err) == "provider_directory_response_decoded_limit_exceeded":
                        raise SourceProxyError("superior_vision_directory_response_too_large") from None
                    raise
                return _sanitize_wire_response(kind, raw_bytes)
        except aiohttp.ClientError, TimeoutError:
            raise _RetryableProxyFailure("superior_vision_directory_request_failed") from None

    def _reserve(self, kind, key):
        if self.failure is not None:
            raise self.failure
        self.capture.reserve(kind, key)

    async def _execute_with_retries(
        self, kind, key, request_spec, *, max_attempts=_MAX_TRANSIENT_ATTEMPTS, timeout_seconds=None
    ):
        url = _OPTIONS_URL if kind == "options" else _SEARCH_URL
        tried_ids = set()
        for attempt in range(max_attempts):
            await self.admission.check_egress()
            route = self._choose_route(url, tried_ids)
            self.route_ids.add(route.proxy_id)
            try:
                await self.admission.admit(lambda: self._reserve(kind, key))
                raw_bytes = await self._send_once(kind, request_spec, route, timeout_seconds=timeout_seconds)
                self._adjust_rate_on_success()
                return raw_bytes
            except _RetryableProxyFailure:
                self.capture.release_transient(kind, key)
                if attempt + 1 >= max_attempts:
                    raise
                tried_ids.add(route.proxy_id)
                self.transient_retries += 1
                await asyncio.sleep(min(8.0, 0.5 * (2**attempt)))
            except BaseException:
                self.capture.release_transient(kind, key)
                raise
        raise SourceProxyError("superior_vision_directory_request_failed")

    async def _fetch_and_store(
        self, kind, key, request_spec, *, validate=None, max_attempts=_MAX_TRANSIENT_ATTEMPTS, timeout_seconds=None
    ):
        async with self.slots:
            try:
                raw_bytes = await self._execute_with_retries(
                    kind, key, request_spec, max_attempts=max_attempts, timeout_seconds=timeout_seconds
                )
                if validate is not None:
                    try:
                        validate(raw_bytes)
                    except Exception:
                        self.capture.release_transient(kind, key)
                        raise
                self.capture.store(kind, key, raw_bytes)
                if self.capture.attempt_count() % _PROGRESS_INTERVAL == 0:
                    await self.progress({**self.capture.progress(), **self.stats()})
                return raw_bytes
            except Exception as err:
                if self.failure is None and not _is_recoverable_split_error(kind, err, self.admission.held.is_set()):
                    self.failure = err
                raise

    async def __call__(
        self,
        kind,
        request_spec,
        *,
        cache_key=None,
        validate=None,
        max_attempts=_MAX_TRANSIENT_ATTEMPTS,
        timeout_seconds=None,
    ):
        await self.admission.cancel_check()
        key = canonical_json(cache_key if cache_key is not None else request_spec)
        if (retained := self.capture.lookup(kind, key)) is not None:
            return strict_json(retained)
        identity = (kind, key)
        if existing := self.pending_by_key.get(identity):
            return strict_json(await asyncio.shield(existing))
        task = self.pending_by_key[identity] = asyncio.create_task(
            self._fetch_and_store(
                kind,
                key,
                request_spec,
                validate=validate,
                max_attempts=max_attempts,
                timeout_seconds=timeout_seconds,
            )
        )

        def _clear_pending(finished, ident=identity):
            if self.pending_by_key.get(ident) is finished:
                self.pending_by_key.pop(ident, None)

        task.add_done_callback(_clear_pending)
        return strict_json(await asyncio.shield(task))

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
        request = SuperiorVisionRequests(plan, capture, binding, cancel_check, progress, http)
        try:
            yield request
        except BaseException as error:
            request.failure = error
            await request.drain()
            if isinstance(error, SourceProxyUnavailable) and not request.admission.held.is_set():
                await pause(error.retry_not_before, binding.cooldown_snapshot())
            await request.admission.report_hold(binding, pause, access_error="superior_vision_directory_access_denied")
            raise
        finally:
            await request.drain()
            request.admission.flush_rate()


def _validate_search_entries(parsed_response, expected_state):
    raw_providers = parsed_response.get("providers")
    if not isinstance(raw_providers, list):
        raise _WindowSplitRequired("invalid_shape")
    if len(raw_providers) >= _MAX_OFFICES_PER_WINDOW:
        raise _WindowSplitRequired("office_cap_reached")
    cleaned_entries = []
    for raw_entry in raw_providers:
        office, clinicians = sanitize_medimart_entry(raw_entry)
        if expected_state is not None and office["State"] != expected_state:
            raise _WindowSplitRequired("state_mismatch")
        cleaned_entries.append((office, clinicians))
    return cleaned_entries


async def _run_bounded(entries, concurrency, worker):
    entry_list = list(entries)
    if not entry_list:
        return
    worker_count = min(max(1, concurrency), len(entry_list))
    if worker_count == 1:
        for entry in entry_list:
            await worker(entry)
        return
    entry_iter = iter(entry_list)
    stop_event = asyncio.Event()

    async def _worker_loop():
        while not stop_event.is_set():
            try:
                entry = next(entry_iter)
            except StopIteration:
                return
            try:
                await worker(entry)
            except BaseException:
                stop_event.set()
                raise

    tasks = [asyncio.create_task(_worker_loop()) for _ in range(worker_count)]
    try:
        await asyncio.gather(*tasks)
    except BaseException:
        stop_event.set()
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        raise


async def _fetch_window(capture, request, body_by_field, expected_state, *, splittable=True):
    cache_key = canonical_json(body_by_field)
    if capture.is_superseded("search", cache_key):
        raise _WindowSplitRequired("superseded")
    max_attempts = _SPLITTABLE_MAX_ATTEMPTS if splittable else _MAX_TRANSIENT_ATTEMPTS
    timeout_seconds = _SPLITTABLE_TIMEOUT_SECONDS if splittable else None
    for attempt in range(2):
        try:
            parsed = await request(
                "search",
                body_by_field,
                validate=lambda raw: _validate_search_entries(strict_json(raw), expected_state),
                max_attempts=max_attempts,
                timeout_seconds=timeout_seconds,
            )
            return _validate_search_entries(parsed, expected_state)
        except _WindowSplitRequired as err:
            if str(err) in {"office_cap_reached", "superseded"} or attempt == 1:
                capture.mark_superseded("search", cache_key)
                raise
        except Exception as err:
            if not splittable or not _is_recoverable_split_error("search", err, request.admission.held.is_set()):
                raise
            immediate = (
                isinstance(err, _RetryableProxyFailure) or str(err) == "superior_vision_directory_response_too_large"
            )
            if immediate or attempt == 1:
                capture.mark_superseded("search", cache_key)
                raise _WindowSplitRequired(str(err)) from None
    capture.mark_superseded("search", cache_key)
    raise _WindowSplitRequired("window_failed")


async def _fetch_state_options(capture, request, state_code):
    key_by_field = {"state": state_code}
    key_text = canonical_json(key_by_field)
    if capture.is_superseded("options", key_text):
        return [], {}
    try:
        parsed = await request("options", key_by_field, cache_key=key_by_field)
    except Exception as err:
        if not _is_recoverable_split_error("options", err, request.admission.held.is_set()):
            raise
        capture.mark_superseded("options", key_text)
        return [], {}
    counties = set()
    cities_by_county = defaultdict(set)
    for opt_entry in parsed.get("data") or ():
        county = (opt_entry.get("county") or "").strip()
        city = (opt_entry.get("city") or "").strip()
        if county:
            counties.add(county)
            if city:
                cities_by_county[county].add(city)
        elif city:
            cities_by_county[""].add(city)
    return sorted(counties), {county: sorted(cities) for county, cities in cities_by_county.items()}


async def _fetch_zip_radius_window(capture, request, network_code, zip5, lat_val, lon_val):
    for radius in _ZIP_FALLBACK_RADII:
        body = _search_body(network_code, zip_code=zip5, distance=radius, lat=lat_val, lon=lon_val)
        try:
            return await _fetch_window(capture, request, body, expected_state=None, splittable=True)
        except _WindowSplitRequired:
            continue
    exact_body = _search_body(network_code, zip_code=zip5, distance="1", lat=None, lon=None)
    return await _fetch_window(capture, request, exact_body, expected_state=None, splittable=False)


async def _run_zip_fallback(capture, request, network_code, state_code, cancel_check, *, city_filter=None):
    all_zips = _load_zip_inventory_by_state().get(state_code, ())
    if city_filter:
        city_upper = city_filter.strip().upper()
        scoped_zips = tuple(entry for entry in all_zips if entry[1] == city_upper) or all_zips
    else:
        scoped_zips = all_zips
    if not scoped_zips:
        raise ValueError(f"superior_vision_directory_no_zips_for_state:{state_code}")

    async def _capture_zip(zip_entry):
        zip5, _city, lat_val, lon_val = zip_entry
        await cancel_check()
        win_key = f"zip:{network_code}:{state_code}:{zip5}"
        if capture.window_status(win_key) == "accepted":
            return
        try:
            window_entries = await _fetch_zip_radius_window(capture, request, network_code, zip5, lat_val, lon_val)
        except _WindowSplitRequired as err:
            capture.record_gap(win_key, network_code, str(err), _MAX_OFFICES_PER_WINDOW)
            capture.record_window(win_key, "gap", reason=str(err), office_count=_MAX_OFFICES_PER_WINDOW)
            return
        filtered_entries = [pair for pair in window_entries if pair[0]["State"] == state_code]
        capture.record_network_entries(network_code, filtered_entries)
        capture.record_window(win_key, "accepted", office_count=len(filtered_entries))

    await _run_bounded(scoped_zips, request.plan.max_concurrency, _capture_zip)


async def _split_county_cities(capture, request, network_code, state_code, county_name, cities, cancel_check):
    county_key = f"county:{network_code}:{state_code}:{county_name}"
    if not cities:
        capture.record_window(county_key, "split", reason="zip_fallback", split_into=0)
        await _run_zip_fallback(capture, request, network_code, state_code, cancel_check)
        return
    capture.record_window(county_key, "split", reason="city_split", split_into=len(cities))

    async def _capture_city(city):
        await cancel_check()
        win_key = f"city:{network_code}:{state_code}:{county_name}:{city}"
        status = capture.window_status(win_key)
        if status == "accepted":
            return
        if status == "split":
            await _run_zip_fallback(capture, request, network_code, state_code, cancel_check, city_filter=city)
            return
        body = _search_body(network_code, state=state_code, county=county_name, city=city)
        try:
            city_entries = await _fetch_window(capture, request, body, expected_state=state_code, splittable=True)
            capture.record_network_entries(network_code, city_entries)
            capture.record_window(win_key, "accepted", office_count=len(city_entries))
        except _WindowSplitRequired:
            capture.record_window(win_key, "split", reason="zip_fallback", split_into=0)
            await _run_zip_fallback(capture, request, network_code, state_code, cancel_check, city_filter=city)

    await _run_bounded(cities, request.plan.max_concurrency, _capture_city)


async def _capture_orphan_cities(capture, request, network_code, state_code, orphan_cities, cancel_check):
    async def _capture_orphan(orphan_city):
        await cancel_check()
        win_key = f"city:{network_code}:{state_code}::{orphan_city}"
        if capture.window_status(win_key) == "accepted":
            return
        body = _search_body(network_code, state=state_code, city=orphan_city)
        try:
            city_entries = await _fetch_window(capture, request, body, expected_state=state_code, splittable=True)
            capture.record_network_entries(network_code, city_entries)
            capture.record_window(win_key, "accepted", office_count=len(city_entries))
        except _WindowSplitRequired:
            capture.record_window(win_key, "split", reason="zip_fallback", split_into=0)
            await _run_zip_fallback(capture, request, network_code, state_code, cancel_check, city_filter=orphan_city)

    await _run_bounded(orphan_cities, request.plan.max_concurrency, _capture_orphan)


async def _split_state_counties(capture, request, network_code, state_code, cancel_check):
    counties, cities_by_county = await _fetch_state_options(capture, request, state_code)
    state_key = f"state:{network_code}:{state_code}"
    if not counties:
        capture.record_window(state_key, "split", reason="zip_fallback", split_into=0)
        await _run_zip_fallback(capture, request, network_code, state_code, cancel_check)
        return
    capture.record_window(state_key, "split", reason="county_split", split_into=len(counties))

    async def _capture_county(county):
        await cancel_check()
        win_key = f"county:{network_code}:{state_code}:{county}"
        status = capture.window_status(win_key)
        if status == "accepted":
            return
        if status == "split":
            await _split_county_cities(
                capture, request, network_code, state_code, county, cities_by_county.get(county, ()), cancel_check
            )
            return
        body = _search_body(network_code, state=state_code, county=county)
        try:
            county_entries = await _fetch_window(capture, request, body, expected_state=state_code, splittable=True)
            capture.record_network_entries(network_code, county_entries)
            capture.record_window(win_key, "accepted", office_count=len(county_entries))
        except _WindowSplitRequired:
            await _split_county_cities(
                capture, request, network_code, state_code, county, cities_by_county.get(county, ()), cancel_check
            )

    await _run_bounded(counties, request.plan.max_concurrency, _capture_county)
    await _capture_orphan_cities(capture, request, network_code, state_code, cities_by_county.get("", ()), cancel_check)


def _select_off_plan_zips(jurisdictions, split_states, sample_size):
    if sample_size <= 0:
        return ()
    zips_by_state = _load_zip_inventory_by_state()
    split_set = set(split_states)
    split_zips = [zip_entry for st in sorted(split_set) for zip_entry in zips_by_state.get(st, ())]
    other_zips = [
        zip_entry for st in sorted(jurisdictions) if st not in split_set for zip_entry in zips_by_state.get(st, ())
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
        seen_zips = {entry[0] for entry in chosen}
        for entry in split_zips:
            if entry[0] not in seen_zips:
                chosen.append(entry)
                seen_zips.add(entry[0])
                if len(chosen) >= sample_size:
                    break
    return tuple(chosen[:sample_size])


async def _run_off_plan_check(capture, request, plan, split_states, cancel_check):
    zips = _select_off_plan_zips(plan.jurisdictions, split_states, plan.off_plan_zip_sample_size)
    if not zips:
        return {"checked_zips": 0, "missing_offices": []}
    jurisdiction_set = set(plan.jurisdictions)
    missing_by_key = {}
    check_pairs = [(network_code, zip_entry) for zip_entry in zips for network_code in plan.networks]

    async def _check_one(pair):
        network_code, (zip5, _city, lat_val, lon_val) = pair
        await cancel_check()
        zip_entries = await _fetch_zip_radius_window(capture, request, network_code, zip5, lat_val, lon_val)
        for office, _clinicians in zip_entries:
            if office["State"] in jurisdiction_set and not capture.has_office_network(office["OfficeId"], network_code):
                key = f"{network_code}:{zip5}"
                missing_by_key[key] = missing_by_key.get(key, 0) + 1

    await _run_bounded(check_pairs, plan.max_concurrency, _check_one)
    if missing_by_key:
        raise ValueError(f"superior_vision_directory_off_plan_missing_offices:{','.join(sorted(missing_by_key)[:10])}")
    return {"checked_zips": len(zips), "missing_offices": []}


async def _capture_search_phase(capture, plan, request, cancel_check, progress):
    split_states = set()
    state_pairs = [(network_code, state_code) for state_code in plan.jurisdictions for network_code in plan.networks]

    async def _capture_state(pair):
        network_code, state_code = pair
        await cancel_check()
        win_key = f"state:{network_code}:{state_code}"
        status = capture.window_status(win_key)
        if status == "accepted":
            return
        if status == "split":
            split_states.add(state_code)
            await _split_state_counties(capture, request, network_code, state_code, cancel_check)
            return
        body = _search_body(network_code, state=state_code)
        try:
            state_entries = await _fetch_window(capture, request, body, expected_state=state_code, splittable=True)
            capture.record_network_entries(network_code, state_entries)
            capture.record_window(win_key, "accepted", office_count=len(state_entries))
        except _WindowSplitRequired:
            split_states.add(state_code)
            await _split_state_counties(capture, request, network_code, state_code, cancel_check)

    await _run_bounded(state_pairs, plan.max_concurrency, _capture_state)
    await progress({**capture.progress(), **request.stats()})
    return sorted(split_states)


async def prepare_capture(directory, capture, proof_by_field, *, progress, cancel_check):
    """Run Stage 2 read-only deterministic vision NPI resolution and stage normalized M5 resources."""
    await cancel_check()
    selected_networks = tuple(proof_by_field["selected_networks"])
    if not capture.has_resource_blocks():
        offices_by_id = {office["OfficeId"]: office for office in capture.iter_offices()}
        clinician_entries = list(capture.iter_clinicians())
        keys_by_office = compute_office_address_keys(offices_by_id)
        reference_index = await load_reference_index_from_db(
            directory, offices_by_id, clinician_entries, keys_by_office, cancel_check
        )
        await cancel_check()
        resolutions = resolve_clinicians_from_reference_index(
            offices_by_id, clinician_entries, keys_by_office, reference_index
        )
        capture.store_npi_resolutions(resolutions)
        del reference_index, keys_by_office, clinician_entries, offices_by_id, resolutions
        gc.collect()
        telemetry_by_field = normalize_and_stage(capture, selected_networks)
        gc.collect()
    else:
        telemetry_by_field = capture.get_meta("normalization_telemetry") or {}
    summary_by_field = capture.summary(RESOURCE_TYPES)
    proof_by_field.update(telemetry_by_field)
    proof_by_field.update(summary_by_field)
    await progress(
        {
            "superior_vision_npi_resolution": summary_by_field["npi_resolution_by_tier"],
            "superior_vision_resource_counts": summary_by_field["resource_counts"],
        }
    )


@asynccontextmanager
async def acquire_directory(plan, root_run_id, binding, *, cancel_check, progress, pause, require_retained=False):
    """Acquire Superior Vision employer networks inside the source-wide lock with zero DB locks held."""
    if not isinstance(root_run_id, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", root_run_id):
        raise ValueError("superior_vision_directory_acquisition_root_invalid")
    if binding is None:
        raise SourceProxyError("superior_vision_directory_authenticated_proxy_required")
    lock = PTG2ArtifactStore(plan.root).named_lock(SOURCE_ID, "source-acquisition")
    if lock.try_acquire() is None:
        raise ValueError("superior_vision_directory_capture_active")
    try:
        db_path = plan.root / root_run_id / "capture.sqlite3"
        has_file = db_path.is_file()
        if not has_file and require_retained:
            raise ValueError("superior_vision_directory_retained_capture_required")
        _directory(db_path.parent)
        mode = "rw" if has_file else "rwc"
        with closing(sqlite3.connect(f"{db_path.as_uri()}?mode={mode}", uri=True)) as connection:
            is_fresh = not has_file or not is_initialized_capture(connection)
            if is_fresh and require_retained:
                raise ValueError("superior_vision_directory_retained_capture_required")
            capture = SuperiorVisionCapture(
                connection, canonical_json([ADAPTER_ID, plan.identity]), plan.max_origin_requests, is_fresh=is_fresh
            )
            async with _requester(plan, capture, binding, cancel_check, pause, progress) as request:
                try:
                    split_states = await _capture_search_phase(capture, plan, request, cancel_check, progress)
                    off_plan_proof = await _run_off_plan_check(capture, request, plan, split_states, cancel_check)
                except Exception:
                    await progress({**capture.progress(), **request.stats()})
                    raise
            yield (
                capture,
                {
                    **capture.summary(RESOURCE_TYPES),
                    "selected_networks": list(plan.networks),
                    "split_states": split_states,
                    "off_plan_check": off_plan_proof,
                    **request.stats(),
                    "adapter_id": ADAPTER_ID,
                },
            )
    finally:
        lock.release()

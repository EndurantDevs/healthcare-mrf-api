# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Acquire retained Ameritas dental searches via rotating US proxies and project M5 resources."""

import asyncio
import gc
import os
import re
import sqlite3
import ssl
from contextlib import asynccontextmanager, closing
from datetime import UTC, datetime
from pathlib import Path
from tempfile import gettempdir
from urllib.parse import urlsplit

import aiohttp

from process.ameritas_directory_normalization import iter_normalized_resources, normalize_captured_rows
from process.ameritas_directory_npi_resolution import (
    compute_office_address_keys,
    load_reference_index_from_db,
    resolve_rows_from_reference_index,
)
from process.ameritas_directory_store import (
    AmeritasCapture,
    is_initialized_capture,
    sanitize_provider_row,
)
from process.delta_dental_directory_http import _json_body, _retry_boundary
from process.delta_dental_directory_worker import FinderAdmission
from process.ext.source_http_proxy import SourceProxyError, SourceProxyUnavailable
from process.provider_directory_generic_source_policy import source_transaction as candidate_write_scope
from process.ptg_parts.artifacts import PTG2ArtifactStore
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_http import strict_json
from process.vsp_directory_store import _directory

ORG_NAME = "Ameritas Dental"
PREFIX = "ameritas_directory"
URN = "ameritas"
COVERAGE_MODE = "first_party_dental_network_windows"
SOURCE_ID = "ameritas-dental-directory"
ENTRY_ID = "ameritas-dental-provider-directory"
ADAPTER_ID = "ameritas-dental-directory-json-v1"
TRANSPORT = "ameritas_dental_directory_json"
ENDPOINT_SCOPE = "https://dentalnetwork.ameritas.com"
RESOURCE_TYPES = ("Location", "Organization", "OrganizationAffiliation", "Practitioner", "PractitionerRole")
_ENDPOINTS_BY_KIND = {
    "initialize": ENDPOINT_SCOPE + "/api/initialize/public",
    "rules": ENDPOINT_SCOPE + "/api/business-rules/public",
    "search": ENDPOINT_SCOPE + "/api/search/public",
    "additional": ENDPOINT_SCOPE + "/api/search/public/AdditionalProviders",
}
_MANIFEST = Path("/var/run/provider-directory/ameritas-dental/plan.json")
_MAX_TRANSIENT_ATTEMPTS = 10
_MAX_CONSECUTIVE_AUTH_DENIALS = 5
_PROGRESS_INTERVAL = 250
_TERRITORY_RULES_FALLBACK_STATES = frozenset({"AS", "GU", "MP", "VI"})
_TERRITORY_FALLBACK_BYTES = canonical_json(
    {
        "businessRule": {
            "networks": ["Classic (PPO)", "Classic (PPO) & Plus", "Platinum (Coinsurance)"],
            "specialties": [],
        }
    }
).encode()


class _RetryableProxyFailure(SourceProxyError):
    """Signal a transient per-route failure that should rotate to another proxy."""

    def __init__(self, message, *, is_rate_limit=False):
        super().__init__(message)
        self.is_rate_limit = is_rate_limit


class _ProxyAccessDenied(SourceProxyError):
    """Signal a 401/403 on one egress proxy before escalating to a global hold."""


def _artifact_root():
    configured = Path(os.environ.get("HLTHPRT_PROVIDER_DIRECTORY_ARTIFACT_ROOT", ""))
    resolved = configured.resolve()
    if not configured.is_absolute() or resolved == Path("/") or resolved.is_relative_to(Path(gettempdir()).resolve()):
        raise ValueError("ameritas_directory_artifact_root_invalid")
    return _directory(resolved / SOURCE_ID)


def load_search_plan():
    """Read the mounted Ameritas geography and network selector plan."""
    from process.ameritas_directory_sweep import load_plan

    return load_plan(_MANIFEST, _artifact_root())


def _select_proxy_route(binding, url, cursor=None, exclude_ids=frozenset()):
    if binding is None:
        raise SourceProxyError("ameritas_directory_authenticated_proxy_required")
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
        raise SourceProxyError("ameritas_directory_authenticated_proxy_required")
    return route


def _sanitize_retained_wire(kind, raw_bytes):
    """Validate response structure and strip third-party keys before retaining in SQLite."""
    from process.ameritas_directory_sweep import parse_search_response

    parsed = strict_json(raw_bytes)
    if kind == "initialize":
        if not isinstance(parsed, dict) or not isinstance(parsed.get("lastUpdatedDate"), str):
            raise SourceProxyError("ameritas_directory_response_content_invalid")
        return canonical_json({"lastUpdatedDate": parsed["lastUpdatedDate"]}).encode()
    if kind == "rules":
        rule_map = parsed.get("businessRule") if isinstance(parsed, dict) else None
        if not isinstance(rule_map, dict) or not isinstance(rule_map.get("networks"), list):
            raise SourceProxyError("ameritas_directory_response_content_invalid")
        return canonical_json(
            {"businessRule": {"networks": rule_map["networks"], "specialties": rule_map.get("specialties") or []}}
        ).encode()
    if kind == "search":
        try:
            parse_search_response(parsed, (0.0, 0.0), 10_000)
        except ValueError:
            raise SourceProxyError("ameritas_directory_response_content_invalid") from None
        return raw_bytes
    if kind == "additional":
        if not isinstance(parsed, list):
            raise SourceProxyError("ameritas_directory_response_content_invalid")
        try:
            for member in parsed:
                sanitize_provider_row(member)
        except ValueError:
            raise SourceProxyError("ameritas_directory_response_content_invalid") from None
    return raw_bytes


async def _read_http_response(response, binding, route, kind, fields_by_name):
    if response.status == 400 and kind == "rules" and fields_by_name.get("state") in _TERRITORY_RULES_FALLBACK_STATES:
        return _TERRITORY_FALLBACK_BYTES
    if response.status in {401, 403, 429, 503}:
        is_transient = response.status in {429, 503}
        boundary = _retry_boundary(response.headers.get("Retry-After")) if is_transient else None
        binding.defer(route.proxy_id, boundary)
        if is_transient:
            raise _RetryableProxyFailure(
                f"ameritas_directory_http_{response.status}", is_rate_limit=response.status == 429
            )
        raise _ProxyAccessDenied(f"ameritas_directory_http_{response.status}")
    if response.status in {500, 502, 504}:
        raise _RetryableProxyFailure(f"ameritas_directory_http_{response.status}")
    if response.status != 200:
        raise SourceProxyError("ameritas_directory_response_status_invalid")
    raw_bytes = await _json_body(
        response, max_bytes=16 * 1024 * 1024, error_prefix="ameritas_directory", allow_gzip=True
    )
    return _sanitize_retained_wire(kind, raw_bytes)


class AmeritasRequests:
    """Pace and deduplicate GET requests across all 50 authenticated US proxy routes."""

    def __init__(self, plan, capture, binding, cancel_check, progress, http):
        self.plan = plan
        self.capture = capture
        self.binding = binding
        self.progress = progress
        self.http = http
        self.admission = FinderAdmission(plan, cancel_check)
        self.base_interval = self.admission.interval
        self.limit = plan.max_concurrency
        self.slots = asyncio.Semaphore(self.limit)
        self.pending_by_key = {}
        self.route_ids = set()
        self.active = self.peak = self.joined = 0
        self.transient_retries = 0
        self.denied_route_ids = set()
        self.failure = None

    def stats(self):
        """Report concurrency and proxy dispersion metrics."""
        return {
            "requested_concurrency": self.limit,
            "worker_peak_in_flight": self.peak,
            "worker_joined_requests": self.joined,
            "worker_distinct_proxy_routes": len(self.route_ids),
            "worker_transient_retries": self.transient_retries,
        }

    async def __call__(self, kind, fields_by_name):
        await self.admission.cancel_check()
        key = canonical_json(fields_by_name)
        identity = (kind, key)
        if existing_task := self.pending_by_key.get(identity):
            self.joined += 1
        else:
            if (retained_raw := self.capture.lookup(kind, key)) is not None:
                return strict_json(retained_raw)
            existing_task = self.pending_by_key[identity] = asyncio.create_task(self._fetch(kind, key, fields_by_name))
        return strict_json(await asyncio.shield(existing_task))

    def _reserve(self, kind, key):
        if self.failure is not None:
            raise self.failure
        self.capture.reserve(kind, key)

    def _choose_route(self, url, tried_ids):
        cursor = SOURCE_ID if self.limit == 1 else None
        try:
            return _select_proxy_route(self.binding, url, cursor, frozenset(tried_ids))
        except SourceProxyUnavailable:
            if not tried_ids:
                raise
            return _select_proxy_route(self.binding, url, cursor, frozenset())

    def _is_route_deferred(self, proxy_id):
        if not callable(getattr(self.binding, "cooldown_snapshot", None)):
            return False
        snapshot = self.binding.cooldown_snapshot()
        cooldowns = snapshot.get("cooldowns") if isinstance(snapshot, dict) else None
        if not isinstance(cooldowns, list):
            return False
        now = datetime.now(UTC)
        for item in cooldowns:
            if not isinstance(item, dict) or item.get("proxy_id") != proxy_id:
                continue
            boundary = item.get("retry_not_before")
            if boundary is None or datetime.fromisoformat(boundary).astimezone(UTC) > now:
                return True
        return False

    def _adjust_rate_on_success(self):
        self.denied_route_ids.clear()
        if self.admission.interval > self.base_interval:
            self.admission.interval = max(self.base_interval, self.admission.interval * 0.95)

    def _adjust_rate_on_limit(self):
        floor = max(self.base_interval, 0.05)
        self.admission.interval = max(self.base_interval, min(1.0, max(floor * 2.0, self.admission.interval * 1.5)))

    async def _attempt_once(self, kind, key, fields_by_name, url, route):
        await self.admission.admit(lambda: self._reserve(kind, key))
        if self._is_route_deferred(route.proxy_id):
            raise _RetryableProxyFailure("ameritas_directory_proxy_deferred")
        self.route_ids.add(route.proxy_id)
        self.active += 1
        self.peak = max(self.peak, self.active)
        try:
            return await self._send(kind, fields_by_name, url, route)
        finally:
            self.active -= 1

    async def _send(self, kind, fields_by_name, url, route):
        try:
            async with self.http.get(
                url,
                params=fields_by_name,
                headers={"Accept": "application/json", "Accept-Encoding": "gzip, identity"},
                allow_redirects=False,
                **route.request_options,
            ) as response:
                return await _read_http_response(response, self.binding, route, kind, fields_by_name)
        except aiohttp.ClientError, TimeoutError:
            raise SourceProxyError("ameritas_directory_request_failed") from None

    async def _should_retry(self, error, kind, key, route, attempt, tried_ids):
        if isinstance(error, _ProxyAccessDenied):
            self.capture.release_transient(kind, key)
            tried_ids.add(route.proxy_id)
            self.denied_route_ids.add(route.proxy_id)
            if len(self.denied_route_ids) >= _MAX_CONSECUTIVE_AUTH_DENIALS or attempt + 1 >= _MAX_TRANSIENT_ATTEMPTS:
                self.admission.record_hold(None, False)
                raise SourceProxyUnavailable(None) from None
            self.transient_retries += 1
            await asyncio.sleep(min(4.0, 0.5 * (attempt + 1)))
            return True
        is_retryable_msg = str(error) in {
            "ameritas_directory_request_failed",
            "ameritas_directory_response_content_invalid",
        }
        if not (isinstance(error, _RetryableProxyFailure) or is_retryable_msg):
            return False
        self.capture.release_transient(kind, key)
        if attempt + 1 >= _MAX_TRANSIENT_ATTEMPTS:
            return False
        tried_ids.add(route.proxy_id)
        self.transient_retries += 1
        if isinstance(error, _RetryableProxyFailure) and error.is_rate_limit:
            self._adjust_rate_on_limit()
        await asyncio.sleep(min(8.0, 0.5 * (2**attempt)))
        return True

    async def _fetch_with_retries(self, kind, key, fields_by_name, url):
        tried_ids = set()
        for attempt in range(_MAX_TRANSIENT_ATTEMPTS):
            await self.admission.check_egress()
            route = self._choose_route(url, tried_ids)
            try:
                return await self._attempt_once(kind, key, fields_by_name, url, route)
            except (_RetryableProxyFailure, _ProxyAccessDenied, SourceProxyError) as error:
                if not await self._should_retry(error, kind, key, route, attempt, tried_ids):
                    raise
        raise SourceProxyError("ameritas_directory_request_failed")

    async def _fetch(self, kind, key, fields_by_name):
        url = _ENDPOINTS_BY_KIND[kind]
        async with self.slots:
            try:
                raw_bytes = await self._fetch_with_retries(kind, key, fields_by_name, url)
                self._adjust_rate_on_success()
                self.capture.retain(kind, key, raw_bytes)
                if self.capture.attempt_count() % _PROGRESS_INTERVAL == 0:
                    await self.progress({**self.capture.progress(), **self.stats()})
                return raw_bytes
            except Exception as error:
                if self.failure is None:
                    self.failure = error
                raise
            finally:
                del self.pending_by_key[kind, key]

    async def drain(self):
        """Await in-flight tasks before closing the HTTP session."""
        if self.pending_by_key:
            await asyncio.gather(*self.pending_by_key.values(), return_exceptions=True)


@asynccontextmanager
async def _requester(plan, capture, binding, cancel_check, pause, progress):
    async with aiohttp.ClientSession(
        connector=aiohttp.TCPConnector(limit=max(2, plan.max_concurrency * 2), limit_per_host=0),
        cookie_jar=aiohttp.DummyCookieJar(),
        trust_env=False,
        auto_decompress=False,
        timeout=aiohttp.ClientTimeout(total=60),
    ) as http:
        request = AmeritasRequests(plan, capture, binding, cancel_check, progress, http)
        try:
            yield request
        except BaseException as error:
            request.failure = error
            await request.drain()
            if isinstance(error, SourceProxyUnavailable) and not request.admission.held.is_set():
                await pause(error.retry_not_before, binding.cooldown_snapshot())
            await request.admission.report_hold(binding, pause, access_error="ameritas_directory_access_denied")
            raise


async def prepare_capture(directory, capture, proof_by_field, *, progress, cancel_check):
    """Run Stage 2 read-only NPI resolution and project normalized M5 resources."""
    await cancel_check()
    provider_entries = list(capture.iter_provider_rows())
    keys_by_office = compute_office_address_keys(provider_entries)
    reference_index = await load_reference_index_from_db(directory, provider_entries, keys_by_office, cancel_check)
    await cancel_check()
    capture.store_npi_resolutions(resolve_rows_from_reference_index(provider_entries, keys_by_office, reference_index))
    del reference_index, keys_by_office, provider_entries
    gc.collect()
    selected_slugs = tuple(proof_by_field["selected_networks"])
    capture.store_resources(
        iter_normalized_resources(capture.iter_provider_rows(), capture.npi_lookup_map(), selected_slugs)
    )
    gc.collect()
    summary_by_field = capture.summary(RESOURCE_TYPES)
    proof_by_field.update(summary_by_field)
    await progress(
        {
            "ameritas_npi_resolution": summary_by_field["npi_resolution_by_tier"],
            "ameritas_resource_counts": summary_by_field["resource_counts"],
        }
    )


@asynccontextmanager
async def acquire_directory(plan, root_run_id, binding, *, cancel_check, progress, pause, require_retained=False):
    """Acquire the complete Ameritas edition inside the source-wide lock with zero DB locks held."""
    from process.ameritas_directory_sweep import capture_directory

    if not isinstance(root_run_id, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", root_run_id):
        raise ValueError("ameritas_directory_acquisition_root_invalid")
    if binding is None:
        raise SourceProxyError("ameritas_directory_authenticated_proxy_required")
    lock = PTG2ArtifactStore(plan.root).named_lock(SOURCE_ID, "source-acquisition")
    if lock.try_acquire() is None:
        raise ValueError("ameritas_directory_capture_active")
    try:
        db_path = plan.root / root_run_id / "capture.sqlite3"
        has_file = db_path.is_file()
        if not has_file and require_retained:
            raise ValueError("ameritas_directory_retained_capture_required")
        _directory(db_path.parent)
        mode = "rw" if has_file else "rwc"
        with closing(sqlite3.connect(f"{db_path.as_uri()}?mode={mode}", uri=True)) as connection:
            is_fresh = not has_file or not is_initialized_capture(connection)
            if is_fresh and require_retained:
                raise ValueError("ameritas_directory_retained_capture_required")
            capture = AmeritasCapture(
                connection, canonical_json([ADAPTER_ID, plan.identity]), plan.max_origin_requests, is_fresh=is_fresh
            )
            async with _requester(plan, capture, binding, cancel_check, pause, progress) as request:
                try:
                    proof_by_field = await capture_directory(capture, plan, request, cancel_check, progress)
                except Exception:
                    await progress({**capture.progress(), **request.stats()})
                    raise
            yield (
                capture,
                {
                    **proof_by_field,
                    **capture.summary(RESOURCE_TYPES),
                    **request.stats(),
                    "adapter_id": ADAPTER_ID,
                },
            )
    finally:
        lock.release()

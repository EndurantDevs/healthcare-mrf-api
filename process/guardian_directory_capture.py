# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Acquire retained Guardian finder searches and explicit provider-at-practice details."""

import asyncio
import os
import re
import sqlite3
import ssl
import uuid
from contextlib import asynccontextmanager, closing, suppress
from pathlib import Path
from tempfile import gettempdir
from urllib.parse import urlsplit

import aiohttp

from process.delta_dental_directory_http import _json_body, _retry_boundary
from process.delta_dental_directory_worker import FinderAdmission
from process.ext.source_http_proxy import SourceProxyError, SourceProxyUnavailable
from process.guardian_directory_reconcile import reconcile_retained_edition
from process.guardian_directory_store import GuardianCapture
from process.provider_directory_generic_source_policy import source_transaction as candidate_write_scope
from process.ptg_parts.artifacts import PTG2ArtifactStore
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_http import strict_json
from process.vsp_directory_store import _directory

ORG_NAME = "Guardian"
PREFIX = "guardian_directory"
URN = "guardian"
COVERAGE_MODE = "first_party_employer_dental_windows"
SOURCE_ID = "guardian-dental-directory"
ENTRY_ID = "guardian-dental-provider-directory"
ADAPTER_ID = "guardian-dental-directory-json-v1"
TRANSPORT = "guardian_dental_directory_json"
ENDPOINT_SCOPE = "https://www.guardiananytime.com/fapapp"
RESOURCE_TYPES = ("Location", "Organization", "OrganizationAffiliation", "Practitioner", "PractitionerRole")
_ENDPOINTS = {
    "search": ENDPOINT_SCOPE + "/providersearch",
    "detail": ENDPOINT_SCOPE + "/providerdetails",
    "specialty": ENDPOINT_SCOPE + "/speciality",
}
_MANIFEST = Path("/var/run/provider-directory/guardian-dental/plan.json")
_MAX_TRANSIENT_ATTEMPTS = 10
_MAX_CONSECUTIVE_AUTH_DENIALS = 5
_EMPTY_DETAIL_CONFIRMATIONS = 3
_MAX_CONSECUTIVE_EMPTY_DETAILS = 50
_PROGRESS_INTERVAL = 250


class GuardianDetailRecoveryRetained(ValueError):
    """Stop before publication after retaining and validating the selected response."""


class _RetryableProxyFailure(SourceProxyError):
    """Signal a transient per-route failure that should rotate to another proxy."""

    def __init__(self, message, *, is_rate_limit=False):
        super().__init__(message)
        self.is_rate_limit = is_rate_limit


class _ProxyAccessDenied(SourceProxyError):
    """Signal a 401/403 on one egress proxy before escalating to a global hold."""


class _EmptyDetailResponse(SourceProxyError):
    """Signal an HTTP 200 zero-byte detail reply with no media headers."""


def _artifact_root():
    configured = Path(os.environ.get("HLTHPRT_PROVIDER_DIRECTORY_ARTIFACT_ROOT", ""))
    path = configured.resolve()
    if not configured.is_absolute() or path == Path("/") or path.is_relative_to(Path(gettempdir()).resolve()):
        raise ValueError("guardian_directory_artifact_root_invalid")
    return _directory(path / SOURCE_ID)


def load_search_plan():
    """Read the configured employer dental geography and limits."""
    from process.guardian_directory_sweep import load_plan

    return load_plan(_MANIFEST, _artifact_root())


def _selection(binding, url, cursor=None, exclude_ids=frozenset(), *, error="guardian_authenticated_proxy_required"):
    """Choose a verified HTTPS proxy route, relying on per-route cooldowns across the shared pool."""
    if binding is None:
        raise SourceProxyError(error)
    route = (
        binding.select_random_https(url, exclude_ids) if cursor is None else binding.select(url, cursor, exclude_ids)
    )
    options = route.request_options
    trust = options.get("ssl")
    if not (
        urlsplit(options.get("proxy", "")).scheme == "https"
        and options.get("proxy_auth")
        and isinstance(trust, ssl.SSLContext)
        and trust.check_hostname
        and trust.verify_mode == ssl.CERT_REQUIRED
    ):
        raise SourceProxyError(error)
    return route


def _header_category(value, known):
    """Keep only recognized header values in the retained diagnostic."""
    if value is None:
        return "absent"
    token = value.strip().lower()
    if token not in known:
        return "other"
    return token if value == token else f"noncanonical:{token}"


def _is_empty_detail_response(kind, response):
    if kind != "detail" or response.status != 200:
        return False
    header_map = {str(name).lower(): str(header_value).strip() for name, header_value in response.headers.items()}
    return (
        "content-type" not in header_map
        and "content-encoding" not in header_map
        and header_map.get("content-length") == "0"
    )


async def _read_response(
    response,
    binding,
    route,
    admission,
    capture,
    request_key,
    request_id,
    *,
    isolate_route_failures=False,
):
    kind, key = request_key
    if response.status in {401, 403, 429, 503}:
        is_transient = response.status in {429, 503}
        boundary = _retry_boundary(response.headers.get("Retry-After")) if is_transient else None
        binding.defer(route.proxy_id, boundary)
        if isolate_route_failures:
            if is_transient:
                raise _RetryableProxyFailure(f"guardian_http_{response.status}", is_rate_limit=response.status == 429)
            raise _ProxyAccessDenied(f"guardian_http_{response.status}")
        admission.record_hold(boundary, is_transient)
        if response.status == 429 and boundary is not None:
            capture.release_limited(kind, key)
        raise SourceProxyUnavailable(boundary)
    if response.status in {500, 502, 504} and isolate_route_failures:
        raise _RetryableProxyFailure(f"guardian_http_{response.status}")
    if response.status != 200:
        raise SourceProxyError("guardian_response_status_invalid")
    try:
        return await _json_body(response, max_bytes=8 * 1024 * 1024, error_prefix="guardian", allow_gzip=True)
    except SourceProxyError as error:
        if str(error) == "guardian_response_content_invalid":
            media = response.content_type if "Content-Type" in response.headers else None
            capture.record_header_rejection(
                kind,
                key,
                request_id,
                response.status,
                _header_category(media, {"application/json", "application/octet-stream", "text/html", "text/plain"}),
                _header_category(
                    response.headers.get("Content-Encoding"), {"identity", "gzip", "deflate", "br", "zstd"}
                ),
            )
            if isolate_route_failures and _is_empty_detail_response(kind, response) and await response.read() == b"":
                raise _EmptyDetailResponse("guardian_response_content_invalid") from None
        raise


class GuardianRequests:
    """Share exact requests and pace them across rotating authenticated proxy connections."""

    def __init__(self, plan, capture, binding, cancel_check, progress, http):
        self.capture = capture
        self.binding = binding
        self.progress = progress
        self.http = http
        self.admission = FinderAdmission(plan, cancel_check)
        self.base_interval = self.admission.interval
        self.recovery = getattr(plan, "recover_unresolved_detail", None)
        self.limit = plan.max_concurrency
        self.slots = asyncio.Semaphore(self.limit)
        self.pending = {}
        self.route_ids = set()
        self.active = self.peak = self.joined = 0
        self.transient_retries = 0
        self.denied_route_ids = set()
        self.consecutive_empty_details = 0
        self.failure = None

    def stats(self):
        """Report observed concurrency and retry counts for this worker invocation."""
        return {
            "requested_concurrency": self.limit,
            "worker_peak_in_flight": self.peak,
            "worker_joined_requests": self.joined,
            "worker_distinct_proxy_routes": len(self.route_ids),
            "worker_transient_retries": self.transient_retries,
        }

    async def __call__(self, kind, fields):
        await self.admission.cancel_check()
        key = canonical_json(fields)
        identity = (kind, key)
        if task := self.pending.get(identity):
            self.joined += 1
        else:
            if self.recovery is None and (raw := self.capture.lookup(kind, key)) is not None:
                return None if kind == "detail" and raw == b"" else strict_json(raw)
            task = self.pending[identity] = asyncio.create_task(self._fetch(kind, key, fields))
        raw = await asyncio.shield(task)
        return None if kind == "detail" and raw == b"" else strict_json(raw)

    def _reserve(self, kind, key):
        if self.failure is not None:
            raise self.failure
        if self.recovery is None:
            self.capture.reserve(kind, key)
        else:
            self.capture.reserve_recovery(kind, key, self.recovery)

    def _choose_route(self, url, tried_ids):
        cursor = SOURCE_ID if self.limit == 1 else None
        try:
            return _selection(
                self.binding, url, cursor, frozenset(tried_ids), error="guardian_authenticated_proxy_required"
            )
        except SourceProxyUnavailable:
            if not tried_ids:
                raise
            return _selection(self.binding, url, cursor, frozenset(), error="guardian_authenticated_proxy_required")

    def _adjust_rate_on_success(self):
        self.denied_route_ids.clear()
        if self.admission.interval > self.base_interval:
            self.admission.interval = max(self.base_interval, self.admission.interval * 0.95)

    def _adjust_rate_on_limit(self):
        floor = max(self.base_interval, 0.05)
        self.admission.interval = min(1.0, max(floor * 2, self.admission.interval * 1.5))

    async def _attempt_once(self, kind, key, fields, url, route):
        await self.admission.admit(lambda: self._reserve(kind, key))
        self.route_ids.add(route.proxy_id)
        self.active += 1
        self.peak = max(self.peak, self.active)
        try:
            return await self._send(kind, key, fields, url, route)
        finally:
            self.active -= 1

    async def _fetch_with_retries(self, kind, key, fields, url, max_attempts):
        tried_ids = set()
        empty_route_ids = set()
        for attempt in range(max_attempts):
            await self.admission.check_egress()
            route = self._choose_route(url, tried_ids)
            try:
                return await self._attempt_once(kind, key, fields, url, route)
            except _EmptyDetailResponse as error:
                empty_route_ids.add(route.proxy_id)
                if len(empty_route_ids) >= _EMPTY_DETAIL_CONFIRMATIONS:
                    self.consecutive_empty_details += 1
                    if self.consecutive_empty_details >= _MAX_CONSECUTIVE_EMPTY_DETAILS:
                        self.capture.release_transient(kind, key)
                        raise SourceProxyError("guardian_response_content_invalid") from None
                    return None
                if not await self._should_retry(error, kind, key, route, attempt, max_attempts, tried_ids):
                    raise
            except (_RetryableProxyFailure, _ProxyAccessDenied, SourceProxyError) as error:
                if not await self._should_retry(error, kind, key, route, attempt, max_attempts, tried_ids):
                    raise
        raise SourceProxyError("guardian_request_failed")

    async def _fetch(self, kind, key, fields):
        url = _ENDPOINTS[kind]
        max_attempts = 1 if self.recovery is not None else _MAX_TRANSIENT_ATTEMPTS
        async with self.slots:
            try:
                raw = await self._fetch_with_retries(kind, key, fields, url, max_attempts)
                if raw is None:
                    self.capture.mark_absent_detail(key)
                    if self.capture.attempt_count() % _PROGRESS_INTERVAL == 0:
                        await self.progress({**self.capture.progress(), **self.stats()})
                    return b""
                if kind == "detail":
                    self.consecutive_empty_details = 0
                self._adjust_rate_on_success()
                self.capture.retain(kind, key, raw)
                if self.capture.attempt_count() % _PROGRESS_INTERVAL == 0:
                    await self.progress({**self.capture.progress(), **self.stats()})
                return raw
            except Exception as error:
                if self.failure is None:
                    self.failure = error
                raise
            finally:
                del self.pending[kind, key]

    async def _should_retry(self, error, kind, key, route, attempt, max_attempts, tried_ids):
        """Release transient failures for proxy rotation while preserving fatal access holds."""
        if self.recovery is not None:
            return False
        if isinstance(error, _ProxyAccessDenied):
            self.capture.release_transient(kind, key)
            tried_ids.add(route.proxy_id)
            self.denied_route_ids.add(route.proxy_id)
            if len(self.denied_route_ids) >= _MAX_CONSECUTIVE_AUTH_DENIALS or attempt + 1 >= max_attempts:
                self.admission.record_hold(None, False)
                raise SourceProxyUnavailable(None) from None
            self.transient_retries += 1
            await asyncio.sleep(min(4.0, 0.5 * (attempt + 1)))
            return True
        is_retryable_message = str(error) in {"guardian_request_failed", "guardian_response_content_invalid"}
        if not (isinstance(error, _RetryableProxyFailure) or is_retryable_message):
            return False
        self.capture.release_transient(kind, key)
        if attempt + 1 >= max_attempts:
            return False
        tried_ids.add(route.proxy_id)
        self.transient_retries += 1
        if isinstance(error, _RetryableProxyFailure) and error.is_rate_limit:
            self._adjust_rate_on_limit()
        await asyncio.sleep(min(8.0, 0.5 * (2**attempt)))
        return True

    async def _send(self, kind, key, fields, url, route):
        method, body = ("GET", {"params": fields}) if kind == "specialty" else ("POST", {"json": fields})
        request_id = str(uuid.uuid4())
        accept_encoding = "identity" if self.recovery is not None else "gzip, identity"
        is_isolated = self.recovery is None
        try:
            async with self.http.request(
                method,
                url,
                **body,
                headers={
                    "Accept": "application/json",
                    "Accept-Encoding": accept_encoding,
                    "ga-request-id": request_id,
                },
                allow_redirects=False,
                **route.request_options,
            ) as response:
                return await _read_response(
                    response,
                    self.binding,
                    route,
                    self.admission,
                    self.capture,
                    (kind, key),
                    request_id,
                    isolate_route_failures=is_isolated,
                )
        except aiohttp.ClientError, TimeoutError:
            raise SourceProxyError("guardian_request_failed") from None

    async def drain(self):
        """Retain responses already sent before the worker reports its terminal status."""
        if self.pending:
            await asyncio.gather(*self.pending.values(), return_exceptions=True)


@asynccontextmanager
async def _requester(plan, capture, binding, cancel_check, pause, progress):
    async with aiohttp.ClientSession(
        connector=aiohttp.TCPConnector(limit=max(2, plan.max_concurrency * 2), limit_per_host=0),
        cookie_jar=aiohttp.DummyCookieJar(),
        trust_env=False,
        auto_decompress=False,
        timeout=aiohttp.ClientTimeout(total=60),
    ) as http:
        request = GuardianRequests(plan, capture, binding, cancel_check, progress, http)
        try:
            yield request
        except BaseException as error:
            request.failure = error
            await request.drain()
            if isinstance(error, SourceProxyUnavailable) and not request.admission.held.is_set():
                await pause(error.retry_not_before, binding.cooldown_snapshot())
            await request.admission.report_hold(binding, pause, access_error="guardian_directory_access_denied")
            raise
        finally:
            with suppress(OSError):
                request.admission.flush_rate()


@asynccontextmanager
async def acquire_directory(plan, root_run_id, binding, *, cancel_check, progress, pause, require_retained=False):
    """Expose a completed, validated capture inside the source-wide acquisition lock."""
    from process.guardian_directory_sweep import capture_directory

    if not isinstance(root_run_id, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", root_run_id):
        raise ValueError("guardian_acquisition_root_invalid")
    if binding is None:
        raise SourceProxyError("guardian_authenticated_proxy_required")
    recovery = getattr(plan, "recover_unresolved_detail", None)
    if recovery is not None and (not require_retained or root_run_id != recovery.root_run_id):
        raise ValueError("guardian_detail_recovery_root_invalid")
    root = plan.root
    lock = PTG2ArtifactStore(root).named_lock(SOURCE_ID, "source-acquisition")
    if lock.try_acquire() is None:
        raise ValueError("guardian_capture_active")
    try:
        path = root / root_run_id / "capture.sqlite3"
        is_fresh = not path.is_file()
        if is_fresh and require_retained:
            raise ValueError("guardian_retained_capture_required")
        _directory(path.parent)
        mode = "rwc" if is_fresh else "rw"
        with closing(sqlite3.connect(f"{path.as_uri()}?mode={mode}", uri=True)) as connection:
            capture = GuardianCapture(
                connection, canonical_json([ADAPTER_ID, plan.identity]), plan.max_origin_requests, fresh=is_fresh
            )
            if recovery is None and not is_fresh:
                reconcile_retained_edition(capture, plan.selectors)
            async with _requester(plan, capture, binding, cancel_check, pause, progress) as request:
                acquisition = (
                    _recover_detail(capture, request, recovery)
                    if recovery is not None
                    else capture_directory(capture, plan, request, cancel_check, progress)
                )
                try:
                    proof = await acquisition
                except Exception:
                    await progress({**capture.progress(), **request.stats()})
                    raise
            yield capture, {**proof, **capture.summary(RESOURCE_TYPES), **request.stats(), "adapter_id": ADAPTER_ID}
    finally:
        lock.release()


async def _recover_detail(capture, request, recovery):
    """Run the selected detail in isolation and stop before the search sweep."""
    from process.guardian_directory_facility import uses_facility_name
    from process.guardian_directory_sweep import _validated_detail

    key = capture.unresolved_detail_key(recovery)
    fields = strict_json(key)
    bindings = capture.facility_bindings(key) if uses_facility_name(fields) else None
    detail = await request("detail", fields)
    _validated_detail(fields, detail, bindings, capture.direct_people)
    raise GuardianDetailRecoveryRetained("guardian_detail_recovery_retained")

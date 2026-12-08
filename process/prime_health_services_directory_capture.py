# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Adaptive multi-network spatial capture, SQLite checkpointing, and zero-fetch retry for Prime Health."""

from __future__ import annotations

import asyncio
import gc
import gzip
import hashlib
import re
import ssl
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import aiohttp

from process.prime_health_services_directory_contract import (
    ADAPTER_ID,
    ALLOWED_HOSTS,
    COVER_RADIUS_BY_QUERY_RADIUS,
    COVERAGE_MODE,
    DENSE_CIRCLE_ZIP_THRESHOLD,
    DENSE_METRO_ANCHORS,
    DENSE_METRO_PROXIMITY_MILES,
    DENSE_METRO_START_RADIUS,
    ENDPOINT_SCOPE,
    ENTRY_ID,
    INITIAL_CONCURRENCY,
    MAX_CIRCLE_RETRIES,
    MAX_CONCURRENCY,
    MAX_ORIGIN_REQUESTS,
    MAX_RESPONSE_BYTES,
    MIN_CONCURRENCY,
    NETWORK_SPECS,
    ORG_NAME,
    PREFIX,
    RADIUS_LADDER,
    REQUEST_TIMEOUT_SECONDS,
    RESOURCE_TYPES,
    SEARCH_URL,
    SOURCE_ID,
    TRANSPORT,
    URN,
    PrimeHealthNetworkSpec,
    PrimeHealthSearchCircle,
    PrimeHealthServicesDirectoryError,
    PrimeHealthZipPoint,
    build_initial_network_circles,
    build_request_headers,
    build_search_body,
    compute_circle_cover,
    load_zip_points,
    network_spec_for_slug,
    next_subdivision_radius,
    parse_search_response,
    require,
    validated_url,
)
from process.prime_health_services_directory_normalization import (
    PrimeHealthNormalizationSummary,
    write_normalized_families_from_db,
)
from process.prime_health_services_directory_store import (
    PrimeHealthCaptureDB,
    PrimeHealthCaptureStore,
    configured_root,
)
from process.provider_directory_generic_source_policy import source_transaction as candidate_write_scope
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_http import strict_json

_HOLD_STATUSES = frozenset({401, 403})
_SUBDIVIDABLE_STATUSES = frozenset({500, 502, 503, 504})
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_CHUNK_BYTES = 256 * 1024
_WAL_CHECKPOINT_INTERVAL = 25
_AIMD_RECOVERY_STREAK = 8
_MAX_BACKOFF_SECONDS = 30.0

__all__ = [
    "ADAPTER_ID",
    "COVERAGE_MODE",
    "ENDPOINT_SCOPE",
    "ENTRY_ID",
    "ORG_NAME",
    "PREFIX",
    "RESOURCE_TYPES",
    "SOURCE_ID",
    "TRANSPORT",
    "URN",
    "CompletedPrimeHealthCapture",
    "PrimeHealthCaptureOptions",
    "PrimeHealthFetchOutcome",
    "PrimeHealthHTTPClient",
    "candidate_write_scope",
    "capture_prime_health_services_directory",
    "configured_root",
]


@dataclass(frozen=True)
class CompletedPrimeHealthCapture:
    """Immutable verified normalized M5 output ready for isolated candidate COPY."""

    path: Path
    manifest_by_field: dict[str, Any]
    capture_id: str

    @property
    def proof(self) -> dict[str, Any]:
        """Return a shallow copy of the verified completion manifest."""
        return dict(self.manifest_by_field)

    @property
    def resource_counts(self) -> dict[str, int]:
        """Return verified normalized resource counts keyed by FHIR resource family."""
        return dict(self.manifest_by_field["resource_counts"])

    def iter_resources(self):
        """Stream normalized resources in canonical (resourceType, id) order while verifying SHA-256."""
        outputs_by_family = self.manifest_by_field.get("outputs_by_family")
        require(
            type(outputs_by_family) is dict and set(outputs_by_family) == set(RESOURCE_TYPES),
            "prime_health_services_directory_manifest_invalid",
        )
        normalized_dir = self.path / "normalized"
        for family in RESOURCE_TYPES:
            meta_by_field = outputs_by_family[family]
            expected_count = meta_by_field.get("count")
            expected_sha256 = meta_by_field.get("sha256")
            filename = meta_by_field.get("filename")
            require(
                type(expected_count) is int
                and expected_count >= 0
                and type(expected_sha256) is str
                and _SHA256_RE.fullmatch(expected_sha256) is not None
                and filename == f"{family}.ndjson.gz",
                "prime_health_services_directory_manifest_invalid",
            )
            family_path = normalized_dir / filename
            require(family_path.is_file(), "prime_health_services_directory_normalized_output_missing")
            actual_sha256 = hashlib.sha256()
            emitted_count = 0
            previous_id: str | None = None
            with gzip.open(family_path, "rb") as stream_handle:
                for line_bytes in stream_handle:
                    actual_sha256.update(line_bytes)
                    resource_map = strict_json(line_bytes.decode("utf-8"))
                    require(
                        type(resource_map) is dict
                        and resource_map.get("resourceType") == family
                        and type(resource_map.get("id")) is str,
                        "prime_health_services_directory_normalized_output_invalid",
                    )
                    resource_id = resource_map["id"]
                    require(
                        previous_id is None or previous_id < resource_id,
                        "prime_health_services_directory_normalized_order_invalid",
                    )
                    previous_id = resource_id
                    emitted_count += 1
                    yield resource_map
            require(
                emitted_count == expected_count and actual_sha256.hexdigest() == expected_sha256,
                "prime_health_services_directory_normalized_output_changed",
            )


@dataclass(frozen=True)
class PrimeHealthFetchOutcome:
    """Typed outcome of one circle search request for AIMD and adaptive subdivision."""

    body_bytes: bytes | None = None
    error_code: str = ""
    is_subdividable: bool = False
    is_rate_limited: bool = False
    retry_after_seconds: float | None = None


def _parse_retry_after(raw_header: str | None) -> float | None:
    if not raw_header:
        return None
    try:
        parsed_seconds = float(raw_header.strip())
    except ValueError:
        return None
    return max(0.5, min(_MAX_BACKOFF_SECONDS, parsed_seconds))


class PrimeHealthHTTPClient:
    """Direct HTTPS JSON client for /api/search/providers with bounded body reading."""

    def __init__(
        self,
        session: aiohttp.ClientSession,
        proxy_binding=None,
        *,
        cancel_check=None,
        timeout_seconds: int = REQUEST_TIMEOUT_SECONDS,
    ):
        self._session = session
        self._proxy_binding = proxy_binding
        self._cancel_check = cancel_check
        self._timeout_seconds = timeout_seconds
        self._ssl_context = ssl.create_default_context()
        self.origin_requests = 0

    async def _check_cancel(self) -> None:
        if self._cancel_check is not None:
            await self._cancel_check()

    def _proxy_kwargs(self, endpoint_url: str) -> dict[str, Any]:
        if self._proxy_binding is None:
            return {}
        proxy_url = self._proxy_binding.proxy_url(endpoint_url)
        return {"proxy": proxy_url} if proxy_url else {}

    async def _read_bounded_body(self, response: aiohttp.ClientResponse) -> bytes:
        chunks: list[bytes] = []
        total_bytes = 0
        async for chunk in response.content.iter_chunked(_CHUNK_BYTES):
            await self._check_cancel()
            total_bytes += len(chunk)
            require(total_bytes <= MAX_RESPONSE_BYTES, "prime_health_services_directory_response_too_large")
            chunks.append(chunk)
        return b"".join(chunks)

    async def fetch_circle(
        self,
        circle: PrimeHealthSearchCircle,
        network_spec: PrimeHealthNetworkSpec,
    ) -> PrimeHealthFetchOutcome:
        """Issue one bounded JSON POST for a single (network, circle) query."""
        await self._check_cancel()
        search_url = validated_url(SEARCH_URL, allowed_hosts=ALLOWED_HOSTS)
        request_body = build_search_body(circle.center, network_spec, circle.radius_miles)
        headers_by_name = build_request_headers(network_spec)
        timeout = aiohttp.ClientTimeout(total=self._timeout_seconds, sock_read=self._timeout_seconds)
        self.origin_requests += 1
        try:
            async with self._session.post(
                search_url,
                json=request_body,
                headers=headers_by_name,
                allow_redirects=False,
                ssl=self._ssl_context,
                timeout=timeout,
                **self._proxy_kwargs(search_url),
            ) as response:
                status_code = response.status
                if status_code in _HOLD_STATUSES:
                    raise PrimeHealthServicesDirectoryError(
                        f"prime_health_services_directory_publisher_hold:http_{status_code}"
                    )
                if status_code == 429:
                    return PrimeHealthFetchOutcome(
                        error_code="prime_health_services_directory_http_429",
                        is_rate_limited=True,
                        retry_after_seconds=_parse_retry_after(response.headers.get("Retry-After")),
                    )
                if status_code in _SUBDIVIDABLE_STATUSES:
                    return PrimeHealthFetchOutcome(
                        error_code=f"prime_health_services_directory_http_{status_code}",
                        is_subdividable=True,
                    )
                if status_code != 200:
                    raise PrimeHealthServicesDirectoryError(f"prime_health_services_directory_http_{status_code}")
                content_type = (response.headers.get("Content-Type") or "").lower()
                require("json" in content_type, "prime_health_services_directory_response_not_json")
                body_bytes = await self._read_bounded_body(response)
                return PrimeHealthFetchOutcome(body_bytes=body_bytes)
        except TimeoutError:
            return PrimeHealthFetchOutcome(
                error_code="prime_health_services_directory_timeout",
                is_subdividable=True,
            )
        except aiohttp.ClientError:
            return PrimeHealthFetchOutcome(
                error_code="prime_health_services_directory_transport_failed",
                is_subdividable=True,
            )


class _AimdController:
    """Additive-increase / multiplicative-decrease concurrency and backoff governor."""

    def __init__(self, initial_concurrency: int, max_concurrency: int):
        clamped_max = max(MIN_CONCURRENCY, min(MAX_CONCURRENCY, int(max_concurrency)))
        self.max_limit = clamped_max
        self.limit = max(MIN_CONCURRENCY, min(clamped_max, int(initial_concurrency)))
        self.backoff_seconds = 0.0
        self.retry_after_floor_seconds = 0.0
        self._clean_streak = 0

    def on_success(self) -> None:
        """Gradually recover concurrency and clear backoff without eroding an active Retry-After floor."""
        self._clean_streak += 1
        if self.backoff_seconds > 0.0:
            self.backoff_seconds = 0.0 if self.backoff_seconds < 0.5 else self.backoff_seconds * 0.5
        if self._clean_streak >= _AIMD_RECOVERY_STREAK:
            self._clean_streak = 0
            if self.limit < self.max_limit:
                self.limit += 1

    def on_throttle(self, retry_after_seconds: float | None = None) -> None:
        """Halve concurrency immediately and increase delay on timeout, 429, or 5xx."""
        self._clean_streak = 0
        self.limit = max(MIN_CONCURRENCY, self.limit // 2)
        next_delay = 1.0 if self.backoff_seconds <= 0.0 else min(_MAX_BACKOFF_SECONDS, self.backoff_seconds * 2.0)
        if retry_after_seconds is not None:
            clamped_retry = max(0.0, min(_MAX_BACKOFF_SECONDS, float(retry_after_seconds)))
            self.retry_after_floor_seconds = max(self.retry_after_floor_seconds, clamped_retry)
            next_delay = max(next_delay, clamped_retry)
        self.backoff_seconds = min(_MAX_BACKOFF_SECONDS, next_delay)

    @property
    def next_delay_seconds(self) -> float:
        """Return the minimum delay before the next dispatch, preserving any Retry-After floor."""
        return max(self.backoff_seconds, self.retry_after_floor_seconds)

    def consume_next_delay(self) -> float:
        """Return the effective delay for the next dispatch and clear the one-shot Retry-After floor."""
        delay = max(self.backoff_seconds, self.retry_after_floor_seconds)
        self.retry_after_floor_seconds = 0.0
        return delay


@dataclass(frozen=True)
class PrimeHealthCaptureOptions:
    """Optional dependency overrides for deterministic unit testing and bounded probes."""

    artifact_root: Path | None = None
    session: aiohttp.ClientSession | None = None
    http_client_factory: Any = PrimeHealthHTTPClient
    network_specs: tuple[PrimeHealthNetworkSpec, ...] = NETWORK_SPECS
    zip_points: tuple[PrimeHealthZipPoint, ...] | None = None
    is_presplit_dense_metros: bool = True
    initial_concurrency: int = INITIAL_CONCURRENCY
    max_concurrency: int = MAX_CONCURRENCY
    max_origin_requests: int = MAX_ORIGIN_REQUESTS


async def _emit_progress(progress_callback, event_by_field: dict[str, Any]) -> None:
    if progress_callback is None:
        return
    maybe_coro = progress_callback(event_by_field)
    if asyncio.iscoroutine(maybe_coro):
        await maybe_coro


def _plan_all_network_circles(
    zip_points: Sequence[PrimeHealthZipPoint],
    network_specs: Sequence[PrimeHealthNetworkSpec],
    *,
    is_presplit_dense_metros: bool,
) -> list[PrimeHealthSearchCircle]:
    planned_circles: list[PrimeHealthSearchCircle] = []
    for spec in network_specs:
        planned_circles.extend(
            build_initial_network_circles(
                zip_points,
                spec,
                is_presplit_dense_metros=is_presplit_dense_metros,
            )
        )
    return planned_circles


def _plan_identity(
    network_specs: Sequence[PrimeHealthNetworkSpec],
    zip_points: Sequence[PrimeHealthZipPoint],
    *,
    is_presplit_dense_metros: bool,
) -> str:
    zip_digest = hashlib.sha256(
        canonical_json(
            [[point.zip_code, point.city, point.state, point.latitude, point.longitude] for point in zip_points]
        ).encode("utf-8")
    ).hexdigest()
    plan_by_field = {
        "adapter_id": ADAPTER_ID,
        "networks": [
            {
                "slug": spec.slug,
                "product": spec.product,
                "client_slug": spec.client_slug,
                "directory_id": spec.directory_id,
                "network_org_id": spec.network_org_id,
                "state_filter": sorted(spec.state_filter) if spec.state_filter is not None else None,
            }
            for spec in network_specs
        ],
        "states": sorted({point.state for point in zip_points}),
        "zip_count": len(zip_points),
        "zip_digest": zip_digest,
        "circle_params": {
            "presplit": is_presplit_dense_metros,
            "radius_ladder": list(RADIUS_LADDER),
            "cover_radius_by_query_radius": {
                str(radius): cover_radius for radius, cover_radius in sorted(COVER_RADIUS_BY_QUERY_RADIUS.items())
            },
            "dense_metro_start_radius": DENSE_METRO_START_RADIUS,
            "dense_metro_proximity_miles": DENSE_METRO_PROXIMITY_MILES,
            "dense_circle_zip_threshold": DENSE_CIRCLE_ZIP_THRESHOLD,
            "dense_metro_anchors": [list(anchor) for anchor in DENSE_METRO_ANCHORS],
        },
    }
    return hashlib.sha256(canonical_json(plan_by_field).encode("utf-8")).hexdigest()


def _subdivide_circle(
    circle: PrimeHealthSearchCircle,
    points_by_zip: dict[str, PrimeHealthZipPoint],
) -> tuple[PrimeHealthSearchCircle, ...] | None:
    next_radius = next_subdivision_radius(circle.radius_miles)
    if next_radius is None:
        return None
    member_points = [points_by_zip[zip_code] for zip_code in circle.member_zips if zip_code in points_by_zip]
    if not member_points:
        member_points = [circle.center]
    return compute_circle_cover(
        member_points,
        network_slug=circle.network_slug,
        radius_miles=next_radius,
        parent_circle_id=circle.circle_id,
    )


def _apply_batch_outcomes(
    capture_db: PrimeHealthCaptureDB,
    batch_circles: Sequence[PrimeHealthSearchCircle],
    outcomes: Sequence[PrimeHealthFetchOutcome],
    points_by_zip: dict[str, PrimeHealthZipPoint],
    aimd: _AimdController,
    attempts_by_circle: dict[str, int],
) -> tuple[int, bool]:
    completed_in_batch = 0
    should_sleep = False
    for circle, outcome in zip(batch_circles, outcomes, strict=True):
        if outcome.body_bytes is not None:
            parsed = parse_search_response(outcome.body_bytes)
            response_sha256 = hashlib.sha256(outcome.body_bytes).hexdigest()
            capture_db.record_circle_completed(
                circle.circle_id,
                circle.network_slug,
                parsed.entries,
                response_sha256=response_sha256,
            )
            aimd.on_success()
            completed_in_batch += 1
            continue

        if outcome.is_subdividable:
            child_circles = _subdivide_circle(circle, points_by_zip)
            if child_circles is not None:
                capture_db.record_circle_subdivided(circle.circle_id, child_circles)
                aimd.on_throttle(outcome.retry_after_seconds)
                should_sleep = True
                continue

        attempt_num = attempts_by_circle.get(circle.circle_id, 0) + 1
        attempts_by_circle[circle.circle_id] = attempt_num
        require(
            attempt_num <= MAX_CIRCLE_RETRIES,
            outcome.error_code or "prime_health_services_directory_transport_failed",
        )
        aimd.on_throttle(outcome.retry_after_seconds)
        should_sleep = True
    return completed_in_batch, should_sleep


async def _dispatch_circle_batch(
    http_client,
    batch_circles: Sequence[PrimeHealthSearchCircle],
) -> list[PrimeHealthFetchOutcome]:
    tasks = [
        asyncio.create_task(http_client.fetch_circle(circle, network_spec_for_slug(circle.network_slug)))
        for circle in batch_circles
    ]
    try:
        return list(await asyncio.gather(*tasks))
    except BaseException:
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        raise


async def _execute_circle_batch(
    capture_db: PrimeHealthCaptureDB,
    http_client,
    batch_circles: Sequence[PrimeHealthSearchCircle],
    points_by_zip: dict[str, PrimeHealthZipPoint],
    aimd: _AimdController,
    attempts_by_circle: dict[str, int],
    *,
    max_origin_requests: int,
) -> tuple[int, bool]:
    capture_db.reserve_origin_requests(len(batch_circles), max_origin_requests=max_origin_requests)
    requests_before = int(getattr(http_client, "origin_requests", 0))
    outcomes = await _dispatch_circle_batch(http_client, batch_circles)
    extra_requests = int(getattr(http_client, "origin_requests", 0)) - requests_before - len(batch_circles)
    if extra_requests > 0:
        capture_db.add_origin_requests(extra_requests)
    return _apply_batch_outcomes(capture_db, batch_circles, outcomes, points_by_zip, aimd, attempts_by_circle)


def _next_pending_batch(
    capture_db: PrimeHealthCaptureDB,
    aimd: _AimdController,
    *,
    max_origin_requests: int,
) -> list[PrimeHealthSearchCircle]:
    if not capture_db.has_pending_circles():
        return []
    remaining_allowance = max_origin_requests - capture_db.origin_requests()
    require(remaining_allowance > 0, "prime_health_services_directory_request_budget_exceeded")
    batch_size = min(aimd.limit, remaining_allowance)
    return capture_db.pending_circles(limit=batch_size)


async def _run_circle_capture_loop(
    capture_db: PrimeHealthCaptureDB,
    points_by_zip: dict[str, PrimeHealthZipPoint],
    *,
    proxy_binding,
    options: PrimeHealthCaptureOptions,
    progress_callback,
    check_cancel,
) -> None:
    """Drain pending search circles in bounded AIMD batches with periodic WAL checkpoints."""
    aimd = _AimdController(options.initial_concurrency, options.max_concurrency)
    attempts_by_circle: dict[str, int] = {}
    completed_since_checkpoint = 0
    expected_slugs = [spec.slug for spec in options.network_specs]
    owned_session = aiohttp.ClientSession() if options.session is None else None
    client_session = owned_session if owned_session is not None else options.session
    try:
        http_client = options.http_client_factory(client_session, proxy_binding, cancel_check=check_cancel)
        while True:
            await check_cancel()
            batch_circles = _next_pending_batch(capture_db, aimd, max_origin_requests=options.max_origin_requests)
            if not batch_circles:
                break
            completed_delta, should_sleep = await _execute_circle_batch(
                capture_db,
                http_client,
                batch_circles,
                points_by_zip,
                aimd,
                attempts_by_circle,
                max_origin_requests=options.max_origin_requests,
            )
            completed_since_checkpoint += completed_delta
            if completed_since_checkpoint >= _WAL_CHECKPOINT_INTERVAL:
                capture_db.checkpoint_wal()
                completed_since_checkpoint = 0
            summary_by_field = capture_db.coverage_summary(expected_networks=expected_slugs)
            await _emit_progress(
                progress_callback,
                {
                    "phase": "capture_circles",
                    "completed_circles": summary_by_field["completed_circles"],
                    "pending_circles": summary_by_field["pending_circles"],
                    "subdivided_circles": summary_by_field["subdivided_circles"],
                    "distinct_locations": summary_by_field["distinct_locations"],
                    "concurrency": aimd.limit,
                },
            )
            if should_sleep or aimd.retry_after_floor_seconds > 0.0:
                delay_seconds = aimd.consume_next_delay()
                if delay_seconds > 0.0:
                    await asyncio.sleep(delay_seconds)
    finally:
        if owned_session is not None:
            await owned_session.close()
    capture_db.checkpoint_wal()


def _build_complete_manifest(
    store: PrimeHealthCaptureStore,
    coverage_by_field: dict[str, Any],
    summary: PrimeHealthNormalizationSummary,
    *,
    origin_requests: int,
    is_retained_reuse: bool,
) -> dict[str, Any]:
    capture_sha256 = hashlib.sha256(
        canonical_json(
            {
                "adapter_id": ADAPTER_ID,
                "circle_coverage": coverage_by_field,
                "outputs_by_family": {
                    family: {
                        "count": summary.outputs_by_family[family]["count"],
                        "sha256": summary.outputs_by_family[family]["sha256"],
                    }
                    for family in RESOURCE_TYPES
                },
            }
        ).encode("utf-8")
    ).hexdigest()
    return {
        "adapter_id": ADAPTER_ID,
        "source_id": SOURCE_ID,
        "root_run_id": store.root_run_id,
        "capture_id": store.capture_id,
        "normalized_output_only": True,
        "retained_sqlite_reused": is_retained_reuse,
        "origin_requests": 0 if is_retained_reuse else origin_requests,
        "capture_sha256": capture_sha256,
        "networks_emitted": list(summary.networks_emitted),
        "circle_coverage": coverage_by_field,
        "normalization_stats": {
            "providers_seen": summary.providers_seen,
            "physician_rows": summary.physician_rows,
            "facility_rows": summary.facility_rows,
            "practitioners_with_npi": summary.practitioners_with_npi,
            "practitioners_without_npi": summary.practitioners_without_npi,
            "facilities_with_npi": summary.facilities_with_npi,
        },
        "resource_counts": summary.resource_counts,
        "outputs_by_family": summary.outputs_by_family,
        "completed_at": datetime.now(UTC).isoformat(),
    }


async def _has_reused_retained_capture(
    capture_db: PrimeHealthCaptureDB,
    zip_points: Sequence[PrimeHealthZipPoint],
    *,
    proxy_binding,
    options: PrimeHealthCaptureOptions,
    progress_callback,
    check_cancel,
    is_require_retained: bool,
) -> bool:
    if capture_db.circle_count() == 0:
        require(not is_require_retained, "prime_health_services_directory_retained_capture_required")
        initial_circles = _plan_all_network_circles(
            zip_points,
            options.network_specs,
            is_presplit_dense_metros=options.is_presplit_dense_metros,
        )
        capture_db.init_circles_if_empty(initial_circles)
    if not capture_db.has_pending_circles():
        return True
    require(not is_require_retained, "prime_health_services_directory_retained_capture_required")
    points_by_zip = {point.zip_code: point for point in zip_points}
    await _run_circle_capture_loop(
        capture_db,
        points_by_zip,
        proxy_binding=proxy_binding,
        options=options,
        progress_callback=progress_callback,
        check_cancel=check_cancel,
    )
    return False


async def _finalize_prime_health_capture(
    store: PrimeHealthCaptureStore,
    *,
    proxy_binding,
    options: PrimeHealthCaptureOptions,
    progress_callback,
    check_cancel,
    is_require_retained: bool,
) -> CompletedPrimeHealthCapture:
    zip_points = load_zip_points() if options.zip_points is None else options.zip_points
    plan_id = _plan_identity(
        options.network_specs, zip_points, is_presplit_dense_metros=options.is_presplit_dense_metros
    )
    capture_db = store.open_db(plan_id)
    try:
        is_retained_reuse = await _has_reused_retained_capture(
            capture_db,
            zip_points,
            proxy_binding=proxy_binding,
            options=options,
            progress_callback=progress_callback,
            check_cancel=check_cancel,
            is_require_retained=is_require_retained,
        )
        await check_cancel()
        expected_slugs = [spec.slug for spec in options.network_specs]
        coverage_by_field = capture_db.coverage_summary(expected_networks=expected_slugs)
        require(coverage_by_field["is_complete"], "prime_health_services_directory_coverage_incomplete")
        await _emit_progress(progress_callback, {"phase": "normalize_m5_resources"})
        summary = write_normalized_families_from_db(store.normalized_dir, capture_db)
        total_origin_requests = int(capture_db.read_meta("origin_requests") or 0)
    finally:
        capture_db.close()

    gc.collect()
    manifest_by_field = _build_complete_manifest(
        store,
        coverage_by_field,
        summary,
        origin_requests=total_origin_requests,
        is_retained_reuse=is_retained_reuse,
    )
    store.write_complete(manifest_by_field)
    await _emit_progress(progress_callback, {"prime_health_services_resource_counts": summary.resource_counts})
    return CompletedPrimeHealthCapture(
        path=store.path, manifest_by_field=manifest_by_field, capture_id=store.capture_id
    )


async def capture_prime_health_services_directory(
    *,
    directory=None,
    root_run_id: str,
    proxy_binding=None,
    progress_callback=None,
    cancel_check=None,
    require_retained: bool = False,
    options: PrimeHealthCaptureOptions | None = None,
) -> CompletedPrimeHealthCapture:
    """Capture all six Prime Health Services networks into SQLite and stream Plan-Net M5 NDJSON."""
    _ = directory

    async def _default_cancel() -> None:
        return None

    check_cancel = _default_cancel if cancel_check is None else cancel_check
    resolved = PrimeHealthCaptureOptions() if options is None else options
    store_root = configured_root() if resolved.artifact_root is None else Path(resolved.artifact_root)
    store = PrimeHealthCaptureStore(store_root, root_run_id, is_require_retained=require_retained)
    store.acquire_lock()
    try:
        if completed_manifest := store.load_complete():
            return CompletedPrimeHealthCapture(
                path=store.path, manifest_by_field=completed_manifest, capture_id=store.capture_id
            )
        return await _finalize_prime_health_capture(
            store,
            proxy_binding=proxy_binding,
            options=resolved,
            progress_callback=progress_callback,
            check_cancel=check_cancel,
            is_require_retained=require_retained,
        )
    finally:
        store.release_lock()

# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Bounded hospital-price refresh worker and command entrypoint."""

from __future__ import annotations

import asyncio
import logging
import os
import tempfile
import time
import uuid
from contextlib import contextmanager, suppress
from contextvars import ContextVar
from functools import partial
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Iterator, Sequence

from process import hospital_price_runtime as _runtime
from process.control_cancel import ImportCancelledError, raise_if_cancelled
from process.ext.utils import ensure_database
from process.formulary_fhir.async_safety import drain_operation
from process.hospital_hpt_locator import hospital_mrf_selector
from process.hospital_hpt_registry import selected_hospital_hpt_registry
from process.hospital_price_acquisition import (
    Attempt,
    Candidate,
    DownloadedSource,
    candidates_from_locators,
    canonicalize_url,
    download_source,
    error_details,
    fetch_locator,
    hospital_uncompressed_download_budget,
    positive_env,
    run_native_parser,
    sync_registry,
)
from process.hospital_price_native import (
    detect_hospital_mrf_format,
    hospital_price_version_id,
)
from process.hospital_price_pipeline import (
    acknowledge_queued_downloads as _acknowledge_queued_downloads,
)
from process.hospital_price_pipeline import (
    download_worker as _run_download_worker,
)
from process.hospital_price_pipeline import (
    load_worker as _run_load_worker,
)
from process.hospital_price_pipeline import (
    ordered_source_jobs as _ordered_source_jobs,
)
from process.hospital_price_pipeline import (
    refreshed_locator_candidates as _run_refreshed_locator_candidates,
)
from process.hospital_price_pipeline import (
    stream_sources as _run_source_pipeline,
)
from process.hospital_price_scratch import (
    HOSPITAL_SOURCE_TMP_PREFIX,
)
from process.hospital_price_scratch import (
    owned_tmp_root as _owned_tmp_root,
)
from process.hospital_price_scratch import (
    transient_relative_path as _transient_relative_path,
)
from process.hospital_price_scratch import (
    unlink_transient_source as _unlink_transient_source,
)
from process.hospital_price_store import (
    admit_attempts,
    collect_superseded_versions,
    has_existing_version,
    publish_existing,
    rebind_attempt_sources,
    stage_content,
)
from process.hospital_price_store import (
    fail_attempts as _fail_attempts,
)
from process.ptg_parts.artifacts import PTG2ArtifactStore
from process.ptg_parts.input_artifact_retention import (
    artifact_lease_context,
    guard_artifact_lease,
)

HOSPITAL_PRICE_QUEUE_NAME = "arq:HospitalPrices"
DEFAULT_ATTEMPT_LEASE_SECONDS = 300
DEFAULT_ATTEMPT_HEARTBEAT_SECONDS = 60
DEFAULT_GC_GRACE_SECONDS = 900
MIN_GC_GRACE_SECONDS = 60
DEFAULT_GC_BATCH_SIZE = 50
DEFAULT_GC_MAX_BATCHES = 20
DEFAULT_GC_INTERVAL_SECONDS = 300
DEFAULT_GC_LOCK_TIMEOUT_MS = 500
_LOGGER = logging.getLogger(__name__)


class _SupersededVersionCollector:
    """Coordinate bounded, non-blocking superseded-version reclamation during imports."""

    def __init__(
        self,
        *,
        grace_seconds: int,
        batch_size: int,
        max_batches: int,
        interval_seconds: int,
        lock_timeout_ms: int,
    ) -> None:
        self.grace_seconds = max(grace_seconds, MIN_GC_GRACE_SECONDS)
        self.batch_size = max(batch_size, 1)
        self.max_batches = max(max_batches, 1)
        self.interval_seconds = max(interval_seconds, 1)
        self.lock_timeout_ms = max(lock_timeout_ms, 1)
        self._lock = asyncio.Lock()
        self._next_periodic_at = time.monotonic() + self.interval_seconds

    @classmethod
    def from_env(cls) -> _SupersededVersionCollector:
        """Build a collector from configured environment settings."""
        return cls(
            grace_seconds=positive_env("HLTHPRT_HOSPITAL_PRICE_GC_GRACE_SECONDS", DEFAULT_GC_GRACE_SECONDS),
            batch_size=positive_env("HLTHPRT_HOSPITAL_PRICE_GC_BATCH_SIZE", DEFAULT_GC_BATCH_SIZE),
            max_batches=positive_env("HLTHPRT_HOSPITAL_PRICE_GC_MAX_BATCHES", DEFAULT_GC_MAX_BATCHES),
            interval_seconds=positive_env("HLTHPRT_HOSPITAL_PRICE_GC_INTERVAL_SECONDS", DEFAULT_GC_INTERVAL_SECONDS),
            lock_timeout_ms=positive_env("HLTHPRT_HOSPITAL_PRICE_GC_LOCK_TIMEOUT_MS", DEFAULT_GC_LOCK_TIMEOUT_MS),
        )

    async def sweep(self, ctx: dict[str, Any], task: dict[str, Any], *, max_batches: int | None = None) -> int:
        """Collect stale versions without failing the import on non-cancellation errors."""
        await raise_if_cancelled(ctx, task)
        batch_limit = self.max_batches if max_batches is None else max(max_batches, 1)
        try:
            removed = await collect_superseded_versions(
                min_age_seconds=self.grace_seconds,
                batch_size=self.batch_size,
                max_batches=batch_limit,
                lock_timeout_ms=self.lock_timeout_ms,
            )
        except ImportCancelledError, asyncio.CancelledError:
            raise
        except Exception as exc:
            _LOGGER.warning("Superseded hospital version garbage collection deferred: %s", exc)
            removed = 0
        self._next_periodic_at = time.monotonic() + self.interval_seconds
        return int(removed or 0)

    async def maybe_sweep_after_publish(self, ctx: dict[str, Any], task: dict[str, Any]) -> int:
        """Run one non-blocking batch sweep once the periodic interval has elapsed."""
        if self._lock.locked() or time.monotonic() < self._next_periodic_at:
            return 0
        async with self._lock:
            if time.monotonic() < self._next_periodic_at:
                return 0
            return await self.sweep(ctx, task, max_batches=1)


_ACTIVE_VERSION_COLLECTOR: ContextVar[_SupersededVersionCollector | None] = ContextVar(
    "hospital_price_version_collector", default=None
)


@contextmanager
def _active_version_collector(collector: _SupersededVersionCollector) -> Iterator[None]:
    token = _ACTIVE_VERSION_COLLECTOR.set(collector)
    try:
        yield
    finally:
        _ACTIVE_VERSION_COLLECTOR.reset(token)


_bounded = _runtime.bounded
_cancel_and_drain = _runtime.cancel_and_drain
_guard_cancellation = _runtime.guard_cancellation
_hospital_digest_lock = _runtime.hospital_digest_lock
_hospital_exclusive_resource_slots = _runtime.hospital_exclusive_resource_slots
_hospital_price_artifact_store = _runtime.hospital_price_artifact_store
_hospital_resource_slot = _runtime.hospital_resource_slot
_locator_groups = _runtime.locator_groups
_progress = _runtime.progress
_require_disk_capacity = _runtime.require_disk_capacity
_resource_limits = _runtime.worker_resource_limits


async def _start_attempts(
    candidates: Sequence[Candidate],
    run_attempts: list[Attempt],
    lease_owner: str,
    lease_seconds: int,
) -> tuple[tuple[Attempt, ...], int]:
    if not candidates:
        return (), 0
    by_hospital = {candidate.hospital_id: candidate for candidate in candidates}
    rows = await admit_attempts(candidates, lease_owner=lease_owner, lease_seconds=lease_seconds)
    attempts = tuple(
        Attempt(
            str(attempt_id),
            str(hospital_id),
            by_hospital[str(hospital_id)].hospital_name,
            by_hospital[str(hospital_id)].source_url,
            int(expected_generation),
            by_hospital[str(hospital_id)].locator_name,
            locator_url=by_hospital[str(hospital_id)].locator_url,
        )
        for hospital_id, attempt_id, expected_generation in rows
    )
    run_attempts.extend(attempts)
    return attempts, len(candidates) - len(attempts)


async def _ensure_content(
    ctx: dict[str, Any],
    task: dict[str, Any],
    store: PTG2ArtifactStore,
    raw: Any,
    max_decompressed_bytes: int,
    max_output_bytes: int,
    required_free_bytes: int,
) -> str:
    version_id = hospital_price_version_id(raw.raw_sha256)
    await raise_if_cancelled(ctx, task)
    if await has_existing_version(version_id, raw.raw_sha256, raw.byte_count):
        return version_id
    source_format = await drain_operation(
        asyncio.to_thread(detect_hospital_mrf_format, raw.raw_path, max_decompressed_bytes),
        preserve_cancellation=True,
    )
    relative_raw = _transient_relative_path(store, raw)
    source_root = _owned_tmp_root(store) / relative_raw.parts[0]
    with _runtime.artifact_cleanup() as resources:
        output = resources.enter_context(tempfile.TemporaryDirectory(prefix="projection-", dir=source_root))
        async with _runtime.disk_write(store, required_free_bytes, _require_disk_capacity):
            receipt = await run_native_parser(
                Path(raw.raw_path),
                Path(output),
                version_id,
                source_format,
                raw.byte_count,
                max_decompressed_bytes,
                max_output_bytes,
            )
            projected_bytes = sum(artifact.bytes for artifact in receipt.artifacts)
            resources.enter_context(_runtime.account_artifact(receipt, projected_bytes))
        await raise_if_cancelled(ctx, task)
        async with _runtime.disk_write(store, required_free_bytes, _require_disk_capacity):
            await stage_content(receipt, raw)
    return version_id


async def _publish_download(
    ctx: dict[str, Any],
    task: dict[str, Any],
    downloaded_source: DownloadedSource,
    version_id: str,
) -> tuple[int, int, int, int]:
    attempts = downloaded_source.attempts
    raw = downloaded_source.raw
    if raw is None:
        return 0, 0, 0, 0
    outcome_counts = [0, 0, 0, 0]
    for attempt in attempts:
        try:
            await raise_if_cancelled(ctx, task)
            published, superseded, unchanged = await publish_existing(version_id, raw.raw_sha256, attempt)
            for index, count in enumerate((published, superseded, unchanged)):
                outcome_counts[index] += count
        except ImportCancelledError, asyncio.CancelledError:
            await _fail_attempts(attempts, "cancelled", "hospital import cancelled")
            raise
        except Exception as exc:
            code, detail = error_details(exc)
            outcome_counts[3] += await _fail_attempts((attempt,), code, detail)
    if outcome_counts[0] > 0:
        collector = _ACTIVE_VERSION_COLLECTOR.get()
        if collector is not None:
            await collector.maybe_sweep_after_publish(ctx, task)
    return outcome_counts[0], outcome_counts[1], outcome_counts[2], outcome_counts[3]


async def _resolve_attempts(
    locator_results: Sequence[Any],
    run_attempts: list[Attempt],
    lease_owner: str,
    lease_seconds: int,
) -> tuple[dict[str, list[Attempt]], int, int]:
    candidates = candidates_from_locators(locator_results)
    attempts, active = await _start_attempts(candidates, run_attempts, lease_owner, lease_seconds)
    by_hospital = {candidate.hospital_id: candidate for candidate in candidates}
    failed_attempts_by_error: dict[tuple[str, str], list[Attempt]] = {}
    by_canonical_url: dict[str, tuple[str, list[Attempt]]] = {}
    for attempt in attempts:
        candidate = by_hospital[attempt.hospital_id]
        if candidate.initial_error_code:
            key = (candidate.initial_error_code, candidate.initial_error_detail or candidate.initial_error_code)
            failed_attempts_by_error.setdefault(key, []).append(attempt)
        else:
            canonical_url = canonicalize_url(attempt.source_url)
            source_url, grouped_attempts = by_canonical_url.setdefault(canonical_url, (attempt.source_url, []))
            grouped_attempts.append(attempt)
    failed = 0
    for (code, detail), failed_attempts in failed_attempts_by_error.items():
        failed += await _fail_attempts(failed_attempts, code, detail)
    attempts_by_source_url = dict(by_canonical_url.values())
    return attempts_by_source_url, active, failed


async def _refreshed_source_job(
    source_job: tuple[str, tuple[Attempt, ...]],
    store: PTG2ArtifactStore,
) -> tuple[str, tuple[Attempt, ...]] | None:
    """Refetch exact bindings and return the attempts that remain resolved."""

    url, attempts = source_job
    selector = hospital_mrf_selector(url, allow_credentials=True)
    if selector is None:
        return None
    prior_urls = {url, *(attempt.source_url for attempt in attempts)}
    refreshed_candidate_by_hospital: dict[str, Candidate] = {}
    for locator_url in dict.fromkeys(attempt.locator_url for attempt in attempts if attempt.locator_url):
        locator_attempts = tuple(attempt for attempt in attempts if attempt.locator_url == locator_url)
        candidates = await _run_refreshed_locator_candidates(
            locator_url,
            locator_attempts,
            store,
            selector,
            prior_urls,
            SimpleNamespace(
                fetch_locator=fetch_locator,
                candidates_from_locators=candidates_from_locators,
            ),
        )
        refreshed_candidate_by_hospital.update(candidates)
    bindings = tuple(
        (attempt, refreshed_candidate_by_hospital[attempt.hospital_id])
        for attempt in attempts
        if attempt.hospital_id in refreshed_candidate_by_hospital
    )
    if not bindings:
        return None
    await rebind_attempt_sources(bindings)
    for attempt, candidate in bindings:
        attempt.source_url = candidate.source_url
        attempt.locator_name = candidate.locator_name
        attempt.locator_url = candidate.locator_url
    return bindings[0][1].source_url, tuple(attempt for attempt, _candidate in bindings)


async def _download_worker(
    source_jobs: asyncio.Queue[Any],
    downloads: asyncio.Queue[Any],
    store: PTG2ArtifactStore,
    owner: str,
    max_raw_bytes: int,
    required_free_bytes: int,
    *,
    slot_count: int,
    uncompressed_max_raw_bytes: int | None = None,
) -> None:
    """Download private sources while their artifact leases remain held."""

    await _run_download_worker(
        source_jobs,
        downloads,
        store,
        owner,
        max_raw_bytes,
        required_free_bytes,
        SimpleNamespace(
            source_prefix=HOSPITAL_SOURCE_TMP_PREFIX,
            store_factory=PTG2ArtifactStore,
            artifact_lease_context=artifact_lease_context,
            guard_artifact_lease=guard_artifact_lease,
            resource_slot=partial(
                _hospital_resource_slot,
                resource="fetch",
                slot_count=slot_count,
            ),
            exclusive_resource_slots=partial(
                _hospital_exclusive_resource_slots,
                resource="fetch",
                slot_count=slot_count,
            ),
            uncompressed_max_raw_bytes=uncompressed_max_raw_bytes,
            uncompressed_budget_context=hospital_uncompressed_download_budget,
            disk_write=partial(_runtime.disk_write, check_capacity=_require_disk_capacity),
            account_artifact=_runtime.account_artifact,
            artifact_cleanup=_runtime.artifact_cleanup,
            download_source=download_source,
            refreshed_source_job=_refreshed_source_job,
        ),
    )


async def _fetch_transient_locator(item: Any, store: PTG2ArtifactStore, owner: str) -> Any:
    """Fetch one locator without retaining its downloaded text artifacts."""

    with tempfile.TemporaryDirectory(prefix=HOSPITAL_SOURCE_TMP_PREFIX, dir=store.tmp_dir) as source_root:
        source_store = PTG2ArtifactStore(source_root)
        with artifact_lease_context(owner=owner, store=source_store) as lease:
            return await guard_artifact_lease(lease, fetch_locator(item, source_store))


async def _cleanup_transient_source(store: PTG2ArtifactStore, raw: Any) -> None:
    """Drain exact source deletion through repeated task cancellation."""

    with _runtime.updating_disk():
        _runtime.release_artifact(raw)
        await drain_operation(
            asyncio.to_thread(_unlink_transient_source, store, raw),
            preserve_cancellation=True,
            should_prefer_operation_error=True,
        )


async def _ingest_content(
    ctx: dict[str, Any],
    task: dict[str, Any],
    store: PTG2ArtifactStore,
    raw: Any,
    parser_limits: tuple[int, int, int],
    slot_count: int,
) -> None:
    digest = raw.raw_sha256
    async with _hospital_digest_lock(store, digest):
        version_id = hospital_price_version_id(digest)
        if await has_existing_version(version_id, digest, raw.byte_count):
            return
        if not slot_count:
            raise _runtime.DiskCapacityError(
                "insufficient disk capacity for new hospital price content, retry when space is available"
            )
        async with _hospital_resource_slot(store, "load", slot_count):
            max_decompressed, max_output, required_free = parser_limits
            await _ensure_content(ctx, task, store, raw, max_decompressed, max_output, required_free)


async def _content_ingest_error(
    ctx: dict[str, Any],
    task: dict[str, Any],
    store: PTG2ArtifactStore,
    raw: Any,
    lock_by_digest: dict[str, asyncio.Lock],
    ingest_error_by_digest: dict[str, tuple[str | None, str | None]],
    parser_limits: tuple[int, int, int],
    *,
    slot_count: int,
) -> tuple[str | None, str | None]:
    digest = raw.raw_sha256
    async with lock_by_digest.setdefault(digest, asyncio.Lock()):
        if digest not in ingest_error_by_digest:
            try:
                await _ingest_content(ctx, task, store, raw, parser_limits, slot_count)
                ingest_error_by_digest[digest] = (None, None)
            except ImportCancelledError, asyncio.CancelledError:
                raise
            except Exception as exc:
                ingest_error_by_digest[digest] = error_details(exc)
        return ingest_error_by_digest[digest]


async def _load_worker(
    ctx: dict[str, Any],
    task: dict[str, Any],
    store: PTG2ArtifactStore,
    downloads: asyncio.Queue[Any],
    content_pipeline: tuple[dict[str, asyncio.Lock], dict[str, tuple[str | None, str | None]], dict[str, int]],
    progress_context: tuple[str | None, int, int],
    parser_limits: tuple[int, int, int],
    *,
    slot_count: int,
) -> None:
    """Validate and publish sources while acknowledging private source leases."""

    await _run_load_worker(
        ctx,
        task,
        store,
        downloads,
        content_pipeline,
        progress_context,
        parser_limits,
        SimpleNamespace(
            fail_attempts=_fail_attempts,
            content_ingest_error=partial(
                _content_ingest_error,
                slot_count=slot_count,
            ),
            cleanup_transient_source=_cleanup_transient_source,
            publish_download=_publish_download,
            version_id=hospital_price_version_id,
            progress=_progress,
        ),
    )


async def _stream_sources(
    ctx: dict[str, Any],
    task: dict[str, Any],
    store: PTG2ArtifactStore,
    attempts_by_url: dict[str, list[Attempt]],
    concurrency: tuple[int, int, int, int],
    progress_context: tuple[str | None, int, int],
    resource_context: tuple[str, int, int, int, int],
) -> dict[str, int]:
    fetches, loads, fetch_slots, load_slots = concurrency
    uncompressed_max_raw_bytes = _runtime.uncompressed_raw_limit(
        resource_context[1],
        resource_context[2],
        fetch_slots,
    )
    return await _run_source_pipeline(
        ctx,
        task,
        store,
        attempts_by_url,
        (fetches, loads),
        progress_context,
        resource_context,
        SimpleNamespace(
            download_worker=partial(
                _download_worker,
                slot_count=fetch_slots,
                uncompressed_max_raw_bytes=uncompressed_max_raw_bytes,
            ),
            load_worker=partial(_load_worker, slot_count=load_slots),
            cancel_and_drain=_cancel_and_drain,
        ),
    )


async def _run_import(
    ctx: dict[str, Any],
    task: dict[str, Any],
    hospitals: Sequence[dict[str, str]],
    store: PTG2ArtifactStore,
    run_attempts: list[Attempt],
    lease_owner: str,
    lease_seconds: int,
) -> dict[str, int]:
    await ensure_database(False)
    run_id = str(task.get("run_id") or "").strip() or None
    total = len(hospitals)
    locator_groups = _locator_groups(hospitals)
    collector = _SupersededVersionCollector.from_env()
    async with _resource_limits(store, len(locator_groups)) as limits:
        fetches, loads, fetch_slots, load_slots = limits[:4]
        _progress(run_id, "registry", 0, total, "registering hospital identities")
        await raise_if_cancelled(ctx, task)
        await sync_registry(hospitals)
        await collector.sweep(ctx, task)
        await raise_if_cancelled(ctx, task)
        _progress(run_id, "locators", 0, total, "checking hospital MRF locators")
        locator_concurrency = _runtime.configured_locator_concurrency()

        async def _fetch_locator(item: Any) -> Any:
            async with _hospital_resource_slot(store, "locator", locator_concurrency):
                return await _fetch_transient_locator(item, store, lease_owner)

        locator_results = await _bounded(locator_groups, locator_concurrency, _fetch_locator)
        attempts_by_url, active, failed = await _resolve_attempts(
            locator_results, run_attempts, lease_owner, lease_seconds
        )
        await raise_if_cancelled(ctx, task)
        _progress(run_id, "sources", failed, total, "downloading hospital price files")
        with _active_version_collector(collector):
            pipeline_metrics_by_name = await _stream_sources(
                ctx,
                task,
                store,
                attempts_by_url,
                (fetches, loads, fetch_slots, load_slots),
                (run_id, failed + active, total),
                (lease_owner, *limits[4:]),
            )
        await collector.sweep(ctx, task)
    failed += pipeline_metrics_by_name["failed"]
    metrics_by_name = {
        "selected": total,
        "locators": len(locator_groups),
        "mrf_urls": len(attempts_by_url),
        "contents": pipeline_metrics_by_name["contents"],
        "published": pipeline_metrics_by_name["published"],
        "unchanged": pipeline_metrics_by_name["unchanged"],
        "superseded": pipeline_metrics_by_name["superseded"],
        "failed": failed,
        "active": active,
    }
    return _complete_import(ctx, run_id, metrics_by_name)


def _complete_import(ctx: dict[str, Any], run_id: str | None, metrics_by_name: dict[str, int]) -> dict[str, int]:
    """Record the incomplete cohort or report successful publication."""
    total = metrics_by_name["selected"]
    if (
        metrics_by_name["published"] + metrics_by_name["unchanged"] != total
        or metrics_by_name["failed"]
        or metrics_by_name["active"]
        or metrics_by_name["superseded"]
    ):
        ctx.setdefault("context", {})["hospital_price_metrics"] = metrics_by_name
        raise RuntimeError("hospital price refresh did not complete every selected hospital")
    _progress(
        run_id,
        "complete",
        sum(metrics_by_name[name] for name in ("published", "unchanged", "superseded", "failed", "active")),
        total,
        "hospital price refresh completed",
    )
    return metrics_by_name


async def _finish_failed_attempts(attempts: Sequence[Attempt], error_code: str, detail: str) -> None:
    await drain_operation(_fail_attempts(attempts, error_code, detail), preserve_cancellation=False)


async def process_data(ctx: dict[str, Any], task: dict[str, Any] | None = None) -> dict[str, int]:
    """Refresh one registry hospital or every registered hospital."""

    return await refresh_hospital_prices(ctx, task)


async def refresh_hospital_prices(ctx: dict[str, Any], task: dict[str, Any] | None = None) -> dict[str, int]:
    """Run the guarded hospital-price refresh lifecycle."""

    task_by_name = dict(task or {})
    hospitals = await asyncio.to_thread(selected_hospital_hpt_registry, task_by_name, runtime=True)
    store, attempts = _hospital_price_artifact_store(), []
    owner = f"hospital-prices:{task_by_name.get('run_id') or uuid.uuid4().hex}"
    if len(owner) > 128:
        raise ValueError("hospital price run owner is invalid")
    lease_seconds = max(
        positive_env(
            "HLTHPRT_HOSPITAL_PRICE_ATTEMPT_LEASE_SECONDS",
            DEFAULT_ATTEMPT_LEASE_SECONDS,
        ),
        2,
    )
    heartbeat_seconds = min(
        positive_env("HLTHPRT_HOSPITAL_PRICE_ATTEMPT_HEARTBEAT_SECONDS", DEFAULT_ATTEMPT_HEARTBEAT_SECONDS),
        max(lease_seconds // 3, 1),
    )

    async def _import() -> dict[str, int]:
        try:
            return await _run_import(ctx, task_by_name, hospitals, store, attempts, owner, lease_seconds)
        except (asyncio.CancelledError, Exception) as exc:
            failure = (
                ("cancelled", "hospital import cancelled")
                if isinstance(exc, (ImportCancelledError, asyncio.CancelledError))
                else error_details(exc)
            )
            with suppress(BaseException):
                await _finish_failed_attempts(attempts, *failure)
            raise

    return await _guard_cancellation(
        ctx,
        task_by_name,
        _import(),
        attempts,
        owner,
        lease_seconds,
        heartbeat_seconds,
    )


async def main(
    *,
    hospital_id: str | None = None,
    hospital_ids: Sequence[str] | None = None,
    all_hospitals: bool = False,
) -> dict[str, int]:
    """Run a direct selected-hospital or all-hospital refresh."""

    return await process_data(
        {},
        {
            "hospital_id": hospital_id,
            "hospital_ids": list(hospital_ids) if hospital_ids is not None else None,
            "all_hospitals": all_hospitals,
        },
    )

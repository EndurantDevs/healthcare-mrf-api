# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Queue coordination for bounded hospital source ingestion."""

from __future__ import annotations

import asyncio
import tempfile
from collections import deque
from contextlib import nullcontext
from dataclasses import replace
from types import SimpleNamespace
from typing import Any, Iterable, Sequence
from urllib.parse import urlsplit

from process.formulary_fhir.async_safety import drain_operation
from process.hospital_hpt_locator import hospital_mrf_selector
from process.ptg_parts.canonical import canonicalize_url

DEFAULT_MAX_FETCHES_PER_HOST = 2


def _source_host(url: str) -> str:
    return (urlsplit(str(url or "").strip()).hostname or "").lower()


def _grouped_host_queues(
    items: Iterable[tuple[str, Any]],
) -> dict[str, deque[tuple[str, Any]]]:
    by_host: dict[str, deque[tuple[str, Any]]] = {}
    for url, attempts in items:
        by_host.setdefault(_source_host(url), deque()).append((url, attempts))
    return by_host


def _interleave_by_host(
    items: Iterable[tuple[str, list[Any]]],
) -> list[tuple[str, list[Any]]]:
    by_host = _grouped_host_queues(items)
    ordered_jobs: list[tuple[str, list[Any]]] = []
    while by_host:
        for host in tuple(by_host):
            host_jobs = by_host[host]
            ordered_jobs.append(host_jobs.popleft())
            if not host_jobs:
                del by_host[host]
    return ordered_jobs


def ordered_source_jobs(
    attempts_by_url: dict[str, list[Any]],
) -> list[tuple[str, list[Any]]]:
    """Put expiring canonical variants first and interleave jobs across hosts."""

    expiring_jobs = [(url, attempts) for url, attempts in attempts_by_url.items() if canonicalize_url(url) != url]
    stable_jobs = [(url, attempts) for url, attempts in attempts_by_url.items() if canonicalize_url(url) == url]
    return [*_interleave_by_host(expiring_jobs), *_interleave_by_host(stable_jobs)]


class _HostFairSourceQueue:
    """Round-robin source queue capping active HTTP downloads per hostname."""

    def __init__(
        self,
        attempts_by_url: dict[str, list[Any]],
        *,
        max_per_host: int = DEFAULT_MAX_FETCHES_PER_HOST,
    ) -> None:
        self._tiers = (
            _grouped_host_queues(
                (url, tuple(attempts)) for url, attempts in attempts_by_url.items() if canonicalize_url(url) != url
            ),
            _grouped_host_queues(
                (url, tuple(attempts)) for url, attempts in attempts_by_url.items() if canonicalize_url(url) == url
            ),
        )
        self._pending = len(attempts_by_url)
        self._max_per_host = max(max_per_host, 1)
        self._active_by_host: dict[str, int] = {}
        self._changed = asyncio.Event()

    def _pop_next_job(self) -> tuple[str, tuple[Any, ...]] | None:
        for tier in self._tiers:
            for host in tuple(tier):
                if self._active_by_host.get(host, 0) >= self._max_per_host:
                    continue
                host_jobs = tier.pop(host)
                source_job = host_jobs.popleft()
                if host_jobs:
                    tier[host] = host_jobs
                self._active_by_host[host] = self._active_by_host.get(host, 0) + 1
                self._pending -= 1
                return source_job
        return None

    async def get(self) -> tuple[str, tuple[Any, ...]] | None:
        """Return the next runnable source job or None once all jobs are dispatched."""

        while self._pending > 0:
            source_job = self._pop_next_job()
            if source_job is not None:
                return source_job
            self._changed.clear()
            await self._changed.wait()
        return None

    def release(self, host: str) -> None:
        """Release one active download slot for host and wake waiting workers."""

        remaining = self._active_by_host.get(host, 0) - 1
        if remaining > 0:
            self._active_by_host[host] = remaining
        else:
            self._active_by_host.pop(host, None)
        self._changed.set()


async def refreshed_locator_candidates(
    locator_url: str,
    locator_attempts: tuple[Any, ...],
    store: Any,
    selector: str,
    prior_urls: set[str],
    operations: SimpleNamespace,
) -> dict[str, Any]:
    """Return exact refreshed bindings for hospitals that remain resolved."""

    hospitals = tuple(
        {
            "hospital_id": attempt.hospital_id,
            "name": attempt.hospital_name,
            "cms_hpt_url": locator_url,
            "locator_mrf_url": selector,
            **({"locator_name": attempt.locator_name} if attempt.locator_name is not None else {}),
        }
        for attempt in locator_attempts
    )
    locator_result = await operations.fetch_locator((locator_url, hospitals), store)
    matching_records = tuple(
        locator_record
        for locator_record in (locator_result.records or ())
        if locator_record.mrf_url not in prior_urls
        and hospital_mrf_selector(locator_record.mrf_url, allow_credentials=True) == selector
    )
    if not matching_records:
        return {}
    filtered_result = type(locator_result)(
        url=locator_result.url,
        locator_id=locator_result.locator_id,
        observation_id=locator_result.observation_id,
        hospitals=locator_result.hospitals,
        records=matching_records,
        error_code=locator_result.error_code,
        error_detail=locator_result.error_detail,
    )
    return {
        candidate.hospital_id: candidate
        for candidate in operations.candidates_from_locators((filtered_result,))
        if candidate.initial_error_code is None
    }


async def _queue_download(
    downloads: asyncio.Queue[Any],
    downloaded_source: Any,
    *,
    wait_for_acknowledgement: bool = True,
) -> None:
    acknowledgement = asyncio.get_running_loop().create_future()
    await downloads.put((downloaded_source, acknowledgement))
    if not wait_for_acknowledgement:
        return

    async def _wait_for_acknowledgement() -> None:
        await acknowledgement

    await drain_operation(_wait_for_acknowledgement(), preserve_cancellation=True)


async def _download_with_auth_refresh(
    source_job: tuple[str, tuple[Any, ...]],
    source_store: Any,
    downloads: asyncio.Queue[Any],
    download_once: Any,
    operations: SimpleNamespace,
) -> Any:
    downloaded_source = await download_once(source_job)
    if downloaded_source.raw is not None or not downloaded_source.auth_refresh_required:
        return downloaded_source
    refreshed_job = await operations.refreshed_source_job(source_job, source_store)
    if refreshed_job is None:
        return downloaded_source
    refreshed_attempt_ids = {attempt.attempt_id for attempt in refreshed_job[1]}
    unresolved_attempts = tuple(
        attempt for attempt in downloaded_source.attempts if attempt.attempt_id not in refreshed_attempt_ids
    )
    if unresolved_attempts:
        await _queue_download(
            downloads,
            replace(
                downloaded_source,
                attempts=unresolved_attempts,
                auth_refresh_required=False,
            ),
        )
    return await download_once(refreshed_job, exact_url_only=True)


class _HostPermit:
    """Idempotent single-use release guard for one host download permit."""

    def __init__(self, release_callback: Any, host: str) -> None:
        self._release_callback = release_callback
        self._host = host
        self._is_released = False

    def release(self) -> None:
        """Release the host permit once if a callback is configured."""

        if self._release_callback is not None and not self._is_released:
            self._is_released = True
            self._release_callback(self._host)


def _uncompressed_budget_scope(
    operations: SimpleNamespace,
    *,
    require_exclusive: bool,
) -> Any:
    uncompressed_max_raw = getattr(operations, "uncompressed_max_raw_bytes", None)
    budget_context = getattr(operations, "uncompressed_budget_context", None)
    if uncompressed_max_raw is None or budget_context is None:
        return nullcontext()
    return budget_context(
        uncompressed_max_raw,
        require_exclusive_above_max_bytes=require_exclusive,
    )


async def _download_job_in_slot(
    job: tuple[str, tuple[Any, ...]],
    job_context: SimpleNamespace,
    *,
    require_exclusive: bool,
    slot_context: Any,
) -> Any:
    """Download and queue one source job while holding the selected resource slot context."""

    async with slot_context(job_context.store):
        with _uncompressed_budget_scope(job_context.operations, require_exclusive=require_exclusive):
            downloaded_source = await _download_with_auth_refresh(
                job,
                job_context.source_store,
                job_context.downloads,
                job_context.download_once,
                job_context.operations,
            )
        if downloaded_source.raw is None:
            return downloaded_source
        job_context.host_permit.release()
        await _queue_download(job_context.downloads, downloaded_source)
        return None


async def _run_source_job_with_escalation(
    source_job: tuple[str, tuple[Any, ...]],
    job_context: SimpleNamespace,
) -> Any:
    """Attempt one source in a single fetch slot and escalate to exclusive slots when needed."""

    escalated_source = None
    operations = job_context.operations
    try:
        failed_download = await _download_job_in_slot(
            source_job,
            job_context,
            require_exclusive=True,
            slot_context=operations.resource_slot,
        )
        if failed_download is None:
            return None
        exclusive_slots = getattr(operations, "exclusive_resource_slots", None)
        if getattr(failed_download, "exclusive_fetch_required", False) and exclusive_slots is not None:
            escalated_source = failed_download
        else:
            return failed_download
    finally:
        if escalated_source is None:
            job_context.host_permit.release()
    try:
        return await _download_job_in_slot(
            (escalated_source.url, escalated_source.attempts),
            job_context,
            require_exclusive=False,
            slot_context=operations.exclusive_resource_slots,
        )
    finally:
        job_context.host_permit.release()


async def _run_one_source_job(
    source_job: tuple[str, tuple[Any, ...]],
    downloads: asyncio.Queue[Any],
    store: Any,
    owner: str,
    max_raw_bytes: int,
    required_free_bytes: int,
    operations: SimpleNamespace,
    host_permit: _HostPermit,
) -> Any:
    """Execute one leased hospital source job and return any terminal failure."""

    failed_downloads: list[Any] = []
    with operations.artifact_cleanup() as resources:
        source_root = resources.enter_context(
            tempfile.TemporaryDirectory(prefix=operations.source_prefix, dir=store.tmp_dir)
        )
        source_store = operations.store_factory(source_root)
        with operations.artifact_lease_context(owner=owner, store=source_store) as lease:

            async def _download(job, **kwargs):
                async with operations.disk_write(store, required_free_bytes):
                    result = await operations.download_source(job, source_store, max_raw_bytes, **kwargs)
                    if result.raw is not None:
                        resources.enter_context(
                            operations.account_artifact(result.raw, getattr(result.raw, "byte_count", 0))
                        )
                    return result

            job_context = SimpleNamespace(
                source_store=source_store,
                downloads=downloads,
                store=store,
                download_once=_download,
                operations=operations,
                host_permit=host_permit,
            )
            failed_download = await operations.guard_artifact_lease(
                lease,
                _run_source_job_with_escalation(source_job, job_context),
            )
            if failed_download is not None:
                failed_downloads.append(failed_download)
    return failed_downloads[0] if failed_downloads else None


async def download_worker(
    source_jobs: Any,
    downloads: asyncio.Queue[Any],
    store: Any,
    owner: str,
    max_raw_bytes: int,
    required_free_bytes: int,
    operations: SimpleNamespace,
) -> None:
    """Download sources while retaining each private lease through consumption."""

    release_callback = getattr(source_jobs, "release", None)
    while True:
        source_job = await source_jobs.get()
        if source_job is None:
            return
        host_permit = _HostPermit(release_callback, _source_host(source_job[0]))
        try:
            failed_download = await _run_one_source_job(
                source_job,
                downloads,
                store,
                owner,
                max_raw_bytes,
                required_free_bytes,
                operations,
                host_permit,
            )
        finally:
            host_permit.release()
        if failed_download is not None:
            await _queue_download(
                downloads,
                failed_download,
                wait_for_acknowledgement=False,
            )


def _acknowledge(acknowledgement: asyncio.Future[None]) -> None:
    if not acknowledgement.done():
        acknowledgement.set_result(None)


async def _load_download(
    ctx: dict[str, Any],
    task: dict[str, Any],
    store: Any,
    downloaded_source: Any,
    acknowledgement: asyncio.Future[None],
    content_pipeline: tuple[dict[str, Any], dict[str, Any], dict[str, int]],
    parser_limits: tuple[int, int, int],
    operations: SimpleNamespace,
) -> tuple[int, int, int, int]:
    if downloaded_source.raw is None:
        _acknowledge(acknowledgement)
        failed = await operations.fail_attempts(
            downloaded_source.attempts,
            downloaded_source.error_code or "download_failed",
            downloaded_source.error_detail,
        )
        return 0, 0, 0, failed
    locks_by_digest, errors_by_digest, _metrics_by_name = content_pipeline
    digest = downloaded_source.raw.raw_sha256
    try:
        error_code, error_detail = await operations.content_ingest_error(
            ctx,
            task,
            store,
            downloaded_source.raw,
            locks_by_digest,
            errors_by_digest,
            parser_limits,
        )
    finally:
        await operations.cleanup_transient_source(store, downloaded_source.raw)
    _acknowledge(acknowledgement)
    if error_code:
        failed = await operations.fail_attempts(downloaded_source.attempts, error_code, error_detail)
        return 0, 0, 0, failed
    return await operations.publish_download(ctx, task, downloaded_source, operations.version_id(digest))


async def load_worker(
    ctx: dict[str, Any],
    task: dict[str, Any],
    store: Any,
    downloads: asyncio.Queue[Any],
    content_pipeline: tuple[dict[str, Any], dict[str, Any], dict[str, int]],
    progress_context: tuple[str | None, int, int],
    parser_limits: tuple[int, int, int],
    operations: SimpleNamespace,
) -> None:
    """Validate, publish, and acknowledge queued private source artifacts."""

    metrics_by_name = content_pipeline[2]
    run_id, progress_base, total = progress_context
    while True:
        queued_download = await downloads.get()
        if queued_download is None:
            return
        downloaded_source, acknowledgement = queued_download
        try:
            outcome = await _load_download(
                ctx,
                task,
                store,
                downloaded_source,
                acknowledgement,
                content_pipeline,
                parser_limits,
                operations,
            )
            for metric_name, increment in zip(("published", "superseded", "unchanged", "failed"), outcome):
                metrics_by_name[metric_name] += increment
            metrics_by_name["processed"] += len(downloaded_source.attempts)
            operations.progress(
                run_id,
                "load",
                progress_base + metrics_by_name["processed"],
                total,
                "validating and publishing hospital prices",
            )
        finally:
            _acknowledge(acknowledgement)


async def close_downloads(
    download_tasks: Sequence[asyncio.Task[Any]],
    downloads: asyncio.Queue[Any],
    load_count: int,
) -> None:
    """Close loaders only after every source producer has terminated."""

    await asyncio.gather(*download_tasks)
    for _unused in range(load_count):
        await downloads.put(None)


def acknowledge_queued_downloads(downloads: asyncio.Queue[Any]) -> None:
    """Release producers whose downloads were never dequeued by a loader."""

    while True:
        try:
            queued_download = downloads.get_nowait()
        except asyncio.QueueEmpty:
            return
        if queued_download is None:
            continue
        _downloaded_source, acknowledgement = queued_download
        _acknowledge(acknowledgement)


def _source_job_queue(
    attempts_by_url: dict[str, list[Any]],
    _fetch_count: int,
) -> _HostFairSourceQueue:
    return _HostFairSourceQueue(attempts_by_url)


async def _join_pipeline(
    closer: asyncio.Task[Any],
    load_tasks: Sequence[asyncio.Task[Any]],
) -> None:
    await asyncio.gather(closer, *load_tasks)


async def stream_sources(
    ctx: dict[str, Any],
    task: dict[str, Any],
    store: Any,
    attempts_by_url: dict[str, list[Any]],
    concurrency: tuple[int, int],
    progress_context: tuple[str | None, int, int],
    resource_context: tuple[str, int, int, int, int],
    operations: SimpleNamespace,
) -> dict[str, int]:
    """Run the bounded download/load pipeline and drain all owned tasks."""

    fetch_count, load_count = concurrency
    max_raw, max_decompressed, max_output, required_free = resource_context[1:]
    source_jobs = _source_job_queue(attempts_by_url, fetch_count)
    downloads: asyncio.Queue[Any] = asyncio.Queue(maxsize=max(fetch_count, 2 * load_count))
    metrics_by_name = {
        "processed": 0,
        "published": 0,
        "superseded": 0,
        "unchanged": 0,
        "failed": 0,
    }
    content_pipeline = ({}, {}, metrics_by_name)
    download_tasks = [
        asyncio.create_task(
            operations.download_worker(source_jobs, downloads, store, resource_context[0], max_raw, required_free)
        )
        for _unused in range(fetch_count)
    ]
    load_tasks = [
        asyncio.create_task(
            operations.load_worker(
                ctx,
                task,
                store,
                downloads,
                content_pipeline,
                progress_context,
                (max_decompressed, max_output, required_free),
            )
        )
        for _unused in range(load_count)
    ]
    closer = asyncio.create_task(close_downloads(download_tasks, downloads, load_count))
    join_task = asyncio.create_task(_join_pipeline(closer, load_tasks))
    try:
        await asyncio.shield(join_task)
    except BaseException:
        owned_tasks = (*download_tasks, *load_tasks, closer)
        for owned_task in owned_tasks:
            if not owned_task.done() and owned_task.cancelling() == 0:
                owned_task.cancel()
        acknowledge_queued_downloads(downloads)
        await operations.cancel_and_drain(owned_tasks, wait_for=(join_task,), preserve_cancellation=False)
        raise
    return {**metrics_by_name, "contents": len(content_pipeline[1])}

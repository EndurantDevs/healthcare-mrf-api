# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Source-batch worker configuration, process-pool dispatch, and shared-loop execution."""

from __future__ import annotations

import asyncio
import os
from collections.abc import Callable
from dataclasses import dataclass, replace
from typing import Any

import aiohttp

from db.models import db
from process.discovery.compat import discovery_override
from process.discovery.http.session import _discovery_http_session
from process.discovery.models import HTTP_READ_TIMEOUT, HTTP_TOTAL_TIMEOUT
from process.discovery.orchestration.resolve_targets import _crawl_representative_source_ids
from process.discovery.storage.persistence import _store_observations
from process.discovery.target_filtering import _is_source_row_importable
from process.discovery.toc_inspection import _crawl_toc_metadata, _CrawlExecutionContext
from process.ext.utils import ensure_database
from process.live_progress import enqueue_live_progress
from process.mrf_discovery_acquisition_guard import require_acquisition_owner
from process.mrf_discovery_checkpoints import (
    DatabaseDiscoveryCheckpointStore,
    SourceBatchSummary,
    SourceProcessResult,
    execute_checkpointed_source_batch,
)
from process.mrf_discovery_process_pool import DiscoverySourceProcessPool

DISCOVERY_PROCESS_WORKERS_ENV = "HLTHPRT_MRF_DISCOVERY_PROCESS_WORKERS"
MAX_DISCOVERY_PROCESS_WORKERS = 8
DISCOVERY_TARGET_CONCURRENCY = 4
MAX_DISCOVERY_TARGET_CONCURRENCY = 16
DISCOVERY_HTTP_CONNECTION_LIMIT = 64
DISCOVERY_HTTP_PER_HOST_LIMIT_ENV = "HLTHPRT_MRF_DISCOVERY_HTTP_PER_HOST_LIMIT"


@dataclass(frozen=True)
class DiscoverySourceProcessingOptions:
    """Hold serializable options used to process one discovery source."""

    test_mode: bool
    check_urls: bool
    crawl: bool
    observation_run_id: str
    max_toc_bytes: int
    crawl_target_limit: int | None
    target_concurrency: int = 1
    http_connection_limit: int = 0
    http_per_host_limit: int = 0


@dataclass(frozen=True)
class DiscoverySourceBatchContext:
    """Hold the frozen identity and execution settings for one source batch."""

    root_run_id: str
    owner_run_id: str
    source_records: list[dict[str, Any]]
    concurrency: int
    process_workers: int
    processing_options: DiscoverySourceProcessingOptions


def _discovery_process_worker_count(concurrency: int) -> int:
    """Return the bounded number of CPU processes configured for discovery."""
    raw_worker_count = os.getenv(DISCOVERY_PROCESS_WORKERS_ENV, "1")
    try:
        requested_worker_count = int(raw_worker_count)
    except ValueError:
        requested_worker_count = 1
    return min(
        max(requested_worker_count, 1),
        max(int(concurrency), 1),
        MAX_DISCOVERY_PROCESS_WORKERS,
    )


def _bounded_discovery_env_int(
    env_name: str,
    *,
    default: int,
    maximum: int,
) -> int:
    """Return one positive, deployment-bounded discovery integer."""
    try:
        configured_value = int(os.getenv(env_name, str(default)))
    except ValueError:
        configured_value = default
    return min(max(configured_value, 1), maximum)


def _discovery_target_concurrency() -> int:
    """Return bounded async TOC-target workers available to each source."""
    configured = discovery_override("DISCOVERY_TARGET_CONCURRENCY", DISCOVERY_TARGET_CONCURRENCY)
    return min(max(int(configured), 1), MAX_DISCOVERY_TARGET_CONCURRENCY)


def _discovery_http_connection_limit(
    source_concurrency: int,
    target_concurrency: int,
) -> int:
    """Bound shared sockets while allowing source and target overlap."""
    raw_limit = discovery_override("DISCOVERY_HTTP_CONNECTION_LIMIT", DISCOVERY_HTTP_CONNECTION_LIMIT)
    configured_limit = min(max(int(raw_limit), 1), 512)
    desired_limit = max(
        int(source_concurrency) * 2,
        int(target_concurrency) * 2,
        2,
    )
    return min(configured_limit, desired_limit)


def _discovery_http_per_host_limit() -> int:
    """Keep async fleet expansion from flooding one payer origin."""
    return _bounded_discovery_env_int(
        DISCOVERY_HTTP_PER_HOST_LIMIT_ENV,
        default=4,
        maximum=32,
    )


def _discovery_process_http_limits(
    connection_limit: int,
    per_host_limit: int,
    process_workers: int,
) -> tuple[int, int]:
    """Allocate explicit connector budgets to each isolated child process."""
    worker_count = max(1, int(process_workers))
    if worker_count == 1:
        return max(1, int(connection_limit)), max(1, int(per_host_limit))
    return (
        max(2, int(connection_limit) // worker_count),
        max(1, int(per_host_limit) // worker_count),
    )


async def _process_discovery_source_record(
    source_record: dict[str, Any],
    processing_options: DiscoverySourceProcessingOptions,
    *,
    session: aiohttp.ClientSession | None = None,
    target_semaphore: asyncio.Semaphore | None = None,
) -> SourceProcessResult:
    """Check and crawl one source, returning only its durable output counts."""
    timeout = aiohttp.ClientTimeout(
        total=discovery_override("HTTP_TOTAL_TIMEOUT", HTTP_TOTAL_TIMEOUT),
        connect=15,
        sock_read=discovery_override("HTTP_READ_TIMEOUT", HTTP_READ_TIMEOUT),
    )
    http_session = discovery_override("_discovery_http_session", _discovery_http_session)
    async with http_session(
        existing_session=session,
        timeout=timeout,
        connector_limit=max(1, int(processing_options.http_connection_limit or 2)),
        connector_limit_per_host=max(0, int(processing_options.http_per_host_limit or 0)),
    ) as active_session:
        source_observations: list[dict[str, Any]] = []
        if processing_options.check_urls:
            source_observations = await discovery_override("_store_observations", _store_observations)(
                [source_record],
                test_mode=processing_options.test_mode,
                run_id=processing_options.observation_run_id,
                concurrency=1,
                session=active_session,
            )
        plans_discovered = 0
        files_discovered = 0
        if processing_options.crawl and discovery_override("_is_source_row_importable", _is_source_row_importable)(
            source_record
        ):
            plans_discovered, files_discovered, _crawl_observations = await discovery_override(
                "_crawl_toc_metadata", _crawl_toc_metadata
            )(
                [source_record],
                test_mode=processing_options.test_mode,
                run_id=processing_options.observation_run_id,
                max_toc_bytes=processing_options.max_toc_bytes,
                concurrency=processing_options.target_concurrency,
                crawl_target_limit=processing_options.crawl_target_limit,
                execution_context=_CrawlExecutionContext(
                    session=active_session,
                    target_semaphore=target_semaphore,
                ),
            )
        return SourceProcessResult(
            urls_checked=len(source_observations),
            plans_discovered=plans_discovered,
            files_discovered=files_discovered,
            bytes_streamed=sum(
                int(source_observation.get("content_length") or 0) for source_observation in source_observations
            ),
        )


def _run_discovery_source_process(
    source_record: dict[str, Any],
    processing_options: DiscoverySourceProcessingOptions,
) -> SourceProcessResult:
    """Run one source in an isolated process with its own event loop and pool."""

    async def run_source() -> SourceProcessResult:
        """Process one source inside a fresh child-process event loop."""
        should_connect_database = bool(
            processing_options.check_urls or (processing_options.crawl and not processing_options.test_mode)
        )
        active_db: Any = discovery_override("db", db)
        try:
            if should_connect_database:
                await discovery_override("ensure_database", ensure_database)(processing_options.test_mode)
                await discovery_override("require_acquisition_owner", require_acquisition_owner)(
                    processing_options.observation_run_id
                )
            return await discovery_override("_process_discovery_source_record", _process_discovery_source_record)(
                source_record,
                processing_options,
            )
        finally:
            if should_connect_database:
                await active_db.disconnect()

    return asyncio.run(run_source())


def _source_checkpoint_progress_reporter(control_run_id: str) -> Callable[[int, int, str, str], None]:
    """Build the live progress callback used by the checkpoint executor."""

    def report_checkpoint(
        completed_count: int,
        total_count: int,
        source_id: str,
        checkpoint_status: str,
    ) -> None:
        """Publish durable source progress to control-plane observers."""
        discovery_override("enqueue_live_progress", enqueue_live_progress)(
            run_id=control_run_id,
            importer="mrf-source-discovery",
            status="running",
            phase="checkpointing discovery sources",
            unit="sources",
            done=completed_count,
            total=total_count,
            pct=(100.0 * completed_count / total_count) if total_count > 0 else 0.0,
            message=f"checkpointed {completed_count}/{total_count} discovery sources",
            label=source_id,
            detail={"source_status": checkpoint_status},
        )

    return report_checkpoint


async def _execute_process_discovery_source_batch(
    batch_context: DiscoverySourceBatchContext,
    executor_arguments_by_name: dict[str, Any],
    crawl_representative_source_ids: frozenset[str],
) -> SourceBatchSummary:
    """Execute one source batch across isolated reusable CPU workers."""
    pool_cls = discovery_override("DiscoverySourceProcessPool", DiscoverySourceProcessPool)
    source_process_pool = pool_cls(batch_context.process_workers)

    async def process_in_worker(
        source_record: dict[str, Any],
    ) -> SourceProcessResult:
        """Submit one frozen source to the child-process pool."""
        source_id = str(source_record.get("source_id") or "").strip()
        return await source_process_pool.process_source(
            source_record,
            replace(
                batch_context.processing_options,
                crawl=(batch_context.processing_options.crawl and source_id in crawl_representative_source_ids),
            ),
        )

    execute_batch = discovery_override("execute_checkpointed_source_batch", execute_checkpointed_source_batch)
    try:
        batch_summary = await execute_batch(
            **executor_arguments_by_name,
            process_source=process_in_worker,
        )
    except BaseException:
        await source_process_pool.terminate()
        raise
    await source_process_pool.close()
    return batch_summary


async def _execute_shared_discovery_source_batch(
    batch_context: DiscoverySourceBatchContext,
    executor_arguments_by_name: dict[str, Any],
    crawl_representative_source_ids: frozenset[str],
) -> SourceBatchSummary:
    """Execute one source batch with shared async network resources."""
    shared_timeout = aiohttp.ClientTimeout(
        total=discovery_override("HTTP_TOTAL_TIMEOUT", HTTP_TOTAL_TIMEOUT),
        connect=15,
        sock_read=discovery_override("HTTP_READ_TIMEOUT", HTTP_READ_TIMEOUT),
    )
    shared_connection_limit = (
        batch_context.processing_options.http_connection_limit
        or _discovery_http_connection_limit(
            batch_context.concurrency,
            batch_context.processing_options.target_concurrency,
        )
    )
    shared_target_semaphore = asyncio.Semaphore(shared_connection_limit)
    http_session = discovery_override("_discovery_http_session", _discovery_http_session)
    async with http_session(
        existing_session=None,
        timeout=shared_timeout,
        connector_limit=shared_connection_limit,
        connector_limit_per_host=(
            batch_context.processing_options.http_per_host_limit or _discovery_http_per_host_limit()
        ),
    ) as shared_session:

        async def process_in_event_loop(
            source_record: dict[str, Any],
        ) -> SourceProcessResult:
            """Process one frozen source in the current event loop."""
            source_id = str(source_record.get("source_id") or "").strip()
            return await discovery_override("_process_discovery_source_record", _process_discovery_source_record)(
                source_record,
                replace(
                    batch_context.processing_options,
                    crawl=(batch_context.processing_options.crawl and source_id in crawl_representative_source_ids),
                ),
                session=shared_session,
                target_semaphore=shared_target_semaphore,
            )

        return await discovery_override("execute_checkpointed_source_batch", execute_checkpointed_source_batch)(
            **executor_arguments_by_name,
            process_source=process_in_event_loop,
        )


async def _execute_discovery_source_batch(
    batch_context: DiscoverySourceBatchContext,
    checkpoint_store: DatabaseDiscoveryCheckpointStore,
) -> SourceBatchSummary:
    """Execute one source batch in-process or across configured CPU workers."""
    checkpoint_reporter = _source_checkpoint_progress_reporter(batch_context.owner_run_id)
    executor_arguments_by_name = {
        "root_run_id": batch_context.root_run_id,
        "owner_run_id": batch_context.owner_run_id,
        "source_records": batch_context.source_records,
        "concurrency": batch_context.concurrency,
        "checkpoint_store": checkpoint_store,
        "on_source_checkpoint": checkpoint_reporter,
    }
    crawl_representative_source_ids = _crawl_representative_source_ids(batch_context.source_records)
    if batch_context.process_workers > 1:
        return await _execute_process_discovery_source_batch(
            batch_context,
            executor_arguments_by_name,
            crawl_representative_source_ids,
        )
    return await _execute_shared_discovery_source_batch(
        batch_context,
        executor_arguments_by_name,
        crawl_representative_source_ids,
    )

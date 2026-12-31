# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Table-of-contents inspection, bounded crawl execution, and row accumulation."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Coroutine
from dataclasses import dataclass, field
from typing import Any

import aiohttp

from process.discovery.compat import discovery_attr, discovery_override
from process.discovery.models import (
    CRAWL_ROW_WRITE_TIMEOUT_SECONDS,
    DEFAULT_CONCURRENCY,
    HTTP_READ_TIMEOUT,
    HTTP_TOTAL_TIMEOUT,
    TOC_TARGET_TIMEOUT_SECONDS,
    WRITE_BATCH_SIZE,
    CrawlTarget,
)
from process.live_progress import enqueue_live_progress
from process.mrf_discovery_toc_crawl import (
    PersistedTocResult,
    is_streaming_toc,
    stream_toc_target,
    toc_spool_bytes,
)
from process.mrf_toc_spool import IncompleteToc


@dataclass(frozen=True)
class _CrawlExecutionContext:
    """Share one HTTP session and global target permit across sources."""

    session: aiohttp.ClientSession | None = None
    target_semaphore: asyncio.Semaphore | None = None


async def _crawl_target_rows(
    toc_target: CrawlTarget,
    session: aiohttp.ClientSession,
    *,
    target_max_bytes: int,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], int]:
    """Retain small text/reference adapters; JSON targets use the awaited spool."""
    if (toc_target.metadata or {}).get("target_kind") != "metadata_text":
        return discovery_attr("_plan_rows_from_target_metadata")(toc_target), [], 1
    text = await discovery_attr("_fetch_text")(toc_target.url, max_bytes=target_max_bytes, session=session)
    plans, files = discovery_attr("_metadata_text_rows_from_content")(toc_target.source, toc_target.url, text)
    return plans, files, len(files)


async def _persist_incomplete_toc(
    source: dict[str, Any],
    url: str,
    error: Exception,
    run_id: str | None,
) -> None:
    """Keep diagnostics durable even when a target cannot complete its source."""
    write_batch_size = discovery_override("WRITE_BATCH_SIZE", WRITE_BATCH_SIZE)
    row_write_timeout = float(discovery_override("CRAWL_ROW_WRITE_TIMEOUT_SECONDS", CRAWL_ROW_WRITE_TIMEOUT_SECONDS))
    failed_observation = discovery_attr("_crawl_failed_observation")(source, url, error, run_id)
    await discovery_attr("_push_crawl_row_batches")(
        [],
        [],
        [failed_observation],
        batch_size=write_batch_size,
        row_write_timeout=row_write_timeout,
    )


async def _crawl_one_toc_target(
    toc_target: CrawlTarget,
    session: aiohttp.ClientSession,
    *,
    max_toc_bytes: int,
    run_id: str | None,
) -> PersistedTocResult | tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]], str]:
    active_is_streaming_toc = discovery_override("is_streaming_toc", is_streaming_toc)
    active_stream_toc_target = discovery_override("stream_toc_target", stream_toc_target)
    crawl_ok_observation = discovery_attr("_crawl_ok_observation")
    persist_incomplete = discovery_override("_persist_incomplete_toc", _persist_incomplete_toc)
    try:
        target_max_bytes = discovery_attr("_target_fetch_max_bytes")(toc_target, max_toc_bytes)
        if active_is_streaming_toc(toc_target):
            plans, files = await active_stream_toc_target(
                toc_target,
                session,
                max_bytes=target_max_bytes,
                run_id=run_id,
            )
            observation = crawl_ok_observation(toc_target, run_id=run_id, plans=plans, files=files)
            return PersistedTocResult(plans, files, [observation], toc_target.url)
        crawl_rows = discovery_override("_crawl_target_rows", _crawl_target_rows)
        plan_rows, file_rows, observed_files = await crawl_rows(
            toc_target,
            session,
            target_max_bytes=target_max_bytes,
        )
        observation = crawl_ok_observation(
            toc_target,
            run_id=run_id,
            plans=len(plan_rows),
            files=observed_files,
        )
        return plan_rows, file_rows, [observation], toc_target.url
    except IncompleteToc as exc:
        await persist_incomplete(toc_target.source, toc_target.url, exc, run_id)
        raise
    except Exception as exc:
        failed_observation = discovery_attr("_crawl_failed_observation")(toc_target.source, toc_target.url, exc, run_id)
        return [], [], [failed_observation], toc_target.url


async def _resolve_toc_crawl_targets(
    source_rows: list[dict[str, Any]],
    session: aiohttp.ClientSession,
    run_id: str | None,
    progress_run_id: str | None,
    concurrency: int,
    crawl_target_limit: int | None,
    row_write_timeout: float,
) -> tuple[list[CrawlTarget], int, set[str]]:
    crawl_source_rows = discovery_attr("_dedupe_source_rows_for_crawl")(source_rows)
    toc_targets, resolver_observations = await discovery_attr("_resolve_crawl_targets")(
        crawl_source_rows,
        session=session,
        run_id=run_id,
        progress_run_id=progress_run_id,
        concurrency=concurrency,
        crawl_target_limit=crawl_target_limit,
    )
    toc_targets = sorted(toc_targets, key=discovery_attr("_crawl_target_rank"))
    expanded_target_count = len(toc_targets)
    if crawl_target_limit:
        toc_targets = toc_targets[: max(1, int(crawl_target_limit))]
    toc_target_file_row = discovery_attr("_toc_target_file_row")
    target_rows = [toc_target_file_row(toc_target) for toc_target in toc_targets]
    target_row_count = len(target_rows)
    resolver_observation_ids = {observation["observation_id"] for observation in resolver_observations}
    write_batch_size = discovery_override("WRITE_BATCH_SIZE", WRITE_BATCH_SIZE)
    await discovery_attr("_push_crawl_row_batches")(
        [],
        target_rows,
        resolver_observations,
        batch_size=write_batch_size,
        row_write_timeout=row_write_timeout,
    )
    if progress_run_id:
        total = len(toc_targets)
        message = f"resolved {expanded_target_count} TOC targets from {len(crawl_source_rows)} source pages"
        if total != expanded_target_count:
            message = f"{message}; crawling first {total}"
        emit_progress = discovery_override("enqueue_live_progress", enqueue_live_progress)
        emit_progress(
            run_id=progress_run_id,
            importer="mrf-source-discovery",
            status="running",
            phase="resolved source TOCs",
            unit="targets",
            done=expanded_target_count,
            total=expanded_target_count,
            message=message,
        )
    return (
        toc_targets,
        target_row_count,
        resolver_observation_ids,
    )


async def _crawl_toc_target_with_limits(
    crawl_target: CrawlTarget,
    session: aiohttp.ClientSession,
    max_toc_bytes: int,
    run_id: str | None,
    target_crawl_timeout: float,
    target_semaphore: asyncio.Semaphore | None,
) -> Any:
    crawl_one = discovery_override("_crawl_one_toc_target", _crawl_one_toc_target)
    active_is_streaming_toc = discovery_override("is_streaming_toc", is_streaming_toc)
    persist_incomplete = discovery_override("_persist_incomplete_toc", _persist_incomplete_toc)

    async def crawl_with_timeout() -> Any:
        """Crawl one target and translate its configured timeout into an observation."""
        try:
            crawl_request = crawl_one(
                crawl_target,
                session,
                max_toc_bytes=max_toc_bytes,
                run_id=run_id,
            )
            if target_crawl_timeout > 0:
                return await asyncio.wait_for(crawl_request, timeout=target_crawl_timeout)
            return await crawl_request
        except TimeoutError as exc:
            if active_is_streaming_toc(crawl_target):
                incomplete = IncompleteToc(f"TOC target crawl timed out after {target_crawl_timeout:g}s")
                await persist_incomplete(crawl_target.source, crawl_target.url, incomplete, run_id)
                raise incomplete from exc
            failed_observation = discovery_attr("_crawl_failed_observation")(
                crawl_target.source,
                crawl_target.url,
                TimeoutError(f"TOC target crawl timed out after {target_crawl_timeout:g}s"),
                run_id,
            )
            return ([], [], [failed_observation], crawl_target.url)

    if target_semaphore is None:
        return await crawl_with_timeout()
    async with target_semaphore:
        return await crawl_with_timeout()


@dataclass
class _TocCrawlAccumulator:
    total: int
    progress_run_id: str | None
    row_write_timeout: float
    plan_count: int = 0
    file_count: int = 0
    completed_target_count: int = 0
    observation_ids: set[str] = field(default_factory=set)
    pending_plan_rows: list[dict[str, Any]] = field(default_factory=list)
    pending_file_rows: list[dict[str, Any]] = field(default_factory=list)
    pending_observation_rows: list[dict[str, Any]] = field(default_factory=list)

    def _emit_progress(self, phase: str, result_url: str | None = None) -> None:
        if not self.progress_run_id:
            return
        message = (
            f"writing rows for TOC target {self.completed_target_count}/{self.total}"
            if phase.startswith("writing")
            else f"crawled {self.completed_target_count}/{self.total} TOC targets"
        )
        emit_progress = discovery_override("enqueue_live_progress", enqueue_live_progress)
        emit_progress(
            run_id=self.progress_run_id,
            importer="mrf-source-discovery",
            status="running",
            phase=phase,
            unit="targets",
            done=self.completed_target_count,
            total=self.total,
            message=message,
            label=str(result_url) if result_url is not None else None,
        )

    async def record_completed_target(self, target_result: Any) -> None:
        """Accumulate, checkpoint, and report one completed target result."""
        if isinstance(target_result, PersistedTocResult):
            self.plan_count += target_result.plan_count
            self.file_count += target_result.file_count
            plan_rows, file_rows = [], []
            crawl_observations, result_url = target_result.observations, target_result.url
        else:
            plan_rows, file_rows, crawl_observations, result_url = target_result
        self.completed_target_count += 1
        self.plan_count += len(plan_rows)
        self.file_count += len(file_rows)
        self.observation_ids.update(observation["observation_id"] for observation in crawl_observations)
        self.pending_plan_rows.extend(plan_rows)
        self.pending_file_rows.extend(file_rows)
        self.pending_observation_rows.extend(crawl_observations)
        write_batch_size = discovery_override("WRITE_BATCH_SIZE", WRITE_BATCH_SIZE)
        if any(
            len(pending_rows) >= write_batch_size
            for pending_rows in (
                self.pending_plan_rows,
                self.pending_file_rows,
                self.pending_observation_rows,
            )
        ):
            self._emit_progress("writing TOC metadata rows", result_url)
            await self._push_pending_rows()
        self._emit_progress("crawling TOC metadata", result_url)

    async def _push_pending_rows(self) -> None:
        write_batch_size = discovery_override("WRITE_BATCH_SIZE", WRITE_BATCH_SIZE)
        await discovery_attr("_push_crawl_row_batches")(
            self.pending_plan_rows,
            self.pending_file_rows,
            self.pending_observation_rows,
            batch_size=write_batch_size,
            row_write_timeout=self.row_write_timeout,
        )

    async def finish(self) -> None:
        """Persist remaining rows after all target tasks have completed."""
        if self.progress_run_id:
            emit_progress = discovery_override("enqueue_live_progress", enqueue_live_progress)
            emit_progress(
                run_id=self.progress_run_id,
                importer="mrf-source-discovery",
                status="running",
                phase="writing final TOC metadata rows",
                unit="targets",
                done=self.completed_target_count,
                total=self.total,
                message=(f"writing final rows for {self.completed_target_count}/{self.total} TOC targets"),
            )
        await self._push_pending_rows()

    def summary(self) -> tuple[int, int, list[dict[str, Any]]]:
        """Return the persisted plan, file, and observation counts."""
        return (
            self.plan_count,
            self.file_count,
            [{"observation_id": observation_id} for observation_id in self.observation_ids],
        )


async def _consume_completed_crawl_tasks(
    crawl_task_list: list[asyncio.Task[Any]],
    on_result: Callable[[Any], Awaitable[None]],
) -> None:
    """Consume results and fully stop every child on any parent failure."""
    try:
        for crawl_task in asyncio.as_completed(crawl_task_list):
            await on_result(await crawl_task)
    finally:
        for crawl_task in crawl_task_list:
            if not crawl_task.done():
                crawl_task.cancel()
        await asyncio.gather(*crawl_task_list, return_exceptions=True)


async def _consume_bounded_crawl_targets(
    crawl_targets: list[CrawlTarget],
    *,
    concurrency: int,
    crawl_target: Callable[[CrawlTarget], Coroutine[Any, Any, Any]],
    on_result: Callable[[Any], Awaitable[None]],
) -> None:
    """Keep only a bounded rolling window of target tasks in memory."""
    target_iterator = iter(crawl_targets)
    pending_tasks: set[asyncio.Task[Any]] = set()

    def start_next_target() -> None:
        """Start one target when the input iterator still has work."""
        try:
            next_target = next(target_iterator)
        except StopIteration:
            return
        pending_tasks.add(asyncio.create_task(crawl_target(next_target)))

    for _ in range(min(max(int(concurrency), 1), len(crawl_targets))):
        start_next_target()
    try:
        while pending_tasks:
            completed_tasks, _ = await asyncio.wait(
                pending_tasks,
                return_when=asyncio.FIRST_COMPLETED,
            )
            for completed_task in completed_tasks:
                pending_tasks.remove(completed_task)
                await on_result(await completed_task)
                start_next_target()
    finally:
        for pending_task in pending_tasks:
            if not pending_task.done():
                pending_task.cancel()
        if pending_tasks:
            await asyncio.gather(*pending_tasks, return_exceptions=True)


def _toc_crawl_runtime_settings(concurrency: int) -> tuple[int, aiohttp.ClientTimeout, float, float]:
    default_concurrency = discovery_override("DEFAULT_CONCURRENCY", DEFAULT_CONCURRENCY)
    worker_count = max(1, int(concurrency or default_concurrency))
    total_timeout = discovery_override("HTTP_TOTAL_TIMEOUT", HTTP_TOTAL_TIMEOUT)
    read_timeout = discovery_override("HTTP_READ_TIMEOUT", HTTP_READ_TIMEOUT)
    timeout = aiohttp.ClientTimeout(total=total_timeout, connect=15, sock_read=read_timeout)
    target_crawl_timeout = float(discovery_override("TOC_TARGET_TIMEOUT_SECONDS", TOC_TARGET_TIMEOUT_SECONDS))
    row_write_timeout = float(discovery_override("CRAWL_ROW_WRITE_TIMEOUT_SECONDS", CRAWL_ROW_WRITE_TIMEOUT_SECONDS))
    return worker_count, timeout, target_crawl_timeout, row_write_timeout


async def _crawl_toc_metadata(
    source_rows: list[dict[str, Any]],
    *,
    test_mode: bool,
    run_id: str | None,
    progress_run_id: str | None = None,
    max_toc_bytes: int,
    concurrency: int = DEFAULT_CONCURRENCY,
    crawl_target_limit: int | None = None,
    execution_context: _CrawlExecutionContext | None = None,
) -> tuple[int, int, list[dict[str, Any]]]:
    """Crawl TOC targets, derive rows, and persist crawl observations."""
    if test_mode:
        return 0, 0, []
    discovery_override("toc_spool_bytes", toc_spool_bytes)()
    worker_count, timeout, target_crawl_timeout, row_write_timeout = _toc_crawl_runtime_settings(concurrency)
    active_context = execution_context or _CrawlExecutionContext()
    resolve_toc_targets = discovery_override("_resolve_toc_crawl_targets", _resolve_toc_crawl_targets)
    crawl_with_limits = discovery_override("_crawl_toc_target_with_limits", _crawl_toc_target_with_limits)
    consume_targets = discovery_override("_consume_bounded_crawl_targets", _consume_bounded_crawl_targets)
    async with discovery_attr("_discovery_http_session")(
        existing_session=active_context.session,
        timeout=timeout,
        connector_limit=worker_count * 2,
    ) as active_session:
        toc_targets, target_file_count, observation_ids = await resolve_toc_targets(
            source_rows,
            active_session,
            run_id,
            progress_run_id,
            concurrency,
            crawl_target_limit,
            row_write_timeout,
        )
        accumulator = _TocCrawlAccumulator(
            total=len(toc_targets),
            progress_run_id=progress_run_id,
            row_write_timeout=row_write_timeout,
            file_count=target_file_count,
            observation_ids=observation_ids,
        )

        async def _crawl_target(crawl_target: CrawlTarget) -> Any:
            return await crawl_with_limits(
                crawl_target,
                active_session,
                max_toc_bytes,
                run_id,
                target_crawl_timeout,
                active_context.target_semaphore,
            )

        await consume_targets(
            toc_targets,
            concurrency=worker_count,
            crawl_target=_crawl_target,
            on_result=accumulator.record_completed_target,
        )
        await accumulator.finish()
    return accumulator.summary()

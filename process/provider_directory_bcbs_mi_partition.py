# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Parallel network- and offset-partitioned FHIR scanner for Blue Cross Blue Shield of Michigan."""

from __future__ import annotations

import asyncio
import copy
import datetime
import logging
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Any

from process import provider_directory_bcbs_mi as bcbs_mi
from process import provider_directory_bcbs_mi_plan as bcbs_mi_plan
from process import provider_directory_source_proxy as source_proxy
from process.provider_directory_fetch_types import ResourceFetchResult

_LOGGER = logging.getLogger(__name__)
_TRANSIENT_COOLDOWN_DELAYS = (5.0, 15.0, 30.0, 60.0, 120.0)
_LOCAL_TRANSIENT_RETRY_DELAYS = (0.5, 1.5, 3.0, 6.0, 10.0)
_COOLDOWN_QUORUM_COUNT = 6
_COOLDOWN_QUORUM_WINDOW_SECONDS = 10.0
_FALSE_EMPTY_RETRY_DELAYS = (1.0, 3.0, 8.0, 15.0)
_SUSPECT_TIMEOUT_MS = 5800
_DEEP_OFFSET_THRESHOLD = 1_000_000
_DEEP_OFFSET_SUSPECT_TIMEOUT_MS = 12_000
_JWT_REFRESH_AGE_SECONDS = 45 * 60.0
_MAX_COMMIT_BATCH_ROWS = 12_000
_WORKER_FLUSH_THRESHOLD_ROWS = 600
_MAX_COMMITTED_ID_CACHE = 25_000_000
_PROGRESS_LOG_PARTITION_INTERVAL = 10
_PROGRESS_LOG_ROW_INTERVAL = 50_000
_MAX_ACTIVE_RUNTIMES = 4
_COOLDOWN_DEFERRED_ERROR = "bcbs_mi_cooldown_deferred"
_MAX_CONSECUTIVE_EXCLUDED_PAGES = 10
_MAX_PARTITION_TRANSIENT_RETRIES = 4
_EMPTY_RETRY_FALLBACK_COUNTS_BY_ATTEMPT = {2: 25, 3: 10, 4: 10}
_PHASE_START_DELAY_SECONDS: dict[str, float] = {
    "Organization": 0.0,
    "OrganizationAffiliation": 0.5,
    "PractitionerRole": 1.0,
}


def _empty_suspect_timeout_ms(offset: int) -> int:
    """Allow expected deep-offset empty latencies (5-8s at 5M+) while rejecting gateway timeouts."""
    return _DEEP_OFFSET_SUSPECT_TIMEOUT_MS if offset >= _DEEP_OFFSET_THRESHOLD else _SUSPECT_TIMEOUT_MS


_resource_key_digest = bcbs_mi_plan.resource_key_digest


@dataclass
class _SharedCooldownGate:
    """Coordinate quorum-gated shared throttle pauses and single-probe recovery across BCBSM workers."""

    has_prior_success: bool = False
    is_recovering: bool = False
    cooldown_until: float = 0.0
    throttle_generation: int = 0
    probe_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    transient_timestamps: deque[float] = field(default_factory=deque)

    def record_success(self, *, is_data_page: bool = True, expected_generation: int | None = None) -> None:
        """Clear throttle recovery unless a newer throttle fired while probing."""
        if is_data_page:
            self.has_prior_success = True
        if expected_generation is not None and self.throttle_generation != expected_generation:
            return
        self.is_recovering = False
        self.cooldown_until = 0.0
        self.transient_timestamps.clear()

    def record_throttle(self, delay_seconds: float) -> None:
        """Activate shared single-probe cooldown across workers sharing this run."""
        self.throttle_generation += 1
        self.is_recovering = True
        self.transient_timestamps.clear()
        if delay_seconds > 0:
            self.cooldown_until = max(self.cooldown_until, time.monotonic() + delay_seconds)

    def has_transient_quorum(self, now: float) -> bool:
        """Trip global cooldown only when multiple workers hit transient errors in a short window."""
        cutoff = now - _COOLDOWN_QUORUM_WINDOW_SECONDS
        while self.transient_timestamps and self.transient_timestamps[0] < cutoff:
            self.transient_timestamps.popleft()
        self.transient_timestamps.append(now)
        if len(self.transient_timestamps) >= _COOLDOWN_QUORUM_COUNT:
            self.transient_timestamps.clear()
            return True
        return False


@dataclass
class _RunRuntime:
    """Run-scoped concurrency semaphore, phase lock, commit lock, throttle gate, network cache, and dedup set."""

    concurrency: int
    semaphore: asyncio.Semaphore = field(init=False)
    resource_phase_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    checkpoint_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    cooldown_gate: _SharedCooldownGate = field(default_factory=_SharedCooldownGate)
    committed_ids: set[int] = field(default_factory=set)
    is_committed_ids_prewarmed: bool = False
    network_ids_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    network_catalog: bcbs_mi_plan.NetworkCatalog | None = None
    discovered_network_raw_ids: list[str] | None = None

    def __post_init__(self) -> None:
        self.semaphore = asyncio.Semaphore(self.concurrency)


_RUNTIMES_BY_KEY: dict[tuple[int, str, str], _RunRuntime] = {}


def _run_runtime(request: BcbsMiPartitionRequest) -> _RunRuntime:
    loop_id = id(asyncio.get_running_loop())
    root_run_id = getattr(request.checkpoint_context, "acquisition_root_run_id", None) or request.run_id or "default"
    key = (loop_id, str(request.source_record.get("source_id") or bcbs_mi.SOURCE_ID), str(root_run_id))
    runtime = _RUNTIMES_BY_KEY.get(key)
    desired_concurrency = bcbs_mi.partition_concurrency()
    if runtime is None or runtime.concurrency != desired_concurrency:
        if len(_RUNTIMES_BY_KEY) >= _MAX_ACTIVE_RUNTIMES:
            evict_key = next(
                (
                    existing_key
                    for existing_key, existing_runtime in _RUNTIMES_BY_KEY.items()
                    if not existing_runtime.resource_phase_lock.locked()
                ),
                None,
            )
            if evict_key is not None:
                _RUNTIMES_BY_KEY.pop(evict_key, None)
        runtime = _RunRuntime(concurrency=desired_concurrency)
        _RUNTIMES_BY_KEY[key] = runtime
    return runtime


def clear_runtimes() -> None:
    """Clear run-scoped caches (used after run completion and in tests)."""
    _RUNTIMES_BY_KEY.clear()


def network_catalog_summary(source_id: str, run_id: str | None) -> dict[str, int] | None:
    """Return discovered network catalog counts for an active run before runtime release."""
    target_source = str(source_id or bcbs_mi.SOURCE_ID)
    for key, runtime in _RUNTIMES_BY_KEY.items():
        if key[1] == target_source and (run_id is None or key[2] == str(run_id)):
            if runtime.network_catalog is not None:
                return runtime.network_catalog.summary()
    return None


def release_runtime(source_id: str, run_id: str | None) -> None:
    """Drop committed-ID dedup memory for one completed run."""
    target_source = str(source_id or bcbs_mi.SOURCE_ID)
    for key in [k for k in _RUNTIMES_BY_KEY if k[1] == target_source and (run_id is None or k[2] == str(run_id))]:
        _RUNTIMES_BY_KEY.pop(key, None)


@dataclass(frozen=True)
class BcbsMiPartitionRequest:
    """Immutable call parameters for partitioned BCBSM acquisition."""

    source_record: dict[str, Any]
    resource_type: str
    model: Any
    checkpoint_context: Any
    checkpoint_start_url: str
    resume_state: Any
    page_count: int
    timeout: int
    deadline_at: float | None
    run_id: str | None
    row_batch_handler: Any
    row_batch_size: int = _MAX_COMMIT_BATCH_ROWS
    retain_rows: bool = False
    cancel_ctx: Any = None
    cancel_task: Any = None
    timing_progress_callback: Any = None


@dataclass(frozen=True)
class _PageFetchOutcome:
    status_code: int | None
    bundle: dict[str, Any] | None
    error: str | None
    elapsed_ms: int
    is_deadline: bool = False
    retry_not_before: str | None = None
    diagnostic_by_field: dict[str, Any] | None = None


_CompactV2FastPath = bcbs_mi_plan.CompactV2FastPath
_PreparedCompactChunk = bcbs_mi_plan.PreparedCompactChunk
_prepare_compact_v2_chunks = bcbs_mi_plan.prepare_compact_v2_chunks


@dataclass
class _PartitionCursor:
    """In-memory cursor for one BCBSM offset or network-offset partition."""

    part: dict[str, Any]
    offset: int
    pages: int
    rows: int
    jwt_next_url: str | None = None
    jwt_minted_at: float = 0.0
    jwt_page_count: int | None = None
    buffered_by_model: dict[type, list[dict[str, Any]]] = field(default_factory=dict)
    buffered_primary_count: int = 0
    buffered_total_count: int = 0
    added_pages: int = 0
    added_primary_rows: int = 0

    @classmethod
    def from_part(cls, part: dict[str, Any]) -> _PartitionCursor:
        """Create an in-memory cursor from a persisted partition entry."""
        return cls(
            part=part,
            offset=int(part["o"]),
            pages=int(part["p"]),
            rows=int(part["r"]),
        )

    def clear_buffers(self) -> None:
        """Reset uncommitted row buffers and delta counters after queueing a flush."""
        self.buffered_by_model.clear()
        self.buffered_primary_count = 0
        self.buffered_total_count = 0
        self.added_pages = 0
        self.added_primary_rows = 0


@dataclass
class _PendingFlush:
    part: dict[str, Any]
    new_offset: int
    new_pages: int
    new_rows: int
    added_pages: int
    added_primary_rows: int
    mark_complete: bool
    rows_by_model: dict[type, list[dict[str, Any]]]
    total_row_count: int
    outcome_future: asyncio.Future[None]
    prepared_chunks: list[_PreparedCompactChunk] | None = None
    committed_digests: list[int] | None = None


@dataclass
class _VerifiedPage:
    primary: list[dict[str, Any]] = field(default_factory=list)
    included: list[dict[str, Any]] = field(default_factory=list)
    resolved_next: str | None = None
    page_url: str = ""
    requested_page_count: int = 1
    raw_primary_count: int = 0
    is_verified_end: bool = False
    failure: _PageFetchOutcome | None = None


@dataclass(frozen=True)
class _PrefetchedPage:
    url: str
    requested_page_count: int
    task: asyncio.Task[_PageFetchOutcome]


validate_partition_plan = bcbs_mi.validate_partition_plan
_build_offset_partitions = bcbs_mi.build_offset_partitions


async def _is_stopped_during_sleep(stop_event: asyncio.Event, delay_seconds: float) -> bool:
    if stop_event.is_set():
        return True
    if delay_seconds <= 0:
        return stop_event.is_set()
    try:
        await asyncio.wait_for(stop_event.wait(), timeout=delay_seconds)
        return True
    except TimeoutError:
        return stop_event.is_set()


class BcbsMiPartitionRunner:
    """Coordinate parallel BCBSM workers, false-empty verification, and off-lock compact-v2 commits."""

    def __init__(self, directory: Any, request: BcbsMiPartitionRequest) -> None:
        self.directory = directory
        self.request = request
        self.runtime = _run_runtime(request)
        self.started_at = time.monotonic()
        self.page_count_cap = directory._source_resource_page_count(
            request.source_record, request.resource_type, bcbs_mi.PAGE_COUNT
        )
        self.effective_page_count = min(request.page_count, self.page_count_cap, bcbs_mi.PAGE_COUNT)
        self.commit_batch_rows = max(
            _MAX_COMMIT_BATCH_ROWS if request.row_batch_size is None else request.row_batch_size,
            _WORKER_FLUSH_THRESHOLD_ROWS,
        )
        self.commit_batch_rows = min(self.commit_batch_rows, _MAX_COMMIT_BATCH_ROWS)
        self.request_timeout = max(request.timeout, bcbs_mi.REQUEST_TIMEOUT_SECONDS)
        self.fast_path = bcbs_mi_plan.detect_compact_v2_fast_path(directory, request)
        self.plan_by_field: dict[str, Any] = {}
        self.active_queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
        self.pending_flushes: deque[_PendingFlush] = deque()
        self.checkpoint_lock = self.runtime.checkpoint_lock
        self.stop_event = asyncio.Event()
        if request.resume_state is not None and request.resume_state.rows_processed > 0:
            self.runtime.cooldown_gate.has_prior_success = True
        self.retained_rows: list[dict[str, Any]] = []
        self.source_fetch_elapsed_ms = 0
        self.checkpoint_persist_elapsed_seconds = 0.0
        self.stream_write_elapsed_seconds = 0.0
        self.primary_rows_written = 0
        self.included_rows_written = 0
        self.attempt_pages = 0
        self.attempt_rows = 0
        self.completed_partitions = 0
        self.total_partitions = 0
        self.next_row_log = _PROGRESS_LOG_ROW_INTERVAL
        self.fatal_error: str | None = None
        self.fatal_diagnostic_by_field: dict[str, Any] | None = None
        self.is_deadline_reached = False
        self.retry_not_before: str | None = None
        self.retry_counts_by_part_id: dict[str, int] = {}

    def _plan_totals(self) -> tuple[int, int]:
        partitions = self.plan_by_field.get("partitions") or []
        return sum(int(part["p"]) for part in partitions), sum(int(part["r"]) for part in partitions)

    def _report_timing(self) -> None:
        callback = self.request.timing_progress_callback
        if callback is None:
            return
        total_pages, total_rows = self._plan_totals()
        callback(
            {
                "fetch_mode": "checkpointed_paged",
                "pages_fetched": total_pages,
                "rows_fetched": total_rows,
                "rows_written": self.primary_rows_written,
                "included_rows_written": self.included_rows_written,
                "attempt_pages_fetched": self.attempt_pages,
                "attempt_rows_fetched": self.attempt_rows,
                "attempt_rows_written": self.primary_rows_written,
                "partitions_completed": self.completed_partitions,
                "partitions_total": self.total_partitions,
                "source_fetch_elapsed_ms": self.source_fetch_elapsed_ms,
                "stream_write_elapsed_seconds": self.stream_write_elapsed_seconds,
                "checkpoint_persist_elapsed_seconds": self.checkpoint_persist_elapsed_seconds,
                "elapsed_seconds": max(0.0, time.monotonic() - self.started_at),
            }
        )

    def _build_outcome(self, *, is_complete: bool) -> ResourceFetchResult:
        total_pages, total_rows = (
            self._plan_totals()
            if self.plan_by_field
            else (
                self.request.resume_state.pages_processed if self.request.resume_state else 0,
                self.request.resume_state.rows_processed if self.request.resume_state else 0,
            )
        )
        return ResourceFetchResult(
            model=self.request.model,
            rows=self.retained_rows if self.request.retain_rows else [],
            rows_fetched=total_rows,
            rows_written=self.primary_rows_written,
            pages_fetched=total_pages,
            complete=is_complete,
            row_limit_reached=False,
            page_limit_reached=False,
            hard_page_limit_reached=False,
            next_url_remaining=not is_complete,
            error=self.fatal_error,
            deadline_reached=self.is_deadline_reached,
            retry_not_before=self.retry_not_before,
            fetch_mode="checkpointed_paged",
            fetch_diagnostic=self.fatal_diagnostic_by_field,
            source_fetch_elapsed_ms=self.source_fetch_elapsed_ms,
            stream_write_elapsed_seconds=self.stream_write_elapsed_seconds,
            checkpoint_persist_elapsed_seconds=self.checkpoint_persist_elapsed_seconds,
        )

    async def _persist_checkpoint(self, next_url: str | None) -> None:
        total_pages, total_rows = self._plan_totals()
        await self.directory._save_pagination_checkpoint(
            self.request.checkpoint_context,
            self.request.resource_type,
            next_url=next_url,
            pages_processed=total_pages,
            rows_processed=total_rows,
            recent_url_hashes=[],
            completeness={bcbs_mi.PARTITION_PLAN_KEY: self.plan_by_field},
        )

    async def _wait_for_cooldown(self) -> tuple[bool, bool, str | None]:
        gate = self.runtime.cooldown_gate
        while True:
            if self.stop_event.is_set():
                return False, True, None
            if self.request.cancel_ctx is not None:
                await self.directory._raise_if_resource_import_cancelled(
                    self.request.cancel_ctx, self.request.cancel_task
                )
            remaining = gate.cooldown_until - time.monotonic()
            if remaining <= 0:
                return False, False, None
            if self.request.deadline_at is not None and time.monotonic() + remaining >= self.request.deadline_at:
                rnb = self.directory._retry_not_before_timestamp(datetime.datetime.now(datetime.UTC), remaining)
                return True, False, rnb
            sleep_slice = min(remaining, 1.0) if self.request.cancel_ctx is not None else remaining
            if await _is_stopped_during_sleep(self.stop_event, sleep_slice):
                return False, True, None

    async def _fetch_once(
        self, url: str, cursor_key: str, *, is_probe: bool = False
    ) -> tuple[int | None, dict[str, Any] | None, str | None, int, bool]:
        remaining = self.request.deadline_at - time.monotonic() if self.request.deadline_at is not None else None
        if remaining is not None and remaining <= 0:
            return None, None, None, 0, True
        gate = self.runtime.cooldown_gate
        cursor_token = source_proxy.PARTITION_CURSOR_KEY.set(cursor_key)
        try:
            async with asyncio.timeout(remaining) as page_deadline:
                async with self.runtime.semaphore:
                    if not is_probe and (gate.cooldown_until > time.monotonic() or gate.is_recovering):
                        return None, None, _COOLDOWN_DEFERRED_ERROR, 0, False
                    status_code, bundle, error, elapsed_ms = await self.directory._fetch_source_json(
                        self.request.source_record,
                        url,
                        timeout=self.request_timeout,
                    )
                    return status_code, bundle, error, max(0, int(elapsed_ms or 0)), False
        except TimeoutError:
            if self.request.deadline_at is not None and page_deadline.expired():
                return None, None, None, 0, True
            raise
        finally:
            source_proxy.PARTITION_CURSOR_KEY.reset(cursor_token)

    def _is_hard_throttle(self, status_code: int | None, *, is_data_page: bool) -> bool:
        gate = self.runtime.cooldown_gate
        return status_code == 429 or (status_code == 403 and is_data_page and gate.has_prior_success)

    def _is_retryable(self, status_code: int | None, error: str | None, *, is_data_page: bool) -> bool:
        return (
            self._is_hard_throttle(status_code, is_data_page=is_data_page)
            or status_code in {500, 502, 503, 504}
            or self.directory._is_transient_source_fetch_failure(status_code, error)
        )

    def _deadline_outcome_for_delay(self, delay: float, total_elapsed_ms: int) -> _PageFetchOutcome | None:
        if self.request.deadline_at is None or time.monotonic() + delay < self.request.deadline_at:
            return None
        rnb = self.directory._retry_not_before_timestamp(datetime.datetime.now(datetime.UTC), delay)
        return _PageFetchOutcome(None, None, None, total_elapsed_ms, is_deadline=True, retry_not_before=rnb)

    async def _run_recovery_probe(
        self,
        url: str,
        attempt_cursor_key: str,
        attempt: int,
        total_elapsed_ms: int,
        *,
        is_data_page: bool,
    ) -> tuple[_PageFetchOutcome | None, int, bool]:
        """Run a serialized single-probe fetch during shared throttle recovery."""
        gate = self.runtime.cooldown_gate
        async with gate.probe_lock:
            if self.stop_event.is_set():
                return _PageFetchOutcome(None, None, "bcbs_mi_scan_stopped", total_elapsed_ms), total_elapsed_ms, False
            if gate.cooldown_until > time.monotonic() or not gate.is_recovering:
                return None, total_elapsed_ms, False
            probe_gen = gate.throttle_generation
            status_code, bundle, error, elapsed_ms, is_probe_deadline = await self._fetch_once(
                url, attempt_cursor_key, is_probe=True
            )
            total_elapsed_ms += elapsed_ms
            if is_probe_deadline:
                return _PageFetchOutcome(None, None, None, total_elapsed_ms, is_deadline=True), total_elapsed_ms, True
            if status_code == 200 and not error and isinstance(bundle, dict):
                gate.record_success(is_data_page=is_data_page, expected_generation=probe_gen)
                return _PageFetchOutcome(status_code, bundle, None, total_elapsed_ms), total_elapsed_ms, True
            if self._is_retryable(status_code, error, is_data_page=is_data_page) and attempt < len(
                _TRANSIENT_COOLDOWN_DELAYS
            ):
                delay = self._schedule_throttle(status_code, bundle, error, attempt, reason="throttle probe failed")
                return self._deadline_outcome_for_delay(delay, total_elapsed_ms), total_elapsed_ms, True
            terminal = self._terminal_outcome(url, status_code, bundle, error, attempt, total_elapsed_ms)
            return terminal, total_elapsed_ms, True

    def _schedule_throttle(
        self,
        status_code: int | None,
        bundle: dict[str, Any] | None,
        error: str | None,
        attempt: int,
        *,
        reason: str = "transient throttle",
    ) -> float:
        retry_after = self.directory._source_retry_after_seconds(bundle, max_delay_seconds=600.0)
        delay = retry_after if retry_after is not None and retry_after > 0 else _TRANSIENT_COOLDOWN_DELAYS[attempt]
        self.runtime.cooldown_gate.record_throttle(delay)
        _LOGGER.warning(
            "BCBSM %s: resource=%s status=%s error=%s attempt=%s/%s cooldown=%.1fs",
            reason,
            self.request.resource_type,
            status_code,
            error,
            attempt + 1,
            len(_TRANSIENT_COOLDOWN_DELAYS),
            delay,
        )
        return delay

    async def _apply_retryable_backoff(
        self,
        status_code: int | None,
        bundle: dict[str, Any] | None,
        error: str | None,
        attempt: int,
        total_elapsed_ms: int,
        *,
        is_data_page: bool,
    ) -> _PageFetchOutcome | None:
        """Use global cooldown on 429/403 or transient quorum; otherwise retry locally with brief backoff."""
        gate = self.runtime.cooldown_gate
        is_global = self._is_hard_throttle(status_code, is_data_page=is_data_page) or gate.has_transient_quorum(
            time.monotonic()
        )
        if is_global:
            delay = self._schedule_throttle(status_code, bundle, error, attempt)
            return self._deadline_outcome_for_delay(delay, total_elapsed_ms)
        local_delay = _LOCAL_TRANSIENT_RETRY_DELAYS[min(attempt, len(_LOCAL_TRANSIENT_RETRY_DELAYS) - 1)]
        deadline_outcome = self._deadline_outcome_for_delay(local_delay, total_elapsed_ms)
        if deadline_outcome is not None:
            return deadline_outcome
        if await _is_stopped_during_sleep(self.stop_event, local_delay):
            return _PageFetchOutcome(None, None, "bcbs_mi_scan_stopped", total_elapsed_ms)
        return None

    async def _fetch_url(
        self,
        url: str,
        *,
        cursor_key: str,
        is_data_page: bool = True,
    ) -> _PageFetchOutcome:
        """Fetch one BCBSM URL with quorum-gated cooldown so isolated 503s rotate locally without freezing siblings."""
        total_elapsed_ms = 0
        gate = self.runtime.cooldown_gate
        attempt = 0
        while attempt <= len(_TRANSIENT_COOLDOWN_DELAYS):
            if self.request.cancel_ctx is not None:
                await self.directory._raise_if_resource_import_cancelled(
                    self.request.cancel_ctx, self.request.cancel_task
                )
            if self.request.deadline_at is not None and time.monotonic() >= self.request.deadline_at:
                return _PageFetchOutcome(None, None, None, total_elapsed_ms, is_deadline=True)
            is_deadline, is_stopped, wait_rnb = await self._wait_for_cooldown()
            if is_deadline or is_stopped:
                stop_error = None if is_deadline else "bcbs_mi_scan_stopped"
                return _PageFetchOutcome(None, None, stop_error, total_elapsed_ms, is_deadline, wait_rnb)
            attempt_cursor_key = cursor_key if attempt == 0 else f"{cursor_key}:t{attempt}"
            if gate.is_recovering:
                probe_outcome, total_elapsed_ms, did_probe = await self._run_recovery_probe(
                    url, attempt_cursor_key, attempt, total_elapsed_ms, is_data_page=is_data_page
                )
                if probe_outcome is not None:
                    return probe_outcome
                attempt += int(did_probe)
                continue
            status_code, bundle, error, elapsed_ms, is_req_deadline = await self._fetch_once(url, attempt_cursor_key)
            total_elapsed_ms += elapsed_ms
            if is_req_deadline:
                return _PageFetchOutcome(None, None, None, total_elapsed_ms, is_deadline=True)
            if error == _COOLDOWN_DEFERRED_ERROR:
                continue
            if status_code == 200 and not error and isinstance(bundle, dict):
                if is_data_page:
                    gate.has_prior_success = True
                return _PageFetchOutcome(status_code, bundle, None, total_elapsed_ms)
            if not self._is_retryable(status_code, error, is_data_page=is_data_page) or attempt >= len(
                _TRANSIENT_COOLDOWN_DELAYS
            ):
                return self._terminal_outcome(url, status_code, bundle, error, attempt, total_elapsed_ms)
            backoff_outcome = await self._apply_retryable_backoff(
                status_code, bundle, error, attempt, total_elapsed_ms, is_data_page=is_data_page
            )
            if backoff_outcome is not None:
                return backoff_outcome
            attempt += 1
        return _PageFetchOutcome(None, None, "bcbs_mi_transient_exhausted", total_elapsed_ms)

    def _terminal_outcome(
        self,
        url: str,
        status_code: int | None,
        bundle: dict[str, Any] | None,
        error: str | None,
        attempt: int,
        total_elapsed_ms: int,
    ) -> _PageFetchOutcome:
        diagnostic_by_field = self.directory._terminal_source_fetch_diagnostic(self.request.source_record, url) or {
            "status": status_code,
            "response_class": self.directory._source_fetch_response_class(status_code, error),
        }
        retry_not_before = self.directory._transient_source_retry_not_before(
            status_code,
            bundle,
            error,
            retry_count=attempt,
            max_delay_seconds=None,
            fallback_seconds=self.directory.SOURCE_TRANSIENT_RETRY_FALLBACK_SECONDS,
        )
        return _PageFetchOutcome(
            status_code, bundle, error, total_elapsed_ms, False, retry_not_before, diagnostic_by_field
        )

    def _extract_hs_entries(self, bundle: dict[str, Any]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        entries = self.directory._bundle_entries(bundle)
        primary_entries: list[dict[str, Any]] = []
        included_entries: list[dict[str, Any]] = []
        for entry in entries:
            if not bcbs_mi.is_healthsparq_entry(entry):
                continue
            resource = entry["resource"]
            if resource.get("resourceType") == self.request.resource_type:
                primary_entries.append(entry)
            else:
                included_entries.append(entry)
        return primary_entries, included_entries

    async def _probe_offset_populated(
        self,
        *,
        offset: int,
        network_raw_id: str | None,
        cursor_prefix: str,
        strict_empty: bool = False,
    ) -> tuple[bool | None, _PageFetchOutcome | None]:
        """Confirm whether at least one HealthSparq row exists at offset, guarding false-empty 200s."""
        url = bcbs_mi.build_partition_url(
            self.request.resource_type,
            offset=offset,
            page_count=1,
            network_raw_id=network_raw_id,
            include_related=False,
        )
        confirmed_empties = 0
        required_empties = 2 if offset >= _DEEP_OFFSET_THRESHOLD else 1
        suspect_ms = _empty_suspect_timeout_ms(offset)
        for attempt in range(3):
            outcome = await self._fetch_url(url, cursor_key=f"{cursor_prefix}:p{offset}:a{attempt}", is_data_page=False)
            self.source_fetch_elapsed_ms += outcome.elapsed_ms
            if outcome.is_deadline or outcome.status_code != 200 or outcome.error or outcome.bundle is None:
                return None, outcome
            primary, _included = self._extract_hs_entries(outcome.bundle)
            if primary:
                return True, None
            confirmed_empties = confirmed_empties + 1 if outcome.elapsed_ms < suspect_ms else 0
            if confirmed_empties >= required_empties:
                return False, None
            if attempt < 2 and await _is_stopped_during_sleep(self.stop_event, _FALSE_EMPTY_RETRY_DELAYS[attempt]):
                return None, _PageFetchOutcome(None, None, "bcbs_mi_scan_stopped", 0)
        if strict_empty:
            return None, _PageFetchOutcome(None, None, "bcbs_mi_probe_empty_inconclusive", 0)
        return False, None

    async def _discover_networks(
        self,
    ) -> tuple[list[dict[str, Any]] | None, list[str] | None, _PageFetchOutcome | None]:
        """Discover all MI + BCBSA network Organizations (compat wrapper over plan module)."""
        catalog, failure = await bcbs_mi_plan.discover_all_networks(self)
        if failure is not None or catalog is None:
            return None, None, failure
        return [entry for entry, _url in catalog.all_entries], list(catalog.all_raw_ids), None

    def _dedup_rows_by_model(
        self, rows_by_model: dict[type, list[dict[str, Any]]]
    ) -> tuple[dict[type, list[dict[str, Any]]], list[int]]:
        deduped_by_model: dict[type, list[dict[str, Any]]] = {}
        committed_digests: list[int] = []
        committed_cache = self.runtime.committed_ids
        for model, raw_rows in rows_by_model.items():
            if not raw_rows:
                continue
            resource_type_name = self.directory.RESOURCE_TYPES_BY_MODEL.get(model, "")
            deduped_rows: list[dict[str, Any]] = []
            seen_batch_digests: set[int] = set()
            for resource_row in raw_rows:
                rid = resource_row.get("resource_id")
                if not isinstance(rid, str) or not rid:
                    continue
                digest = _resource_key_digest(resource_type_name, rid)
                if digest in seen_batch_digests or digest in committed_cache:
                    continue
                seen_batch_digests.add(digest)
                deduped_rows.append(resource_row)
                committed_digests.append(digest)
            if deduped_rows:
                deduped_by_model[model] = deduped_rows
        return deduped_by_model, committed_digests

    async def _write_models(self, rows_by_model: dict[type, list[dict[str, Any]]]) -> list[int]:
        deduped_by_model, committed_digests = self._dedup_rows_by_model(rows_by_model)
        for model, deduped_rows in deduped_by_model.items():
            if self.request.retain_rows and model is self.request.model:
                self.retained_rows.extend(deduped_rows)
            if self.request.row_batch_handler:
                wr_started = time.monotonic()
                try:
                    written = await self.request.row_batch_handler(model, deduped_rows)
                    written_int = int(written or 0)
                    if model is self.request.model:
                        self.primary_rows_written += written_int
                    else:
                        self.included_rows_written += written_int
                finally:
                    self.stream_write_elapsed_seconds += max(0.0, time.monotonic() - wr_started)
        return committed_digests

    async def _write_prepared_chunks(self, chunks: list[_PreparedCompactChunk]) -> int:
        from process.provider_directory_bulk_prepare import persist_prepared_rows

        assert self.fast_path is not None
        total_written = 0
        wr_started = time.monotonic()
        try:
            for chunk in chunks:
                await persist_prepared_rows(
                    self.directory,
                    chunk.rows,
                    dataset_id=self.fast_path.dataset_id,
                    resource_hash_contract=self.fast_path.resource_hash_contract,
                    semantic_projection_as_of=self.fast_path.semantic_projection_as_of,
                    prepared_v2=chunk.prepared_v2,
                    built_proof=chunk.built_proof,
                )
                count = len(chunk.rows)
                total_written += count
                if chunk.model is self.request.model:
                    self.primary_rows_written += count
                else:
                    self.included_rows_written += count
        finally:
            self.stream_write_elapsed_seconds += max(0.0, time.monotonic() - wr_started)
        return total_written

    def _record_committed_digests(self, committed_digests: list[int]) -> None:
        cache = self.runtime.committed_ids
        for digest in committed_digests:
            if len(cache) >= _MAX_COMMITTED_ID_CACHE:
                break
            cache.add(digest)

    async def _prepare_plan(self) -> ResourceFetchResult | None:
        resume = self.request.resume_state
        completeness = dict(resume.completeness) if resume and resume.completeness else {}
        saved_plan = completeness.get(bcbs_mi.PARTITION_PLAN_KEY)
        if saved_plan is not None and bcbs_mi_plan.has_oversized_network_union(saved_plan):
            _LOGGER.info(
                "BCBSM %s saved plan exceeds %s-network union bound; rebuilding bounded groups",
                self.request.resource_type,
                bcbs_mi.NETWORK_UNION_CHUNK_SIZE,
            )
            saved_plan = None
        if saved_plan is not None:
            validated = validate_partition_plan(saved_plan, self.request.resource_type, self.page_count_cap)
            self.plan_by_field = copy.deepcopy(validated)
            if all(part["s"] == "c" for part in self.plan_by_field["partitions"]):
                return self._build_outcome(is_complete=True)
            return None
        seed_rows: list[dict[str, Any]] = []
        if self.request.resource_type == "Organization":
            plan, seed_rows, failure = await bcbs_mi_plan.initialize_organization_plan(self)
        elif self.request.resource_type == "OrganizationAffiliation":
            plan, failure = await bcbs_mi_plan.initialize_affiliation_plan(self)
        else:
            plan, failure = await bcbs_mi_plan.initialize_practitioner_role_plan(self)
        if failure is not None or plan is None:
            if failure is not None and failure.is_deadline:
                self.is_deadline_reached = True
                self.retry_not_before = failure.retry_not_before
            elif failure is not None:
                self.fatal_error = failure.error or f"http_{failure.status_code}"
                self.fatal_diagnostic_by_field = failure.diagnostic_by_field
                self.retry_not_before = failure.retry_not_before
            else:
                self.fatal_error = "bcbs_mi_plan_initialization_failed"
            return self._build_outcome(is_complete=False)
        self.plan_by_field = plan
        cp_started = time.monotonic()
        committed_digests: list[int] = []
        async with (
            self.checkpoint_lock,
            self.directory.source_checkpoint_transaction(self.directory.db, schema=self.directory._schema()),
        ):
            if seed_rows:
                committed_digests = await self._write_models({self.request.model: seed_rows})
            await self._persist_checkpoint(self.request.checkpoint_start_url)
        self._record_committed_digests(committed_digests)
        self.checkpoint_persist_elapsed_seconds += max(0.0, time.monotonic() - cp_started)
        return None

    def _is_committed_raw_resource(self, raw_resource: dict[str, Any]) -> bool:
        raw_rt = raw_resource.get("resourceType")
        raw_id = raw_resource.get("id")
        if not isinstance(raw_rt, str) or not isinstance(raw_id, str):
            return False
        return _resource_key_digest(raw_rt, bcbs_mi.normalize_id(raw_id)) in self.runtime.committed_ids

    def _parse_and_buffer(
        self,
        cursor: _PartitionCursor,
        primary_entries: list[dict[str, Any]],
        included_entries: list[dict[str, Any]],
        page_url: str,
    ) -> int:
        source_id = self.request.source_record["source_id"]
        primary_parsed = 0
        for entry in primary_entries:
            raw_res = entry["resource"]
            if not self.request.retain_rows and self._is_committed_raw_resource(raw_res):
                primary_parsed += 1
                continue
            parsed = self.directory.parse_fhir_resource(
                source_id,
                raw_res,
                resource_url=self.directory._clean_text(entry.get("fullUrl")),
                acquisition=self.directory._rest_bundle_acquisition(entry, page_url, self.request.source_record),
                run_id=self.request.run_id,
                normalize_location_contacts=False,
            )
            if parsed is not None and parsed[0] is self.request.model:
                cursor.buffered_by_model.setdefault(parsed[0], []).append(parsed[1])
                cursor.buffered_primary_count += 1
                cursor.buffered_total_count += 1
                primary_parsed += 1
        for entry in included_entries:
            raw_res = entry["resource"]
            if self._is_committed_raw_resource(raw_res):
                continue
            parsed = self.directory.parse_fhir_resource(
                source_id,
                raw_res,
                resource_url=self.directory._clean_text(entry.get("fullUrl")),
                acquisition=self.directory._rest_bundle_acquisition(entry, page_url, self.request.source_record),
                run_id=self.request.run_id,
                normalize_location_contacts=False,
            )
            if parsed is not None:
                cursor.buffered_by_model.setdefault(parsed[0], []).append(parsed[1])
                cursor.buffered_total_count += 1
        return primary_parsed

    def _select_coalesced_flushes_locked(self) -> list[_PendingFlush]:
        selected_flushes: list[_PendingFlush] = []
        deferred_flushes: list[_PendingFlush] = []
        selected_part_ids: set[str] = set()
        selected_rows = 0
        while self.pending_flushes:
            pending = self.pending_flushes.popleft()
            if pending.outcome_future.done():
                continue
            part_id = pending.part["id"]
            if part_id in selected_part_ids:
                deferred_flushes.append(pending)
                continue
            if selected_flushes and selected_rows + pending.total_row_count > self.commit_batch_rows:
                deferred_flushes.append(pending)
                continue
            selected_flushes.append(pending)
            selected_part_ids.add(part_id)
            selected_rows += pending.total_row_count
        for pending in reversed(deferred_flushes):
            self.pending_flushes.appendleft(pending)
        return selected_flushes

    def _apply_flush_metadata(self, group: list[_PendingFlush]) -> int:
        completed_delta = 0
        for pending_flush in group:
            is_already_complete = pending_flush.part["s"] == "c"
            pending_flush.part["o"] = pending_flush.new_offset
            pending_flush.part["p"] = pending_flush.new_pages
            pending_flush.part["r"] = pending_flush.new_rows
            if pending_flush.mark_complete:
                pending_flush.part["s"] = "c"
                if not is_already_complete:
                    completed_delta += 1
        return completed_delta

    async def _write_group_rows(self, group: list[_PendingFlush], *, has_prepared: bool) -> tuple[list[int], int]:
        if has_prepared:
            all_chunks = [chunk for pending_flush in group for chunk in (pending_flush.prepared_chunks or ())]
            fast_written = await self._write_prepared_chunks(all_chunks) if all_chunks else 0
            digests = [digest for pending_flush in group for digest in (pending_flush.committed_digests or ())]
            return digests, fast_written
        combined_by_model: dict[type, list[dict[str, Any]]] = {}
        for pending_flush in group:
            for model, model_rows in pending_flush.rows_by_model.items():
                combined_by_model.setdefault(model, []).extend(model_rows)
        return await self._write_models(combined_by_model), 0

    async def _write_coalesced_group(self, group: list[_PendingFlush]) -> int:
        snapshots = [(pending_flush.part, copy.deepcopy(pending_flush.part)) for pending_flush in group]
        has_prepared = self.fast_path is not None and all(
            pending_flush.prepared_chunks is not None for pending_flush in group
        )
        cp_started = time.monotonic()
        completed_delta = 0
        committed_digests: list[int] = []
        fast_written = 0
        try:
            async with self.directory.source_checkpoint_transaction(self.directory.db, schema=self.directory._schema()):
                committed_digests, fast_written = await self._write_group_rows(group, has_prepared=has_prepared)
                completed_delta = self._apply_flush_metadata(group)
                await self._persist_checkpoint(self.request.checkpoint_start_url)
        except BaseException:
            for part, snap in snapshots:
                part.clear()
                part.update(snap)
            raise
        self._record_committed_digests(committed_digests)
        self.checkpoint_persist_elapsed_seconds += max(0.0, time.monotonic() - cp_started)
        self.attempt_pages += sum(pending_flush.added_pages for pending_flush in group)
        self.attempt_rows += sum(pending_flush.added_primary_rows for pending_flush in group)
        self.completed_partitions += completed_delta
        self._maybe_log_progress(completed_delta > 0)
        self._report_timing()
        return fast_written

    def _maybe_log_progress(self, completed_any: bool) -> None:
        total_pages, total_rows = self._plan_totals()
        is_part_milestone = (
            completed_any
            and self.completed_partitions > 0
            and (
                self.completed_partitions % _PROGRESS_LOG_PARTITION_INTERVAL == 0
                or self.completed_partitions == self.total_partitions
            )
        )
        if not is_part_milestone and total_rows < self.next_row_log:
            return
        elapsed = max(0.001, time.monotonic() - self.started_at)
        _LOGGER.info(
            "BCBSM %s progress: partitions=%s/%s rows=%s pages=%s written=%s included=%s rate=%.0f rows/s",
            self.request.resource_type,
            self.completed_partitions,
            self.total_partitions,
            total_rows,
            total_pages,
            self.primary_rows_written,
            self.included_rows_written,
            self.attempt_rows / elapsed,
        )
        while total_rows >= self.next_row_log:
            self.next_row_log += _PROGRESS_LOG_ROW_INTERVAL

    def _resolve_flush_group(self, group: list[_PendingFlush], error: BaseException | None = None) -> None:
        for pending_flush in group:
            if pending_flush.outcome_future.done():
                continue
            if error is not None:
                pending_flush.outcome_future.set_exception(error)
            else:
                pending_flush.outcome_future.set_result(None)

    async def _drain_pending_flushes_locked(self, target_pending: _PendingFlush) -> int:
        total_fast_written = 0
        while not target_pending.outcome_future.done():
            group = self._select_coalesced_flushes_locked()
            if not group:
                return total_fast_written
            try:
                total_fast_written += await self._write_coalesced_group(group)
            except BaseException as exc:
                self._resolve_flush_group(group, error=exc)
                return total_fast_written
            self._resolve_flush_group(group)
        return total_fast_written

    async def _flush_cursor(self, cursor: _PartitionCursor, *, mark_complete: bool) -> None:
        if not mark_complete and cursor.buffered_total_count == 0 and cursor.added_pages == 0:
            return
        rows_by_model = {model: list(model_rows) for model, model_rows in cursor.buffered_by_model.items()}
        total_row_count = cursor.buffered_total_count
        added_pages = cursor.added_pages
        added_primary_rows = cursor.added_primary_rows
        new_offset = cursor.offset
        new_pages = cursor.pages
        new_rows = cursor.rows
        cursor.clear_buffers()

        prepared_chunks: list[_PreparedCompactChunk] | None = None
        committed_digests: list[int] | None = None
        if self.fast_path is not None:
            deduped_by_model, committed_digests = self._dedup_rows_by_model(rows_by_model)
            if deduped_by_model:
                prepared_chunks = await asyncio.to_thread(
                    _prepare_compact_v2_chunks, self.directory, self.fast_path, deduped_by_model
                )
            else:
                prepared_chunks = []
            rows_by_model = {}

        pending = _PendingFlush(
            part=cursor.part,
            new_offset=new_offset,
            new_pages=new_pages,
            new_rows=new_rows,
            added_pages=added_pages,
            added_primary_rows=added_primary_rows,
            mark_complete=mark_complete,
            rows_by_model=rows_by_model,
            total_row_count=total_row_count,
            outcome_future=asyncio.get_running_loop().create_future(),
            prepared_chunks=prepared_chunks,
            committed_digests=committed_digests,
        )
        self.pending_flushes.append(pending)
        fast_written = 0
        try:
            async with self.checkpoint_lock:
                fast_written = await self._drain_pending_flushes_locked(pending)
        except BaseException:
            if not pending.outcome_future.done():
                pending.outcome_future.cancel()
            raise
        await pending.outcome_future
        if self.fast_path is not None and fast_written > 0:
            await self.fast_path.partial_progress(self.fast_path.group_key, self.request.resource_type, fast_written)

    def _build_current_url(
        self, cursor: _PartitionCursor, *, should_force_direct: bool = False, page_count_override: int | None = None
    ) -> tuple[str, bool, int]:
        """Return active JWT next URL when fresh, else mint a deterministic offset URL."""
        plan_page_count = int(self.plan_by_field["page_count"])
        if (
            not should_force_direct
            and page_count_override is None
            and cursor.jwt_next_url is not None
            and (time.monotonic() - cursor.jwt_minted_at) < _JWT_REFRESH_AGE_SECONDS
        ):
            return cursor.jwt_next_url, True, (cursor.jwt_page_count or plan_page_count)
        page_count = min(plan_page_count, page_count_override) if page_count_override is not None else plan_page_count
        if cursor.part["en"] is not None:
            page_count = min(page_count, max(1, cursor.part["en"] - cursor.offset))
        url = bcbs_mi.build_partition_url(
            self.request.resource_type,
            offset=cursor.offset,
            page_count=page_count,
            network_raw_id=cursor.part["n"],
            include_related=bool(cursor.part.get("inc", True)),
        )
        return url, False, page_count

    async def _is_lightweight_empty_confirmed(self, cursor: _PartitionCursor) -> bool:
        """Verify a slow empty page with two lightweight no-_include probes at the exact same offset."""
        url = bcbs_mi.build_partition_url(
            self.request.resource_type,
            offset=cursor.offset,
            page_count=1,
            network_raw_id=cursor.part["n"],
            include_related=False,
        )
        for probe_index in range(2):
            outcome = await self._fetch_url(
                url, cursor_key=f"{self.request.resource_type}:{cursor.part['id']}:lw{probe_index}", is_data_page=True
            )
            self.source_fetch_elapsed_ms += outcome.elapsed_ms
            if outcome.is_deadline or outcome.status_code != 200 or outcome.error or outcome.bundle is None:
                return False
            primary, _included = self._extract_hs_entries(outcome.bundle)
            try:
                resolved_next = bcbs_mi.next_link(self.directory, self.request.source_record, url, outcome.bundle)
            except ValueError:
                return False
            if primary or resolved_next is not None or outcome.elapsed_ms >= _empty_suspect_timeout_ms(cursor.offset):
                return False
        return True

    def _empty_retry_page_count(self, empty_retry: int) -> int | None:
        plan_page_count = int(self.plan_by_field["page_count"])
        fallback = _EMPTY_RETRY_FALLBACK_COUNTS_BY_ATTEMPT.get(empty_retry)
        return fallback if fallback is not None and plan_page_count > fallback else None

    def _decode_bundle_page(self, bundle: dict[str, Any], page_url: str, requested_count: int) -> _VerifiedPage | None:
        raw_entries = self.directory._bundle_entries(bundle)
        primary, included = self._extract_hs_entries(bundle)
        raw_primary = sum(
            1
            for entry in raw_entries
            if (entry.get("resource") or {}).get("resourceType") == self.request.resource_type
        )
        try:
            resolved_next = bcbs_mi.next_link(self.directory, self.request.source_record, page_url, bundle)
        except ValueError as exc:
            err = _PageFetchOutcome(None, None, str(exc), 0)
            return _VerifiedPage(page_url=page_url, requested_page_count=requested_count, failure=err)
        if primary:
            return _VerifiedPage(primary, included, resolved_next, page_url, requested_count, raw_primary)
        if raw_entries and resolved_next is not None:
            if resolved_next == page_url:
                err = _PageFetchOutcome(None, None, "bcbs_mi_excluded_page_loop", 0)
                return _VerifiedPage(page_url=page_url, requested_page_count=requested_count, failure=err)
            return _VerifiedPage([], included, resolved_next, page_url, requested_count, raw_primary)
        if raw_primary >= requested_count:
            return _VerifiedPage([], included, None, page_url, requested_count, raw_primary)
        return None

    async def _fetch_page_attempt(
        self,
        cursor: _PartitionCursor,
        *,
        empty_retry: int,
        should_force_direct: bool,
        prefetched: _PrefetchedPage | None,
    ) -> tuple[str, bool, int, _PageFetchOutcome]:
        if prefetched is not None and empty_retry == 0:
            outcome = await prefetched.task
            return prefetched.url, True, prefetched.requested_page_count, outcome
        page_url, is_jwt_url, requested_count = self._build_current_url(
            cursor,
            should_force_direct=should_force_direct,
            page_count_override=self._empty_retry_page_count(empty_retry),
        )
        part_id = cursor.part["id"]
        cursor_key = f"{self.request.resource_type}:{part_id}" + (f":e{empty_retry}" if empty_retry else "")
        outcome = await self._fetch_url(page_url, cursor_key=cursor_key, is_data_page=True)
        return page_url, is_jwt_url, requested_count, outcome

    async def _fetch_verified_page(
        self,
        cursor: _PartitionCursor,
        *,
        prefetched: _PrefetchedPage | None = None,
    ) -> _VerifiedPage:
        """Fetch one page (consuming any in-flight JWT prefetch) and guard against false-empty 200s."""
        part = cursor.part
        is_bounded_window = part["en"] is not None and cursor.offset < part["en"]
        confirmed_fast_empties = 0
        has_suspect_empty = False
        should_force_direct = False
        active_prefetch = prefetched
        try:
            for empty_retry in range(len(_FALSE_EMPTY_RETRY_DELAYS) + 1):
                attempt_prefetch, active_prefetch = active_prefetch, None
                page_url, is_jwt_url, requested_count, outcome = await self._fetch_page_attempt(
                    cursor,
                    empty_retry=empty_retry,
                    should_force_direct=should_force_direct,
                    prefetched=attempt_prefetch,
                )
                self.source_fetch_elapsed_ms += outcome.elapsed_ms
                if outcome.is_deadline or outcome.status_code != 200 or outcome.error or outcome.bundle is None:
                    if is_jwt_url and outcome.status_code in {400, 401, 403} and not outcome.is_deadline:
                        cursor.jwt_next_url, cursor.jwt_page_count, should_force_direct = None, None, True
                        continue
                    return _VerifiedPage(page_url=page_url, requested_page_count=requested_count, failure=outcome)
                decoded = self._decode_bundle_page(outcome.bundle, page_url, requested_count)
                if decoded is not None:
                    return decoded
                cursor.jwt_next_url, cursor.jwt_page_count, should_force_direct = None, None, True
                is_fast_empty = outcome.elapsed_ms < _SUSPECT_TIMEOUT_MS
                confirmed_fast_empties = confirmed_fast_empties + 1 if is_fast_empty else 0
                has_suspect_empty = has_suspect_empty or not is_fast_empty
                if not has_suspect_empty and confirmed_fast_empties >= (3 if is_bounded_window else 2):
                    return _VerifiedPage(page_url=page_url, requested_page_count=requested_count, is_verified_end=True)
                if empty_retry >= len(_FALSE_EMPTY_RETRY_DELAYS):
                    break
                _LOGGER.info(
                    "BCBSM empty HTTP 200 retry: resource=%s part=%s offset=%s ms=%s attempt=%s/%s",
                    self.request.resource_type,
                    part["id"],
                    cursor.offset,
                    outcome.elapsed_ms,
                    empty_retry + 1,
                    len(_FALSE_EMPTY_RETRY_DELAYS),
                )
                if await _is_stopped_during_sleep(self.stop_event, _FALSE_EMPTY_RETRY_DELAYS[empty_retry]):
                    err = _PageFetchOutcome(None, None, "bcbs_mi_scan_stopped", 0)
                    return _VerifiedPage(page_url=page_url, requested_page_count=requested_count, failure=err)
        finally:
            if active_prefetch is not None and not active_prefetch.task.done():
                active_prefetch.task.cancel()
            if active_prefetch is not None:
                await asyncio.gather(active_prefetch.task, return_exceptions=True)
        if await self._is_lightweight_empty_confirmed(cursor):
            return _VerifiedPage(is_verified_end=True)
        return _VerifiedPage(failure=_PageFetchOutcome(None, None, "bcbs_mi_false_empty_exhausted", 0))

    def _is_requeueable_partition_failure(self, part: dict[str, Any], failure: _PageFetchOutcome) -> bool:
        if (
            failure.is_deadline
            or failure.error == "bcbs_mi_scan_stopped"
            or self.retry_counts_by_part_id.get(part["id"], 0) >= _MAX_PARTITION_TRANSIENT_RETRIES
        ):
            return False
        return failure.error in {"bcbs_mi_false_empty_exhausted", "bcbs_mi_transient_exhausted"} or self._is_retryable(
            failure.status_code, failure.error, is_data_page=True
        )

    def _requeue_cooldown_seconds(self, failure: _PageFetchOutcome) -> float:
        cooldown = max(_FALSE_EMPTY_RETRY_DELAYS, default=0.0)
        if not failure.retry_not_before:
            return cooldown
        try:
            boundary = datetime.datetime.fromisoformat(failure.retry_not_before.replace("Z", "+00:00"))
        except ValueError:
            return cooldown
        if boundary.tzinfo is None:
            return cooldown
        rnb_delay = (boundary.astimezone(datetime.UTC) - datetime.datetime.now(datetime.UTC)).total_seconds()
        return max(cooldown, rnb_delay)

    def _handle_partition_failure(self, part: dict[str, Any], offset: int, failure: _PageFetchOutcome) -> None:
        if self._is_requeueable_partition_failure(part, failure):
            cooldown = self._requeue_cooldown_seconds(failure)
            deadline_outcome = self._deadline_outcome_for_delay(cooldown, 0)
            if deadline_outcome is not None:
                self._record_partition_failure(
                    _PageFetchOutcome(
                        None,
                        None,
                        None,
                        0,
                        is_deadline=True,
                        retry_not_before=failure.retry_not_before or deadline_outcome.retry_not_before,
                    ),
                    part_id=part["id"],
                    offset=offset,
                )
                return
            part_id = part["id"]
            attempt = self.retry_counts_by_part_id.get(part_id, 0) + 1
            self.retry_counts_by_part_id[part_id] = attempt
            is_hard_throttle = failure.status_code in {429, 403} or bool(failure.retry_not_before)
            if is_hard_throttle and cooldown > 0:
                self.runtime.cooldown_gate.record_throttle(cooldown)
            _LOGGER.warning(
                "BCBSM partition retry %s/%s: resource=%s part=%s offset=%s error=%s status=%s cooldown=%.1fs",
                attempt,
                _MAX_PARTITION_TRANSIENT_RETRIES,
                self.request.resource_type,
                part_id,
                offset,
                failure.error,
                failure.status_code,
                cooldown if is_hard_throttle else 0.0,
            )
            self.active_queue.put_nowait(part)
            return
        self._record_partition_failure(failure, part_id=part["id"], offset=offset)

    def _record_partition_failure(
        self, failure: _PageFetchOutcome, *, part_id: str | None = None, offset: int | None = None
    ) -> None:
        if failure.is_deadline:
            self.is_deadline_reached = True
        elif failure.error != "bcbs_mi_scan_stopped":
            self.fatal_error = self.fatal_error or (failure.error or f"http_{failure.status_code}")
            self.fatal_diagnostic_by_field = self.fatal_diagnostic_by_field or failure.diagnostic_by_field
            _LOGGER.warning(
                "BCBSM partition fatal: resource=%s part=%s offset=%s error=%s status=%s",
                self.request.resource_type,
                part_id,
                offset,
                failure.error,
                failure.status_code,
            )
        self.retry_not_before = self.retry_not_before or failure.retry_not_before
        self.stop_event.set()

    def _plan_next_jwt_prefetch(
        self, cursor: _PartitionCursor, part: dict[str, Any], page: _VerifiedPage, effective_count: int
    ) -> _PrefetchedPage | None:
        """Start fetching the next JWT continuation immediately so network overlaps parsing and DB commits."""
        gate = self.runtime.cooldown_gate
        if (
            self.stop_event.is_set()
            or page.resolved_next is None
            or gate.is_recovering
            or gate.cooldown_until > time.monotonic()
        ):
            return None
        plan_page_count = int(self.plan_by_field["page_count"])
        end_offset = part["en"]
        next_offset = cursor.offset + effective_count
        if end_offset is not None and next_offset >= end_offset:
            return None
        can_reuse_jwt = page.requested_page_count >= plan_page_count and (
            end_offset is None or end_offset - next_offset >= plan_page_count
        )
        if not can_reuse_jwt:
            return None
        cursor_key = f"{self.request.resource_type}:{part['id']}"
        task = asyncio.create_task(self._fetch_url(page.resolved_next, cursor_key=cursor_key, is_data_page=True))
        return _PrefetchedPage(url=page.resolved_next, requested_page_count=page.requested_page_count, task=task)

    def _is_partition_complete_after_page(
        self, cursor: _PartitionCursor, part: dict[str, Any], page: _VerifiedPage
    ) -> bool:
        plan_page_count = int(self.plan_by_field["page_count"])
        end_offset = part["en"]
        self.retry_counts_by_part_id.pop(part["id"], None)
        effective_primary = page.primary
        if end_offset is not None and cursor.offset + len(page.primary) > end_offset:
            effective_primary = page.primary[: max(0, end_offset - cursor.offset)]
        parsed_count = self._parse_and_buffer(cursor, effective_primary, page.included, page.page_url)
        cursor.offset += len(effective_primary)
        cursor.pages += 1
        cursor.rows += parsed_count
        cursor.added_pages += 1
        cursor.added_primary_rows += parsed_count
        is_window_end = end_offset is not None and cursor.offset >= end_offset
        is_natural_end = page.resolved_next is None and page.raw_primary_count < page.requested_page_count
        if is_window_end or is_natural_end:
            return True
        can_reuse_jwt = (
            page.resolved_next is not None
            and page.requested_page_count >= plan_page_count
            and (end_offset is None or end_offset - cursor.offset >= plan_page_count)
        )
        cursor.jwt_next_url, cursor.jwt_page_count = (
            (page.resolved_next, page.requested_page_count) if can_reuse_jwt else (None, None)
        )
        if can_reuse_jwt:
            cursor.jwt_minted_at = time.monotonic()
        return False

    def _is_excluded_page_continuable(
        self, cursor: _PartitionCursor, end_offset: int | None, page: _VerifiedPage, seen_excluded_keys: set[str]
    ) -> bool:
        marker = page.resolved_next if page.resolved_next is not None else f"offset:{cursor.offset}"
        if marker in seen_excluded_keys or len(seen_excluded_keys) >= _MAX_CONSECUTIVE_EXCLUDED_PAGES:
            return False
        seen_excluded_keys.add(marker)
        self._parse_and_buffer(cursor, [], page.included, page.page_url)
        cursor.pages += 1
        cursor.added_pages += 1
        if page.resolved_next is not None:
            cursor.jwt_next_url = page.resolved_next
            cursor.jwt_page_count = page.requested_page_count
            cursor.jwt_minted_at = time.monotonic()
        else:
            step = page.raw_primary_count
            if end_offset is not None:
                step = min(step, max(0, end_offset - cursor.offset))
            cursor.offset += step
            cursor.jwt_next_url, cursor.jwt_page_count = None, None
        return True

    async def _run_partition(self, part: dict[str, Any]) -> None:
        """Scan one offset partition with overlapped JWT next-page prefetch and off-lock DB commits."""
        cursor = _PartitionCursor.from_part(part)
        end_offset = part["en"]
        seen_excluded_keys: set[str] = set()
        prefetched: _PrefetchedPage | None = None
        try:
            while not self.stop_event.is_set():
                if end_offset is not None and cursor.offset >= end_offset:
                    await self._flush_cursor(cursor, mark_complete=True)
                    return
                active_prefetch, prefetched = prefetched, None
                page = await self._fetch_verified_page(cursor, prefetched=active_prefetch)
                if page.failure is not None:
                    await self._flush_cursor(cursor, mark_complete=False)
                    self._handle_partition_failure(part, cursor.offset, page.failure)
                    return
                if page.is_verified_end:
                    await self._flush_cursor(cursor, mark_complete=True)
                    return
                if not page.primary:
                    if not self._is_excluded_page_continuable(cursor, end_offset, page, seen_excluded_keys):
                        await self._flush_cursor(cursor, mark_complete=False)
                        err = _PageFetchOutcome(None, None, "bcbs_mi_excluded_page_loop", 0)
                        self._record_partition_failure(err, part_id=part["id"], offset=cursor.offset)
                        return
                    continue
                seen_excluded_keys.clear()
                effective_count = (
                    min(len(page.primary), max(0, end_offset - cursor.offset))
                    if end_offset is not None
                    else len(page.primary)
                )
                prefetched = self._plan_next_jwt_prefetch(cursor, part, page, effective_count)
                if self._is_partition_complete_after_page(cursor, part, page):
                    await self._flush_cursor(cursor, mark_complete=True)
                    return
                if cursor.buffered_total_count >= _WORKER_FLUSH_THRESHOLD_ROWS:
                    await self._flush_cursor(cursor, mark_complete=False)
            if cursor.buffered_total_count > 0 or cursor.added_pages > 0:
                await self._flush_cursor(cursor, mark_complete=False)
        finally:
            if prefetched is not None and not prefetched.task.done():
                prefetched.task.cancel()
            if prefetched is not None:
                await asyncio.gather(prefetched.task, return_exceptions=True)

    async def _run_worker(self) -> None:
        while not self.stop_event.is_set():
            try:
                part = self.active_queue.get_nowait()
            except asyncio.QueueEmpty:
                return
            if part["s"] == "c":
                continue
            await self._run_partition(part)

    async def execute_scan(self) -> ResourceFetchResult:
        """Serialize BCBSM resource phases (Org -> OA -> PR) so one origin never suffers cross-phase starvation."""
        phase_delay = _PHASE_START_DELAY_SECONDS.get(self.request.resource_type, 0.0)
        if phase_delay > 0 and await _is_stopped_during_sleep(self.stop_event, phase_delay):
            return self._build_outcome(is_complete=False)
        remaining = self.request.deadline_at - time.monotonic() if self.request.deadline_at is not None else None
        if remaining is not None and remaining <= 0:
            self.is_deadline_reached = True
            return self._build_outcome(is_complete=False)
        try:
            async with asyncio.timeout(remaining):
                await self.runtime.resource_phase_lock.acquire()
        except TimeoutError:
            self.is_deadline_reached = True
            return self._build_outcome(is_complete=False)
        try:
            return await self._execute_scan_under_phase_lock()
        finally:
            self.runtime.resource_phase_lock.release()

    async def _execute_scan_under_phase_lock(self) -> ResourceFetchResult:
        """Initialize or resume the partition plan, execute parallel workers, and finalize checkpoint."""
        await bcbs_mi_plan.prewarm_committed_ids(self, max_cache=_MAX_COMMITTED_ID_CACHE)
        if self.request.deadline_at is not None and time.monotonic() >= self.request.deadline_at:
            self.is_deadline_reached = True
            return self._build_outcome(is_complete=False)
        early_outcome = await self._prepare_plan()
        if early_outcome is not None:
            return early_outcome
        partitions = self.plan_by_field["partitions"]
        self.total_partitions = len(partitions)
        self.completed_partitions = sum(1 for part in partitions if part["s"] == "c")
        _, existing_rows = self._plan_totals()
        self.next_row_log = ((existing_rows // _PROGRESS_LOG_ROW_INTERVAL) + 1) * _PROGRESS_LOG_ROW_INTERVAL
        for part in partitions:
            if part["s"] == "a":
                self.active_queue.put_nowait(part)
        worker_count = max(1, min(bcbs_mi.partition_concurrency(), self.active_queue.qsize() or 1))
        worker_tasks = [
            asyncio.create_task(self._run_worker(), name=f"bcbs-mi-{self.request.resource_type}-worker-{index}")
            for index in range(worker_count)
        ]
        try:
            await asyncio.gather(*worker_tasks)
        finally:
            for worker_task in worker_tasks:
                if not worker_task.done():
                    worker_task.cancel()
            await asyncio.gather(*worker_tasks, return_exceptions=True)
        is_all_complete = (
            self.fatal_error is None and not self.is_deadline_reached and all(part["s"] == "c" for part in partitions)
        )
        if is_all_complete:
            cp_started = time.monotonic()
            async with (
                self.checkpoint_lock,
                self.directory.source_checkpoint_transaction(self.directory.db, schema=self.directory._schema()),
            ):
                await self._persist_checkpoint(None)
            self.checkpoint_persist_elapsed_seconds += max(0.0, time.monotonic() - cp_started)
            self._report_timing()
        return self._build_outcome(is_complete=is_all_complete)


async def maybe_fetch_partitioned(directory: Any, request: BcbsMiPartitionRequest) -> ResourceFetchResult | None:
    """Dispatch eligible BCBSM collections to parallel partitioned acquisition."""
    if not bcbs_mi.is_source(directory, request.source_record):
        return None
    if request.resource_type not in bcbs_mi.CRAWLED_RESOURCES:
        return None
    return await BcbsMiPartitionRunner(directory, request).execute_scan()


async def dispatch_partitioned(
    directory: Any, *, is_anthem_source: bool, **request_fields: Any
) -> ResourceFetchResult | None:
    """Route Anthem or BCBSM checkpointed scans to their partitioned runner."""
    if is_anthem_source:
        return await directory.anthem_partition.maybe_fetch_partitioned(
            directory, directory.anthem_partition.AnthemPartitionRequest(**request_fields)
        )
    if bcbs_mi.is_source(directory, request_fields["source_record"]):
        return await maybe_fetch_partitioned(directory, BcbsMiPartitionRequest(**request_fields))
    return None

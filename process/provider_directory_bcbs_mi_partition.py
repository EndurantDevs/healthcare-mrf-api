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
from process import provider_directory_source_proxy as source_proxy
from process.provider_directory_fetch_types import ResourceFetchResult

_LOGGER = logging.getLogger(__name__)
_TRANSIENT_COOLDOWN_DELAYS = (5.0, 15.0, 30.0, 60.0, 120.0)
_FALSE_EMPTY_RETRY_DELAYS = (1.0, 3.0, 8.0, 15.0)
_SUSPECT_TIMEOUT_MS = 5800
_JWT_REFRESH_AGE_SECONDS = 45 * 60.0
_MAX_COMMIT_BATCH_ROWS = 4000
_WORKER_FLUSH_THRESHOLD_ROWS = 1000
_MAX_COMMITTED_ID_CACHE = 8_000_000
_PROGRESS_LOG_PARTITION_INTERVAL = 10
_PROGRESS_LOG_ROW_INTERVAL = 50_000
_MAX_ACTIVE_RUNTIMES = 4
_COOLDOWN_DEFERRED_ERROR = "bcbs_mi_cooldown_deferred"
_MAX_CONSECUTIVE_EXCLUDED_PAGES = 10
_MAX_PARTITION_TRANSIENT_RETRIES = 4
_EMPTY_RETRY_FALLBACK_COUNTS_BY_ATTEMPT = {2: 25, 3: 10, 4: 10}


@dataclass
class _SharedCooldownGate:
    """Coordinate shared throttle pauses and single-probe recovery across BCBSM workers."""

    has_prior_success: bool = False
    is_recovering: bool = False
    cooldown_until: float = 0.0
    throttle_generation: int = 0
    probe_lock: asyncio.Lock = field(default_factory=asyncio.Lock)

    def record_success(self, *, is_data_page: bool = True, expected_generation: int | None = None) -> None:
        """Clear throttle recovery unless a newer throttle fired while probing."""
        if is_data_page:
            self.has_prior_success = True
        if expected_generation is not None and self.throttle_generation != expected_generation:
            return
        self.is_recovering = False
        self.cooldown_until = 0.0

    def record_throttle(self, delay_seconds: float) -> None:
        """Activate shared single-probe cooldown across workers sharing this run."""
        self.throttle_generation += 1
        self.is_recovering = True
        if delay_seconds > 0:
            self.cooldown_until = max(self.cooldown_until, time.monotonic() + delay_seconds)


@dataclass
class _RunRuntime:
    """Run-scoped concurrency semaphore, commit lock, throttle gate, network cache, and committed-ID dedup set."""

    concurrency: int
    semaphore: asyncio.Semaphore = field(init=False)
    checkpoint_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    cooldown_gate: _SharedCooldownGate = field(default_factory=_SharedCooldownGate)
    committed_ids: set[tuple[str, str]] = field(default_factory=set)
    network_ids_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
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
            oldest_key = next(iter(_RUNTIMES_BY_KEY))
            _RUNTIMES_BY_KEY.pop(oldest_key, None)
        runtime = _RunRuntime(concurrency=desired_concurrency)
        _RUNTIMES_BY_KEY[key] = runtime
    return runtime


def clear_runtimes() -> None:
    """Clear run-scoped caches (used after run completion and in tests)."""
    _RUNTIMES_BY_KEY.clear()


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


validate_partition_plan = bcbs_mi.validate_partition_plan
_build_offset_partitions = bcbs_mi.build_offset_partitions


async def _is_stopped_during_sleep(stop_event: asyncio.Event, delay_seconds: float) -> bool:
    if stop_event.is_set():
        return True
    try:
        await asyncio.wait_for(stop_event.wait(), timeout=delay_seconds)
        return True
    except TimeoutError:
        return stop_event.is_set()


class BcbsMiPartitionRunner:
    """Coordinate parallel BCBSM workers, false-empty verification, and coalesced compact-v2 commits."""

    def __init__(self, directory: Any, request: BcbsMiPartitionRequest) -> None:
        self.directory = directory
        self.request = request
        self.runtime = _run_runtime(request)
        self.started_at = time.monotonic()
        self.page_count_cap = directory._source_resource_page_count(
            request.source_record, request.resource_type, bcbs_mi.PAGE_COUNT
        )
        self.effective_page_count = min(request.page_count, self.page_count_cap, bcbs_mi.PAGE_COUNT)
        self.commit_batch_rows = max(1, min(request.row_batch_size or _MAX_COMMIT_BATCH_ROWS, _MAX_COMMIT_BATCH_ROWS))
        self.request_timeout = max(request.timeout, bcbs_mi.REQUEST_TIMEOUT_SECONDS)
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

    def _is_retryable(self, status_code: int | None, error: str | None, *, is_data_page: bool) -> bool:
        gate = self.runtime.cooldown_gate
        is_waf_block = status_code == 403 and is_data_page and gate.has_prior_success
        return (
            is_waf_block
            or status_code in {429, 500, 502, 503, 504}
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

    async def _fetch_url(
        self,
        url: str,
        *,
        cursor_key: str,
        is_data_page: bool = True,
    ) -> _PageFetchOutcome:
        """Fetch one BCBSM URL with shared cooldown, single-probe recovery, and bounded backoff."""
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
                if did_probe:
                    attempt += 1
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
            delay = self._schedule_throttle(status_code, bundle, error, attempt)
            deadline_outcome = self._deadline_outcome_for_delay(delay, total_elapsed_ms)
            if deadline_outcome is not None:
                return deadline_outcome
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
        for attempt in range(3):
            outcome = await self._fetch_url(url, cursor_key=f"{cursor_prefix}:p{offset}:a{attempt}", is_data_page=False)
            self.source_fetch_elapsed_ms += outcome.elapsed_ms
            if outcome.is_deadline or outcome.status_code != 200 or outcome.error or outcome.bundle is None:
                return None, outcome
            primary, _included = self._extract_hs_entries(outcome.bundle)
            if primary:
                return True, None
            confirmed_empties += 1
            if outcome.elapsed_ms < _SUSPECT_TIMEOUT_MS and confirmed_empties >= 1:
                return False, None
            if attempt < 2 and await _is_stopped_during_sleep(self.stop_event, _FALSE_EMPTY_RETRY_DELAYS[attempt]):
                return None, _PageFetchOutcome(None, None, "bcbs_mi_scan_stopped", 0)
        return False, None

    async def _fetch_network_discovery_page(
        self, url: str, page_index: int
    ) -> tuple[list[dict[str, Any]] | None, str | None, _PageFetchOutcome | None]:
        """Fetch one network-discovery page, retrying slow or unexpected empty continuations."""
        confirmed_fast_empties = 0
        for attempt in range(3):
            outcome = await self._fetch_url(
                url, cursor_key=f"ntwk-discovery:{page_index}:a{attempt}", is_data_page=False
            )
            self.source_fetch_elapsed_ms += outcome.elapsed_ms
            if outcome.is_deadline or outcome.status_code != 200 or outcome.error or outcome.bundle is None:
                return None, None, outcome
            raw_entries = self.directory._bundle_entries(outcome.bundle)
            hs_orgs = [
                entry
                for entry in raw_entries
                if bcbs_mi.is_healthsparq_entry(entry) and entry["resource"].get("resourceType") == "Organization"
            ]
            try:
                resolved_next = bcbs_mi.next_link(self.directory, self.request.source_record, url, outcome.bundle)
            except ValueError as exc:
                return None, None, _PageFetchOutcome(None, None, str(exc), 0)
            if hs_orgs or (raw_entries and resolved_next is not None):
                return hs_orgs, resolved_next, None
            confirmed_fast_empties = confirmed_fast_empties + 1 if outcome.elapsed_ms < _SUSPECT_TIMEOUT_MS else 0
            if confirmed_fast_empties >= 2:
                return [], None, None
            if attempt < 2 and await _is_stopped_during_sleep(self.stop_event, _FALSE_EMPTY_RETRY_DELAYS[attempt]):
                return None, None, _PageFetchOutcome(None, None, "bcbs_mi_scan_stopped", 0)
        return None, None, _PageFetchOutcome(None, None, "bcbs_mi_network_discovery_incomplete", 0)

    async def _discover_networks(
        self,
    ) -> tuple[list[dict[str, Any]] | None, list[str] | None, _PageFetchOutcome | None]:
        """Fetch all Plan-Net network Organizations via Organization?type=ntwk&_count=100."""
        url: str | None = bcbs_mi.build_network_list_url(self.effective_page_count)
        seen_urls: set[str] = set()
        network_entries: list[dict[str, Any]] = []
        network_raw_ids: list[str] = []
        seen_raw_ids: set[str] = set()
        page_index = 0
        while url:
            if url in seen_urls:
                return None, None, _PageFetchOutcome(None, None, "bcbs_mi_network_discovery_loop", 0)
            seen_urls.add(url)
            hs_orgs, resolved_next, failure = await self._fetch_network_discovery_page(url, page_index)
            if failure is not None or hs_orgs is None:
                return None, None, failure
            for entry in hs_orgs:
                raw_id = entry["resource"]["id"]
                if raw_id not in seen_raw_ids:
                    seen_raw_ids.add(raw_id)
                    network_raw_ids.append(raw_id)
                    network_entries.append(entry)
            url = resolved_next
            page_index += 1
        if not network_raw_ids:
            return None, None, _PageFetchOutcome(None, None, "bcbs_mi_network_discovery_empty", 0)
        return network_entries, network_raw_ids, None

    async def _get_network_raw_ids(self) -> tuple[list[str] | None, _PageFetchOutcome | None]:
        async with self.runtime.network_ids_lock:
            if self.runtime.discovered_network_raw_ids is not None:
                return list(self.runtime.discovered_network_raw_ids), None
            _entries, raw_ids, failure = await self._discover_networks()
            if failure is not None or raw_ids is None:
                return None, failure
            self.runtime.discovered_network_raw_ids = list(raw_ids)
            return list(raw_ids), None

    async def _fetch_organization_seeds(
        self,
        network_entries: list[dict[str, Any]],
    ) -> tuple[list[dict[str, Any]] | None, _PageFetchOutcome | None]:
        """Parse discovered network Organizations plus insurer parent Organizations."""
        source_id = self.request.source_record["source_id"]
        network_list_url = bcbs_mi.build_network_list_url(self.effective_page_count)
        parsed_rows: list[dict[str, Any]] = []
        insurer_raw_ids: set[str] = set(bcbs_mi.INSURER_RAW_IDS)
        for entry in network_entries:
            resource = entry["resource"]
            part_of_ref = (resource.get("partOf") or {}).get("reference")
            if isinstance(part_of_ref, str) and part_of_ref.startswith("Organization/"):
                raw_parent = part_of_ref.split("/", 1)[1]
                if bcbs_mi.is_healthsparq_id(raw_parent):
                    insurer_raw_ids.add(raw_parent)
            parsed = self.directory.parse_fhir_resource(
                source_id,
                resource,
                resource_url=self.directory._clean_text(entry.get("fullUrl")),
                acquisition=self.directory._rest_bundle_acquisition(
                    entry, network_list_url, self.request.source_record
                ),
                run_id=self.request.run_id,
                normalize_location_contacts=False,
            )
            if parsed is not None and parsed[0] is self.request.model:
                parsed_rows.append(parsed[1])
        for raw_insurer_id in sorted(insurer_raw_ids):
            read_url = bcbs_mi.build_direct_read_url("Organization", raw_insurer_id)
            outcome = await self._fetch_url(read_url, cursor_key=f"org-seed:{raw_insurer_id}", is_data_page=False)
            self.source_fetch_elapsed_ms += outcome.elapsed_ms
            if outcome.is_deadline:
                return None, outcome
            if (
                outcome.status_code == 200
                and not outcome.error
                and isinstance(outcome.bundle, dict)
                and outcome.bundle.get("resourceType") == "Organization"
            ):
                parsed = self.directory.parse_fhir_resource(
                    source_id,
                    outcome.bundle,
                    resource_url=read_url,
                    acquisition=self.directory._rest_bundle_acquisition(
                        {"resource": outcome.bundle}, read_url, self.request.source_record
                    ),
                    run_id=self.request.run_id,
                    normalize_location_contacts=False,
                )
                if parsed is not None and parsed[0] is self.request.model:
                    parsed_rows.append(parsed[1])
        return parsed_rows, None

    async def _estimate_ceiling(
        self,
        *,
        network_raw_id: str | None,
        initial_step: int,
        max_ceiling: int,
        cursor_prefix: str,
    ) -> tuple[int | None, _PageFetchOutcome | None]:
        """Exponential + bounded binary probe for partition ceiling."""
        populated, failure = await self._probe_offset_populated(
            offset=initial_step, network_raw_id=network_raw_id, cursor_prefix=cursor_prefix
        )
        if failure is not None:
            return None, failure
        if not populated:
            return initial_step, None
        low, high = initial_step, initial_step * 2
        while high <= max_ceiling:
            populated, failure = await self._probe_offset_populated(
                offset=high, network_raw_id=network_raw_id, cursor_prefix=cursor_prefix
            )
            if failure is not None:
                return None, failure
            if not populated:
                break
            low = high
            high *= 2
        for _ in range(3):
            if high - low <= bcbs_mi.WINDOW_SIZE:
                break
            mid = ((low + high) // 2 // bcbs_mi.PAGE_COUNT) * bcbs_mi.PAGE_COUNT
            if mid <= low:
                break
            populated, failure = await self._probe_offset_populated(
                offset=mid, network_raw_id=network_raw_id, cursor_prefix=cursor_prefix
            )
            if failure is not None:
                return None, failure
            if populated:
                low = mid
            else:
                high = mid
        return high, None

    async def _initialize_organization_plan(
        self,
    ) -> tuple[dict[str, Any] | None, list[dict[str, Any]], _PageFetchOutcome | None]:
        network_entries, network_raw_ids, failure = await self._discover_networks()
        if failure is not None or network_entries is None or network_raw_ids is None:
            return None, [], failure
        async with self.runtime.network_ids_lock:
            self.runtime.discovered_network_raw_ids = list(network_raw_ids)
        seed_rows, seed_failure = await self._fetch_organization_seeds(network_entries)
        if seed_failure is not None or seed_rows is None:
            return None, [], seed_failure
        ceiling, probe_failure = await self._estimate_ceiling(
            network_raw_id=None,
            initial_step=bcbs_mi.WINDOW_SIZE * 4,
            max_ceiling=bcbs_mi.WINDOW_SIZE * 64,
            cursor_prefix="org-ceiling",
        )
        if probe_failure is not None or ceiling is None:
            return None, [], probe_failure
        partitions = _build_offset_partitions(
            prefix="org",
            network_raw_id=None,
            ceiling=ceiling,
            window_size=bcbs_mi.WINDOW_SIZE,
        )
        plan_by_field = {
            "version": 1,
            "resource_type": "Organization",
            "page_count": self.effective_page_count,
            "seeded_networks": True,
            "partitions": partitions,
        }
        _LOGGER.info(
            "BCBSM Organization plan ready: seed_networks=%s ceiling=%s partitions=%s",
            len(network_raw_ids),
            ceiling,
            len(partitions),
        )
        return plan_by_field, seed_rows, None

    async def _initialize_network_plan(self) -> tuple[dict[str, Any] | None, _PageFetchOutcome | None]:
        network_raw_ids, failure = await self._get_network_raw_ids()
        if failure is not None or network_raw_ids is None:
            return None, failure
        ceilings_by_network: dict[str, int] = {}
        failures: list[_PageFetchOutcome] = []

        async def _probe_one(network_raw_id: str) -> None:
            if failures or self.stop_event.is_set():
                return
            code = network_raw_id.split("network-", 1)[-1]
            ceiling, err = await self._estimate_ceiling(
                network_raw_id=network_raw_id,
                initial_step=bcbs_mi.WINDOW_SIZE,
                max_ceiling=bcbs_mi.WINDOW_SIZE * 16,
                cursor_prefix=f"{self.request.resource_type}:net-{code}",
            )
            if err is not None or ceiling is None:
                if err is not None:
                    failures.append(err)
                return
            ceilings_by_network[network_raw_id] = ceiling

        await asyncio.gather(*(_probe_one(raw_id) for raw_id in network_raw_ids))
        if failures:
            return None, failures[0]
        ordered_networks = sorted(
            network_raw_ids,
            key=lambda nid: (-ceilings_by_network.get(nid, 0), nid),
        )
        partitions: list[dict[str, Any]] = []
        for network_raw_id in ordered_networks:
            code = network_raw_id.split("network-", 1)[-1]
            partitions.extend(
                _build_offset_partitions(
                    prefix=f"net-{code}",
                    network_raw_id=network_raw_id,
                    ceiling=ceilings_by_network.get(network_raw_id, bcbs_mi.WINDOW_SIZE),
                    window_size=bcbs_mi.WINDOW_SIZE,
                )
            )
        plan_by_field = {
            "version": 1,
            "resource_type": self.request.resource_type,
            "page_count": self.effective_page_count,
            "partitions": partitions,
        }
        _LOGGER.info(
            "BCBSM %s network plan ready: networks=%s partitions=%s large_networks=%s",
            self.request.resource_type,
            len(ordered_networks),
            len(partitions),
            sum(1 for cid in ceilings_by_network.values() if cid > bcbs_mi.WINDOW_SIZE),
        )
        return plan_by_field, None

    async def _write_models(self, rows_by_model: dict[type, list[dict[str, Any]]]) -> list[tuple[str, str]]:
        committed_keys: list[tuple[str, str]] = []
        for model, raw_rows in rows_by_model.items():
            if not raw_rows:
                continue
            resource_type_name = self.directory.RESOURCE_TYPES_BY_MODEL.get(model, "")
            deduped_rows: list[dict[str, Any]] = []
            seen_batch_ids: set[str] = set()
            for resource_row in raw_rows:
                rid = resource_row.get("resource_id")
                if not isinstance(rid, str) or not rid:
                    continue
                if rid in seen_batch_ids or (resource_type_name, rid) in self.runtime.committed_ids:
                    continue
                seen_batch_ids.add(rid)
                deduped_rows.append(resource_row)
                committed_keys.append((resource_type_name, rid))
            if not deduped_rows:
                continue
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
        return committed_keys

    def _record_committed_keys(self, committed_keys: list[tuple[str, str]]) -> None:
        cache = self.runtime.committed_ids
        for key in committed_keys:
            if len(cache) >= _MAX_COMMITTED_ID_CACHE:
                break
            cache.add(key)

    async def _prepare_plan(self) -> ResourceFetchResult | None:
        resume = self.request.resume_state
        completeness = dict(resume.completeness) if resume and resume.completeness else {}
        if bcbs_mi.PARTITION_PLAN_KEY in completeness:
            validated = validate_partition_plan(
                completeness[bcbs_mi.PARTITION_PLAN_KEY], self.request.resource_type, self.page_count_cap
            )
            self.plan_by_field = copy.deepcopy(validated)
            if all(part["s"] == "c" for part in self.plan_by_field["partitions"]):
                return self._build_outcome(is_complete=True)
            return None
        seed_rows: list[dict[str, Any]] = []
        if self.request.resource_type == "Organization":
            plan, seed_rows, failure = await self._initialize_organization_plan()
        else:
            plan, failure = await self._initialize_network_plan()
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
        committed_keys: list[tuple[str, str]] = []
        async with (
            self.checkpoint_lock,
            self.directory.source_checkpoint_transaction(self.directory.db, schema=self.directory._schema()),
        ):
            if seed_rows:
                committed_keys = await self._write_models({self.request.model: seed_rows})
            await self._persist_checkpoint(self.request.checkpoint_start_url)
        self._record_committed_keys(committed_keys)
        self.checkpoint_persist_elapsed_seconds += max(0.0, time.monotonic() - cp_started)
        return None

    def _is_committed_raw_resource(self, raw_resource: dict[str, Any]) -> bool:
        raw_rt = raw_resource.get("resourceType")
        raw_id = raw_resource.get("id")
        if not isinstance(raw_rt, str) or not isinstance(raw_id, str):
            return False
        return (raw_rt, bcbs_mi.normalize_id(raw_id)) in self.runtime.committed_ids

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

    async def _write_coalesced_group(self, group: list[_PendingFlush]) -> None:
        snapshots = [(pending_flush.part, copy.deepcopy(pending_flush.part)) for pending_flush in group]
        combined_by_model: dict[type, list[dict[str, Any]]] = {}
        for pending_flush in group:
            for model, model_rows in pending_flush.rows_by_model.items():
                combined_by_model.setdefault(model, []).extend(model_rows)
        cp_started = time.monotonic()
        completed_delta = 0
        committed_keys: list[tuple[str, str]] = []
        try:
            async with self.directory.source_checkpoint_transaction(self.directory.db, schema=self.directory._schema()):
                committed_keys = await self._write_models(combined_by_model)
                completed_delta = self._apply_flush_metadata(group)
                await self._persist_checkpoint(self.request.checkpoint_start_url)
        except BaseException:
            for part, snap in snapshots:
                part.clear()
                part.update(snap)
            raise
        self._record_committed_keys(committed_keys)
        self.checkpoint_persist_elapsed_seconds += max(0.0, time.monotonic() - cp_started)
        self.attempt_pages += sum(pending_flush.added_pages for pending_flush in group)
        self.attempt_rows += sum(pending_flush.added_primary_rows for pending_flush in group)
        self.completed_partitions += completed_delta
        self._maybe_log_progress(completed_delta > 0)
        self._report_timing()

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

    async def _drain_pending_flushes_locked(self, target_pending: _PendingFlush) -> None:
        while not target_pending.outcome_future.done():
            group = self._select_coalesced_flushes_locked()
            if not group:
                return
            try:
                await self._write_coalesced_group(group)
            except BaseException as exc:
                self._resolve_flush_group(group, error=exc)
                return
            self._resolve_flush_group(group)

    async def _flush_cursor(self, cursor: _PartitionCursor, *, mark_complete: bool) -> None:
        if not mark_complete and cursor.buffered_total_count == 0 and cursor.added_pages == 0:
            return
        pending = _PendingFlush(
            part=cursor.part,
            new_offset=cursor.offset,
            new_pages=cursor.pages,
            new_rows=cursor.rows,
            added_pages=cursor.added_pages,
            added_primary_rows=cursor.added_primary_rows,
            mark_complete=mark_complete,
            rows_by_model={model: list(model_rows) for model, model_rows in cursor.buffered_by_model.items()},
            total_row_count=cursor.buffered_total_count,
            outcome_future=asyncio.get_running_loop().create_future(),
        )
        cursor.clear_buffers()
        self.pending_flushes.append(pending)
        try:
            async with self.checkpoint_lock:
                await self._drain_pending_flushes_locked(pending)
        except BaseException:
            if not pending.outcome_future.done():
                pending.outcome_future.cancel()
            raise
        await pending.outcome_future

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
            self.request.resource_type, offset=cursor.offset, page_count=page_count, network_raw_id=cursor.part["n"]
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
            if primary or resolved_next is not None or outcome.elapsed_ms >= _SUSPECT_TIMEOUT_MS:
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

    async def _fetch_verified_page(self, cursor: _PartitionCursor) -> _VerifiedPage:
        """Fetch one page and verify empty HTTP 200 responses against silent gateway timeouts."""
        part = cursor.part
        is_bounded_window = part["en"] is not None and cursor.offset < part["en"]
        confirmed_fast_empties = 0
        should_force_direct = False
        for empty_retry in range(len(_FALSE_EMPTY_RETRY_DELAYS) + 1):
            page_url, used_jwt, requested_count = self._build_current_url(
                cursor,
                should_force_direct=should_force_direct,
                page_count_override=self._empty_retry_page_count(empty_retry),
            )
            cursor_key = f"{self.request.resource_type}:{part['id']}" + (f":e{empty_retry}" if empty_retry else "")
            outcome = await self._fetch_url(page_url, cursor_key=cursor_key, is_data_page=True)
            self.source_fetch_elapsed_ms += outcome.elapsed_ms
            if outcome.is_deadline or outcome.status_code != 200 or outcome.error or outcome.bundle is None:
                if used_jwt and outcome.status_code in {400, 401, 403} and not outcome.is_deadline:
                    cursor.jwt_next_url, cursor.jwt_page_count, should_force_direct = None, None, True
                    continue
                return _VerifiedPage(page_url=page_url, requested_page_count=requested_count, failure=outcome)
            decoded = self._decode_bundle_page(outcome.bundle, page_url, requested_count)
            if decoded is not None:
                return decoded
            cursor.jwt_next_url, cursor.jwt_page_count, should_force_direct = None, None, True
            confirmed_fast_empties = confirmed_fast_empties + 1 if outcome.elapsed_ms < _SUSPECT_TIMEOUT_MS else 0
            if confirmed_fast_empties >= (3 if is_bounded_window else 2):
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
            if cooldown > 0:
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
                cooldown,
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
        """Scan one offset partition to completion, requeuing transient failures without halting siblings."""
        cursor = _PartitionCursor.from_part(part)
        end_offset = part["en"]
        seen_excluded_keys: set[str] = set()
        while not self.stop_event.is_set():
            if end_offset is not None and cursor.offset >= end_offset:
                await self._flush_cursor(cursor, mark_complete=True)
                return
            page = await self._fetch_verified_page(cursor)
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
            if self._is_partition_complete_after_page(cursor, part, page):
                await self._flush_cursor(cursor, mark_complete=True)
                return
            if cursor.buffered_total_count >= _WORKER_FLUSH_THRESHOLD_ROWS:
                await self._flush_cursor(cursor, mark_complete=False)
        if cursor.buffered_total_count > 0 or cursor.added_pages > 0:
            await self._flush_cursor(cursor, mark_complete=False)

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
        """Initialize or resume the partition plan, execute parallel workers, and finalize checkpoint."""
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

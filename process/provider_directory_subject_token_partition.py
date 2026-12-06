# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Parallel offset-partitioned FHIR scanner for public Subject-Token insurer directories."""

from __future__ import annotations

import asyncio
import copy
import datetime
import hashlib
import logging
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Any

from process import provider_directory_source_proxy as source_proxy
from process import provider_directory_subject_token_fhir as subject_token_fhir
from process import provider_directory_subject_token_plan as subject_token_plan
from process.provider_directory_fetch_types import ResourceFetchResult

_LOGGER = logging.getLogger(__name__)
_TRANSIENT_COOLDOWN_DELAYS = (5.0, 15.0, 30.0, 60.0, 120.0)
_FALSE_EMPTY_RETRY_DELAYS = (1.0, 3.0, 8.0, 15.0)
_SUSPECT_TIMEOUT_MS = 4800
_MAX_COMMIT_BATCH_ROWS = 4000
_WORKER_FLUSH_THRESHOLD_ROWS = 1000
_MAX_COMMITTED_ID_CACHE = 25_000_000
_PROGRESS_LOG_PARTITION_INTERVAL = 10
_PROGRESS_LOG_ROW_INTERVAL = 50_000
_MAX_ACTIVE_RUNTIMES = 16
_COOLDOWN_DEFERRED_ERROR = "subject_token_cooldown_deferred"
_MAX_PARTITION_TRANSIENT_RETRIES = 4
_EMPTY_RETRY_FALLBACK_COUNTS = {2: 25, 3: 10, 4: 10}
_MAX_REOPEN_ROUNDS = 3
_MAX_END_SHORTFALL_DIVISOR = 100
_UNSERVABLE_PROBE_SPAN = 10
_UNSERVABLE_RECHECK_DELAY = 3.0
_MIN_UNSERVABLE_ROW_BOUND = 10
_UNSERVABLE_ROW_BOUND_DIVISOR = 10_000


def _committed_digest(resource_type: str, resource_id: str) -> int:
    raw_bytes = hashlib.blake2b(f"{resource_type}\0{resource_id}".encode(), digest_size=12).digest()
    return int.from_bytes(raw_bytes, "big")


@dataclass
class _SharedCooldownGate:
    """Coordinate shared throttle pauses and single-probe recovery across insurer workers."""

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
    """Run-scoped concurrency semaphore, commit lock, cooldown gate, and digest dedup set."""

    concurrency: int
    semaphore: asyncio.Semaphore = field(init=False)
    checkpoint_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    cooldown_gate: _SharedCooldownGate = field(default_factory=_SharedCooldownGate)
    committed_ids: set[int] = field(default_factory=set)

    def __post_init__(self) -> None:
        self.semaphore = asyncio.Semaphore(self.concurrency)


_RUNTIMES_BY_KEY: dict[tuple[int, str, str], _RunRuntime] = {}


def _run_runtime(request: SubjectTokenPartitionRequest) -> _RunRuntime:
    loop_id = id(asyncio.get_running_loop())
    root_run_id = getattr(request.checkpoint_context, "acquisition_root_run_id", None) or request.run_id or "default"
    key = (loop_id, str(request.source_record.get("source_id") or ""), str(root_run_id))
    runtime = _RUNTIMES_BY_KEY.get(key)
    desired_concurrency = subject_token_fhir.partition_concurrency()
    if runtime is None or runtime.concurrency != desired_concurrency:
        if len(_RUNTIMES_BY_KEY) >= _MAX_ACTIVE_RUNTIMES:
            _RUNTIMES_BY_KEY.pop(next(iter(_RUNTIMES_BY_KEY)), None)
        runtime = _RunRuntime(concurrency=desired_concurrency)
        _RUNTIMES_BY_KEY[key] = runtime
    return runtime


def clear_runtimes() -> None:
    """Clear run-scoped caches (used after run completion and in tests)."""
    _RUNTIMES_BY_KEY.clear()


def release_runtime(source_id: str, run_id: str | None) -> None:
    """Drop committed-ID dedup memory for one completed run."""
    target_source = str(source_id or "")
    for key in [k for k in _RUNTIMES_BY_KEY if k[1] == target_source and (run_id is None or k[2] == str(run_id))]:
        _RUNTIMES_BY_KEY.pop(key, None)


@dataclass(frozen=True)
class SubjectTokenPartitionRequest:
    """Immutable call parameters for partitioned Subject-Token FHIR acquisition."""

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
    """In-memory cursor for one offset window."""

    part: dict[str, Any]
    offset: int
    pages: int
    rows: int
    buffered_by_model: dict[type, list[dict[str, Any]]] = field(default_factory=dict)
    buffered_primary_count: int = 0
    buffered_total_count: int = 0
    added_pages: int = 0
    added_primary_rows: int = 0
    observed_total: int | None = None
    last_page_short: bool | None = None

    @classmethod
    def from_part(cls, part: dict[str, Any]) -> _PartitionCursor:
        """Create an in-memory cursor from a persisted partition entry."""
        return cls(part=part, offset=int(part["o"]), pages=int(part["p"]), rows=int(part["r"]))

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
    prepared_chunks: list[subject_token_plan.PreparedCompactChunk] | None = None
    committed_digests: list[int] | None = None


@dataclass
class _VerifiedPage:
    primary: list[dict[str, Any]] = field(default_factory=list)
    included: list[dict[str, Any]] = field(default_factory=list)
    resolved_next: str | None = None
    page_url: str = ""
    requested_page_count: int = 1
    is_verified_end: bool = False
    bundle_total: int | None = None
    failure: _PageFetchOutcome | None = None
    skipped: int = 0


def _is_reset_checkpoint(resume: Any, plan_by_field: Any) -> bool:
    """Detect a fully completed plan whose zero-row result the caller rejected and rewound to the start URL."""
    partitions = plan_by_field.get("partitions") if isinstance(plan_by_field, dict) else None
    return bool(
        resume is not None
        and resume.next_url
        and resume.rows_processed == 0
        and isinstance(partitions, list)
        and all(isinstance(part, dict) and part.get("s") == "c" for part in partitions)
    )


async def _is_stopped_during_sleep(stop_event: asyncio.Event, delay_seconds: float) -> bool:
    if stop_event.is_set():
        return True
    try:
        await asyncio.wait_for(stop_event.wait(), timeout=delay_seconds)
        return True
    except TimeoutError:
        return stop_event.is_set()


class SubjectTokenPartitionRunner:
    """Coordinate parallel insurer workers, false-empty verification, and coalesced commits."""

    def __init__(
        self,
        directory: Any,
        insurer: subject_token_fhir.InsurerDirectoryEndpoint,
        request: SubjectTokenPartitionRequest,
    ) -> None:
        self.directory = directory
        self.insurer = insurer
        self.request = request
        self.runtime = _run_runtime(request)
        self.fast_path = subject_token_plan.detect_compact_v2_fast_path(directory, request)
        self.started_at = time.monotonic()
        self.page_count_cap = directory._source_resource_page_count(
            request.source_record, request.resource_type, subject_token_fhir.PAGE_COUNT
        )
        self.effective_page_count = min(request.page_count, self.page_count_cap, subject_token_fhir.PAGE_COUNT)
        self.commit_batch_rows = max(1, min(request.row_batch_size or _MAX_COMMIT_BATCH_ROWS, _MAX_COMMIT_BATCH_ROWS))
        self.request_timeout = max(request.timeout, subject_token_fhir.REQUEST_TIMEOUT_SECONDS)
        self.plan_by_field: dict[str, Any] = {}
        self.active_queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
        self.pending_flushes: deque[_PendingFlush] = deque()
        self.checkpoint_lock = self.runtime.checkpoint_lock
        self.stop_event = asyncio.Event()
        if request.resume_state is not None and request.resume_state.rows_processed > 0:
            self.runtime.cooldown_gate.has_prior_success = True
        self.retained_rows: list[dict[str, Any]] = []
        self.source_fetch_elapsed_ms = 0
        self.stream_write_elapsed_seconds = 0.0
        self.checkpoint_persist_elapsed_seconds = 0.0
        self.attempt_pages = 0
        self.attempt_rows = 0
        self.primary_rows_written = 0
        self.included_rows_written = 0
        self.completed_partitions = 0
        self.total_partitions = 0
        self.next_row_log = _PROGRESS_LOG_ROW_INTERVAL
        self.is_deadline_reached = False
        self.fatal_error: str | None = None
        self.fatal_diagnostic_by_field: dict[str, Any] | None = None
        self.retry_not_before: str | None = None
        self.transient_retries_by_part: dict[str, int] = {}
        self.observed_total: int | None = None
        self.data_page_total: int | None = None
        self.has_unsaved_observed_total = False

    def _record_observed_total(self, total: int | None) -> None:
        if total is None or total <= 0:
            return
        if self.observed_total is not None and total <= self.observed_total:
            return
        self.observed_total = total
        if self.plan_by_field:
            self.plan_by_field["observed_total"] = total
        self.has_unsaved_observed_total = True

    def _effective_total(self) -> int | None:
        """Return the observed total, or the accepted tail end while no page has reported a higher total since."""
        end_by_field = self.plan_by_field.get("verified_end") if self.plan_by_field else None
        if isinstance(end_by_field, dict) and end_by_field.get("total") == self.observed_total:
            return int(end_by_field["offset"])
        return self.observed_total

    def _data_page_reference_total(self, cursor: _PartitionCursor) -> int | None:
        """Return the total reported by pages with rows; empty pages may not raise the bar they are judged by."""
        if self.data_page_total is not None:
            return self.data_page_total
        known_totals = [total for total in (cursor.observed_total, self.observed_total) if total is not None]
        return max(known_totals, default=None)

    async def _is_stopped_before_empty_retry(self, cursor: _PartitionCursor, elapsed_ms: int, empty_retry: int) -> bool:
        _LOGGER.info(
            "Insurer %s empty HTTP 200 retry: resource=%s part=%s offset=%s ms=%s attempt=%s/%s",
            self.insurer.entry_id,
            self.request.resource_type,
            cursor.part["id"],
            cursor.offset,
            elapsed_ms,
            empty_retry + 1,
            len(_FALSE_EMPTY_RETRY_DELAYS),
        )
        return await _is_stopped_during_sleep(self.stop_event, _FALSE_EMPTY_RETRY_DELAYS[empty_retry])

    def _is_overcounted_end_accepted(
        self, cursor: _PartitionCursor, prior_total: int | None, empty_totals: list[int | None]
    ) -> bool:
        """Accept an end below the reported total only on the server's own end-of-collection signature.

        Every condition must hold: the window that contains the reported total, a short final data page, every
        empty retry fast with no `next` link and repeating the total observed before the end, and a shortfall of
        at most 1% of it. Contradictory totals and false-empties in windows below the total still fail.
        """
        part = cursor.part
        total = prior_total
        if total is None or not empty_totals or (part["en"] is not None and part["en"] < total):
            return False
        if any(page_total != total for page_total in empty_totals):
            return False
        shortfall = total - cursor.offset
        if not 0 < shortfall <= total // _MAX_END_SHORTFALL_DIVISOR:
            return False
        is_short = cursor.last_page_short
        if is_short is None:
            skipped_offsets = self.plan_by_field.get("skipped_rows") or ()
            if any(part["st"] <= skipped < cursor.offset for skipped in skipped_offsets):
                return False
            # shortcut: after a resume, a page-misaligned offset means the last page was short; a full fallback-count
            # page also misaligns it, so the shortfall bound and consistent totals still apply.
            is_short = (cursor.offset - part["st"]) % int(self.plan_by_field["page_count"]) != 0
        if not is_short:
            return False
        self.plan_by_field["verified_end"] = {"offset": cursor.offset, "total": total}
        self.has_unsaved_observed_total = True
        _LOGGER.warning(
            "Insurer %s accepted end below reported total: resource=%s part=%s end=%s total=%s shortfall=%s",
            self.insurer.entry_id,
            self.request.resource_type,
            part["id"],
            cursor.offset,
            total,
            shortfall,
        )
        return True

    def _reopen_unscanned_windows(self) -> int:
        """Reactivate completed windows whose saved offset is below both the observed total and the window end."""
        if self.observed_total is None:
            return 0
        effective_total = self._effective_total()
        reopened = 0
        for part in self.plan_by_field.get("partitions") or ():
            is_short = part["o"] < effective_total and (part["en"] is None or part["o"] < part["en"])
            if part["s"] == "c" and is_short:
                part["s"] = "a"
                reopened += 1
        return reopened

    def _is_deadline_exceeded(self) -> bool:
        return self.request.deadline_at is not None and time.monotonic() >= self.request.deadline_at

    async def _check_cancelled(self) -> None:
        if self.request.cancel_ctx is not None:
            try:
                await self.directory._raise_if_resource_import_cancelled(
                    self.request.cancel_ctx, self.request.cancel_task
                )
            except BaseException:
                self.stop_event.set()
                raise

    def _is_stopped(self) -> bool:
        if self._is_deadline_exceeded():
            self.is_deadline_reached = True
            self.stop_event.set()
            return True
        return self.stop_event.is_set()

    async def _is_stopped_during_cooldown(self, delay_seconds: float) -> bool:
        deadline = time.monotonic() + max(0.0, delay_seconds)
        while True:
            if self._is_stopped():
                return True
            await self._check_cancelled()
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return self._is_stopped()
            sleep_slice = min(remaining, 1.0) if self.request.cancel_ctx is not None else remaining
            if await _is_stopped_during_sleep(self.stop_event, sleep_slice):
                return True

    def _plan_totals(self) -> tuple[int, int]:
        partitions = self.plan_by_field.get("partitions") or ()
        return sum(int(part["p"]) for part in partitions), sum(int(part["r"]) for part in partitions)

    def _checkpoint_completeness(self) -> dict[str, Any]:
        resume = self.request.resume_state
        completeness = dict(resume.completeness) if resume and resume.completeness else {}
        completeness[subject_token_fhir.PARTITION_PLAN_KEY] = self.plan_by_field
        return completeness

    async def _persist_checkpoint(self, next_url: str | None) -> None:
        saved_observed_total = self.observed_total
        total_pages, total_rows = self._plan_totals()
        await self.directory._save_pagination_checkpoint(
            self.request.checkpoint_context,
            self.request.resource_type,
            next_url=next_url,
            pages_processed=total_pages,
            rows_processed=total_rows,
            recent_url_hashes=[],
            completeness=self._checkpoint_completeness(),
        )
        if self.observed_total == saved_observed_total:
            self.has_unsaved_observed_total = False

    def _report_timing(self) -> None:
        callback = self.request.timing_progress_callback
        if not callable(callback):
            return
        total_pages, total_rows = self._plan_totals()
        callback(
            {
                "pages_fetched": total_pages,
                "rows_fetched": total_rows,
                "attempt_pages_fetched": self.attempt_pages,
                "attempt_rows_fetched": self.attempt_rows,
                "source_fetch_elapsed_ms": self.source_fetch_elapsed_ms,
                "stream_write_elapsed_seconds": self.stream_write_elapsed_seconds,
                "checkpoint_persist_elapsed_seconds": self.checkpoint_persist_elapsed_seconds,
                "completed_partitions": self.completed_partitions,
                "total_partitions": self.total_partitions,
            }
        )

    def _is_retryable(self, status_code: int | None, error: str | None) -> bool:
        if status_code in {403, 429, 500, 502, 503, 504}:
            return True
        return bool(self.directory._is_transient_source_fetch_failure(status_code, error))

    def _cooldown_delay(self, attempt: int, bundle: dict[str, Any] | None) -> float:
        retry_after = self.directory._source_retry_after_seconds(bundle, max_delay_seconds=600.0)
        base_delay = _TRANSIENT_COOLDOWN_DELAYS[min(attempt, len(_TRANSIENT_COOLDOWN_DELAYS) - 1)]
        return max(base_delay, float(retry_after)) if retry_after is not None else base_delay

    def _can_sleep(self, delay_seconds: float) -> bool:
        if self.request.deadline_at is None:
            return True
        return time.monotonic() + delay_seconds < self.request.deadline_at

    def _deferred_outcome(self, delay_seconds: float, elapsed_ms: int) -> _PageFetchOutcome:
        retry_ts = (
            datetime.datetime.now(datetime.UTC) + datetime.timedelta(seconds=max(1.0, delay_seconds))
        ).isoformat()
        return _PageFetchOutcome(
            status_code=None,
            bundle=None,
            error=_COOLDOWN_DEFERRED_ERROR,
            elapsed_ms=elapsed_ms,
            is_deadline=True,
            retry_not_before=retry_ts,
        )

    async def _wait_out_cooldown(self) -> _PageFetchOutcome | None:
        gate = self.runtime.cooldown_gate
        while True:
            wait_seconds = gate.cooldown_until - time.monotonic()
            if wait_seconds <= 0:
                return None
            if not self._can_sleep(wait_seconds):
                return self._deferred_outcome(wait_seconds, 0)
            if await self._is_stopped_during_cooldown(wait_seconds):
                return _PageFetchOutcome(
                    None, None, "subject_token_scan_stopped", 0, is_deadline=self.is_deadline_reached
                )

    async def _send_once(
        self,
        url: str,
        *,
        cursor_key: str,
        is_probe: bool = False,
    ) -> _PageFetchOutcome | None:
        gate = self.runtime.cooldown_gate
        cursor_token = source_proxy.PARTITION_CURSOR_KEY.set(cursor_key)
        try:
            while True:
                async with self.runtime.semaphore:
                    if self._is_stopped():
                        return _PageFetchOutcome(
                            None, None, "subject_token_scan_stopped", 0, is_deadline=self.is_deadline_reached
                        )
                    await self._check_cancelled()
                    if not is_probe and gate.is_recovering:
                        return None
                    remaining = gate.cooldown_until - time.monotonic()
                    if remaining <= 0:
                        status, body, error, elapsed = await self.directory._fetch_source_json(
                            self.request.source_record, url, timeout=self.request_timeout
                        )
                        return _PageFetchOutcome(status, body if isinstance(body, dict) else None, error, elapsed)
                wait_failure = await self._wait_out_cooldown()
                if wait_failure is not None:
                    return wait_failure
        finally:
            source_proxy.PARTITION_CURSOR_KEY.reset(cursor_token)

    async def _probe_cooldown_recovery(
        self,
        url: str,
        *,
        cursor_key: str,
        is_data_page: bool,
    ) -> _PageFetchOutcome | None:
        gate = self.runtime.cooldown_gate
        async with gate.probe_lock:
            if not gate.is_recovering:
                return None
            wait_failure = await self._wait_out_cooldown()
            if wait_failure is not None:
                return wait_failure
            generation = gate.throttle_generation
            probed = await self._send_once(url, cursor_key=f"{cursor_key}:probe", is_probe=True)
            assert probed is not None
            if probed.status_code == 200 and not probed.error and probed.bundle is not None:
                gate.record_success(is_data_page=is_data_page, expected_generation=generation)
            return probed

    async def _dispatch_single_attempt(
        self,
        url: str,
        *,
        cursor_key: str,
        is_data_page: bool,
    ) -> _PageFetchOutcome:
        gate = self.runtime.cooldown_gate
        while True:
            await self._check_cancelled()
            if self._is_stopped():
                return _PageFetchOutcome(
                    None, None, "subject_token_scan_stopped", 0, is_deadline=self.is_deadline_reached
                )
            if gate.is_recovering:
                sent = await self._probe_cooldown_recovery(url, cursor_key=cursor_key, is_data_page=is_data_page)
            else:
                generation = gate.throttle_generation
                sent = await self._send_once(url, cursor_key=cursor_key)
                if sent is not None and sent.status_code == 200 and not sent.error and sent.bundle is not None:
                    gate.record_success(is_data_page=is_data_page, expected_generation=generation)
            if sent is not None:
                return sent

    async def _fetch_url(
        self,
        url: str,
        *,
        cursor_key: str,
        is_data_page: bool = True,
    ) -> _PageFetchOutcome:
        """Fetch one URL with shared throttle recovery and bounded transient retries."""
        gate = self.runtime.cooldown_gate
        total_elapsed_ms = 0
        for attempt in range(len(_TRANSIENT_COOLDOWN_DELAYS) + 1):
            sent = await self._dispatch_single_attempt(url, cursor_key=cursor_key, is_data_page=is_data_page)
            total_elapsed_ms += sent.elapsed_ms
            if sent.status_code == 200 and not sent.error and sent.bundle is not None:
                return _PageFetchOutcome(200, sent.bundle, None, total_elapsed_ms)
            if sent.is_deadline or sent.error == "subject_token_scan_stopped":
                return _PageFetchOutcome(
                    sent.status_code,
                    sent.bundle,
                    sent.error,
                    total_elapsed_ms,
                    is_deadline=sent.is_deadline,
                    retry_not_before=sent.retry_not_before,
                )
            if sent.status_code == 403 and not gate.has_prior_success:
                return _PageFetchOutcome(sent.status_code, sent.bundle, sent.error or "http_403", total_elapsed_ms)
            if not self._is_retryable(sent.status_code, sent.error):
                return _PageFetchOutcome(
                    sent.status_code, sent.bundle, sent.error or f"http_{sent.status_code}", total_elapsed_ms
                )
            delay = self._cooldown_delay(attempt, sent.bundle)
            gate.record_throttle(delay)
            effective_delay = max(delay, gate.cooldown_until - time.monotonic())
            if attempt >= len(_TRANSIENT_COOLDOWN_DELAYS):
                return _PageFetchOutcome(
                    sent.status_code, sent.bundle, sent.error or f"http_{sent.status_code}", total_elapsed_ms
                )
            if not self._can_sleep(effective_delay):
                return self._deferred_outcome(effective_delay, total_elapsed_ms)
            if await self._is_stopped_during_cooldown(effective_delay):
                return _PageFetchOutcome(
                    None, None, "subject_token_scan_stopped", total_elapsed_ms, is_deadline=self.is_deadline_reached
                )
        return _PageFetchOutcome(None, None, "subject_token_transient_exhausted", total_elapsed_ms)

    def _split_bundle_entries(self, bundle: dict[str, Any]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        raw_entries = self.directory._bundle_entries(bundle)
        allowed_resources = set(self.insurer.resources)
        primary_entries: list[dict[str, Any]] = []
        included_entries: list[dict[str, Any]] = []
        for entry in raw_entries:
            resource = entry.get("resource")
            if not isinstance(resource, dict):
                continue
            resource_type = resource.get("resourceType")
            if resource_type == self.request.resource_type:
                primary_entries.append(entry)
            elif resource_type in allowed_resources:
                included_entries.append(entry)
        return primary_entries, included_entries

    async def _probe_offset_populated(
        self,
        *,
        offset: int,
        cursor_prefix: str,
    ) -> tuple[bool, _PageFetchOutcome | None]:
        url = subject_token_fhir.build_partition_url(
            self.insurer,
            self.request.resource_type,
            offset=offset,
            page_count=1,
            include_related=False,
        )
        confirmed_fast_empties = 0
        for attempt in range(3):
            cursor_key = f"{cursor_prefix}:p{offset}" + (f":r{attempt}" if attempt else "")
            outcome = await self._fetch_url(url, cursor_key=cursor_key, is_data_page=True)
            self.source_fetch_elapsed_ms += outcome.elapsed_ms
            if outcome.is_deadline or outcome.status_code != 200 or outcome.error or outcome.bundle is None:
                return False, outcome
            if not subject_token_plan.is_searchset_bundle(outcome.bundle):
                return False, _PageFetchOutcome(None, None, "subject_token_invalid_searchset", 0)
            self._record_observed_total(self._bundle_total_int(outcome.bundle))
            primary, _included = self._split_bundle_entries(outcome.bundle)
            if primary:
                return True, None
            is_trusted = self._is_trusted_empty_page(
                outcome.bundle, elapsed_ms=outcome.elapsed_ms, offset=offset, resolved_next=None, observed_total=None
            )
            confirmed_fast_empties = confirmed_fast_empties + 1 if is_trusted else 0
            if confirmed_fast_empties >= 2:
                return False, None
            if attempt < 2 and await _is_stopped_during_sleep(self.stop_event, _FALSE_EMPTY_RETRY_DELAYS[attempt]):
                return False, _PageFetchOutcome(None, None, "subject_token_scan_stopped", 0)
        return False, _PageFetchOutcome(None, None, "subject_token_probe_false_empty_exhausted", 0)

    async def _estimate_ceiling(
        self,
        *,
        initial_step: int,
        max_ceiling: int,
        cursor_prefix: str,
    ) -> tuple[int | None, _PageFetchOutcome | None]:
        """Fallback exponential + bounded binary probe when Bundle.total is unavailable."""
        populated, failure = await self._probe_offset_populated(offset=initial_step, cursor_prefix=cursor_prefix)
        if failure is not None:
            return None, failure
        if not populated:
            return initial_step, None
        low, high = initial_step, initial_step * 2
        while high <= max_ceiling:
            populated, failure = await self._probe_offset_populated(offset=high, cursor_prefix=cursor_prefix)
            if failure is not None:
                return None, failure
            if not populated:
                break
            low, high = high, high * 2
        for _ in range(3):
            if high - low <= subject_token_fhir.WINDOW_SIZE:
                break
            mid = ((low + high) // 2 // subject_token_fhir.PAGE_COUNT) * subject_token_fhir.PAGE_COUNT
            if mid <= low:
                break
            populated, failure = await self._probe_offset_populated(offset=mid, cursor_prefix=cursor_prefix)
            if failure is not None:
                return None, failure
            if populated:
                low = mid
            else:
                high = mid
        return high, None

    def _dedup_rows_by_model(
        self,
        rows_by_model: dict[type, list[dict[str, Any]]],
    ) -> tuple[dict[type, list[dict[str, Any]]], list[int]]:
        deduped_by_model: dict[type, list[dict[str, Any]]] = {}
        committed_digests: list[int] = []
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
                digest = _committed_digest(resource_type_name, rid)
                if digest in seen_batch_digests or digest in self.runtime.committed_ids:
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

    async def _write_prepared_chunks(self, chunks: list[subject_token_plan.PreparedCompactChunk]) -> int:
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
        if subject_token_fhir.PARTITION_PLAN_KEY in completeness and not _is_reset_checkpoint(
            resume, completeness[subject_token_fhir.PARTITION_PLAN_KEY]
        ):
            validated = subject_token_fhir.validate_partition_plan(
                completeness[subject_token_fhir.PARTITION_PLAN_KEY], self.request.resource_type, self.page_count_cap
            )
            self.plan_by_field = copy.deepcopy(validated)
            persisted_total = self.plan_by_field.get("observed_total")
            if isinstance(persisted_total, int) and persisted_total > 0:
                self.observed_total = persisted_total
            self._reopen_unscanned_windows()
            if not self.plan_by_field["partitions"] or all(
                part["s"] == "c" for part in self.plan_by_field["partitions"]
            ):
                if resume is not None and resume.next_url:
                    async with (
                        self.checkpoint_lock,
                        self.directory.source_checkpoint_transaction(
                            self.directory.db, schema=self.directory._schema()
                        ),
                    ):
                        await self._persist_checkpoint(None)
                return self._build_outcome(is_complete=True)
            return None
        seed_rows: list[dict[str, Any]] = []
        if self.request.resource_type == "Organization":
            plan_by_field, seed_rows, failure = await subject_token_plan.initialize_organization_plan(self)
        else:
            plan_by_field, failure = await subject_token_plan.initialize_collection_plan(
                self, resource_type=self.request.resource_type
            )
        if failure is not None or plan_by_field is None:
            return self._record_plan_failure(failure)
        self.plan_by_field = plan_by_field
        is_empty_plan = not plan_by_field["partitions"]
        cp_started = time.monotonic()
        committed_digests: list[int] = []
        async with (
            self.checkpoint_lock,
            self.directory.source_checkpoint_transaction(self.directory.db, schema=self.directory._schema()),
        ):
            if seed_rows:
                committed_digests = await self._write_models({self.request.model: seed_rows})
            await self._persist_checkpoint(None if is_empty_plan else self.request.checkpoint_start_url)
        self._record_committed_digests(committed_digests)
        self.checkpoint_persist_elapsed_seconds += max(0.0, time.monotonic() - cp_started)
        return self._build_outcome(is_complete=True) if is_empty_plan else None

    def _record_plan_failure(self, failure: _PageFetchOutcome | None) -> ResourceFetchResult:
        if failure is not None and failure.is_deadline:
            self.is_deadline_reached = True
            self.retry_not_before = failure.retry_not_before
        elif failure is not None:
            self.fatal_error = failure.error or f"http_{failure.status_code}"
            self.fatal_diagnostic_by_field = failure.diagnostic_by_field
            self.retry_not_before = failure.retry_not_before
        else:
            self.fatal_error = "subject_token_plan_initialization_failed"
        return self._build_outcome(is_complete=False)

    def _is_committed_raw_resource(self, raw_resource: dict[str, Any]) -> bool:
        raw_rt = raw_resource.get("resourceType")
        raw_id = raw_resource.get("id")
        if not isinstance(raw_rt, str) or not isinstance(raw_id, str):
            return False
        return _committed_digest(raw_rt, subject_token_fhir.normalize_id(raw_id)) in self.runtime.committed_ids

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
            raw_resource = entry["resource"]
            if not self.request.retain_rows and self._is_committed_raw_resource(raw_resource):
                primary_parsed += 1
                continue
            parsed = self.directory.parse_fhir_resource(
                source_id,
                raw_resource,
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
            raw_resource = entry["resource"]
            if self._is_committed_raw_resource(raw_resource):
                continue
            parsed = self.directory.parse_fhir_resource(
                source_id,
                raw_resource,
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
            effective_total = self._effective_total()
            has_unscanned_total = (
                effective_total is not None
                and pending_flush.new_offset < effective_total
                and (pending_flush.part["en"] is None or pending_flush.new_offset < pending_flush.part["en"])
            )
            if pending_flush.mark_complete and not has_unscanned_total:
                pending_flush.part["s"] = "c"
                if not is_already_complete:
                    completed_delta += 1
        return completed_delta

    def _dedup_prepared_chunks(
        self,
        chunks: list[subject_token_plan.PreparedCompactChunk],
    ) -> tuple[list[subject_token_plan.PreparedCompactChunk], list[int]]:
        """Exclude rows committed by concurrent partitions before writing prepared compact chunks."""
        assert self.fast_path is not None
        kept_chunks: list[subject_token_plan.PreparedCompactChunk] = []
        fresh_digests: list[int] = []
        seen_group_digests: set[int] = set()
        for chunk in chunks:
            resource_type_name = self.directory.RESOURCE_TYPES_BY_MODEL.get(chunk.model, "")
            remaining_rows: list[dict[str, Any]] = []
            chunk_digests: list[int] = []
            for resource_row in chunk.rows:
                rid = resource_row.get("resource_id")
                if not isinstance(rid, str) or not rid:
                    continue
                digest = _committed_digest(resource_type_name, rid)
                if digest in seen_group_digests or digest in self.runtime.committed_ids:
                    continue
                seen_group_digests.add(digest)
                remaining_rows.append(resource_row)
                chunk_digests.append(digest)
            if not remaining_rows:
                continue
            fresh_digests.extend(chunk_digests)
            if len(remaining_rows) == len(chunk.rows):
                kept_chunks.append(chunk)
            else:
                kept_chunks.append(
                    subject_token_plan.rebuild_compact_v2_chunk(self.fast_path, chunk.model, remaining_rows)
                )
        return kept_chunks, fresh_digests

    async def _write_group_rows(self, group: list[_PendingFlush], *, has_prepared: bool) -> tuple[int, list[int]]:
        if has_prepared:
            raw_chunks = [chunk for pending_flush in group for chunk in (pending_flush.prepared_chunks or ())]
            if not raw_chunks:
                return 0, []
            deduped_chunks, fresh_digests = self._dedup_prepared_chunks(raw_chunks)
            fast_written = await self._write_prepared_chunks(deduped_chunks) if deduped_chunks else 0
            return fast_written, fresh_digests
        rows_by_model: dict[type, list[dict[str, Any]]] = {}
        for pending_flush in group:
            for model, model_rows in pending_flush.rows_by_model.items():
                rows_by_model.setdefault(model, []).extend(model_rows)
        return 0, await self._write_models(rows_by_model)

    async def _write_coalesced_group(self, group: list[_PendingFlush]) -> int:
        snapshots = [(pending_flush.part, copy.deepcopy(pending_flush.part)) for pending_flush in group]
        has_prepared = self.fast_path is not None and all(
            pending_flush.prepared_chunks is not None for pending_flush in group
        )
        cp_started = time.monotonic()
        completed_delta = 0
        fast_written = 0
        committed_digests: list[int] = []
        try:
            async with self.directory.source_checkpoint_transaction(self.directory.db, schema=self.directory._schema()):
                fast_written, committed_digests = await self._write_group_rows(group, has_prepared=has_prepared)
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
            "Insurer %s %s progress: partitions=%s/%s rows=%s pages=%s written=%s included=%s rate=%.0f rows/s",
            self.insurer.entry_id,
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
                break
            try:
                total_fast_written += await self._write_coalesced_group(group)
            except BaseException as exc:
                self._resolve_flush_group(group, exc)
                raise
            self._resolve_flush_group(group)
        return total_fast_written

    async def _flush_cursor(self, cursor: _PartitionCursor, *, mark_complete: bool) -> None:
        if (
            cursor.buffered_total_count == 0
            and cursor.added_pages == 0
            and not mark_complete
            and not self.has_unsaved_observed_total
        ):
            return
        rows_by_model = {model: list(model_rows) for model, model_rows in cursor.buffered_by_model.items()}
        total_row_count = cursor.buffered_total_count
        added_pages = cursor.added_pages
        added_primary_rows = cursor.added_primary_rows
        new_offset = cursor.offset
        new_pages = cursor.pages
        new_rows = cursor.rows
        cursor.clear_buffers()
        prepared_chunks: list[subject_token_plan.PreparedCompactChunk] | None = None
        committed_digests: list[int] | None = None
        if self.fast_path is not None:
            deduped_by_model, committed_digests = self._dedup_rows_by_model(rows_by_model)
            if deduped_by_model:
                prepared_chunks = await asyncio.to_thread(
                    subject_token_plan.prepare_compact_v2_chunks, self.directory, self.fast_path, deduped_by_model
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
        self, cursor: _PartitionCursor, *, page_count_override: int | None = None
    ) -> tuple[str, int]:
        part = cursor.part
        plan_page_count = int(self.plan_by_field["page_count"])
        remaining_in_window = (part["en"] - cursor.offset) if part["en"] is not None else plan_page_count
        desired_count = max(1, min(plan_page_count, remaining_in_window))
        if page_count_override is not None:
            desired_count = max(1, min(desired_count, page_count_override))
        url = subject_token_fhir.build_partition_url(
            self.insurer,
            self.request.resource_type,
            offset=cursor.offset,
            page_count=desired_count,
            include_related=True,
        )
        return url, desired_count

    def _bundle_total_int(self, bundle: dict[str, Any]) -> int | None:
        raw_total = bundle.get("total")
        if isinstance(raw_total, int) and not isinstance(raw_total, bool) and raw_total >= 0:
            return raw_total
        return None

    def _is_trusted_empty_page(
        self,
        bundle: dict[str, Any],
        *,
        elapsed_ms: int,
        offset: int,
        resolved_next: str | None,
        observed_total: int | None,
    ) -> bool:
        if resolved_next is not None:
            return False
        page_total = self._bundle_total_int(bundle)
        required_total = max(
            (total for total in (page_total, observed_total, self.observed_total) if total is not None),
            default=None,
        )
        if required_total is not None and offset < required_total:
            return False
        if elapsed_ms < _SUSPECT_TIMEOUT_MS:
            return True
        return bool(page_total is not None and page_total > 0 and offset >= page_total)

    async def _fetch_verified_page(self, cursor: _PartitionCursor) -> _VerifiedPage:
        """Fetch one page and verify empty HTTP 200 responses against silent gateway timeouts."""
        part = cursor.part
        is_bounded_window = part["en"] is not None and cursor.offset < part["en"]
        confirmed_empties = 0
        end_totals: list[int | None] = []
        prior_total = self._data_page_reference_total(cursor)
        for empty_retry in range(len(_FALSE_EMPTY_RETRY_DELAYS) + 1):
            fallback_count = _EMPTY_RETRY_FALLBACK_COUNTS.get(empty_retry)
            page_url, requested_count = self._build_current_url(cursor, page_count_override=fallback_count)
            cursor_key = f"{self.request.resource_type}:{part['id']}" + (f":e{empty_retry}" if empty_retry else "")
            outcome = await self._fetch_url(page_url, cursor_key=cursor_key, is_data_page=True)
            self.source_fetch_elapsed_ms += outcome.elapsed_ms
            if outcome.is_deadline or outcome.status_code != 200 or outcome.error or outcome.bundle is None:
                return _VerifiedPage(page_url=page_url, requested_page_count=requested_count, failure=outcome)
            if not subject_token_plan.is_searchset_bundle(outcome.bundle):
                err = _PageFetchOutcome(None, None, "subject_token_invalid_searchset", 0)
                return _VerifiedPage(page_url=page_url, requested_page_count=requested_count, failure=err)
            primary, included = self._split_bundle_entries(outcome.bundle)
            try:
                resolved_next = subject_token_fhir.next_link(
                    self.directory, self.request.source_record, page_url, outcome.bundle
                )
            except ValueError as exc:
                err = _PageFetchOutcome(None, None, str(exc), 0)
                return _VerifiedPage(page_url=page_url, requested_page_count=requested_count, failure=err)
            page_total = self._bundle_total_int(outcome.bundle)
            if page_total is not None and page_total > 0:
                cursor.observed_total = max(cursor.observed_total or 0, page_total)
                self._record_observed_total(page_total)
            if primary:
                if page_total is not None and page_total > 0:
                    self.data_page_total = max(self.data_page_total or 0, page_total)
                return _VerifiedPage(
                    primary, included, resolved_next, page_url, requested_count, bundle_total=page_total
                )
            is_trusted = self._is_trusted_empty_page(
                outcome.bundle,
                elapsed_ms=outcome.elapsed_ms,
                offset=cursor.offset,
                resolved_next=resolved_next,
                observed_total=cursor.observed_total,
            )
            is_clean_end = resolved_next is None and outcome.elapsed_ms < _SUSPECT_TIMEOUT_MS
            end_totals.append(page_total if is_clean_end else -1)
            confirmed_empties = confirmed_empties + 1 if is_trusted else 0
            if confirmed_empties >= (3 if is_bounded_window else 2):
                return _VerifiedPage(page_url=page_url, requested_page_count=requested_count, is_verified_end=True)
            if empty_retry >= len(_FALSE_EMPTY_RETRY_DELAYS):
                break
            if await self._is_stopped_before_empty_retry(cursor, outcome.elapsed_ms, empty_retry):
                err = _PageFetchOutcome(
                    None, None, "subject_token_scan_stopped", 0, is_deadline=self.is_deadline_reached
                )
                return _VerifiedPage(page_url=page_url, requested_page_count=requested_count, failure=err)
        if self._is_overcounted_end_accepted(cursor, prior_total, end_totals):
            return _VerifiedPage(page_url=page_url, requested_page_count=requested_count, is_verified_end=True)
        exhausted = _VerifiedPage(failure=_PageFetchOutcome(None, None, "subject_token_false_empty_exhausted", 0))
        return await self._serve_around_unservable_rows(cursor, page_url) or exhausted

    async def _fetch_single_row(
        self, cursor: _PartitionCursor, offset: int
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]], int | None] | _PageFetchOutcome:
        url = subject_token_fhir.build_partition_url(
            self.insurer, self.request.resource_type, offset=offset, page_count=1, include_related=True
        )
        cursor_key = f"{self.request.resource_type}:{cursor.part['id']}:row"
        outcome = await self._fetch_url(url, cursor_key=cursor_key, is_data_page=True)
        self.source_fetch_elapsed_ms += outcome.elapsed_ms
        if outcome.is_deadline or outcome.status_code != 200 or outcome.error or outcome.bundle is None:
            return outcome
        if not subject_token_plan.is_searchset_bundle(outcome.bundle):
            return _PageFetchOutcome(None, None, "subject_token_invalid_searchset", 0)
        primary, included = self._split_bundle_entries(outcome.bundle)
        return primary, included, self._bundle_total_int(outcome.bundle)

    async def _serve_around_unservable_rows(self, cursor: _PartitionCursor, page_url: str) -> _VerifiedPage | None:
        """Serve a dropped page row by row, skipping only isolated records the server cannot return.

        Some servers answer every page that contains one bad record with an empty searchset of total 0. A row is
        skipped only when that answer repeats after a delay and a later row within the probe span is served with a
        positive total; an outage, an error or too many skips per resource still fails the page.
        """
        reference_total = self._data_page_reference_total(cursor)
        window_end = cursor.part["en"] if cursor.part["en"] is not None else reference_total
        if not reference_total or window_end is None:
            return None
        primary_rows: list[dict[str, Any]] = []
        included_rows: list[dict[str, Any]] = []
        holes: list[int] = []
        last_served = -1
        for offset in range(cursor.offset, min(cursor.offset + _UNSERVABLE_PROBE_SPAN, reference_total, window_end)):
            probe = await self._fetch_single_row(cursor, offset)
            if not isinstance(probe, _PageFetchOutcome) and not probe[0] and probe[2] == 0:
                if primary_rows:
                    break  # serve the rows before this hole; the next page starts at it with a full probe span
                if await _is_stopped_during_sleep(self.stop_event, _UNSERVABLE_RECHECK_DELAY):
                    probe = _PageFetchOutcome(
                        None, None, "subject_token_scan_stopped", 0, is_deadline=self.is_deadline_reached
                    )
                else:
                    probe = await self._fetch_single_row(cursor, offset)
            if isinstance(probe, _PageFetchOutcome):
                return _VerifiedPage(page_url=page_url, failure=probe)
            served_rows, related_rows, total = probe
            if not served_rows and total == 0:
                holes.append(offset)
                continue
            if len(served_rows) != 1 or not total:
                return None
            primary_rows += served_rows
            included_rows += related_rows
            last_served = offset
            self.data_page_total = max(self.data_page_total or 0, total)
            if holes:
                break
        if not primary_rows or (holes and holes[-1] > last_served):
            return None
        if holes and not self._is_unservable_skip_recorded(cursor, holes, reference_total):
            return None
        served = len(primary_rows) + len(holes)
        return _VerifiedPage(
            primary_rows, included_rows, None, page_url, served, bundle_total=self.data_page_total, skipped=len(holes)
        )

    def _is_unservable_skip_recorded(self, cursor: _PartitionCursor, holes: list[int], reference_total: int) -> bool:
        skipped_rows = set(self.plan_by_field.get("skipped_rows") or ()) | set(holes)
        bound = max(_MIN_UNSERVABLE_ROW_BOUND, reference_total // _UNSERVABLE_ROW_BOUND_DIVISOR)
        if len(skipped_rows) > bound:
            _LOGGER.error(
                "Insurer %s unservable rows exceed bound: resource=%s part=%s rows=%s bound=%s",
                self.insurer.entry_id,
                self.request.resource_type,
                cursor.part["id"],
                len(skipped_rows),
                bound,
            )
            return False
        self.plan_by_field["skipped_rows"] = sorted(skipped_rows)
        self.has_unsaved_observed_total = True
        _LOGGER.warning(
            "Insurer %s skipped unservable rows: resource=%s part=%s offsets=%s total_skipped=%s",
            self.insurer.entry_id,
            self.request.resource_type,
            cursor.part["id"],
            holes,
            len(skipped_rows),
        )
        return True

    def _is_retryable_partition_failure(self, failure: _PageFetchOutcome) -> bool:
        return failure.error in {"subject_token_false_empty_exhausted", "subject_token_transient_exhausted"} or (
            self._is_retryable(failure.status_code, failure.error)
        )

    def _record_retry_not_before(self, candidate: str | None) -> None:
        if candidate is None:
            return
        if self.retry_not_before is None:
            self.retry_not_before = candidate
            return
        try:
            if datetime.datetime.fromisoformat(candidate) > datetime.datetime.fromisoformat(self.retry_not_before):
                self.retry_not_before = candidate
        except ValueError:
            self.retry_not_before = max(self.retry_not_before, candidate)

    async def _handle_partition_failure(self, cursor: _PartitionCursor, failure: _PageFetchOutcome) -> None:
        await self._flush_cursor(cursor, mark_complete=False)
        if failure.is_deadline or failure.error == _COOLDOWN_DEFERRED_ERROR:
            self.is_deadline_reached = True
            self._record_retry_not_before(failure.retry_not_before)
            self.stop_event.set()
            return
        if failure.error == "subject_token_scan_stopped":
            return
        part_id = str(cursor.part["id"])
        retries_used = self.transient_retries_by_part.get(part_id, 0)
        if self._is_retryable_partition_failure(failure) and retries_used < _MAX_PARTITION_TRANSIENT_RETRIES:
            self.transient_retries_by_part[part_id] = retries_used + 1
            await self.active_queue.put(cursor.part)
            return
        self.fatal_error = failure.error or f"http_{failure.status_code}"
        self.fatal_diagnostic_by_field = failure.diagnostic_by_field
        self._record_retry_not_before(failure.retry_not_before)
        self.stop_event.set()

    async def _run_partition(self, part: dict[str, Any]) -> None:
        cursor = _PartitionCursor.from_part(part)
        while not self._is_stopped():
            await self._check_cancelled()
            if part["en"] is not None and cursor.offset >= part["en"]:
                await self._flush_cursor(cursor, mark_complete=True)
                return
            verified = await self._fetch_verified_page(cursor)
            if verified.failure is not None:
                await self._handle_partition_failure(cursor, verified.failure)
                return
            if verified.is_verified_end:
                await self._flush_cursor(cursor, mark_complete=True)
                if part["s"] == "c":
                    return
                continue
            if verified.bundle_total is not None and verified.bundle_total > 0:
                cursor.observed_total = max(cursor.observed_total or 0, verified.bundle_total)
                self._record_observed_total(verified.bundle_total)
            primary_count = self._parse_and_buffer(cursor, verified.primary, verified.included, verified.page_url)
            served_count = len(verified.primary) + verified.skipped
            cursor.last_page_short = served_count < verified.requested_page_count
            cursor.offset += served_count
            cursor.pages += 1
            cursor.rows += primary_count
            cursor.added_pages += 1
            cursor.added_primary_rows += primary_count
            is_window_done = part["en"] is not None and cursor.offset >= part["en"]
            required_total = max(
                (total for total in (verified.bundle_total, cursor.observed_total, self.observed_total) if total),
                default=None,
            )
            has_more_reported = required_total is not None and required_total > cursor.offset
            is_short_tail = (
                verified.resolved_next is None
                and served_count < verified.requested_page_count
                and not has_more_reported
            )
            if is_window_done or is_short_tail:
                await self._flush_cursor(cursor, mark_complete=True)
                if part["s"] == "c":
                    return
                continue
            if cursor.buffered_total_count >= _WORKER_FLUSH_THRESHOLD_ROWS:
                await self._flush_cursor(cursor, mark_complete=False)
        await self._flush_cursor(cursor, mark_complete=False)

    async def _worker_loop(self) -> None:
        while not self._is_stopped():
            await self._check_cancelled()
            try:
                part = self.active_queue.get_nowait()
            except asyncio.QueueEmpty:
                return
            try:
                await self._run_partition(part)
            finally:
                self.active_queue.task_done()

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
            error=None if is_complete else self.fatal_error,
            deadline_reached=self.is_deadline_reached,
            retry_not_before=self.retry_not_before,
            fetch_mode="checkpointed_paged",
            fetch_diagnostic=self.fatal_diagnostic_by_field,
            source_fetch_elapsed_ms=self.source_fetch_elapsed_ms,
            stream_write_elapsed_seconds=self.stream_write_elapsed_seconds,
            checkpoint_persist_elapsed_seconds=self.checkpoint_persist_elapsed_seconds,
        )

    async def _run_active_windows(self, partitions: list[dict[str, Any]]) -> None:
        self.completed_partitions = sum(1 for part in partitions if part["s"] == "c")
        for part in partitions:
            if part["s"] == "a":
                self.active_queue.put_nowait(part)
        worker_count = max(1, min(subject_token_fhir.partition_concurrency(), self.active_queue.qsize() or 1))
        workers = [asyncio.create_task(self._worker_loop()) for _ in range(worker_count)]
        try:
            await asyncio.gather(*workers)
        except BaseException:
            self.stop_event.set()
            for worker in workers:
                worker.cancel()
            await asyncio.gather(*workers, return_exceptions=True)
            raise

    async def fetch_partitioned_rows(self) -> ResourceFetchResult:
        """Initialize or resume the partition plan and drive parallel workers."""
        early_result = await self._prepare_plan()
        if early_result is not None:
            return early_result
        partitions = self.plan_by_field["partitions"]
        self.total_partitions = len(partitions)
        for _round in range(_MAX_REOPEN_ROUNDS):
            await self._run_active_windows(partitions)
            if self.fatal_error is not None or self.is_deadline_reached or not self._reopen_unscanned_windows():
                break
        else:
            self.fatal_error = "subject_token_window_reconciliation_exhausted"
        await self._check_cancelled()
        is_complete = bool(
            self.fatal_error is None and not self.is_deadline_reached and all(part["s"] == "c" for part in partitions)
        )
        if is_complete:
            async with (
                self.checkpoint_lock,
                self.directory.source_checkpoint_transaction(self.directory.db, schema=self.directory._schema()),
            ):
                await self._persist_checkpoint(None)
        return self._build_outcome(is_complete=is_complete)


async def maybe_fetch_resource_rows(directory: Any, **request_fields: Any) -> ResourceFetchResult | None:
    """Handle partitioned collections for public Subject-Token insurer directories."""
    source_record = request_fields["source_record"]
    resource_type = request_fields["resource_type"]
    insurer = subject_token_fhir.insurer_for_source(directory, source_record)
    if insurer is None or resource_type not in subject_token_fhir.PARTITIONED_RESOURCES:
        return None
    request = SubjectTokenPartitionRequest(**request_fields)
    return await SubjectTokenPartitionRunner(directory, insurer, request).fetch_partitioned_rows()

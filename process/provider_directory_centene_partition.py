# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Checkpointed adaptive _lastUpdated bisection scanner for Centene Corporation."""

from __future__ import annotations

import asyncio
import copy
import datetime
import hashlib
import logging
import time
from dataclasses import dataclass, field
from typing import Any

from process import provider_directory_centene as centene
from process import provider_directory_source_proxy as source_proxy
from process.provider_directory_fetch_types import ResourceFetchResult

_LOGGER = logging.getLogger(__name__)

_TRANSIENT_COOLDOWN_DELAYS = (2.0, 5.0, 15.0, 30.0, 60.0, 120.0)
_MAX_BLEED_RETRIES = 6
_MAX_1MS_NEXT_PAGES = 100
_MAX_COMMIT_BATCH_ROWS = 4000
_CHECKPOINT_LEAF_FLUSH_INTERVAL = 200
_MAX_COMMITTED_DIGEST_CACHE = 4_000_000
_MAX_ACTIVE_RUNTIMES = 4
_PROGRESS_LOG_ROW_INTERVAL = 25_000
_COOLDOWN_DEFERRED_ERROR = "centene_cooldown_deferred"
_TRANSIENT_HTTP_STATUSES = frozenset({408, 429, 500, 502, 503, 504})
_WIDE_SPLIT_HTTP_STATUSES = frozenset({408, 500, 502, 503, 504})
_DAY_MS = 86_400_000
_SIX_HOURS_MS = 6 * 3_600_000
_WEEK_MS = 7 * _DAY_MS


@dataclass
class _SharedCooldownGate:
    """Coordinate shared throttle pauses and single-probe recovery across active workers."""

    is_recovering: bool = False
    cooldown_until: float = 0.0
    throttle_generation: int = 0
    probe_lock: asyncio.Lock = field(default_factory=asyncio.Lock)

    def record_success(self, *, expected_generation: int | None = None) -> None:
        """Clear recovery state unless a newer throttle fired during the probe."""
        if expected_generation is not None and self.throttle_generation != expected_generation:
            return
        self.is_recovering = False
        self.cooldown_until = 0.0

    def record_throttle(self, delay_seconds: float) -> None:
        """Activate a shared cooldown window across workers in the run."""
        self.throttle_generation += 1
        self.is_recovering = True
        if delay_seconds > 0:
            self.cooldown_until = max(self.cooldown_until, time.monotonic() + delay_seconds)


@dataclass
class _RunRuntime:
    """Run-scoped concurrency/isolation gate, cooldown gate, and 96-bit dedup digest cache."""

    concurrency: int
    gate: centene._IsolatedConcurrencyGate = field(init=False)
    cooldown_gate: _SharedCooldownGate = field(default_factory=_SharedCooldownGate)
    committed_digests: set[bytes] = field(default_factory=set)

    def __post_init__(self) -> None:
        self.gate = centene._IsolatedConcurrencyGate(self.concurrency)


_RUNTIMES_BY_KEY: dict[tuple[int, str, str], _RunRuntime] = {}


def _run_runtime(request: CentenePartitionRequest) -> _RunRuntime:
    loop_id = id(asyncio.get_running_loop())
    root_run_id = getattr(request.checkpoint_context, "acquisition_root_run_id", None) or request.run_id or "default"
    key = (loop_id, str(request.source_record.get("source_id") or centene.SOURCE_ID), str(root_run_id))
    runtime = _RUNTIMES_BY_KEY.get(key)
    desired_concurrency = centene.partition_concurrency()
    if runtime is None or runtime.concurrency != desired_concurrency:
        if len(_RUNTIMES_BY_KEY) >= _MAX_ACTIVE_RUNTIMES:
            _RUNTIMES_BY_KEY.pop(next(iter(_RUNTIMES_BY_KEY)), None)
        runtime = _RunRuntime(concurrency=desired_concurrency)
        _RUNTIMES_BY_KEY[key] = runtime
    return runtime


def clear_runtimes() -> None:
    """Clear run-scoped caches (used in tests)."""
    _RUNTIMES_BY_KEY.clear()


def release_runtime(source_id: str, run_id: str | None) -> None:
    """Release committed-digest dedup memory after one run completes."""
    target_source = str(source_id or centene.SOURCE_ID)
    for key in [k for k in _RUNTIMES_BY_KEY if k[1] == target_source and (run_id is None or k[2] == str(run_id))]:
        _RUNTIMES_BY_KEY.pop(key, None)


def _observation_digest(
    resource_type: str,
    resource_id: str,
    last_updated: str | None = None,
    version_id: str | None = None,
) -> bytes:
    return hashlib.blake2b(
        f"{resource_type}:{resource_id}:{last_updated or ''}:{version_id or ''}".encode(),
        digest_size=12,
    ).digest()


def _row_meta_tokens(parsed_row: dict[str, Any]) -> tuple[str | None, str | None]:
    fhir_meta = parsed_row.get("fhir_meta")
    if not isinstance(fhir_meta, dict):
        payload = parsed_row.get("payload_json")
        fhir_meta = payload.get("fhir_meta") if isinstance(payload, dict) else None
    if not isinstance(fhir_meta, dict):
        return None, None
    lu = fhir_meta.get("lastUpdated")
    vid = fhir_meta.get("versionId")
    return (lu if isinstance(lu, str) else None), (vid if isinstance(vid, str) else None)


def _entry_ids(entries: list[dict[str, Any]]) -> set[str]:
    return {
        entry["resource"]["id"]
        for entry in entries
        if isinstance(entry.get("resource"), dict) and isinstance(entry["resource"].get("id"), str)
    }


def _url_digest(url: str) -> str:
    return hashlib.blake2b(url.encode("utf-8"), digest_size=12).hexdigest()


def _datetime_to_utc_ms(dt: datetime.datetime) -> int:
    delta = dt.astimezone(datetime.UTC) - centene._UTC_EPOCH
    return int(delta // datetime.timedelta(milliseconds=1))


def build_initial_intervals(*, now_utc: datetime.datetime | None = None) -> tuple[int, list[list[int]]]:
    """Build exact disjoint half-open [start_ms, end_ms) intervals in reverse chronological stack order."""
    current = (now_utc or datetime.datetime.now(datetime.UTC)).astimezone(datetime.UTC)
    today_midnight = datetime.datetime(current.year, current.month, current.day, tzinfo=datetime.UTC)
    end_bound = today_midnight + datetime.timedelta(days=2)
    end_bound_ms = _datetime_to_utc_ms(end_bound)
    recent_cutoff_ms = max(centene.START_EPOCH_MS, _datetime_to_utc_ms(today_midnight - datetime.timedelta(days=7)))
    current_year_start_ms = _datetime_to_utc_ms(datetime.datetime(current.year, 1, 1, tzinfo=datetime.UTC))

    intervals: list[list[int]] = []
    # 1. Historical empty witness year [2020-01-01, 2021-01-01)
    y2021_ms = _datetime_to_utc_ms(datetime.datetime(2021, 1, 1, tzinfo=datetime.UTC))
    if centene.START_EPOCH_MS < min(y2021_ms, end_bound_ms):
        intervals.append([centene.START_EPOCH_MS, min(y2021_ms, end_bound_ms)])

    # 2. Quarterly slices for completed years 2021 .. current.year - 1
    for year in range(2021, current.year):
        quarter_starts = [
            _datetime_to_utc_ms(datetime.datetime(year, month, 1, tzinfo=datetime.UTC)) for month in (1, 4, 7, 10)
        ]
        quarter_starts.append(_datetime_to_utc_ms(datetime.datetime(year + 1, 1, 1, tzinfo=datetime.UTC)))
        for idx in range(4):
            seg_start = quarter_starts[idx]
            seg_end = min(quarter_starts[idx + 1], end_bound_ms)
            if seg_start < seg_end:
                intervals.append([seg_start, seg_end])

    # 3. Weekly slices for current year up to recent_cutoff_ms
    cursor = max(current_year_start_ms, intervals[-1][1] if intervals else centene.START_EPOCH_MS)
    while cursor < recent_cutoff_ms:
        nxt = min(cursor + _WEEK_MS, recent_cutoff_ms, end_bound_ms)
        if cursor < nxt:
            intervals.append([cursor, nxt])
        cursor = nxt

    # 4. 6-hour slices for the most recent 7 days through today + 2 days
    cursor = max(cursor, recent_cutoff_ms)
    while cursor < end_bound_ms:
        nxt = min(cursor + _SIX_HOURS_MS, end_bound_ms)
        if cursor < nxt:
            intervals.append([cursor, nxt])
        cursor = nxt

    # Reverse so LIFO pending.pop() visits intervals in strict chronological order (oldest -> newest).
    intervals.reverse()
    return end_bound_ms, intervals


def build_initial_plan(resource_type: str, *, now_utc: datetime.datetime | None = None) -> dict[str, Any]:
    """Create a fresh durable _lastUpdated bisection plan for one Centene collection."""
    end_bound_ms, pending = build_initial_intervals(now_utc=now_utc)
    return {
        "kind": "centene_time_bisect_v1",
        "resource_type": resource_type,
        "start_ms": centene.START_EPOCH_MS,
        "end_ms": end_bound_ms,
        "pending": pending,
        "pages": 0,
        "rows": 0,
        "leaves": 0,
        "splits": 0,
        "bleed_retries": 0,
    }


def split_interval(start_ms: int, end_ms: int) -> list[list[int]]:
    """Split [start_ms, end_ms) into exact disjoint sub-intervals ordered chronologically."""
    span_ms = end_ms - start_ms
    if span_ms <= 1:
        return [[start_ms, end_ms]]
    ways = 4 if span_ms >= centene.QUARTER_SPLIT_MIN_SPAN_MS else 2
    boundaries = [start_ms + (span_ms * idx) // ways for idx in range(ways)]
    boundaries.append(end_ms)
    sub_intervals: list[list[int]] = []
    for idx in range(ways):
        left, right = boundaries[idx], boundaries[idx + 1]
        if left < right:
            sub_intervals.append([left, right])
    return sub_intervals


@dataclass(frozen=True)
class CentenePartitionRequest:
    """Immutable parameters for one Centene collection scan."""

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


@dataclass
class _BurstAccumulator:
    """Mutable accumulator for 1ms bulk-load burst harvesting without nonlocal bindings."""

    entries_by_key: dict[tuple[str, str | None, str | None], dict[str, Any]] = field(default_factory=dict)
    pages_fetched: int = 0
    bleed_retries: int = 0

    def absorb(self, page_entries: list[dict[str, Any]]) -> int:
        """Record unique observations by (resource_id, lastUpdated, versionId) and return count added."""
        added = 0
        for entry in page_entries:
            res = entry.get("resource")
            rid = res.get("id") if isinstance(res, dict) else None
            if isinstance(rid, str) and rid:
                meta = res.get("meta") if isinstance(res.get("meta"), dict) else {}
                lu = meta.get("lastUpdated") if isinstance(meta.get("lastUpdated"), str) else None
                vid = meta.get("versionId") if isinstance(meta.get("versionId"), str) else None
                key = (rid, lu, vid)
                if key not in self.entries_by_key:
                    self.entries_by_key[key] = entry
                    added += 1
        return added


@dataclass(frozen=True)
class _BurstWalkSpec:
    """Parameters describing one isolated 1ms cursor chain walk."""

    start_ms: int
    end_ms: int
    start_url: str
    first_next_url: str | None
    key_prefix: str
    initial_ids: frozenset[str]
    bundle_total: int | None
    allow_unresolved_cycle: bool


@dataclass(frozen=True)
class _OverflowSlice:
    """Parameters describing an overflowing interval ready to split or harvest as a 1ms burst."""

    interval: list[int]
    entries: list[dict[str, Any]]
    resolved_next: str | None
    url: str
    cursor_key: str
    added_pages: int
    added_bleeds: int
    bundle_total: int | None = None


@dataclass(frozen=True)
class _BufferedFlushBatch:
    """Snapshot of buffered rows and completed leaves for one atomic checkpoint flush."""

    batch_rows: list[dict[str, Any]]
    batch_leaves: list[list[int]]
    frontier_intervals: list[list[int]]
    added_pages: int
    added_rows: int
    added_leaves: int
    added_splits: int
    added_bleeds: int


@dataclass(frozen=True)
class _WindowFetchSpec:
    """Parameters describing one verified window Bundle request."""

    url: str
    start_ms: int
    end_ms: int
    cursor_key: str
    timeout: int
    fast_split_wide: bool
    force_isolated: bool = False


@dataclass
class _FetchLoopState:
    """Mutable retry counters for one _fetch_verified_bundle loop."""

    total_elapsed_ms: int = 0
    transient_attempt: int = 0
    bleed_attempt: int = 0


@dataclass(frozen=True)
class _WindowFetchOutcome:
    status_code: int | None
    entries: list[dict[str, Any]]
    resolved_next: str | None
    error: str | None
    elapsed_ms: int
    is_deadline: bool = False
    should_bisect: bool = False
    bleed_retries: int = 0
    retry_not_before: str | None = None
    diagnostic_by_field: dict[str, Any] | None = None
    bundle_total: int | None = None


async def _is_stopped_during_sleep(stop_event: asyncio.Event, delay_seconds: float) -> bool:
    if delay_seconds <= 0:
        return stop_event.is_set()
    try:
        await asyncio.wait_for(stop_event.wait(), timeout=delay_seconds)
        return True
    except TimeoutError:
        return stop_event.is_set()


def _is_timeout_error(status_code: int | None, error: str | None) -> bool:
    if status_code in _WIDE_SPLIT_HTTP_STATUSES:
        return True
    if not error:
        return False
    lowered = error.lower()
    return "timeout" in lowered or "timed out" in lowered


def _is_failed_outcome(outcome: _WindowFetchOutcome) -> bool:
    return outcome.is_deadline or outcome.error is not None or outcome.status_code != 200


class CentenePartitionRunner:
    """Execute one checkpointed anti-bleed _lastUpdated bisection scan for Centene."""

    def __init__(self, directory: Any, request: CentenePartitionRequest) -> None:
        self.directory = directory
        self.request = request
        self.runtime = _run_runtime(request)
        self.started_at = time.monotonic()
        self.commit_batch_rows = max(1, min(request.row_batch_size or _MAX_COMMIT_BATCH_ROWS, _MAX_COMMIT_BATCH_ROWS))
        self.request_timeout = max(request.timeout, centene.REQUEST_TIMEOUT_SECONDS)

        self.plan_by_field: dict[str, Any] = {}
        self.pending: list[list[int]] = []
        self.in_flight: list[list[int]] = []
        self.uncommitted_leaves: list[list[int]] = []
        self.pending_rows: list[dict[str, Any]] = []
        self.pending_pages = 0
        self.pending_rows_count = 0
        self.pending_leaves = 0
        self.pending_splits = 0
        self.pending_bleed_retries = 0

        self.work_cv = asyncio.Condition()
        self.buffer_lock = asyncio.Lock()
        self.checkpoint_lock = asyncio.Lock()
        self.stop_event = asyncio.Event()

        self.retained_rows: list[dict[str, Any]] = []
        self.source_fetch_elapsed_ms = 0
        self.checkpoint_persist_elapsed_seconds = 0.0
        self.stream_write_elapsed_seconds = 0.0
        self.primary_rows_written = 0
        self.attempt_pages = 0
        self.attempt_rows = 0
        self.next_row_log = _PROGRESS_LOG_ROW_INTERVAL
        self.fatal_error: str | None = None
        self.fatal_diagnostic_by_field: dict[str, Any] | None = None
        self.is_deadline_reached = False
        self.retry_not_before: str | None = None

    async def _wake_workers(self) -> None:
        async with self.work_cv:
            self.work_cv.notify_all()

    async def _check_cancelled(self) -> None:
        if self.request.cancel_ctx is not None:
            try:
                await self.directory._raise_if_resource_import_cancelled(
                    self.request.cancel_ctx, self.request.cancel_task
                )
            except BaseException:
                self.stop_event.set()
                await self._wake_workers()
                raise

    def _is_stopped(self) -> bool:
        if self.request.deadline_at is not None and time.monotonic() >= self.request.deadline_at:
            self.is_deadline_reached = True
            self.stop_event.set()
            return True
        return self.stop_event.is_set()

    def _plan_totals(self) -> tuple[int, int]:
        if not self.plan_by_field:
            if self.request.resume_state is None:
                return 0, 0
            return self.request.resume_state.pages_processed, self.request.resume_state.rows_processed
        return int(self.plan_by_field.get("pages", 0)), int(self.plan_by_field.get("rows", 0))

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
                "attempt_pages_fetched": self.attempt_pages,
                "attempt_rows_fetched": self.attempt_rows,
                "attempt_rows_written": self.primary_rows_written,
                "source_fetch_elapsed_ms": self.source_fetch_elapsed_ms,
                "stream_write_elapsed_seconds": self.stream_write_elapsed_seconds,
                "checkpoint_persist_elapsed_seconds": self.checkpoint_persist_elapsed_seconds,
                "elapsed_seconds": max(0.0, time.monotonic() - self.started_at),
            }
        )

    def _build_outcome(self, *, is_complete: bool) -> ResourceFetchResult:
        total_pages, total_rows = self._plan_totals()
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

    async def _record_failure(self, outcome: _WindowFetchOutcome) -> None:
        if outcome.is_deadline:
            self.is_deadline_reached = True
            if outcome.retry_not_before:
                self.retry_not_before = outcome.retry_not_before
            self.stop_event.set()
            await self._wake_workers()
            return
        if self.fatal_error is None:
            self.fatal_error = outcome.error or f"http_{outcome.status_code or 'unknown'}"
            self.fatal_diagnostic_by_field = outcome.diagnostic_by_field
            if outcome.retry_not_before:
                self.retry_not_before = outcome.retry_not_before
        self.stop_event.set()
        await self._wake_workers()

    async def _persist_checkpoint(self, next_url: str | None) -> None:
        total_pages, total_rows = self._plan_totals()
        await self.directory._save_pagination_checkpoint(
            self.request.checkpoint_context,
            self.request.resource_type,
            next_url=next_url,
            pages_processed=total_pages,
            rows_processed=total_rows,
            recent_url_hashes=[],
            completeness={centene.PARTITION_PLAN_KEY: self.plan_by_field},
        )

    async def _wait_for_cooldown(self) -> tuple[bool, bool, str | None]:
        gate = self.runtime.cooldown_gate
        while True:
            if self._is_stopped():
                return self.is_deadline_reached, not self.is_deadline_reached, None
            await self._check_cancelled()
            remaining = gate.cooldown_until - time.monotonic()
            if remaining <= 0:
                return False, False, None
            if self.request.deadline_at is not None and time.monotonic() + remaining >= self.request.deadline_at:
                retry_at = self.directory._retry_not_before_timestamp(datetime.datetime.now(datetime.UTC), remaining)
                return True, False, retry_at
            sleep_slice = min(remaining, 1.0) if self.request.cancel_ctx is not None else remaining
            if await _is_stopped_during_sleep(self.stop_event, sleep_slice):
                return self.is_deadline_reached, not self.is_deadline_reached, None

    async def _fetch_raw_once(
        self,
        url: str,
        cursor_key: str,
        *,
        timeout: int,
        isolated: bool,
        is_probe: bool = False,
        single_attempt: bool = False,
    ) -> tuple[int | None, dict[str, Any] | None, str | None, int, bool]:
        remaining = self.request.deadline_at - time.monotonic() if self.request.deadline_at is not None else None
        if remaining is not None and remaining <= 0:
            return None, None, None, 0, True
        cooldown = self.runtime.cooldown_gate
        cursor_token = source_proxy.PARTITION_CURSOR_KEY.set(cursor_key)
        fetcher = (
            self.directory._fetch_source_json_once
            if single_attempt and hasattr(self.directory, "_fetch_source_json_once")
            else self.directory._fetch_source_json
        )
        try:
            async with asyncio.timeout(remaining) as page_deadline:
                await self.runtime.gate.acquire(isolated=isolated)
                try:
                    if cooldown.cooldown_until > time.monotonic() or (not is_probe and cooldown.is_recovering):
                        return None, None, _COOLDOWN_DEFERRED_ERROR, 0, False
                    status_code, response_body, error, elapsed_ms = await fetcher(
                        self.request.source_record, url, timeout=timeout
                    )
                    return status_code, response_body, error, max(0, int(elapsed_ms or 0)), False
                finally:
                    self.runtime.gate.release(isolated=isolated)
        except TimeoutError:
            if self.request.deadline_at is not None and page_deadline.expired():
                return None, None, None, 0, True
            raise
        finally:
            source_proxy.PARTITION_CURSOR_KEY.reset(cursor_token)

    def _is_retryable(self, status_code: int | None, error: str | None) -> bool:
        return status_code in _TRANSIENT_HTTP_STATUSES or self.directory._is_transient_source_fetch_failure(
            status_code, error
        )

    def _terminal_outcome(
        self,
        url: str,
        status_code: int | None,
        response_body: dict[str, Any] | None,
        error: str | None,
        attempt: int,
        total_elapsed_ms: int,
        bleed_retries: int,
    ) -> _WindowFetchOutcome:
        diagnostic_by_field = self.directory._terminal_source_fetch_diagnostic(self.request.source_record, url) or {
            "status": status_code,
            "response_class": self.directory._source_fetch_response_class(status_code, error),
        }
        retry_not_before = self.directory._transient_source_retry_not_before(
            status_code,
            response_body,
            error,
            retry_count=attempt,
            max_delay_seconds=None,
            fallback_seconds=self.directory.SOURCE_TRANSIENT_RETRY_FALLBACK_SECONDS,
        )
        return _WindowFetchOutcome(
            status_code=status_code,
            entries=[],
            resolved_next=None,
            error=error or f"http_{status_code or 'unknown'}",
            elapsed_ms=total_elapsed_ms,
            bleed_retries=bleed_retries,
            retry_not_before=retry_not_before,
            diagnostic_by_field=diagnostic_by_field,
        )

    def _handle_non_ok_response(
        self,
        spec: _WindowFetchSpec,
        state: _FetchLoopState,
        status_code: int | None,
        response_body: dict[str, Any] | None,
        error: str | None,
    ) -> _WindowFetchOutcome | None:
        """Handle timeouts, wide-window splits, retryable throttling, or terminal errors."""
        if spec.fast_split_wide and _is_timeout_error(status_code, error):
            self.source_fetch_elapsed_ms += state.total_elapsed_ms
            return _WindowFetchOutcome(
                status_code,
                [],
                None,
                None,
                state.total_elapsed_ms,
                should_bisect=True,
                bleed_retries=state.bleed_attempt,
            )
        if not self._is_retryable(status_code, error) or state.transient_attempt >= len(_TRANSIENT_COOLDOWN_DELAYS):
            self.source_fetch_elapsed_ms += state.total_elapsed_ms
            return self._terminal_outcome(
                spec.url,
                status_code,
                response_body,
                error,
                state.transient_attempt,
                state.total_elapsed_ms,
                state.bleed_attempt,
            )
        delay = _TRANSIENT_COOLDOWN_DELAYS[state.transient_attempt]
        self.runtime.cooldown_gate.record_throttle(delay)
        if self.request.deadline_at is not None and time.monotonic() + delay >= self.request.deadline_at:
            retry_at = self.directory._retry_not_before_timestamp(datetime.datetime.now(datetime.UTC), delay)
            self.source_fetch_elapsed_ms += state.total_elapsed_ms
            return _WindowFetchOutcome(
                None,
                [],
                None,
                None,
                state.total_elapsed_ms,
                is_deadline=True,
                bleed_retries=state.bleed_attempt,
                retry_not_before=retry_at,
            )
        state.transient_attempt += 1
        return None

    async def _run_recovery_probe(
        self, spec: _WindowFetchSpec, state: _FetchLoopState
    ) -> tuple[_WindowFetchOutcome | None, int | None, dict[str, Any] | None, str | None, bool]:
        """Run one serialized recovery probe under cooldown.probe_lock."""
        cooldown = self.runtime.cooldown_gate
        async with cooldown.probe_lock:
            is_deadline, is_stopped, wait_rnb = await self._wait_for_cooldown()
            if is_deadline or is_stopped:
                err = None if is_deadline else "centene_scan_stopped"
                outcome = _WindowFetchOutcome(
                    None,
                    [],
                    None,
                    err,
                    state.total_elapsed_ms,
                    is_deadline=is_deadline,
                    bleed_retries=state.bleed_attempt,
                    retry_not_before=wait_rnb,
                )
                return outcome, None, None, None, False
            if not cooldown.is_recovering:
                return None, None, None, None, False
            generation = cooldown.throttle_generation
            attempt_key = f"{spec.cursor_key}:t{state.transient_attempt}:b{state.bleed_attempt}"
            status_code, response_body, error, elapsed_ms, is_req_deadline = await self._fetch_raw_once(
                spec.url,
                attempt_key,
                timeout=spec.timeout,
                isolated=True,
                is_probe=True,
                single_attempt=spec.fast_split_wide,
            )
            state.total_elapsed_ms += elapsed_ms
            if is_req_deadline:
                self.source_fetch_elapsed_ms += state.total_elapsed_ms
                outcome = _WindowFetchOutcome(
                    None, [], None, None, state.total_elapsed_ms, is_deadline=True, bleed_retries=state.bleed_attempt
                )
                return outcome, None, None, None, False
            if error == _COOLDOWN_DEFERRED_ERROR:
                return None, None, None, None, False
            if status_code == 200 and not error and isinstance(response_body, dict):
                cooldown.record_success(expected_generation=generation)
                return None, status_code, response_body, error, True
            return self._handle_non_ok_response(spec, state, status_code, response_body, error), None, None, None, False

    async def _fetch_attempt_payload(
        self, spec: _WindowFetchSpec, state: _FetchLoopState
    ) -> tuple[_WindowFetchOutcome | None, int | None, dict[str, Any] | None, str | None, bool]:
        """Dispatch one attempt either via recovery probe or normal semaphore acquisition."""
        if self.runtime.cooldown_gate.is_recovering:
            return await self._run_recovery_probe(spec, state)
        attempt_key = f"{spec.cursor_key}:t{state.transient_attempt}:b{state.bleed_attempt}"
        status_code, response_body, error, elapsed_ms, is_req_deadline = await self._fetch_raw_once(
            spec.url,
            attempt_key,
            timeout=spec.timeout,
            isolated=spec.force_isolated or state.bleed_attempt >= 1,
            single_attempt=spec.fast_split_wide,
        )
        state.total_elapsed_ms += elapsed_ms
        if is_req_deadline:
            self.source_fetch_elapsed_ms += state.total_elapsed_ms
            outcome = _WindowFetchOutcome(
                None, [], None, None, state.total_elapsed_ms, is_deadline=True, bleed_retries=state.bleed_attempt
            )
            return outcome, None, None, None, False
        return None, status_code, response_body, error, error != _COOLDOWN_DEFERRED_ERROR

    def _classify_attempt_response(
        self,
        spec: _WindowFetchSpec,
        state: _FetchLoopState,
        status_code: int | None,
        response_body: dict[str, Any] | None,
        error: str | None,
    ) -> _WindowFetchOutcome | None:
        """Return a terminal/verified outcome, or None to continue the retry loop."""
        if status_code == 200 and not error:
            is_valid, mismatch, entries, resolved_next = centene.validate_window_bundle(
                self.directory, spec.url, self.request.resource_type, spec.start_ms, spec.end_ms, response_body
            )
            if is_valid:
                self.source_fetch_elapsed_ms += state.total_elapsed_ms
                raw_total = response_body.get("total") if isinstance(response_body, dict) else None
                bundle_total = raw_total if type(raw_total) is int and raw_total >= 0 else None
                return _WindowFetchOutcome(
                    200,
                    entries,
                    resolved_next,
                    None,
                    state.total_elapsed_ms,
                    bleed_retries=state.bleed_attempt,
                    bundle_total=bundle_total,
                )
            state.bleed_attempt += 1
            if state.bleed_attempt >= _MAX_BLEED_RETRIES:
                self.source_fetch_elapsed_ms += state.total_elapsed_ms
                return _WindowFetchOutcome(
                    200,
                    [],
                    None,
                    mismatch or "centene_bleed_exhausted",
                    state.total_elapsed_ms,
                    bleed_retries=state.bleed_attempt,
                )
            return None
        return self._handle_non_ok_response(spec, state, status_code, response_body, error)

    async def _fetch_verified_bundle(
        self,
        url: str,
        start_ms: int,
        end_ms: int,
        cursor_key: str,
        *,
        timeout: int,
        fast_split_wide: bool,
        force_isolated: bool = False,
    ) -> _WindowFetchOutcome:
        """Fetch one Centene Bundle with anti-bleed validation and isolated-drain retries."""
        spec = _WindowFetchSpec(url, start_ms, end_ms, cursor_key, timeout, fast_split_wide, force_isolated)
        state = _FetchLoopState()
        while state.transient_attempt <= len(_TRANSIENT_COOLDOWN_DELAYS):
            await self._check_cancelled()
            if self._is_stopped():
                err = None if self.is_deadline_reached else "centene_scan_stopped"
                return _WindowFetchOutcome(
                    None,
                    [],
                    None,
                    err,
                    state.total_elapsed_ms,
                    is_deadline=self.is_deadline_reached,
                    bleed_retries=state.bleed_attempt,
                )
            is_deadline, is_stopped, wait_rnb = await self._wait_for_cooldown()
            if is_deadline or is_stopped:
                err = None if is_deadline else "centene_scan_stopped"
                return _WindowFetchOutcome(
                    None,
                    [],
                    None,
                    err,
                    state.total_elapsed_ms,
                    is_deadline=is_deadline,
                    bleed_retries=state.bleed_attempt,
                    retry_not_before=wait_rnb,
                )
            early_outcome, status_code, response_body, error, has_payload = await self._fetch_attempt_payload(
                spec, state
            )
            if early_outcome is not None:
                return early_outcome
            if not has_payload:
                continue
            final_outcome = self._classify_attempt_response(spec, state, status_code, response_body, error)
            if final_outcome is not None:
                return final_outcome
        self.source_fetch_elapsed_ms += state.total_elapsed_ms
        return _WindowFetchOutcome(
            None, [], None, "centene_transient_exhausted", state.total_elapsed_ms, bleed_retries=state.bleed_attempt
        )

    def _parse_bundle_entries(self, entries: list[dict[str, Any]], page_url: str) -> list[dict[str, Any]]:
        source_id = self.request.source_record["source_id"]
        parsed_rows: list[dict[str, Any]] = []
        for entry in entries:
            raw_res = entry.get("resource")
            if not isinstance(raw_res, dict) or raw_res.get("resourceType") != self.request.resource_type:
                continue
            rid = raw_res.get("id")
            if not isinstance(rid, str) or not rid:
                continue
            raw_meta = raw_res.get("meta") if isinstance(raw_res.get("meta"), dict) else {}
            last_updated = raw_meta.get("lastUpdated") if isinstance(raw_meta.get("lastUpdated"), str) else None
            version_id = raw_meta.get("versionId") if isinstance(raw_meta.get("versionId"), str) else None
            digest = _observation_digest(self.request.resource_type, rid, last_updated, version_id)
            if not self.request.retain_rows and digest in self.runtime.committed_digests:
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
                parsed_rows.append(parsed[1])
        return parsed_rows

    async def _write_rows(self, raw_rows: list[dict[str, Any]]) -> list[bytes]:
        deduped_rows: list[dict[str, Any]] = []
        seen_digests: set[bytes] = set()
        committed_digests: list[bytes] = []
        for parsed_row in raw_rows:
            rid = parsed_row.get("resource_id")
            if not isinstance(rid, str) or not rid:
                continue
            last_updated, version_id = _row_meta_tokens(parsed_row)
            digest = _observation_digest(self.request.resource_type, rid, last_updated, version_id)
            if digest in seen_digests or digest in self.runtime.committed_digests:
                continue
            seen_digests.add(digest)
            deduped_rows.append(parsed_row)
            committed_digests.append(digest)
        if not deduped_rows:
            return []
        if self.request.retain_rows:
            self.retained_rows.extend(deduped_rows)
        if self.request.row_batch_handler:
            wr_started = time.monotonic()
            try:
                for offset in range(0, len(deduped_rows), self.commit_batch_rows):
                    chunk = deduped_rows[offset : offset + self.commit_batch_rows]
                    written = await self.request.row_batch_handler(self.request.model, chunk)
                    self.primary_rows_written += int(written or 0)
            finally:
                self.stream_write_elapsed_seconds += max(0.0, time.monotonic() - wr_started)
        return committed_digests

    def _record_committed_digests(self, committed_digests: list[bytes]) -> None:
        cache = self.runtime.committed_digests
        if len(cache) + len(committed_digests) <= _MAX_COMMITTED_DIGEST_CACHE:
            cache.update(committed_digests)

    def _maybe_log_progress(self) -> None:
        total_pages, total_rows = self._plan_totals()
        if total_rows < self.next_row_log:
            return
        elapsed = max(0.001, time.monotonic() - self.started_at)
        _LOGGER.info(
            "Centene %s progress: pages=%d rows=%d written=%d leaves=%d splits=%d bleeds=%d pending=%d elapsed=%.1fs",
            self.request.resource_type,
            total_pages,
            total_rows,
            self.primary_rows_written,
            int(self.plan_by_field.get("leaves", 0)),
            int(self.plan_by_field.get("splits", 0)),
            int(self.plan_by_field.get("bleed_retries", 0)),
            len(self.pending) + len(self.in_flight),
            elapsed,
        )
        self.next_row_log = ((total_rows // _PROGRESS_LOG_ROW_INTERVAL) + 1) * _PROGRESS_LOG_ROW_INTERVAL

    async def _take_flush_batch(self, *, is_forced: bool) -> _BufferedFlushBatch | None:
        """Pop buffered rows/leaves and snapshot the remaining interval frontier atomically."""
        async with self.buffer_lock:
            should_flush = is_forced or (
                len(self.pending_rows) >= self.commit_batch_rows
                or self.pending_leaves >= _CHECKPOINT_LEAF_FLUSH_INTERVAL
            )
            if not should_flush:
                return None
            if (
                not self.pending_rows
                and self.pending_pages <= 0
                and self.pending_leaves <= 0
                and self.pending_splits <= 0
                and not self.uncommitted_leaves
            ):
                return None
            batch_rows = list(self.pending_rows)
            batch_leaves = list(self.uncommitted_leaves)
            added_pages = self.pending_pages
            added_rows = self.pending_rows_count
            added_leaves = self.pending_leaves
            added_splits = self.pending_splits
            added_bleeds = self.pending_bleed_retries
            self.pending_rows.clear()
            self.uncommitted_leaves.clear()
            self.pending_pages = 0
            self.pending_rows_count = 0
            self.pending_leaves = 0
            self.pending_splits = 0
            self.pending_bleed_retries = 0
            async with self.work_cv:
                frontier_intervals = sorted(
                    [*self.pending, *self.in_flight, *self.uncommitted_leaves],
                    key=lambda iv: (iv[0], iv[1]),
                    reverse=True,
                )
            return _BufferedFlushBatch(
                batch_rows=batch_rows,
                batch_leaves=batch_leaves,
                frontier_intervals=frontier_intervals,
                added_pages=added_pages,
                added_rows=added_rows,
                added_leaves=added_leaves,
                added_splits=added_splits,
                added_bleeds=added_bleeds,
            )

    async def _restore_flush_batch(self, batch: _BufferedFlushBatch) -> None:
        """Restore buffered rows and counters if a checkpoint transaction rolls back."""
        async with self.buffer_lock:
            self.pending_rows = batch.batch_rows + self.pending_rows
            self.uncommitted_leaves = batch.batch_leaves + self.uncommitted_leaves
            self.pending_pages += batch.added_pages
            self.pending_rows_count += batch.added_rows
            self.pending_leaves += batch.added_leaves
            self.pending_splits += batch.added_splits
            self.pending_bleed_retries += batch.added_bleeds

    async def _flush_buffered_progress(self, *, is_forced: bool) -> None:
        """Write buffered rows and persist the active bisection frontier atomically."""
        async with self.checkpoint_lock:
            batch = await self._take_flush_batch(is_forced=is_forced)
            if batch is None:
                return
            cp_started = time.monotonic()
            plan_snapshot = copy.deepcopy(self.plan_by_field)
            try:
                async with self.directory.source_checkpoint_transaction(
                    self.directory.db, schema=self.directory._schema()
                ):
                    committed_digests = await self._write_rows(batch.batch_rows)
                    self.plan_by_field["pending"] = batch.frontier_intervals
                    self.plan_by_field["pages"] = int(self.plan_by_field.get("pages", 0)) + batch.added_pages
                    self.plan_by_field["rows"] = int(self.plan_by_field.get("rows", 0)) + batch.added_rows
                    self.plan_by_field["leaves"] = int(self.plan_by_field.get("leaves", 0)) + batch.added_leaves
                    self.plan_by_field["splits"] = int(self.plan_by_field.get("splits", 0)) + batch.added_splits
                    self.plan_by_field["bleed_retries"] = (
                        int(self.plan_by_field.get("bleed_retries", 0)) + batch.added_bleeds
                    )
                    await self._persist_checkpoint(self.request.checkpoint_start_url)
            except BaseException:
                self.stop_event.set()
                await self._wake_workers()
                self.plan_by_field.clear()
                self.plan_by_field.update(plan_snapshot)
                await self._restore_flush_batch(batch)
                raise

            self._record_committed_digests(committed_digests)
            self.checkpoint_persist_elapsed_seconds += max(0.0, time.monotonic() - cp_started)
            self.attempt_pages += batch.added_pages
            self.attempt_rows += batch.added_rows
            self._maybe_log_progress()
            self._report_timing()

    def _cycle_outcome(
        self, spec: _BurstWalkSpec, walk_seen_ids: set[str], page_num: int
    ) -> _WindowFetchOutcome | None:
        is_covered_by_total = spec.bundle_total is not None and len(walk_seen_ids) >= spec.bundle_total
        if spec.allow_unresolved_cycle or is_covered_by_total:
            return None
        cycle_err = (
            f"centene_1ms_burst_cursor_cycle:{self.request.resource_type}:"
            f"{spec.start_ms}:{spec.end_ms}:pages={page_num}"
        )
        return _WindowFetchOutcome(None, [], None, cycle_err, 0)

    async def _walk_isolated_burst_pages(
        self, spec: _BurstWalkSpec, acc: _BurstAccumulator
    ) -> _WindowFetchOutcome | None:
        """Follow cursor pages in conc=1 isolation for one 1ms burst, failing on unresolved cycles or budget limits."""
        seen_hashes: set[str] = {_url_digest(spec.start_url)}
        walk_seen_ids = set(spec.initial_ids)
        next_url = spec.first_next_url
        page_num = 1
        while next_url and page_num < _MAX_1MS_NEXT_PAGES:
            if self._is_stopped():
                err = None if self.is_deadline_reached else "centene_scan_stopped"
                return _WindowFetchOutcome(None, [], None, err, 0, is_deadline=self.is_deadline_reached)
            url_hash = _url_digest(next_url)
            if url_hash in seen_hashes:
                return self._cycle_outcome(spec, walk_seen_ids, page_num)
            seen_hashes.add(url_hash)
            outcome = await self._fetch_verified_bundle(
                next_url,
                spec.start_ms,
                spec.end_ms,
                f"{spec.key_prefix}:p{page_num + 1}",
                timeout=self.request_timeout,
                fast_split_wide=False,
                force_isolated=True,
            )
            acc.bleed_retries += outcome.bleed_retries
            if _is_failed_outcome(outcome):
                return outcome
            acc.pages_fetched += 1
            acc.absorb(outcome.entries)
            walk_seen_ids.update(_entry_ids(outcome.entries))
            next_url = outcome.resolved_next
            page_num += 1
        if not next_url:
            return None
        if self._is_stopped():
            err = None if self.is_deadline_reached else "centene_scan_stopped"
            return _WindowFetchOutcome(None, [], None, err, 0, is_deadline=self.is_deadline_reached)
        if _url_digest(next_url) in seen_hashes:
            return self._cycle_outcome(spec, walk_seen_ids, page_num)
        budget_err = (
            f"centene_1ms_burst_page_budget_exhausted:{self.request.resource_type}:"
            f"{spec.start_ms}:{spec.end_ms}:pages={page_num}"
        )
        return _WindowFetchOutcome(None, [], None, budget_err, 0)

    async def _collect_secondary_burst_filter(
        self,
        overflow: _OverflowSlice,
        filter_label: str,
        extra_params: tuple[tuple[str, str], ...],
        acc: _BurstAccumulator,
    ) -> _WindowFetchOutcome | None:
        if self._is_stopped():
            err = None if self.is_deadline_reached else "centene_scan_stopped"
            return _WindowFetchOutcome(None, [], None, err, 0, is_deadline=self.is_deadline_reached)
        start_ms, end_ms = overflow.interval[0], overflow.interval[1]
        sub_url = centene.build_window_url(self.request.resource_type, start_ms, end_ms, extra_params=extra_params)
        sub_outcome = await self._fetch_verified_bundle(
            sub_url,
            start_ms,
            end_ms,
            f"{overflow.cursor_key}:1ms:{filter_label}",
            timeout=self.request_timeout,
            fast_split_wide=False,
            force_isolated=True,
        )
        acc.bleed_retries += sub_outcome.bleed_retries
        if _is_failed_outcome(sub_outcome):
            return sub_outcome
        acc.pages_fetched += 1
        acc.absorb(sub_outcome.entries)
        if sub_outcome.resolved_next is None:
            return None
        sub_spec = _BurstWalkSpec(
            start_ms=start_ms,
            end_ms=end_ms,
            start_url=sub_url,
            first_next_url=sub_outcome.resolved_next,
            key_prefix=f"{overflow.cursor_key}:1ms:{filter_label}",
            initial_ids=frozenset(_entry_ids(sub_outcome.entries)),
            bundle_total=sub_outcome.bundle_total,
            allow_unresolved_cycle=False,
        )
        return await self._walk_isolated_burst_pages(sub_spec, acc)

    async def _collect_1ms_burst(
        self, overflow: _OverflowSlice
    ) -> tuple[_WindowFetchOutcome | None, list[dict[str, Any]], int, int]:
        """Harvest a 1ms bulk-load burst via isolated cursor pagination + secondary filter union."""
        start_ms, end_ms = overflow.interval[0], overflow.interval[1]
        acc = _BurstAccumulator()
        acc.absorb(overflow.entries)
        secondary_filters = centene.instant_secondary_filters(self.request.resource_type)
        base_spec = _BurstWalkSpec(
            start_ms=start_ms,
            end_ms=end_ms,
            start_url=overflow.url,
            first_next_url=overflow.resolved_next,
            key_prefix=f"{overflow.cursor_key}:1ms",
            initial_ids=frozenset(_entry_ids(overflow.entries)),
            bundle_total=overflow.bundle_total,
            allow_unresolved_cycle=bool(secondary_filters),
        )
        walk_error = await self._walk_isolated_burst_pages(base_spec, acc)
        if walk_error is not None:
            return walk_error, [], acc.pages_fetched, acc.bleed_retries
        for filter_label, extra_params in secondary_filters:
            sub_err = await self._collect_secondary_burst_filter(overflow, filter_label, extra_params, acc)
            if sub_err is not None:
                return sub_err, [], acc.pages_fetched, acc.bleed_retries
        return None, list(acc.entries_by_key.values()), acc.pages_fetched, acc.bleed_retries

    async def _finish_interval_split(
        self, interval: list[int], children: list[list[int]], *, added_pages: int, added_bleeds: int
    ) -> None:
        async with self.buffer_lock, self.work_cv:
            if interval in self.in_flight:
                self.in_flight.remove(interval)
            # Push children in reverse chronological order so earliest child pops first.
            for child in reversed(children):
                self.pending.append(child)
            self.pending_pages += added_pages
            self.pending_splits += 1
            self.pending_bleed_retries += added_bleeds
            self.work_cv.notify_all()

    async def _finish_interval_abort(self, interval: list[int]) -> None:
        async with self.work_cv:
            if interval in self.in_flight:
                self.in_flight.remove(interval)
            self.pending.append(interval)
            self.work_cv.notify_all()

    async def _finish_interval_leaf(
        self,
        interval: list[int],
        entries: list[dict[str, Any]],
        page_url: str,
        *,
        added_pages: int,
        added_bleeds: int,
    ) -> None:
        parsed_rows = self._parse_bundle_entries(entries, page_url)
        async with self.buffer_lock, self.work_cv:
            self.pending_rows.extend(parsed_rows)
            self.uncommitted_leaves.append(interval)
            self.pending_pages += added_pages
            self.pending_rows_count += len(parsed_rows)
            self.pending_leaves += 1
            self.pending_bleed_retries += added_bleeds
            if interval in self.in_flight:
                self.in_flight.remove(interval)
            self.work_cv.notify_all()
            should_flush = (
                len(self.pending_rows) >= self.commit_batch_rows
                or self.pending_leaves >= _CHECKPOINT_LEAF_FLUSH_INTERVAL
            )
        if should_flush:
            await self._flush_buffered_progress(is_forced=False)

    async def _finish_or_split_overflow(self, overflow: _OverflowSlice) -> None:
        """Split a multi-millisecond overflowing interval or harvest a 1ms bulk burst."""
        start_ms, end_ms = overflow.interval[0], overflow.interval[1]
        if end_ms - start_ms > 1:
            await self._finish_interval_split(
                overflow.interval,
                split_interval(start_ms, end_ms),
                added_pages=overflow.added_pages,
                added_bleeds=overflow.added_bleeds,
            )
            return
        burst_err, burst_entries, burst_pages, burst_bleeds = await self._collect_1ms_burst(overflow)
        if burst_err is not None:
            await self._finish_interval_abort(overflow.interval)
            await self._record_failure(burst_err)
            return
        await self._finish_interval_leaf(
            overflow.interval,
            burst_entries,
            overflow.url,
            added_pages=overflow.added_pages + burst_pages,
            added_bleeds=overflow.added_bleeds + burst_bleeds,
        )

    async def _check_sub_threshold_next_link(
        self,
        interval: list[int],
        outcome: _WindowFetchOutcome,
        url: str,
        cursor_key: str,
        *,
        added_pages: int,
        added_bleeds: int,
    ) -> None:
        """Verify page 2 on a <150-entry window with a next link to distinguish self-loops from overflow."""
        assert outcome.resolved_next is not None
        page2 = await self._fetch_verified_bundle(
            outcome.resolved_next,
            interval[0],
            interval[1],
            f"{cursor_key}:p2check",
            timeout=self.request_timeout,
            fast_split_wide=False,
        )
        total_bleeds = added_bleeds + page2.bleed_retries
        if _is_failed_outcome(page2):
            await self._finish_interval_abort(interval)
            await self._record_failure(page2)
            return
        total_pages = added_pages + 1
        page1_ids = _entry_ids(outcome.entries)
        has_new_page2_ids = bool(_entry_ids(page2.entries) - page1_ids)
        visited_identities = {
            centene.normalized_url_identity(url),
            centene.normalized_url_identity(outcome.resolved_next),
        }
        has_unvisited_next = (
            page2.resolved_next is not None
            and centene.normalized_url_identity(page2.resolved_next) not in visited_identities
        )
        if has_new_page2_ids or has_unvisited_next:
            await self._finish_or_split_overflow(
                _OverflowSlice(
                    interval=interval,
                    entries=[*outcome.entries, *page2.entries],
                    resolved_next=page2.resolved_next,
                    url=url,
                    cursor_key=cursor_key,
                    added_pages=total_pages,
                    added_bleeds=total_bleeds,
                    bundle_total=page2.bundle_total if page2.bundle_total is not None else outcome.bundle_total,
                )
            )
            return
        await self._finish_interval_leaf(
            interval, outcome.entries, url, added_pages=total_pages, added_bleeds=total_bleeds
        )

    async def _process_interval(self, interval: list[int]) -> None:
        """Fetch one half-open _lastUpdated interval, bisecting dense/slow windows or emitting a leaf."""
        start_ms, end_ms = interval[0], interval[1]
        span_ms = end_ms - start_ms
        is_wide = span_ms > centene.WIDE_SPLIT_MIN_SPAN_MS
        url = centene.build_window_url(self.request.resource_type, start_ms, end_ms)
        cursor_key = f"{self.request.resource_type}:{start_ms}:{end_ms}"
        timeout = centene.WIDE_WINDOW_TIMEOUT_SECONDS if is_wide else self.request_timeout

        outcome = await self._fetch_verified_bundle(
            url, start_ms, end_ms, cursor_key, timeout=timeout, fast_split_wide=is_wide
        )
        added_pages = 1 if outcome.status_code == 200 and outcome.error is None else 0
        added_bleeds = outcome.bleed_retries
        if outcome.should_bisect and span_ms > 1:
            await self._finish_interval_split(
                interval, split_interval(start_ms, end_ms), added_pages=0, added_bleeds=added_bleeds
            )
            return
        if _is_failed_outcome(outcome):
            await self._finish_interval_abort(interval)
            await self._record_failure(outcome)
            return
        if len(outcome.entries) >= centene.LEAF_SPLIT_THRESHOLD:
            await self._finish_or_split_overflow(
                _OverflowSlice(
                    interval=interval,
                    entries=outcome.entries,
                    resolved_next=outcome.resolved_next,
                    url=url,
                    cursor_key=cursor_key,
                    added_pages=added_pages,
                    added_bleeds=added_bleeds,
                    bundle_total=outcome.bundle_total,
                )
            )
            return
        if outcome.resolved_next is not None:
            await self._check_sub_threshold_next_link(
                interval, outcome, url, cursor_key, added_pages=added_pages, added_bleeds=added_bleeds
            )
            return
        await self._finish_interval_leaf(
            interval, outcome.entries, url, added_pages=added_pages, added_bleeds=added_bleeds
        )

    async def _worker_loop(self) -> None:
        while not self._is_stopped():
            await self._check_cancelled()
            async with self.work_cv:
                while not self.pending and self.in_flight and not self._is_stopped():
                    await self.work_cv.wait()
                if self._is_stopped() or not self.pending:
                    return
                interval = self.pending.pop()
                self.in_flight.append(interval)
            await self._process_interval(interval)

    def _load_or_init_plan(self) -> dict[str, Any]:
        resume = self.request.resume_state
        if resume is not None and isinstance(resume.completeness, dict):
            saved = resume.completeness.get(centene.PARTITION_PLAN_KEY)
            if (
                isinstance(saved, dict)
                and saved.get("kind") == "centene_time_bisect_v1"
                and saved.get("resource_type") == self.request.resource_type
                and isinstance(saved.get("pending"), list)
                and all(
                    isinstance(iv, list)
                    and len(iv) == 2
                    and isinstance(iv[0], int)
                    and isinstance(iv[1], int)
                    and iv[0] < iv[1]
                    for iv in saved["pending"]
                )
            ):
                return copy.deepcopy(saved)
        return build_initial_plan(self.request.resource_type)

    async def _finalize_checkpoint(self) -> None:
        cp_started = time.monotonic()
        async with (
            self.checkpoint_lock,
            self.directory.source_checkpoint_transaction(self.directory.db, schema=self.directory._schema()),
        ):
            self.plan_by_field["pending"] = []
            await self._persist_checkpoint(None)
        self.checkpoint_persist_elapsed_seconds += max(0.0, time.monotonic() - cp_started)
        self._report_timing()

    async def fetch_partitioned_rows(self) -> ResourceFetchResult:
        """Initialize or resume the Centene _lastUpdated bisection plan and run workers."""
        self.plan_by_field = self._load_or_init_plan()
        self.pending = [list(iv) for iv in self.plan_by_field.get("pending") or []]

        if self.pending:
            worker_count = max(1, self.runtime.concurrency)
            tasks = [asyncio.create_task(self._worker_loop()) for _ in range(worker_count)]
            try:
                await asyncio.gather(*tasks)
            except BaseException:
                self.stop_event.set()
                await self._wake_workers()
                for task in tasks:
                    if not task.done():
                        task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
                release_runtime(
                    str(self.request.source_record.get("source_id") or centene.SOURCE_ID),
                    getattr(self.request.checkpoint_context, "acquisition_root_run_id", None) or self.request.run_id,
                )
                raise

        await self._check_cancelled()
        await self._flush_buffered_progress(is_forced=True)
        is_complete = bool(
            self.fatal_error is None
            and not self.is_deadline_reached
            and not self.pending
            and not self.in_flight
            and not self.uncommitted_leaves
        )
        if is_complete:
            await self._finalize_checkpoint()
        elif not self.is_deadline_reached:
            release_runtime(
                str(self.request.source_record.get("source_id") or centene.SOURCE_ID),
                getattr(self.request.checkpoint_context, "acquisition_root_run_id", None) or self.request.run_id,
            )
        return self._build_outcome(is_complete=is_complete)


async def maybe_fetch_resource_rows(directory: Any, **request_fields: Any) -> ResourceFetchResult | None:
    """Dispatch Centene full-refresh collection scans to the bisection partition runner."""
    source_record = request_fields["source_record"]
    resource_type = request_fields["resource_type"]
    if not centene.is_source(directory, source_record) or resource_type not in centene.RESOURCES:
        return None
    request = CentenePartitionRequest(**request_fields)
    return await CentenePartitionRunner(directory, request).fetch_partitioned_rows()

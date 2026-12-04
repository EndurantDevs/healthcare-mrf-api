# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Network-partitioned PractitionerRole and bidirectional Location scanners for Anthem."""

from __future__ import annotations

import asyncio
import copy
import datetime
import logging
import time
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from process import provider_directory_anthem as anthem
from process import provider_directory_fhir_response as fhir_response
from process.provider_directory_fetch_types import ResourceFetchResult

_LOGGER = logging.getLogger(__name__)
_TRANSIENT_COOLDOWN_DELAYS = (15.0, 30.0, 60.0, 120.0, 180.0, 300.0)
_WAF_BLOCK_MIN_COOLDOWN_SECONDS = 60.0
_MAX_NETWORK_DRIFT_RESETS = 2
_MAX_COMMIT_BATCH_ROWS = 4000
_CENSUS_COUNT_CONCURRENCY = 16
_CENSUS_PROGRESS_INTERVAL = 50
_PROGRESS_LOG_NETWORK_INTERVAL = 25
_PROGRESS_LOG_ROW_INTERVAL = 500_000


@dataclass
class _SharedCooldownGate:
    """Coordinate shared Anthem throttle pauses and single-probe recovery across workers."""

    has_prior_success: bool = False
    is_recovering: bool = False
    cooldown_until: float = 0.0
    throttle_generation: int = 0
    stop_event: asyncio.Event | None = None
    probe_lock: asyncio.Lock = field(default_factory=asyncio.Lock)

    def is_cooldown_active(self) -> bool:
        """Return whether non-probe workers must defer sends while cooldown or stop is active."""
        return (
            self.is_recovering
            or self.cooldown_until > time.monotonic()
            or (self.stop_event is not None and self.stop_event.is_set())
        )

    def record_success(self, *, is_data_page: bool = True, expected_generation: int | None = None) -> None:
        """Clear throttle recovery unless a newer throttle occurred while the probe was in flight."""
        if is_data_page:
            self.has_prior_success = True
        if expected_generation is not None and self.throttle_generation != expected_generation:
            return
        self.is_recovering = False
        self.cooldown_until = 0.0

    def record_throttle(self, delay_seconds: float) -> None:
        """Activate shared single-probe cooldown for all workers on this scan."""
        self.throttle_generation += 1
        self.is_recovering = True
        if delay_seconds > 0:
            self.cooldown_until = max(self.cooldown_until, time.monotonic() + delay_seconds)


@dataclass(frozen=True)
class AnthemPartitionRequest:
    """Immutable call parameters for partitioned Anthem acquisition."""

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
    cooldown_gate: _SharedCooldownGate = field(default_factory=_SharedCooldownGate)


@dataclass(frozen=True)
class PageFetchOutcome:
    """Result of fetching a single Anthem FHIR URL with bounded backoff."""

    status_code: int | None
    bundle: dict[str, Any] | None
    error: str | None
    elapsed_ms: int
    is_deadline: bool = False
    retry_not_before: str | None = None
    diagnostic_by_field: dict[str, Any] | None = None


@dataclass(frozen=True)
class CountFetchOutcome:
    """Result of one Anthem `_summary=count` query."""

    total: int | None
    elapsed_ms: int
    error: str | None = None
    is_deadline: bool = False
    retry_not_before: str | None = None
    diagnostic_by_field: dict[str, Any] | None = None


def _fresh_desc_arm() -> dict[str, Any]:
    return {"s": "a", "o": 0, "p": 0, "r": 0, "l": None, "u": None}


def _partition_pages(part: dict[str, Any]) -> int:
    desc_arm = part.get("d")
    return int(part["p"]) + (int(desc_arm["p"]) if isinstance(desc_arm, dict) else 0)


def _partition_rows(part: dict[str, Any]) -> int:
    desc_arm = part.get("d")
    return int(part["r"]) + (int(desc_arm["r"]) if isinstance(desc_arm, dict) else 0)


def _apply_partition_reset(part: dict[str, Any], *, updated_expected: int | None = None) -> None:
    if updated_expected is not None:
        part["e"] = updated_expected
    part["o"] = 0
    part["p"] = 0
    part["r"] = 0
    part["l"] = None
    part["u"] = None
    part["s"] = "a"
    part["x"] = int(part.get("x", 0)) + 1
    part.pop("d", None)
    part.pop("m", None)


def _filter_bidirectional_entries(
    entries: list[dict[str, Any]],
    parsed_entries: list[dict[str, Any] | None],
    other_last: str | None,
    *,
    is_descending: bool,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    if other_last is None:
        return entries, [row for row in parsed_entries if row is not None]
    kept_entries: list[dict[str, Any]] = []
    kept_rows: list[dict[str, Any]] = []
    for entry, parsed_row in zip(entries, parsed_entries, strict=True):
        resource_id = entry["resource"]["id"]
        if resource_id > other_last if is_descending else resource_id < other_last:
            kept_entries.append(entry)
            if parsed_row is not None:
                kept_rows.append(parsed_row)
    return kept_entries, kept_rows


@dataclass(frozen=True)
class _BidirectionalPagePlan:
    arm: dict[str, Any]
    desc_arm: dict[str, Any]
    entries: list[dict[str, Any]]
    kept_entries: list[dict[str, Any]]
    kept_rows: list[dict[str, Any]]
    resolved_next: str | None
    is_crossed: bool
    candidate_total: int


@dataclass
class _PendingBidirectionalPage:
    cursor: PartitionCursorBuffer
    entries: list[dict[str, Any]]
    parsed_entries: list[dict[str, Any] | None]
    resolved_next: str | None
    outcome_future: asyncio.Future[tuple[str, int | None]]


def _apply_bidirectional_plan(
    part: dict[str, Any],
    page_plan: _BidirectionalPagePlan,
    *,
    updated_expected: int | None = None,
) -> int:
    arm = page_plan.arm
    is_already_complete = part["s"] == "c"
    if updated_expected is not None:
        part["e"] = updated_expected
    arm["o"] = int(arm["o"]) + len(page_plan.entries)
    arm["p"] = int(arm["p"]) + 1
    arm["r"] = int(arm["r"]) + len(page_plan.kept_rows)
    if page_plan.kept_entries:
        arm["l"] = page_plan.kept_entries[-1]["resource"]["id"]
    if page_plan.is_crossed:
        part["m"] = True
        part["s"] = "c"
        part["u"] = None
        page_plan.desc_arm["s"] = "c"
        page_plan.desc_arm["u"] = None
    else:
        arm["u"] = page_plan.resolved_next
    return 1 if page_plan.is_crossed and not is_already_complete and part["e"] > 0 else 0


def _sync_bidirectional_cursor(cursor: PartitionCursorBuffer, page_plan: _BidirectionalPagePlan) -> None:
    arm = page_plan.arm
    cursor.offset = int(arm["o"])
    cursor.pages = int(arm["p"])
    cursor.row_count = int(arm["r"])
    cursor.last_id = arm["l"]
    cursor.next_url = None if page_plan.is_crossed else page_plan.resolved_next


def _resolve_pending_bidirectional_outcomes(
    selected_pages: list[tuple[_PendingBidirectionalPage, _BidirectionalPagePlan]],
    *,
    error: BaseException | None = None,
) -> None:
    for pending, page_plan in selected_pages:
        if pending.outcome_future.done():
            continue
        if error is not None:
            pending.outcome_future.set_exception(error)
        else:
            pending.outcome_future.set_result(("done" if page_plan.is_crossed else "continue", None))


def _is_cursor_stale(cursor: PartitionCursorBuffer) -> bool:
    part = cursor.partition_by_field
    return cursor.reset_epoch != int(part.get("x", 0)) or part["s"] == "c" or bool(part.get("m"))


def _can_reset_partition_cleanly(part: dict[str, Any]) -> bool:
    has_committed_bidirectional = isinstance(part.get("d"), dict) and _partition_rows(part) > 0
    return not has_committed_bidirectional and int(part.get("x", 0)) < _MAX_NETWORK_DRIFT_RESETS


@dataclass
class PartitionCursorBuffer:
    """In-flight uncommitted progress for one network partition arm."""

    partition_by_field: dict[str, Any]
    next_url: str | None
    is_descending: bool = False
    reset_epoch: int = 0
    buffered_rows: list[dict[str, Any]] = field(default_factory=list)
    offset: int = 0
    pages: int = 0
    row_count: int = 0
    last_id: str | None = None
    added_pages: int = 0
    added_rows: int = 0
    seen_urls: set[str] = field(default_factory=set)

    @classmethod
    def from_partition(
        cls,
        partition_by_field: dict[str, Any],
        plan_page_count: int,
        *,
        is_descending: bool = False,
    ) -> PartitionCursorBuffer:
        """Create an active cursor from a persisted partition entry."""
        network_id = partition_by_field["n"]
        arm = partition_by_field["d"] if is_descending else partition_by_field
        start_cursor = arm["u"] or anthem.network_start_url(network_id, plan_page_count, descending=is_descending)
        return cls(
            partition_by_field=partition_by_field,
            next_url=start_cursor,
            is_descending=is_descending,
            reset_epoch=int(partition_by_field.get("x", 0)),
            offset=int(arm["o"]),
            pages=int(arm["p"]),
            row_count=int(arm["r"]),
            last_id=arm["l"],
        )

    def record_page(
        self,
        entries: list[dict[str, Any]],
        parsed_rows: list[dict[str, Any]],
        new_last_id: str | None,
    ) -> None:
        """Append validated page rows and advance in-memory cursor counters."""
        self.buffered_rows.extend(parsed_rows)
        self.offset += len(entries)
        self.pages += 1
        self.row_count += len(parsed_rows)
        self.last_id = new_last_id
        self.added_pages += 1
        self.added_rows += len(parsed_rows)

    def reset_for_retry(self, plan_page_count: int, *, reset_epoch: int) -> None:
        """Clear uncommitted state when restarting a drifted network partition."""
        self.buffered_rows.clear()
        self.is_descending = False
        self.reset_epoch = reset_epoch
        self.next_url = anthem.network_start_url(self.partition_by_field["n"], plan_page_count)
        self.offset = 0
        self.pages = 0
        self.row_count = 0
        self.last_id = None
        self.added_pages = 0
        self.added_rows = 0
        self.seen_urls.clear()


def _parse_single_entry(
    directory,
    request: AnthemPartitionRequest,
    entry: dict[str, Any],
    page_url: str,
    *,
    should_normalize_contacts: bool,
) -> dict[str, Any] | None:
    parsed_tuple = directory.parse_fhir_resource(
        request.source_record["source_id"],
        entry["resource"],
        resource_url=directory._clean_text(entry.get("fullUrl")),
        acquisition=directory._rest_bundle_acquisition(entry, page_url, request.source_record),
        run_id=request.run_id,
        normalize_location_contacts=should_normalize_contacts,
    )
    if not parsed_tuple:
        return None
    parsed_model, parsed_entity = parsed_tuple
    return parsed_entity if parsed_model is request.model else None


def _parse_bundle_rows(
    directory,
    request: AnthemPartitionRequest,
    entries: list[dict[str, Any]],
    page_url: str,
    *,
    should_normalize_contacts: bool,
) -> list[dict[str, Any]]:
    parsed_rows: list[dict[str, Any]] = []
    for entry in entries:
        parsed_entity = _parse_single_entry(
            directory,
            request,
            entry,
            page_url,
            should_normalize_contacts=should_normalize_contacts,
        )
        if parsed_entity is not None:
            parsed_rows.append(parsed_entity)
    return parsed_rows


def _build_fetch_failure_diagnostic(directory, source_record: dict[str, Any], url: str, status_code, error):
    return directory._terminal_source_fetch_diagnostic(source_record, url) or {
        "status": status_code,
        "response_class": directory._source_fetch_response_class(status_code, error),
    }


async def _fetch_single_attempt(
    directory,
    request: AnthemPartitionRequest,
    url: str,
    request_timeout: int,
    *,
    is_probe: bool = False,
):
    remaining = request.deadline_at - time.monotonic() if request.deadline_at is not None else None
    guard_fn = None if is_probe else request.cooldown_gate.is_cooldown_active
    guard_token = fhir_response.ANTHEM_COOLDOWN_GUARD.set(guard_fn)
    try:
        async with asyncio.timeout(remaining) as page_deadline:
            status_code, bundle, error, elapsed_ms = await directory._fetch_source_json(
                request.source_record,
                url,
                timeout=request_timeout,
            )
            return status_code, bundle, error, max(0, int(elapsed_ms or 0)), False
    except TimeoutError:
        if request.deadline_at is not None and page_deadline.expired():
            return None, None, None, 0, True
        raise
    finally:
        fhir_response.ANTHEM_COOLDOWN_GUARD.reset(guard_token)


def _cooldown_delay_seconds(directory, bundle, attempt: int, *, is_waf_block: bool) -> float:
    retry_after = directory._source_retry_after_seconds(bundle, max_delay_seconds=None)
    base_delay = retry_after if retry_after is not None and retry_after > 0 else _TRANSIENT_COOLDOWN_DELAYS[attempt]
    if is_waf_block and base_delay > 0:
        return max(base_delay, _WAF_BLOCK_MIN_COOLDOWN_SECONDS)
    return base_delay


def _classify_retryable_failure(
    directory,
    request: AnthemPartitionRequest,
    attempt: int,
    raw: tuple[int | None, dict[str, Any] | None, str | None, int, bool],
    *,
    is_data_page: bool,
) -> tuple[bool, float]:
    status_code, bundle, error, _elapsed_ms, _is_deadline = raw
    gate = request.cooldown_gate
    is_waf_block = anthem.is_transient_waf_block_status(
        status_code, has_prior_success=is_data_page and gate.has_prior_success
    )
    is_transient = (
        is_waf_block
        or status_code in {429, 500, 502, 503, 504}
        or directory._is_transient_source_fetch_failure(status_code, error)
    )
    if not is_transient or attempt >= len(_TRANSIENT_COOLDOWN_DELAYS):
        return False, 0.0
    return True, _cooldown_delay_seconds(directory, bundle, attempt, is_waf_block=is_waf_block)


def _log_anthem_throttle(
    request: AnthemPartitionRequest,
    status_code: int | None,
    error: str | None,
    attempt: int,
    delay: float,
) -> None:
    _LOGGER.warning(
        "Anthem transient throttle: resource=%s status=%s error=%s attempt=%s/%s cooldown=%.1fs",
        request.resource_type,
        status_code,
        error,
        attempt + 1,
        len(_TRANSIENT_COOLDOWN_DELAYS),
        delay,
    )


async def _is_stopped_during_sleep(stop_event: asyncio.Event | None, delay_seconds: float) -> bool:
    if stop_event is None:
        await asyncio.sleep(delay_seconds)
        return False
    if stop_event.is_set():
        return True
    try:
        await asyncio.wait_for(stop_event.wait(), timeout=delay_seconds)
        return True
    except TimeoutError:
        return stop_event.is_set()


async def _wait_for_cooldown_gate(directory, request: AnthemPartitionRequest) -> tuple[bool, bool, str | None]:
    """Wait outside probe_lock until shared Anthem cooldown expires or runner stops."""
    gate = request.cooldown_gate
    while True:
        if gate.stop_event is not None and gate.stop_event.is_set():
            return False, True, None
        if request.cancel_ctx is not None:
            await directory._raise_if_resource_import_cancelled(request.cancel_ctx, request.cancel_task)
        remaining = gate.cooldown_until - time.monotonic()
        if remaining <= 0:
            return False, False, None
        if request.deadline_at is not None and time.monotonic() + remaining >= request.deadline_at:
            retry_not_before = directory._retry_not_before_timestamp(datetime.datetime.now(datetime.UTC), remaining)
            return True, False, retry_not_before
        sleep_slice = min(remaining, 1.0) if request.cancel_ctx is not None else remaining
        if await _is_stopped_during_sleep(gate.stop_event, sleep_slice):
            return False, True, None


async def _run_gated_attempt(
    directory,
    request: AnthemPartitionRequest,
    url: str,
    request_timeout: int,
    attempt: int,
    *,
    is_data_page: bool,
) -> tuple[tuple[int | None, dict[str, Any] | None, str | None, int, bool], bool, float | None, str | None]:
    """Execute one fetch with single-probe serialization during throttle recovery."""
    gate = request.cooldown_gate
    while True:
        is_deadline, is_stopped, rnb = await _wait_for_cooldown_gate(directory, request)
        if is_deadline or is_stopped:
            return (None, None, None, 0, is_deadline), is_stopped, None, rnb
        if not gate.is_recovering:
            raw = await _fetch_single_attempt(directory, request, url, request_timeout, is_probe=False)
            if raw[2] == fhir_response.ANTHEM_COOLDOWN_DEFERRED_ERROR:
                continue
            return raw, False, None, None
        async with gate.probe_lock:
            if gate.stop_event is not None and gate.stop_event.is_set():
                return (None, None, None, 0, False), True, None, None
            if gate.cooldown_until > time.monotonic():
                continue
            if not gate.is_recovering:
                continue
            probe_generation = gate.throttle_generation
            raw = await _fetch_single_attempt(directory, request, url, request_timeout, is_probe=True)
            status_code, bundle, error, _elapsed_ms, is_probe_deadline = raw
            if not is_probe_deadline and status_code == 200 and not error and isinstance(bundle, dict):
                gate.record_success(is_data_page=is_data_page, expected_generation=probe_generation)
                if not gate.is_recovering:
                    _LOGGER.info("Anthem throttle recovery succeeded: resource=%s", request.resource_type)
                return raw, False, None, None
            if not is_probe_deadline:
                should_retry, delay = _classify_retryable_failure(
                    directory, request, attempt, raw, is_data_page=is_data_page
                )
                if should_retry:
                    gate.record_throttle(delay)
                    _log_anthem_throttle(request, status_code, error, attempt, delay)
                    return raw, False, delay, None
            return raw, False, None, None


def _terminal_fetch_outcome(
    directory,
    request: AnthemPartitionRequest,
    url: str,
    raw: tuple[int | None, dict[str, Any] | None, str | None, int, bool],
    attempt: int,
    total_elapsed_ms: int,
) -> PageFetchOutcome:
    status_code, bundle, error, _elapsed_ms, _is_deadline = raw
    diagnostic_by_field = _build_fetch_failure_diagnostic(directory, request.source_record, url, status_code, error)
    retry_not_before = directory._transient_source_retry_not_before(
        status_code,
        bundle,
        error,
        retry_count=attempt,
        max_delay_seconds=None,
        fallback_seconds=directory.SOURCE_TRANSIENT_RETRY_FALLBACK_SECONDS,
    )
    return PageFetchOutcome(status_code, bundle, error, total_elapsed_ms, False, retry_not_before, diagnostic_by_field)


async def _fetch_anthem_page(
    directory,
    request: AnthemPartitionRequest,
    url: str,
    *,
    is_data_page: bool = True,
) -> PageFetchOutcome:
    """Fetch one Anthem URL with shared cooldown, single-probe recovery, and cancellation checks."""
    total_elapsed_ms = 0
    retry_not_before: str | None = None
    request_timeout = max(request.timeout, 180)
    gate = request.cooldown_gate
    for attempt in range(len(_TRANSIENT_COOLDOWN_DELAYS) + 1):
        if request.cancel_ctx is not None:
            await directory._raise_if_resource_import_cancelled(request.cancel_ctx, request.cancel_task)
        if request.deadline_at is not None and time.monotonic() >= request.deadline_at:
            return PageFetchOutcome(None, None, None, total_elapsed_ms, is_deadline=True)
        raw, is_stopped, scheduled_delay, wait_rnb = await _run_gated_attempt(
            directory, request, url, request_timeout, attempt, is_data_page=is_data_page
        )
        if is_stopped:
            return PageFetchOutcome(None, None, "anthem_scan_stopped", total_elapsed_ms)
        status_code, bundle, error, elapsed_ms, is_deadline = raw
        total_elapsed_ms += elapsed_ms
        if is_deadline:
            return PageFetchOutcome(None, None, None, total_elapsed_ms, is_deadline=True, retry_not_before=wait_rnb)
        if status_code == 200 and not error and isinstance(bundle, dict):
            if is_data_page:
                gate.has_prior_success = True
            return PageFetchOutcome(status_code, bundle, None, total_elapsed_ms)
        if scheduled_delay is None:
            should_retry, delay = _classify_retryable_failure(
                directory, request, attempt, raw, is_data_page=is_data_page
            )
            if not should_retry:
                return _terminal_fetch_outcome(directory, request, url, raw, attempt, total_elapsed_ms)
            gate.record_throttle(delay)
            _log_anthem_throttle(request, status_code, error, attempt, delay)
        else:
            delay = scheduled_delay
        if request.deadline_at is not None and time.monotonic() + delay >= request.deadline_at:
            retry_not_before = directory._retry_not_before_timestamp(datetime.datetime.now(datetime.UTC), delay)
            return PageFetchOutcome(None, None, None, total_elapsed_ms, True, retry_not_before)
    return PageFetchOutcome(None, None, "anthem_transient_exhausted", total_elapsed_ms, False, retry_not_before)


@dataclass(frozen=True)
class _OversizedPageScope:
    resource_type: str
    page_count_cap: int
    expected_sort: str
    required_extra: dict[str, str] | None = None


def _halved_oversized_url(active_url: str, scope: _OversizedPageScope) -> str | None:
    try:
        return anthem.halved_page_count_url(
            active_url,
            scope.resource_type,
            scope.page_count_cap,
            expected_sort=scope.expected_sort,
            required_extra=scope.required_extra,
        )
    except ValueError:
        return None


def _with_elapsed(outcome: PageFetchOutcome, total_elapsed_ms: int) -> PageFetchOutcome:
    return PageFetchOutcome(
        outcome.status_code,
        outcome.bundle,
        outcome.error,
        total_elapsed_ms,
        outcome.is_deadline,
        outcome.retry_not_before,
        outcome.diagnostic_by_field,
    )


async def _fetch_anthem_page_with_fallback(
    directory,
    request: AnthemPartitionRequest,
    page_url: str,
    scope: _OversizedPageScope,
    *,
    seen_urls: set[str] | None = None,
    is_stale: Callable[[], bool] | None = None,
) -> tuple[str, PageFetchOutcome]:
    """Fetch one Anthem data page, halving `_count` locally when decoded or wire limits trip."""
    active_url = page_url
    total_elapsed_ms = 0
    while True:
        page_outcome = await _fetch_anthem_page(directory, request, active_url)
        total_elapsed_ms += page_outcome.elapsed_ms
        is_oversized = not page_outcome.is_deadline and page_outcome.error in fhir_response.OVERSIZED_RESPONSE_ERRORS
        if not is_oversized or (is_stale is not None and is_stale()):
            return active_url, _with_elapsed(page_outcome, total_elapsed_ms)
        smaller_url = _halved_oversized_url(active_url, scope)
        if smaller_url is None:
            return active_url, _with_elapsed(page_outcome, total_elapsed_ms)
        if seen_urls is not None and smaller_url in seen_urls:
            return smaller_url, PageFetchOutcome(None, None, "pagination loop detected", total_elapsed_ms)
        if seen_urls is not None:
            seen_urls.add(smaller_url)
        _LOGGER.warning(
            "Anthem page exceeded size limit; halving page count: resource=%s error=%s",
            scope.resource_type,
            page_outcome.error,
        )
        active_url = smaller_url


async def _fetch_summary_count(
    directory,
    request: AnthemPartitionRequest,
    resource_type: str,
    *,
    network_id: str | None = None,
    is_network_missing: bool = False,
) -> CountFetchOutcome:
    url = anthem.summary_count_url(resource_type, network_id=network_id, network_missing=is_network_missing)
    page_outcome = await _fetch_anthem_page(directory, request, url, is_data_page=False)
    if page_outcome.is_deadline:
        return CountFetchOutcome(
            None, page_outcome.elapsed_ms, is_deadline=True, retry_not_before=page_outcome.retry_not_before
        )
    if page_outcome.status_code != 200 or page_outcome.error or page_outcome.bundle is None:
        return CountFetchOutcome(
            None,
            page_outcome.elapsed_ms,
            error=page_outcome.error or f"http_{page_outcome.status_code}",
            retry_not_before=page_outcome.retry_not_before,
            diagnostic_by_field=page_outcome.diagnostic_by_field,
        )
    try:
        return CountFetchOutcome(anthem.parse_summary_count(page_outcome.bundle), page_outcome.elapsed_ms)
    except ValueError as exc:
        return CountFetchOutcome(None, page_outcome.elapsed_ms, error=str(exc))


async def _discover_network_ids(
    directory,
    request: AnthemPartitionRequest,
    page_count: int,
) -> tuple[list[str] | None, int, str | None, bool, str | None, dict[str, Any] | None]:
    url: str | None = anthem.organization_networks_start_url(page_count)
    prev_id: str | None = None
    network_ids: list[str] = []
    elapsed_ms = 0
    seen_urls: set[str] = set()
    while url:
        if url in seen_urls:
            return None, elapsed_ms, "anthem_network_discovery_loop", False, None, None
        seen_urls.add(url)
        page_outcome = await _fetch_anthem_page(directory, request, url, is_data_page=False)
        elapsed_ms += page_outcome.elapsed_ms
        if page_outcome.is_deadline:
            return None, elapsed_ms, None, True, page_outcome.retry_not_before, None
        if page_outcome.status_code != 200 or page_outcome.error or page_outcome.bundle is None:
            return (
                None,
                elapsed_ms,
                page_outcome.error or f"http_{page_outcome.status_code}",
                False,
                page_outcome.retry_not_before,
                page_outcome.diagnostic_by_field,
            )
        try:
            prev_id = anthem.page_boundary(page_outcome.bundle, "Organization", prev_id, page_count)
            entries = directory._bundle_entries(page_outcome.bundle)
            next_cursor = anthem.organization_networks_next_url(
                url, anthem.next_link(page_outcome.bundle), page_count, len(entries)
            )
        except ValueError as exc:
            return None, elapsed_ms, str(exc), False, None, None
        network_ids.extend(entry["resource"]["id"] for entry in entries)
        url = next_cursor
    if not network_ids:
        return None, elapsed_ms, "anthem_network_discovery_empty", False, None, None
    return network_ids, elapsed_ms, None, False, None, None


def _report_census_progress(
    request: AnthemPartitionRequest,
    counted: int,
    total_networks: int,
    started_at: float,
) -> None:
    callback = request.timing_progress_callback
    if callback is None:
        return
    callback(
        {
            "fetch_mode": "census",
            "networks_counted": counted,
            "networks_total": total_networks,
            "elapsed_seconds": max(0.0, time.monotonic() - started_at),
        }
    )


async def _count_networks_in_parallel(
    directory,
    request: AnthemPartitionRequest,
    network_ids: list[str],
) -> tuple[dict[str, int] | None, int, CountFetchOutcome | None]:
    semaphore = asyncio.Semaphore(min(_CENSUS_COUNT_CONCURRENCY, anthem.network_partition_concurrency()))
    counts_by_network: dict[str, int] = {}
    failed_outcomes: list[CountFetchOutcome] = []
    elapsed_ms_list: list[int] = []
    started_at = time.monotonic()
    total_networks = len(network_ids)
    _report_census_progress(request, 0, total_networks, started_at)

    async def _fetch_network_count(network_id: str) -> None:
        if failed_outcomes:
            return
        async with semaphore:
            if failed_outcomes:
                return
            count_outcome = await _fetch_summary_count(directory, request, "PractitionerRole", network_id=network_id)
            elapsed_ms_list.append(count_outcome.elapsed_ms)
            if count_outcome.error or count_outcome.is_deadline or count_outcome.total is None:
                failed_outcomes.append(count_outcome)
                return
            counts_by_network[network_id] = count_outcome.total
            counted = len(counts_by_network)
            if counted % _CENSUS_PROGRESS_INTERVAL == 0 or counted == total_networks:
                _report_census_progress(request, counted, total_networks, started_at)

    await asyncio.gather(*(_fetch_network_count(network_id) for network_id in network_ids))
    total_elapsed = sum(elapsed_ms_list)
    if failed_outcomes:
        return None, total_elapsed, failed_outcomes[0]
    return counts_by_network, total_elapsed, None


def _build_network_plan(
    page_count: int,
    global_pre: int,
    global_post: int,
    counts_by_network: dict[str, int],
) -> dict[str, Any]:
    ordered_pairs = sorted(counts_by_network.items(), key=lambda pair: (-pair[1], pair[0]))
    partitions = []
    for network_id, expected_total in ordered_pairs:
        partition_by_field: dict[str, Any] = {
            "n": network_id,
            "e": expected_total,
            "s": "c" if expected_total == 0 else "a",
            "o": 0,
            "p": 0,
            "r": 0,
            "l": None,
            "u": None,
            "x": 0,
        }
        if expected_total >= anthem.BIDIRECTIONAL_NETWORK_MIN_EXPECTED_ROWS:
            partition_by_field["d"] = _fresh_desc_arm()
            partition_by_field["m"] = False
        partitions.append(partition_by_field)
    plan_by_field = {
        "version": 1,
        "page_count": page_count,
        "global_pre": global_pre,
        "global_post": global_post,
        "network_count": len(ordered_pairs),
        "partitions": partitions,
    }
    _LOGGER.info(
        "Anthem PractitionerRole network census complete: networks=%s nonzero=%s total_rows=%s",
        len(ordered_pairs),
        sum(1 for _, expected_total in ordered_pairs if expected_total > 0),
        sum(counts_by_network.values()),
    )
    return plan_by_field


def _count_failure_tuple(
    elapsed_ms: int,
    count_outcome: CountFetchOutcome,
) -> tuple[dict[str, Any] | None, int, str | None, bool, str | None, dict[str, Any] | None]:
    return (
        None,
        elapsed_ms,
        count_outcome.error,
        count_outcome.is_deadline,
        count_outcome.retry_not_before,
        count_outcome.diagnostic_by_field,
    )


async def _initialize_network_partition_plan(
    directory,
    request: AnthemPartitionRequest,
    page_count: int,
) -> tuple[dict[str, Any] | None, int, str | None, bool, str | None, dict[str, Any] | None]:
    """Discover Anthem network IDs and validate exact PractitionerRole census totals."""
    network_ids, elapsed_ms, error, is_deadline, retry_not_before, diagnostic_by_field = await _discover_network_ids(
        directory, request, page_count
    )
    if error or is_deadline or network_ids is None:
        return None, elapsed_ms, error, is_deadline, retry_not_before, diagnostic_by_field
    pre_outcome = await _fetch_summary_count(directory, request, "PractitionerRole")
    elapsed_ms += pre_outcome.elapsed_ms
    if pre_outcome.error or pre_outcome.is_deadline or pre_outcome.total is None:
        return _count_failure_tuple(elapsed_ms, pre_outcome)
    missing_outcome = await _fetch_summary_count(directory, request, "PractitionerRole", is_network_missing=True)
    elapsed_ms += missing_outcome.elapsed_ms
    if missing_outcome.error or missing_outcome.is_deadline or missing_outcome.total is None:
        return _count_failure_tuple(elapsed_ms, missing_outcome)
    if missing_outcome.total != 0:
        return None, elapsed_ms, "anthem_network_partition_unnetworked_roles", False, None, None
    counts_by_network, count_ms, failed_count = await _count_networks_in_parallel(directory, request, network_ids)
    elapsed_ms += count_ms
    if failed_count is not None or counts_by_network is None:
        assert failed_count is not None
        return _count_failure_tuple(elapsed_ms, failed_count)
    post_outcome = await _fetch_summary_count(directory, request, "PractitionerRole")
    elapsed_ms += post_outcome.elapsed_ms
    if post_outcome.error or post_outcome.is_deadline or post_outcome.total is None:
        return _count_failure_tuple(elapsed_ms, post_outcome)
    network_sum = sum(counts_by_network.values())
    if not (min(pre_outcome.total, post_outcome.total) <= network_sum <= max(pre_outcome.total, post_outcome.total)):
        return None, elapsed_ms, "anthem_network_partition_census_mismatch", False, None, None
    plan_by_field = _build_network_plan(page_count, pre_outcome.total, post_outcome.total, counts_by_network)
    return plan_by_field, elapsed_ms, None, False, None, None


class NetworkPartitionRunner:
    """Coordinate parallel Anthem PractitionerRole network workers and atomic checkpoints."""

    def __init__(self, directory, request: AnthemPartitionRequest) -> None:
        self.directory = directory
        self.request = request
        self.started_at = time.monotonic()
        self.page_count_cap = directory._source_resource_page_count(
            request.source_record, "PractitionerRole", directory._max_page_count()
        )
        self.effective_page_count = min(request.page_count, self.page_count_cap)
        self.commit_batch_rows = max(1, min(request.row_batch_size or _MAX_COMMIT_BATCH_ROWS, _MAX_COMMIT_BATCH_ROWS))
        self.plan_by_field: dict[str, Any] = {}
        self.active_queue: asyncio.Queue[tuple[dict[str, Any], bool]] = asyncio.Queue()
        self.pending_bidirectional_pages: deque[_PendingBidirectionalPage] = deque()
        self.checkpoint_lock = asyncio.Lock()
        self.stop_event = asyncio.Event()
        request.cooldown_gate.stop_event = self.stop_event
        if request.resume_state is not None and request.resume_state.rows_processed > 0:
            request.cooldown_gate.has_prior_success = True
        self.retained_rows: list[dict[str, Any]] = []
        self.source_fetch_elapsed_ms = 0
        self.checkpoint_persist_elapsed_seconds = 0.0
        self.stream_write_elapsed_seconds = 0.0
        self.rows_written = 0
        self.attempt_pages = 0
        self.attempt_rows = 0
        self.nonzero_total = 0
        self.completed_nonzero = 0
        self.next_row_log = _PROGRESS_LOG_ROW_INTERVAL
        self.fatal_error: str | None = None
        self.fatal_diagnostic_by_field: dict[str, Any] | None = None
        self.is_deadline_reached = False
        self.retry_not_before: str | None = None

    def _plan_totals(self) -> tuple[int, int]:
        partitions = self.plan_by_field["partitions"]
        return sum(_partition_pages(part) for part in partitions), sum(_partition_rows(part) for part in partitions)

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
                "rows_written": self.rows_written,
                "attempt_pages_fetched": self.attempt_pages,
                "attempt_rows_fetched": self.attempt_rows,
                "attempt_rows_written": self.rows_written,
                "networks_completed": self.completed_nonzero,
                "networks_total": self.nonzero_total,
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
            rows_written=self.rows_written,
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
            "PractitionerRole",
            next_url=next_url,
            pages_processed=total_pages,
            rows_processed=total_rows,
            recent_url_hashes=[],
            completeness={anthem.NETWORK_PARTITION_PLAN_KEY: self.plan_by_field},
        )

    async def _prepare_plan(self) -> ResourceFetchResult | None:
        resume = self.request.resume_state
        completeness_by_key = dict(resume.completeness) if resume and resume.completeness else {}
        if anthem.NETWORK_PARTITION_PLAN_KEY in completeness_by_key:
            validated = anthem.validate_network_partition_plan(
                completeness_by_key[anthem.NETWORK_PARTITION_PLAN_KEY], self.page_count_cap
            )
            self.plan_by_field = copy.deepcopy(validated)
            return None
        (
            plan_by_field,
            init_ms,
            error,
            is_deadline,
            retry_not_before,
            diagnostic_by_field,
        ) = await _initialize_network_partition_plan(self.directory, self.request, self.effective_page_count)
        self.source_fetch_elapsed_ms += init_ms
        if error or is_deadline or plan_by_field is None:
            self.fatal_error = error
            self.is_deadline_reached = is_deadline
            self.retry_not_before = retry_not_before
            self.fatal_diagnostic_by_field = diagnostic_by_field
            return self._build_outcome(is_complete=False)
        self.plan_by_field = plan_by_field
        is_all_empty = all(part["s"] == "c" for part in self.plan_by_field["partitions"])
        cp_started = time.monotonic()
        async with self.directory.source_checkpoint_transaction(self.directory.db, schema=self.directory._schema()):
            await self._persist_checkpoint(None if is_all_empty else self.request.checkpoint_start_url)
        self.checkpoint_persist_elapsed_seconds += max(0.0, time.monotonic() - cp_started)
        if is_all_empty:
            return self._build_outcome(is_complete=True)
        return None

    async def _write_batch_rows(self, batch_rows: list[dict[str, Any]]) -> None:
        if not batch_rows:
            return
        if self.request.retain_rows:
            self.retained_rows.extend(batch_rows)
        if self.request.row_batch_handler:
            wr_started = time.monotonic()
            try:
                written = await self.request.row_batch_handler(self.request.model, batch_rows)
                self.rows_written += int(written or 0)
            finally:
                self.stream_write_elapsed_seconds += max(0.0, time.monotonic() - wr_started)

    def _maybe_log_progress(self, *, is_marked_complete: bool) -> None:
        total_pages, total_rows = self._plan_totals()
        is_network_milestone = is_marked_complete and self.completed_nonzero % _PROGRESS_LOG_NETWORK_INTERVAL == 0
        if not is_network_milestone and total_rows < self.next_row_log:
            return
        elapsed = max(0.001, time.monotonic() - self.started_at)
        _LOGGER.info(
            "Anthem PractitionerRole progress: networks=%s/%s rows=%s pages=%s rate=%.0f rows/s",
            self.completed_nonzero,
            self.nonzero_total,
            total_rows,
            total_pages,
            self.attempt_rows / elapsed,
        )
        while total_rows >= self.next_row_log:
            self.next_row_log += _PROGRESS_LOG_ROW_INTERVAL

    async def _commit_cursor(
        self,
        cursor: PartitionCursorBuffer,
        *,
        next_url: str | None,
        should_mark_complete: bool,
        updated_expected: int | None = None,
    ) -> None:
        batch_rows = list(cursor.buffered_rows)
        part = cursor.partition_by_field
        async with self.checkpoint_lock:
            cp_started = time.monotonic()
            async with self.directory.source_checkpoint_transaction(self.directory.db, schema=self.directory._schema()):
                await self._write_batch_rows(batch_rows)
                is_already_complete = part["s"] == "c"
                if updated_expected is not None:
                    part["e"] = updated_expected
                part["o"] = cursor.offset
                part["p"] = cursor.pages
                part["r"] = cursor.row_count
                part["l"] = cursor.last_id
                part["u"] = None if should_mark_complete else next_url
                part["s"] = "c" if should_mark_complete else "a"
                await self._persist_checkpoint(self.request.checkpoint_start_url)
            self.checkpoint_persist_elapsed_seconds += max(0.0, time.monotonic() - cp_started)
            self.attempt_pages += cursor.added_pages
            self.attempt_rows += cursor.added_rows
            if should_mark_complete and not is_already_complete and part["e"] > 0:
                self.completed_nonzero += 1
            self._maybe_log_progress(is_marked_complete=should_mark_complete)
            self._report_timing()
        cursor.buffered_rows.clear()
        cursor.added_pages = 0
        cursor.added_rows = 0

    async def _reset_partition_action(
        self, cursor: PartitionCursorBuffer, *, updated_expected: int | None = None
    ) -> str:
        part = cursor.partition_by_field
        async with self.checkpoint_lock:
            if _is_cursor_stale(cursor):
                return "stop"
            if not _can_reset_partition_cleanly(part):
                return "blocked"
            _LOGGER.warning("Anthem network %s drifted mid-scan; resetting single network partition", part["n"])
            await self._reset_partition_locked(cursor, updated_expected)
        return "continue"

    def _bidirectional_page_plan(
        self,
        cursor: PartitionCursorBuffer,
        entries: list[dict[str, Any]],
        parsed_entries: list[dict[str, Any] | None],
        resolved_next: str | None,
    ) -> _BidirectionalPagePlan | None:
        part = cursor.partition_by_field
        if _is_cursor_stale(cursor) or self.stop_event.is_set():
            return None
        desc_arm = part.get("d")
        if not isinstance(desc_arm, dict):
            return None
        arm = desc_arm if cursor.is_descending else part
        other_arm = part if cursor.is_descending else desc_arm
        kept_entries, kept_rows = _filter_bidirectional_entries(
            entries, parsed_entries, other_arm["l"], is_descending=cursor.is_descending
        )
        is_crossed = (other_arm["l"] is not None and len(kept_entries) < len(entries)) or resolved_next is None
        return _BidirectionalPagePlan(
            arm=arm,
            desc_arm=desc_arm,
            entries=entries,
            kept_entries=kept_entries,
            kept_rows=kept_rows,
            resolved_next=resolved_next,
            is_crossed=is_crossed,
            candidate_total=_partition_rows(part) + len(kept_rows),
        )

    async def _write_bidirectional_group(
        self,
        selected: list[tuple[PartitionCursorBuffer, _BidirectionalPagePlan, int | None]],
    ) -> None:
        snapshots = [(cursor.partition_by_field, copy.deepcopy(cursor.partition_by_field)) for cursor, _, _ in selected]
        combined_rows = [row for _cursor, page_plan, _expected in selected for row in page_plan.kept_rows]
        cp_started = time.monotonic()
        completed_delta = 0
        try:
            async with self.directory.source_checkpoint_transaction(self.directory.db, schema=self.directory._schema()):
                await self._write_batch_rows(combined_rows)
                for cursor, page_plan, updated_expected in selected:
                    completed_delta += _apply_bidirectional_plan(
                        cursor.partition_by_field, page_plan, updated_expected=updated_expected
                    )
                await self._persist_checkpoint(self.request.checkpoint_start_url)
        except BaseException:
            for part, snapshot in snapshots:
                part.clear()
                part.update(snapshot)
            raise
        self.checkpoint_persist_elapsed_seconds += max(0.0, time.monotonic() - cp_started)
        for cursor, page_plan, _expected in selected:
            _sync_bidirectional_cursor(cursor, page_plan)
        self.attempt_pages += len(selected)
        self.attempt_rows += len(combined_rows)
        self.completed_nonzero += completed_delta
        self._maybe_log_progress(is_marked_complete=any(page_plan.is_crossed for _, page_plan, _ in selected))
        self._report_timing()

    async def _write_bidirectional_commit(
        self,
        cursor: PartitionCursorBuffer,
        page_plan: _BidirectionalPagePlan,
        *,
        updated_expected: int | None = None,
    ) -> str:
        await self._write_bidirectional_group([(cursor, page_plan, updated_expected)])
        return "done" if page_plan.is_crossed else "continue"

    async def _reset_partition_locked(self, cursor: PartitionCursorBuffer, updated_expected: int | None) -> None:
        part = cursor.partition_by_field
        cp_started = time.monotonic()
        async with self.directory.source_checkpoint_transaction(self.directory.db, schema=self.directory._schema()):
            _apply_partition_reset(part, updated_expected=updated_expected)
            await self._persist_checkpoint(self.request.checkpoint_start_url)
        self.checkpoint_persist_elapsed_seconds += max(0.0, time.monotonic() - cp_started)
        cursor.reset_for_retry(int(self.plan_by_field["page_count"]), reset_epoch=int(part["x"]))

    async def _resolve_bidirectional_mismatch(
        self,
        cursor: PartitionCursorBuffer,
        entries: list[dict[str, Any]],
        parsed_entries: list[dict[str, Any] | None],
        resolved_next: str | None,
        before_other_pages: int,
    ) -> str:
        part = cursor.partition_by_field
        while True:
            live_outcome = await _fetch_summary_count(
                self.directory, self.request, "PractitionerRole", network_id=part["n"]
            )
            self.source_fetch_elapsed_ms += live_outcome.elapsed_ms
            async with self.checkpoint_lock:
                page_plan = self._bidirectional_page_plan(cursor, entries, parsed_entries, resolved_next)
                if page_plan is None:
                    return "done"
                if live_outcome.is_deadline:
                    self.is_deadline_reached = True
                    self.retry_not_before = self.retry_not_before or live_outcome.retry_not_before
                    self.stop_event.set()
                    return "stop"
                other_arm = part if cursor.is_descending else page_plan.desc_arm
                current_other_pages = int(other_arm["p"])
                if not page_plan.is_crossed or page_plan.candidate_total == int(part["e"]):
                    return await self._write_bidirectional_commit(cursor, page_plan)
                if current_other_pages != before_other_pages:
                    before_other_pages = current_other_pages
                    continue
                if live_outcome.error is None and live_outcome.total == page_plan.candidate_total:
                    return await self._write_bidirectional_commit(
                        cursor, page_plan, updated_expected=page_plan.candidate_total
                    )
                if _can_reset_partition_cleanly(part):
                    _LOGGER.warning(
                        "Anthem network %s count drifted (%s vs expected=%s live=%s); resetting partition",
                        part["n"],
                        page_plan.candidate_total,
                        part["e"],
                        live_outcome.total,
                    )
                    await self._reset_partition_locked(cursor, live_outcome.total)
                    return "continue"
                self.fatal_error = self.fatal_error or "anthem_network_partition_count_mismatch"
                self.stop_event.set()
                return "stop"

    def _select_bidirectional_group_locked(
        self,
    ) -> list[tuple[_PendingBidirectionalPage, _BidirectionalPagePlan]]:
        selected_pages: list[tuple[_PendingBidirectionalPage, _BidirectionalPagePlan]] = []
        deferred_pages: list[_PendingBidirectionalPage] = []
        selected_networks: set[str] = set()
        selected_rows = 0
        while self.pending_bidirectional_pages:
            pending = self.pending_bidirectional_pages.popleft()
            if pending.outcome_future.done():
                continue
            part = pending.cursor.partition_by_field
            network_id = part["n"]
            if network_id in selected_networks:
                deferred_pages.append(pending)
                continue
            page_plan = self._bidirectional_page_plan(
                pending.cursor, pending.entries, pending.parsed_entries, pending.resolved_next
            )
            if page_plan is None:
                pending.outcome_future.set_result(("done", None))
                continue
            if page_plan.is_crossed and page_plan.candidate_total != int(part["e"]):
                other_arm = part if pending.cursor.is_descending else page_plan.desc_arm
                pending.outcome_future.set_result(("mismatch", int(other_arm["p"])))
                continue
            if selected_pages and selected_rows + len(page_plan.kept_rows) > self.commit_batch_rows:
                deferred_pages.append(pending)
                continue
            selected_pages.append((pending, page_plan))
            selected_networks.add(network_id)
            selected_rows += len(page_plan.kept_rows)
        for pending in reversed(deferred_pages):
            self.pending_bidirectional_pages.appendleft(pending)
        return selected_pages

    async def _flush_pending_bidirectional_locked(self) -> None:
        while self.pending_bidirectional_pages:
            selected_pages = self._select_bidirectional_group_locked()
            if not selected_pages:
                return
            try:
                await self._write_bidirectional_group(
                    [(pending.cursor, page_plan, None) for pending, page_plan in selected_pages]
                )
            except BaseException as exc:
                _resolve_pending_bidirectional_outcomes(selected_pages, error=exc)
                return
            _resolve_pending_bidirectional_outcomes(selected_pages)

    async def _commit_bidirectional_page(
        self,
        cursor: PartitionCursorBuffer,
        entries: list[dict[str, Any]],
        parsed_entries: list[dict[str, Any] | None],
        resolved_next: str | None,
    ) -> str:
        pending = _PendingBidirectionalPage(
            cursor=cursor,
            entries=entries,
            parsed_entries=parsed_entries,
            resolved_next=resolved_next,
            outcome_future=asyncio.get_running_loop().create_future(),
        )
        self.pending_bidirectional_pages.append(pending)
        try:
            async with self.checkpoint_lock:
                if not pending.outcome_future.done():
                    await self._flush_pending_bidirectional_locked()
        except BaseException:
            if not pending.outcome_future.done():
                pending.outcome_future.cancel()
            raise
        status, before_other_pages = await pending.outcome_future
        if status == "mismatch":
            return await self._resolve_bidirectional_mismatch(
                cursor, entries, parsed_entries, resolved_next, int(before_other_pages or 0)
            )
        return status

    async def _flush_and_halt(
        self,
        cursor: PartitionCursorBuffer,
        page_url: str,
        *,
        error: str | None = None,
        is_deadline: bool = False,
        retry_not_before: str | None = None,
        diagnostic_by_field: dict[str, Any] | None = None,
    ) -> None:
        if cursor.buffered_rows:
            await self._commit_cursor(cursor, next_url=page_url, should_mark_complete=False)
        if is_deadline:
            self.is_deadline_reached = True
        elif error:
            self.fatal_error = self.fatal_error or error
            self.fatal_diagnostic_by_field = self.fatal_diagnostic_by_field or diagnostic_by_field
        self.retry_not_before = self.retry_not_before or retry_not_before
        self.stop_event.set()

    async def _finalize_partition_end(self, cursor: PartitionCursorBuffer) -> str:
        part = cursor.partition_by_field
        network_id = part["n"]
        updated_expected: int | None = None
        if cursor.row_count != int(part["e"]):
            live_outcome = await _fetch_summary_count(
                self.directory, self.request, "PractitionerRole", network_id=network_id
            )
            self.source_fetch_elapsed_ms += live_outcome.elapsed_ms
            if live_outcome.is_deadline:
                self.is_deadline_reached = True
                self.retry_not_before = self.retry_not_before or live_outcome.retry_not_before
                self.stop_event.set()
                return "stop"
            if live_outcome.error is None and live_outcome.total == cursor.row_count:
                updated_expected = cursor.row_count
            elif int(part.get("x", 0)) < _MAX_NETWORK_DRIFT_RESETS:
                _LOGGER.warning(
                    "Anthem network %s count drifted (%s vs expected=%s live=%s); resetting partition",
                    network_id,
                    cursor.row_count,
                    part["e"],
                    live_outcome.total,
                )
                reset_action = await self._reset_partition_action(cursor, updated_expected=live_outcome.total)
                return "reset" if reset_action == "continue" else "stop"
            else:
                self.fatal_error = self.fatal_error or "anthem_network_partition_count_mismatch"
                self.stop_event.set()
                return "stop"
        await self._commit_cursor(cursor, next_url=None, should_mark_complete=True, updated_expected=updated_expected)
        cursor.next_url = None
        return "done"

    async def _apply_fetched_page(
        self,
        cursor: PartitionCursorBuffer,
        page_url: str,
        bundle: dict[str, Any],
    ) -> str:
        part = cursor.partition_by_field
        network_id = part["n"]
        try:
            new_last_id = anthem.network_page_boundary(
                bundle, network_id, cursor.last_id, self.page_count_cap, descending=cursor.is_descending
            )
            entries = self.directory._bundle_entries(bundle)
            resolved_next = anthem.network_next_url(
                page_url,
                anthem.next_link(bundle),
                network_id,
                self.page_count_cap,
                len(entries),
                descending=cursor.is_descending,
            )
        except ValueError as exc:
            if str(exc) == "anthem_sorted_id_page_invalid":
                reset_action = await self._reset_partition_action(cursor)
                if reset_action != "blocked":
                    return reset_action
            await self._flush_and_halt(cursor, page_url, error=str(exc))
            return "stop"
        if isinstance(part.get("d"), dict):
            parsed_entries = [
                _parse_single_entry(self.directory, self.request, entry, page_url, should_normalize_contacts=True)
                for entry in entries
            ]
            return await self._commit_bidirectional_page(cursor, entries, parsed_entries, resolved_next)
        parsed_rows = _parse_bundle_rows(
            self.directory, self.request, entries, page_url, should_normalize_contacts=True
        )
        cursor.record_page(entries, parsed_rows, new_last_id)
        if resolved_next is None:
            end_action = await self._finalize_partition_end(cursor)
            return "continue" if end_action == "reset" else "stop"
        if len(cursor.buffered_rows) >= self.commit_batch_rows:
            await self._commit_cursor(cursor, next_url=resolved_next, should_mark_complete=False)
        cursor.next_url = resolved_next
        return "continue"

    async def _advance_partition_page(self, cursor: PartitionCursorBuffer) -> str:
        if _is_cursor_stale(cursor):
            return "stop"
        page_url = cursor.next_url
        assert page_url is not None
        if page_url in cursor.seen_urls:
            await self._flush_and_halt(cursor, page_url, error="pagination loop detected")
            return "stop"
        cursor.seen_urls.add(page_url)
        fallback_scope = _OversizedPageScope(
            resource_type="PractitionerRole",
            page_count_cap=self.page_count_cap,
            expected_sort="-_id" if cursor.is_descending else "_id",
            required_extra={"network": f"Organization/{cursor.partition_by_field['n']}"},
        )
        fetched_url, page_outcome = await _fetch_anthem_page_with_fallback(
            self.directory,
            self.request,
            page_url,
            fallback_scope,
            seen_urls=cursor.seen_urls,
            is_stale=lambda: _is_cursor_stale(cursor),
        )
        self.source_fetch_elapsed_ms += page_outcome.elapsed_ms
        if _is_cursor_stale(cursor):
            return "stop"
        if (
            page_outcome.is_deadline
            or page_outcome.status_code != 200
            or page_outcome.error
            or page_outcome.bundle is None
        ):
            await self._flush_and_halt(
                cursor,
                fetched_url,
                error=page_outcome.error or f"http_{page_outcome.status_code}",
                is_deadline=page_outcome.is_deadline,
                retry_not_before=page_outcome.retry_not_before,
                diagnostic_by_field=page_outcome.diagnostic_by_field,
            )
            return "stop"
        return await self._apply_fetched_page(cursor, fetched_url, page_outcome.bundle)

    async def _run_worker(self) -> None:
        plan_page_count = int(self.plan_by_field["page_count"])
        while not self.stop_event.is_set():
            try:
                partition_by_field, is_descending = self.active_queue.get_nowait()
            except asyncio.QueueEmpty:
                return
            if partition_by_field["s"] == "c" or partition_by_field.get("m"):
                continue
            if is_descending and not isinstance(partition_by_field.get("d"), dict):
                continue
            cursor = PartitionCursorBuffer.from_partition(
                partition_by_field, plan_page_count, is_descending=is_descending
            )
            while cursor.next_url and not self.stop_event.is_set():
                step_action = await self._advance_partition_page(cursor)
                if step_action != "continue":
                    break
            if cursor.buffered_rows and cursor.next_url is not None and not _is_cursor_stale(cursor):
                await self._commit_cursor(cursor, next_url=cursor.next_url, should_mark_complete=False)

    async def _is_post_completion_verified(self) -> bool:
        post_outcome = await _fetch_summary_count(
            self.directory, self.request, "PractitionerRole", is_network_missing=True
        )
        self.source_fetch_elapsed_ms += post_outcome.elapsed_ms
        if post_outcome.is_deadline:
            self.is_deadline_reached = True
            self.retry_not_before = post_outcome.retry_not_before
            return False
        if post_outcome.error or post_outcome.total != 0:
            self.fatal_error = post_outcome.error or "anthem_network_partition_unnetworked_roles"
            self.fatal_diagnostic_by_field = self.fatal_diagnostic_by_field or post_outcome.diagnostic_by_field
            return False
        cp_started = time.monotonic()
        async with self.directory.source_checkpoint_transaction(self.directory.db, schema=self.directory._schema()):
            await self._persist_checkpoint(None)
        self.checkpoint_persist_elapsed_seconds += max(0.0, time.monotonic() - cp_started)
        self._report_timing()
        return True

    def _enqueue_active_partitions(self, partitions: list[dict[str, Any]]) -> None:
        for part in partitions:
            if part["s"] != "a":
                continue
            is_bidirectional = (
                isinstance(part.get("d"), dict) or part["e"] >= anthem.BIDIRECTIONAL_NETWORK_MIN_EXPECTED_ROWS
            ) and not part.get("m")
            if is_bidirectional:
                if not isinstance(part.get("d"), dict):
                    part["d"] = _fresh_desc_arm()
                    part["m"] = False
                self.active_queue.put_nowait((part, False))
                if part["d"]["s"] == "a":
                    self.active_queue.put_nowait((part, True))
            else:
                self.active_queue.put_nowait((part, False))

    async def execute_scan(self) -> ResourceFetchResult:
        """Run the census, parallel network workers, and final completeness check."""
        early_outcome = await self._prepare_plan()
        if early_outcome is not None:
            return early_outcome
        partitions = self.plan_by_field["partitions"]
        self.nonzero_total = sum(1 for part in partitions if part["e"] > 0)
        self.completed_nonzero = sum(1 for part in partitions if part["e"] > 0 and part["s"] == "c")
        _, existing_rows = self._plan_totals()
        self.next_row_log = ((existing_rows // _PROGRESS_LOG_ROW_INTERVAL) + 1) * _PROGRESS_LOG_ROW_INTERVAL
        self._enqueue_active_partitions(partitions)
        worker_count = max(1, min(anthem.network_partition_concurrency(), self.active_queue.qsize() or 1))
        worker_tasks = [
            asyncio.create_task(self._run_worker(), name=f"anthem-network-worker-{i}") for i in range(worker_count)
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
            is_all_complete = await self._is_post_completion_verified()
        return self._build_outcome(is_complete=is_all_complete)


class BidirectionalLocationRunner:
    """Coordinate ascending and descending Anthem Location scans until cursors meet."""

    def __init__(self, directory, request: AnthemPartitionRequest) -> None:
        self.directory = directory
        self.request = request
        self.started_at = time.monotonic()
        self.page_count_cap = directory._source_resource_page_count(
            request.source_record, "Location", directory._max_page_count()
        )
        self.effective_page_count = min(request.page_count, self.page_count_cap)
        self.plan_by_field: dict[str, Any] = {}
        self.checkpoint_lock = asyncio.Lock()
        self.stop_event = asyncio.Event()
        request.cooldown_gate.stop_event = self.stop_event
        if request.resume_state is not None and request.resume_state.rows_processed > 0:
            request.cooldown_gate.has_prior_success = True
        self.retained_rows: list[dict[str, Any]] = []
        self.source_fetch_elapsed_ms = 0
        self.checkpoint_persist_elapsed_seconds = 0.0
        self.stream_write_elapsed_seconds = 0.0
        self.rows_written = 0
        self.attempt_pages = 0
        self.attempt_rows = 0
        self.fatal_error: str | None = None
        self.fatal_diagnostic_by_field: dict[str, Any] | None = None
        self.is_deadline_reached = False
        self.retry_not_before: str | None = None

    def _plan_totals(self) -> tuple[int, int]:
        asc_arm = self.plan_by_field["asc"]
        desc_arm = self.plan_by_field["desc"]
        return int(asc_arm["p"]) + int(desc_arm["p"]), int(asc_arm["r"]) + int(desc_arm["r"])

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
                "rows_written": self.rows_written,
                "attempt_pages_fetched": self.attempt_pages,
                "attempt_rows_fetched": self.attempt_rows,
                "attempt_rows_written": self.rows_written,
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
            rows_written=self.rows_written,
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
            "Location",
            next_url=next_url,
            pages_processed=total_pages,
            rows_processed=total_rows,
            recent_url_hashes=[],
            completeness={anthem.BIDIRECTIONAL_PLAN_KEY: self.plan_by_field},
        )

    async def _prepare_plan(self) -> ResourceFetchResult | None:
        resume = self.request.resume_state
        completeness_by_key = dict(resume.completeness) if resume and resume.completeness else {}
        if anthem.BIDIRECTIONAL_PLAN_KEY in completeness_by_key:
            validated = anthem.validate_bidirectional_plan(
                completeness_by_key[anthem.BIDIRECTIONAL_PLAN_KEY], "Location", self.page_count_cap
            )
            self.plan_by_field = copy.deepcopy(validated)
            if self.plan_by_field["met"]:
                return self._build_outcome(is_complete=True)
            return None
        count_outcome = await _fetch_summary_count(self.directory, self.request, "Location")
        self.source_fetch_elapsed_ms += count_outcome.elapsed_ms
        if count_outcome.error or count_outcome.is_deadline or count_outcome.total is None:
            self.fatal_error = count_outcome.error
            self.is_deadline_reached = count_outcome.is_deadline
            self.retry_not_before = count_outcome.retry_not_before
            self.fatal_diagnostic_by_field = count_outcome.diagnostic_by_field
            return self._build_outcome(is_complete=False)
        is_empty = count_outcome.total == 0
        state_code = "c" if is_empty else "a"
        self.plan_by_field = {
            "version": 1,
            "page_count": self.effective_page_count,
            "total_pre": count_outcome.total,
            "asc": {"o": 0, "p": 0, "r": 0, "l": None, "u": None, "s": state_code},
            "desc": {"o": 0, "p": 0, "r": 0, "l": None, "u": None, "s": state_code},
            "met": is_empty,
        }
        cp_started = time.monotonic()
        async with self.directory.source_checkpoint_transaction(self.directory.db, schema=self.directory._schema()):
            await self._persist_checkpoint(None if is_empty else self.request.checkpoint_start_url)
        self.checkpoint_persist_elapsed_seconds += max(0.0, time.monotonic() - cp_started)
        if is_empty:
            return self._build_outcome(is_complete=True)
        return None

    async def _write_batch_rows(self, batch_rows: list[dict[str, Any]]) -> None:
        if not batch_rows:
            return
        if self.request.retain_rows:
            self.retained_rows.extend(batch_rows)
        if self.request.row_batch_handler:
            wr_started = time.monotonic()
            try:
                written = await self.request.row_batch_handler(self.request.model, batch_rows)
                self.rows_written += int(written or 0)
            finally:
                self.stream_write_elapsed_seconds += max(0.0, time.monotonic() - wr_started)

    async def _commit_arm_page(
        self,
        *,
        is_descending: bool,
        entries: list[dict[str, Any]],
        page_url: str,
        resolved_next: str | None,
    ) -> str:
        arm_key = "desc" if is_descending else "asc"
        other_key = "asc" if is_descending else "desc"
        async with self.checkpoint_lock:
            if self.plan_by_field["met"] or self.stop_event.is_set():
                return "done"
            arm = self.plan_by_field[arm_key]
            other_last: str | None = self.plan_by_field[other_key]["l"]
            if other_last is not None:
                kept_entries = [
                    entry
                    for entry in entries
                    if (entry["resource"]["id"] > other_last if is_descending else entry["resource"]["id"] < other_last)
                ]
                is_crossed = len(kept_entries) < len(entries) or resolved_next is None
            else:
                kept_entries = entries
                is_crossed = resolved_next is None
            parsed_rows = _parse_bundle_rows(
                self.directory,
                self.request,
                kept_entries,
                page_url,
                should_normalize_contacts=not bool(self.request.row_batch_handler),
            )
            cp_started = time.monotonic()
            async with self.directory.source_checkpoint_transaction(self.directory.db, schema=self.directory._schema()):
                await self._write_batch_rows(parsed_rows)
                arm["o"] = int(arm["o"]) + len(entries)
                arm["p"] = int(arm["p"]) + 1
                arm["r"] = int(arm["r"]) + len(parsed_rows)
                if kept_entries:
                    arm["l"] = kept_entries[-1]["resource"]["id"]
                if is_crossed:
                    self.plan_by_field["met"] = True
                    self.plan_by_field["asc"]["s"] = "c"
                    self.plan_by_field["desc"]["s"] = "c"
                    self.plan_by_field["asc"]["u"] = None
                    self.plan_by_field["desc"]["u"] = None
                else:
                    arm["u"] = resolved_next
                await self._persist_checkpoint(None if self.plan_by_field["met"] else self.request.checkpoint_start_url)
            self.checkpoint_persist_elapsed_seconds += max(0.0, time.monotonic() - cp_started)
            self.attempt_pages += 1
            self.attempt_rows += len(parsed_rows)
            self._report_timing()
            if self.plan_by_field["met"]:
                self.stop_event.set()
                return "done"
            return "continue"

    async def _fetch_arm_page(
        self, url: str, *, is_descending: bool, seen_urls: set[str]
    ) -> tuple[str, PageFetchOutcome]:
        """Fetch one Location arm page with local `_count` halving on oversized payloads."""
        fallback_scope = _OversizedPageScope(
            resource_type="Location",
            page_count_cap=self.page_count_cap,
            expected_sort="-_id" if is_descending else "_id",
        )
        return await _fetch_anthem_page_with_fallback(
            self.directory,
            self.request,
            url,
            fallback_scope,
            seen_urls=seen_urls,
            is_stale=lambda: bool(self.plan_by_field["met"] or self.stop_event.is_set()),
        )

    async def _run_arm(self, *, is_descending: bool) -> None:
        """Advance one ascending or descending Location cursor until arms meet or halt."""
        arm_key = "desc" if is_descending else "asc"
        arm = self.plan_by_field[arm_key]
        if arm["s"] == "c":
            return
        plan_page_count = int(self.plan_by_field["page_count"])
        url: str | None = arm["u"] or anthem.bidirectional_start_url(
            "Location", plan_page_count, descending=is_descending
        )
        seen_urls: set[str] = set()
        while url and not self.stop_event.is_set() and not self.plan_by_field["met"]:
            if url in seen_urls:
                self.fatal_error = "pagination loop detected"
                self.stop_event.set()
                return
            seen_urls.add(url)
            fetched_url, page_outcome = await self._fetch_arm_page(
                url, is_descending=is_descending, seen_urls=seen_urls
            )
            self.source_fetch_elapsed_ms += page_outcome.elapsed_ms
            if self.plan_by_field["met"] or self.stop_event.is_set():
                return
            if (
                page_outcome.is_deadline
                or page_outcome.status_code != 200
                or page_outcome.error
                or page_outcome.bundle is None
            ):
                if page_outcome.is_deadline:
                    self.is_deadline_reached = True
                else:
                    self.fatal_error = self.fatal_error or (page_outcome.error or f"http_{page_outcome.status_code}")
                    self.fatal_diagnostic_by_field = self.fatal_diagnostic_by_field or page_outcome.diagnostic_by_field
                self.retry_not_before = self.retry_not_before or page_outcome.retry_not_before
                self.stop_event.set()
                return
            try:
                anthem.bidirectional_page_boundary(
                    page_outcome.bundle, "Location", arm["l"], self.page_count_cap, descending=is_descending
                )
                entries = self.directory._bundle_entries(page_outcome.bundle)
                resolved_next = anthem.bidirectional_next_url(
                    fetched_url,
                    anthem.next_link(page_outcome.bundle),
                    "Location",
                    self.page_count_cap,
                    len(entries),
                    descending=is_descending,
                )
            except ValueError as exc:
                self.fatal_error = self.fatal_error or str(exc)
                self.stop_event.set()
                return
            commit_status = await self._commit_arm_page(
                is_descending=is_descending, entries=entries, page_url=fetched_url, resolved_next=resolved_next
            )
            if commit_status == "done":
                return
            url = resolved_next

    async def execute_scan(self) -> ResourceFetchResult:
        """Run both Location arms concurrently until they meet cleanly."""
        early_outcome = await self._prepare_plan()
        if early_outcome is not None:
            return early_outcome
        arm_tasks = [
            asyncio.create_task(self._run_arm(is_descending=False), name="anthem-location-asc"),
            asyncio.create_task(self._run_arm(is_descending=True), name="anthem-location-desc"),
        ]
        try:
            await asyncio.gather(*arm_tasks)
        finally:
            for arm_task in arm_tasks:
                if not arm_task.done():
                    arm_task.cancel()
            await asyncio.gather(*arm_tasks, return_exceptions=True)
        is_complete = bool(self.plan_by_field["met"]) and self.fatal_error is None and not self.is_deadline_reached
        return self._build_outcome(is_complete=is_complete)


async def fetch_network_partitioned_roles(directory, request: AnthemPartitionRequest) -> ResourceFetchResult:
    """Acquire Anthem PractitionerRole across disjoint network partitions in parallel."""
    return await NetworkPartitionRunner(directory, request).execute_scan()


async def fetch_bidirectional_locations(directory, request: AnthemPartitionRequest) -> ResourceFetchResult:
    """Acquire Anthem Location concurrently from both ID ends until the cursors meet."""
    return await BidirectionalLocationRunner(directory, request).execute_scan()


async def maybe_fetch_partitioned(directory, request: AnthemPartitionRequest) -> ResourceFetchResult | None:
    """Dispatch Anthem PractitionerRole or Location to partitioned execution when eligible."""
    if anthem.uses_network_partition_plan(request.resource_type, request.resume_state):
        return await fetch_network_partitioned_roles(directory, request)
    if anthem.uses_bidirectional_plan(request.resource_type, request.resume_state):
        return await fetch_bidirectional_locations(directory, request)
    return None

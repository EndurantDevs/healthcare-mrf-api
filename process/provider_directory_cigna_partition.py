# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Empirical-quantile _lastUpdated and bidirectional _sort=_id scanner for Cigna."""

from __future__ import annotations

import asyncio
import contextlib
import copy
import datetime
import logging
import time
from dataclasses import dataclass
from typing import Any

from process import provider_directory_cigna as cigna
from process.provider_directory_fetch_types import ResourceFetchResult

_LOGGER = logging.getLogger(__name__)
_TRANSIENT_RETRY_DELAYS = (2.0, 5.0, 10.0, 20.0, 30.0)
_TRANSIENT_HTTP_STATUSES = frozenset({408, 429, 500, 502, 503, 504})
_EXPIRED_CURSOR_HTTP_STATUSES = frozenset({400, 410})
_COMMIT_EVERY_PAGES = 5
_MAX_ARM_RESETS = 2
_PROGRESS_LOG_ROW_INTERVAL = 250_000


@dataclass(frozen=True)
class CignaPartitionRequest:
    """Immutable call parameters for partitioned/bidirectional Cigna acquisition."""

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
    row_batch_size: int = 5000
    retain_rows: bool = False
    cancel_ctx: Any = None
    cancel_task: Any = None
    timing_progress_callback: Any = None


@dataclass(frozen=True)
class _PageOutcome:
    status_code: int | None
    bundle: dict[str, Any] | None
    error: str | None
    elapsed_ms: int
    is_deadline: bool = False
    retry_not_before: str | None = None
    diagnostic_by_field: dict[str, Any] | None = None


@dataclass
class _BufferedPage:
    url: str
    entries: list[dict[str, Any]]
    next_url: str | None
    last_id: str | None


@dataclass
class _ArmLoopState:
    slice_start_url: str
    current_url: str | None
    local_last_id: str | None
    opened_page_count: int
    seen_urls: set[str]
    buffered_pages: list[_BufferedPage]
    prefetch_task: asyncio.Task[_PageOutcome] | None = None
    prefetch_url: str | None = None


def _shared_arm_semaphore(source_record: dict[str, Any]) -> asyncio.Semaphore:
    pacing_state = source_record.setdefault("_provider_directory_request_pacing_state", {})
    semaphore = pacing_state.get("cigna_partition_arm_semaphore")
    if semaphore is None:
        semaphore = asyncio.Semaphore(cigna.partition_concurrency())
        pacing_state["cigna_partition_arm_semaphore"] = semaphore
    return semaphore


async def _check_cancelled(directory, request: CignaPartitionRequest) -> None:
    if request.cancel_ctx is not None:
        await directory._raise_if_resource_import_cancelled(request.cancel_ctx, request.cancel_task)


def _is_transient_failure(status_code: int | None, error: str | None) -> bool:
    if status_code in _TRANSIENT_HTTP_STATUSES:
        return True
    if status_code is None and error:
        lowered = error.lower()
        return any(
            token in lowered
            for token in (
                "timeout",
                "timed out",
                "disconnect",
                "reset",
                "connection",
                "clientoserror",
                "source_proxy_unavailable",
            )
        )
    return False


def _is_operation_outcome_error(directory, error: str | None) -> bool:
    return error in {
        directory.RESOURCE_SEARCH_OPERATION_OUTCOME_ERROR,
        directory.CIGNA_AMBIGUOUS_EMPTY_CONTINUATION_ERROR,
    }


def _parse_bundle_rows(
    directory,
    request: CignaPartitionRequest,
    entries: list[dict[str, Any]],
    page_url: str,
    *,
    should_normalize_contacts: bool,
) -> list[dict[str, Any]]:
    """Parse matching resource entries from one Cigna FHIR searchset page."""
    parsed_rows: list[dict[str, Any]] = []
    source_id = request.source_record["source_id"]
    for entry in entries:
        resource = entry.get("resource") if isinstance(entry, dict) else None
        if not isinstance(resource, dict) or resource.get("resourceType") != request.resource_type:
            continue
        parsed_tuple = directory.parse_fhir_resource(
            source_id,
            resource,
            resource_url=directory._clean_text(entry.get("fullUrl")),
            acquisition=directory._rest_bundle_acquisition(entry, page_url, request.source_record),
            run_id=request.run_id,
            normalize_location_contacts=should_normalize_contacts,
        )
        if parsed_tuple and parsed_tuple[0] is request.model:
            parsed_rows.append(parsed_tuple[1])
    return parsed_rows


def _filter_entries_against_boundary(
    entries: list[dict[str, Any]],
    resource_type: str,
    other_last: str | None,
    *,
    is_descending: bool,
) -> tuple[list[dict[str, Any]], bool]:
    """Keep entries up to and including `other_last`, reporting whether arms met."""
    if other_last is None:
        return entries, False
    kept_entries: list[dict[str, Any]] = []
    has_crossed = False
    for entry in entries:
        resource = entry.get("resource") if isinstance(entry, dict) else None
        if not isinstance(resource, dict) or resource.get("resourceType") != resource_type:
            continue
        resource_id = resource.get("id")
        if not isinstance(resource_id, str) or not resource_id:
            kept_entries.append(entry)
            continue
        is_before_boundary = resource_id >= other_last if is_descending else resource_id <= other_last
        is_at_or_past_boundary = resource_id <= other_last if is_descending else resource_id >= other_last
        if is_before_boundary:
            kept_entries.append(entry)
        if is_at_or_past_boundary:
            has_crossed = True
    return kept_entries, has_crossed


def _retry_after_iso(directory, response_payload: Any, *, max_delay_seconds: float) -> str | None:
    if not isinstance(response_payload, dict):
        return None
    delay_seconds = directory._source_retry_after_seconds(response_payload, max_delay_seconds=max_delay_seconds)
    if delay_seconds is None:
        return None
    return (datetime.datetime.now(datetime.UTC) + datetime.timedelta(seconds=delay_seconds)).isoformat()


def _retry_delay_seconds(directory, response_payload: Any, attempt_index: int) -> float:
    base_delay = _TRANSIENT_RETRY_DELAYS[attempt_index]
    if not isinstance(response_payload, dict):
        return base_delay
    retry_after_seconds = directory._source_retry_after_seconds(response_payload, max_delay_seconds=120.0)
    return max(base_delay, retry_after_seconds) if retry_after_seconds is not None else base_delay


async def _fetch_single_cigna_attempt(
    directory,
    request: CignaPartitionRequest,
    url: str,
) -> tuple[int | None, Any, str | None, int, bool]:
    """Run one bounded HTTP fetch attempt against Cigna, reporting deadline expiry."""
    remaining = request.deadline_at - time.monotonic() if request.deadline_at is not None else None
    if remaining is not None and remaining <= 0:
        return None, None, None, 0, True
    request_timeout = request.timeout if remaining is None else max(1, min(request.timeout, int(remaining) or 1))
    try:
        async with asyncio.timeout(remaining):
            status_code, raw_payload, raw_error, elapsed_ms = await directory._fetch_source_json(
                request.source_record,
                url,
                timeout=request_timeout,
            )
    except TimeoutError:
        return None, None, None, 0, True
    validated_status, validated_payload, validated_error, _ = directory._source_fetch_result_with_payload_error(
        request.source_record,
        url,
        (status_code, raw_payload, raw_error, elapsed_ms),
    )
    return validated_status, validated_payload, validated_error, max(0, int(elapsed_ms or 0)), False


async def _fetch_cigna_page(
    directory,
    request: CignaPartitionRequest,
    url: str,
    stop_event: asyncio.Event,
) -> _PageOutcome:
    """Fetch one Cigna FHIR page with bounded transient retry and deadline compliance."""
    total_elapsed_ms = 0
    for attempt_index in range(len(_TRANSIENT_RETRY_DELAYS) + 1):
        await _check_cancelled(directory, request)
        if stop_event.is_set():
            return _PageOutcome(None, None, "stopped", total_elapsed_ms)
        status_code, response_payload, fetch_error, elapsed_ms, is_deadline = await _fetch_single_cigna_attempt(
            directory, request, url
        )
        total_elapsed_ms += elapsed_ms
        if is_deadline:
            return _PageOutcome(None, None, None, total_elapsed_ms, is_deadline=True)
        if status_code == 200 and fetch_error is None and isinstance(response_payload, dict):
            return _PageOutcome(200, response_payload, None, total_elapsed_ms)
        retry_not_before = _retry_after_iso(directory, response_payload, max_delay_seconds=300.0)
        if not _is_transient_failure(status_code, fetch_error) or attempt_index >= len(_TRANSIENT_RETRY_DELAYS):
            diagnostic_by_field = directory._terminal_source_fetch_diagnostic(request.source_record, url) or {
                "status": status_code,
                "response_class": directory._source_fetch_response_class(status_code, fetch_error),
            }
            return _PageOutcome(
                status_code,
                response_payload if isinstance(response_payload, dict) else None,
                fetch_error or f"http_{status_code}",
                total_elapsed_ms,
                retry_not_before=retry_not_before,
                diagnostic_by_field=diagnostic_by_field,
            )
        delay_seconds = _retry_delay_seconds(directory, response_payload, attempt_index)
        if request.deadline_at is not None and time.monotonic() + delay_seconds >= request.deadline_at:
            return _PageOutcome(None, None, None, total_elapsed_ms, is_deadline=True, retry_not_before=retry_not_before)
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(stop_event.wait(), timeout=delay_seconds)
        if stop_event.is_set():
            return _PageOutcome(None, None, "stopped", total_elapsed_ms)
    return _PageOutcome(None, None, "transient_retries_exhausted", total_elapsed_ms)


def _extract_sample_timestamps(
    sampled_pages: list[tuple[str, list[dict[str, Any]]]],
    resource_type: str,
) -> list[datetime.datetime]:
    """Collect parseable `meta.lastUpdated` UTC instants from sampled pages."""
    timestamps: list[datetime.datetime] = []
    for _url, entries in sampled_pages:
        for entry in entries:
            resource = entry.get("resource") if isinstance(entry, dict) else None
            if not isinstance(resource, dict) or resource.get("resourceType") != resource_type:
                continue
            meta = resource.get("meta")
            parsed_lu = cigna.parse_utc_instant(meta.get("lastUpdated") if isinstance(meta, dict) else None)
            if parsed_lu is not None:
                timestamps.append(parsed_lu)
    return timestamps


class _CignaPartitionScanner:
    """Coordinate quantile `_lastUpdated` and bidirectional `_sort=_id` acquisition for one resource."""

    def __init__(self, directory, request: CignaPartitionRequest) -> None:
        self.directory = directory
        self.request = request
        self.resource_type = request.resource_type
        self.page_count_cap = cigna.PAGE_COUNT_CAPS.get(self.resource_type, cigna.FALLBACK_PAGE_COUNT)
        self.effective_page_count = max(1, min(request.page_count, self.page_count_cap))
        self.plan_by_field: dict[str, Any] = {}
        self.checkpoint_lock = asyncio.Lock()
        self.stop_event = asyncio.Event()
        self.started_at = time.monotonic()
        self.retained_rows: list[dict[str, Any]] = []
        self.rows_written = 0
        self.attempt_pages = 0
        self.attempt_rows = 0
        self.resumed_pages = request.resume_state.pages_processed if request.resume_state else 0
        self.resumed_rows = request.resume_state.rows_processed if request.resume_state else 0
        self.source_fetch_elapsed_ms = 0
        self.stream_write_elapsed_seconds = 0.0
        self.checkpoint_persist_elapsed_seconds = 0.0
        self.page_prefetch_started = 0
        self.page_prefetch_consumed = 0
        self.page_prefetch_discarded = 0
        self.page_prefetch_wait_seconds = 0.0
        self.fatal_error: str | None = None
        self.fatal_diagnostic_by_field: dict[str, Any] | None = None
        self.is_deadline_reached = False
        self.retry_not_before: str | None = None
        self._next_progress_log_rows = _PROGRESS_LOG_ROW_INTERVAL
        self._non_monotonic_slice_ids: set[str] = set()

    def _plan_totals(self) -> tuple[int, int]:
        pages = 0
        rows = 0
        for slice_entry in self.plan_by_field.get("slices", ()):
            pages += int(slice_entry["asc"]["p"]) + int(slice_entry["desc"]["p"])
            rows += int(slice_entry["asc"]["r"]) + int(slice_entry["desc"]["r"])
        tail = self.plan_by_field.get("tail")
        if isinstance(tail, dict):
            pages += int(tail["p"])
            rows += int(tail["r"])
        return pages, rows

    def _has_completed_all_slices(self) -> bool:
        slices = self.plan_by_field.get("slices") or []
        return bool(slices) and all(slice_entry["s"] == "c" for slice_entry in slices)

    def _is_plan_complete(self) -> bool:
        if not self._has_completed_all_slices():
            return False
        tail = self.plan_by_field.get("tail")
        return tail is None or tail["s"] == "c"

    def _report_timing(self) -> None:
        callback = self.request.timing_progress_callback
        if callback is None:
            return
        total_pages, total_rows = self._plan_totals()
        callback(
            {
                "fetch_mode": "cigna_partitioned_bidirectional",
                "timing_scope": "cigna_partitioned_loop",
                "timing_available": True,
                "pages_fetched": total_pages,
                "rows_fetched": total_rows,
                "rows_written": self.rows_written,
                "lineage_pages_processed": total_pages,
                "lineage_rows_processed": total_rows,
                "resumed_pages_processed": self.resumed_pages,
                "resumed_rows_processed": self.resumed_rows,
                "attempt_pages_fetched": self.attempt_pages,
                "attempt_rows_fetched": self.attempt_rows,
                "attempt_rows_written": self.rows_written,
                "source_fetch_elapsed_ms": self.source_fetch_elapsed_ms,
                "stream_write_elapsed_seconds": self.stream_write_elapsed_seconds,
                "checkpoint_persist_elapsed_seconds": self.checkpoint_persist_elapsed_seconds,
                "page_prefetch_eligible": cigna.is_prefetch_enabled(),
                "page_prefetch_started": self.page_prefetch_started,
                "page_prefetch_consumed": self.page_prefetch_consumed,
                "page_prefetch_discarded": self.page_prefetch_discarded,
                "page_prefetch_wait_seconds": self.page_prefetch_wait_seconds,
                "attempt_elapsed_seconds": max(0.0, time.monotonic() - self.started_at),
            }
        )

    def _build_outcome(self, *, is_complete: bool) -> ResourceFetchResult:
        total_pages, total_rows = self._plan_totals() if self.plan_by_field else (self.resumed_pages, self.resumed_rows)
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
            fetch_mode="cigna_partitioned_bidirectional",
            fetch_diagnostic=self.fatal_diagnostic_by_field,
            source_fetch_elapsed_ms=self.source_fetch_elapsed_ms,
            stream_write_elapsed_seconds=self.stream_write_elapsed_seconds,
            checkpoint_persist_elapsed_seconds=self.checkpoint_persist_elapsed_seconds,
            page_prefetch_eligible=cigna.is_prefetch_enabled(),
            page_prefetch_started=self.page_prefetch_started,
            page_prefetch_consumed=self.page_prefetch_consumed,
            page_prefetch_discarded=self.page_prefetch_discarded,
            page_prefetch_wait_seconds=self.page_prefetch_wait_seconds,
        )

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

    async def _persist_checkpoint(self, next_url: str | None) -> None:
        total_pages, total_rows = self._plan_totals()
        await self.directory._save_pagination_checkpoint(
            self.request.checkpoint_context,
            self.resource_type,
            next_url=next_url,
            pages_processed=total_pages,
            rows_processed=total_rows,
            recent_url_hashes=[],
            completeness={cigna.PARTITION_PLAN_KEY: self.plan_by_field},
        )

    def _fresh_arm(self, *, state: str = "a") -> dict[str, Any]:
        return {"s": state, "p": 0, "r": 0, "l": None, "u": None, "x": 0}

    def _make_plan(
        self,
        *,
        mode: str,
        slice_defs: list[dict[str, str | None]],
        tail_since: str | None,
        page_count: int,
    ) -> dict[str, Any]:
        return {
            "version": 1,
            "resource": self.resource_type,
            "mode": mode,
            "page_count": page_count,
            "slices": [
                {
                    "id": slice_def["id"],
                    "lo": slice_def["lo"],
                    "hi": slice_def["hi"],
                    "s": "a",
                    "pc": page_count,
                    "mono": True,
                    "asc": self._fresh_arm(),
                    "desc": self._fresh_arm(),
                }
                for slice_def in slice_defs
            ],
            "tail": ({"since": tail_since, **self._fresh_arm()} if tail_since is not None else None),
        }

    def _record_fatal_failure(self, outcome: _PageOutcome) -> None:
        if outcome.is_deadline:
            self.is_deadline_reached = True
        else:
            self.fatal_error = self.fatal_error or (outcome.error or f"http_{outcome.status_code}")
            self.fatal_diagnostic_by_field = self.fatal_diagnostic_by_field or outcome.diagnostic_by_field
        self.retry_not_before = self.retry_not_before or outcome.retry_not_before
        self.stop_event.set()

    async def _sample_direction(
        self,
        *,
        is_descending: bool,
        page_count: int,
    ) -> tuple[list[tuple[str, list[dict[str, Any]]]], bool, _PageOutcome | None]:
        """Sample pages from one `_sort=_id` end (uniform over `_lastUpdated` on hash-keyed IDs)."""
        direction = "desc" if is_descending else "asc"
        cursor_token = self.directory.source_proxy.PARTITION_CURSOR_KEY.set(
            f"{self.resource_type}:cigna:sample:{direction}"
        )
        sampled_pages: list[tuple[str, list[dict[str, Any]]]] = []
        url: str | None = cigna.slice_start_url(self.resource_type, None, None, page_count, descending=is_descending)
        seen_urls: set[str] = set()
        try:
            for _ in range(cigna.SAMPLE_PAGES_PER_DIRECTION):
                if not url or url in seen_urls or self.stop_event.is_set():
                    break
                seen_urls.add(url)
                outcome = await _fetch_cigna_page(self.directory, self.request, url, self.stop_event)
                self.source_fetch_elapsed_ms += outcome.elapsed_ms
                if outcome.is_deadline or outcome.status_code != 200 or outcome.error or outcome.bundle is None:
                    return sampled_pages, False, outcome
                sampled_pages.append((url, self.directory._bundle_entries(outcome.bundle)))
                url = cigna.next_link(outcome.bundle, url, self.resource_type)
                if url is None:
                    return sampled_pages, True, None
            return sampled_pages, False, None
        finally:
            self.directory.source_proxy.PARTITION_CURSOR_KEY.reset(cursor_token)

    async def _run_parallel_samples(
        self, page_count: int
    ) -> tuple[
        tuple[list[tuple[str, list[dict[str, Any]]]], bool, _PageOutcome | None],
        tuple[list[tuple[str, list[dict[str, Any]]]], bool, _PageOutcome | None],
    ]:
        """Run ascending and descending samplers concurrently, cancelling the sibling on error."""
        asc_task = asyncio.create_task(self._sample_direction(is_descending=False, page_count=page_count))
        desc_task = asyncio.create_task(self._sample_direction(is_descending=True, page_count=page_count))
        try:
            asc_sample, desc_sample = await asyncio.gather(asc_task, desc_task)
            return asc_sample, desc_sample
        except BaseException:
            for task in (asc_task, desc_task):
                if not task.done():
                    task.cancel()
            await asyncio.gather(asc_task, desc_task, return_exceptions=True)
            raise

    async def _sample_both_ends(
        self,
    ) -> tuple[
        int,
        list[tuple[str, list[dict[str, Any]]]],
        bool,
        _PageOutcome | None,
        list[tuple[str, list[dict[str, Any]]]],
        _PageOutcome | None,
    ]:
        """Sample both `_sort=_id` ends, automatically retrying at `_count=75` on CRD16-005."""
        page_count = self.effective_page_count
        asc_sample, desc_sample = await self._run_parallel_samples(page_count)
        has_outcome_failure = (
            asc_sample[2] is not None and _is_operation_outcome_error(self.directory, asc_sample[2].error)
        ) or (desc_sample[2] is not None and _is_operation_outcome_error(self.directory, desc_sample[2].error))
        if page_count > cigna.FALLBACK_PAGE_COUNT and has_outcome_failure:
            page_count = cigna.FALLBACK_PAGE_COUNT
            asc_sample, desc_sample = await self._run_parallel_samples(page_count)
        return page_count, asc_sample[0], asc_sample[1], asc_sample[2], desc_sample[0], desc_sample[2]

    async def _commit_short_circuit_sample(
        self,
        asc_pages: list[tuple[str, list[dict[str, Any]]]],
        page_count: int,
        tail_since: str,
    ) -> None:
        """Persist a small sampled collection and leave the post-scan tail sweep pending."""
        should_normalize = not bool(self.request.row_batch_handler)
        parsed_rows: list[dict[str, Any]] = []
        for page_url, entries in asc_pages:
            parsed_rows.extend(
                _parse_bundle_rows(
                    self.directory, self.request, entries, page_url, should_normalize_contacts=should_normalize
                )
            )
        self.plan_by_field = self._make_plan(
            mode="bidirectional",
            slice_defs=cigna.build_slice_definitions([]),
            tail_since=tail_since,
            page_count=page_count,
        )
        only_slice = self.plan_by_field["slices"][0]
        only_slice["s"] = only_slice["asc"]["s"] = only_slice["desc"]["s"] = "c"
        only_slice["asc"]["p"] = len(asc_pages)
        only_slice["asc"]["r"] = len(parsed_rows)
        cp_started = time.monotonic()
        async with self.directory.source_checkpoint_transaction(self.directory.db, schema=self.directory._schema()):
            await self._write_batch_rows(parsed_rows)
            await self._persist_checkpoint(self.request.checkpoint_start_url)
        self.checkpoint_persist_elapsed_seconds += max(0.0, time.monotonic() - cp_started)
        self.attempt_pages += len(asc_pages)
        self.attempt_rows += len(parsed_rows)
        self._report_timing()

    async def _initialize_quantile_plan(self) -> ResourceFetchResult | None:
        """Sample `_lastUpdated` instants, build contiguous quantile slices, and persist the plan."""
        scan_started_at = cigna.format_utc_instant(
            datetime.datetime.now(datetime.UTC) - datetime.timedelta(seconds=cigna.TAIL_CLOCK_SKEW_SECONDS)
        )
        page_count, asc_pages, is_asc_exhausted, asc_failure, desc_pages, desc_failure = await self._sample_both_ends()
        if asc_failure is not None or (desc_failure is not None and desc_failure.is_deadline):
            self._record_fatal_failure(asc_failure if asc_failure is not None else desc_failure)
            return self._build_outcome(is_complete=False)
        if is_asc_exhausted:
            await self._commit_short_circuit_sample(asc_pages, page_count, scan_started_at)
            return None
        timestamps = _extract_sample_timestamps([*asc_pages, *desc_pages], self.resource_type)
        cutpoints = cigna.compute_quantile_cutpoints(timestamps, cigna.target_slice_count())
        self.plan_by_field = self._make_plan(
            mode="quantile_bidirectional" if cutpoints else "bidirectional",
            slice_defs=cigna.build_slice_definitions(cutpoints),
            tail_since=scan_started_at,
            page_count=page_count,
        )
        _LOGGER.info(
            "Initialized Cigna partition plan: resource=%s mode=%s slices=%d page_count=%d samples=%d",
            self.resource_type,
            self.plan_by_field["mode"],
            len(self.plan_by_field["slices"]),
            page_count,
            len(timestamps),
        )
        cp_started = time.monotonic()
        async with self.directory.source_checkpoint_transaction(self.directory.db, schema=self.directory._schema()):
            await self._persist_checkpoint(self.request.checkpoint_start_url)
        self.checkpoint_persist_elapsed_seconds += max(0.0, time.monotonic() - cp_started)
        return None

    async def _prepare_plan(self) -> ResourceFetchResult | None:
        """Restore a persisted partition plan or initialize a fresh one."""
        resume = self.request.resume_state
        completeness_by_key = dict(resume.completeness) if resume and resume.completeness else {}
        if cigna.PARTITION_PLAN_KEY in completeness_by_key:
            validated = cigna.validate_plan(
                completeness_by_key[cigna.PARTITION_PLAN_KEY], self.resource_type, self.page_count_cap
            )
            self.plan_by_field = copy.deepcopy(validated)
            return self._build_outcome(is_complete=True) if self._is_plan_complete() else None
        if self.resource_type in cigna.QUANTILE_PARTITION_RESOURCES:
            return await self._initialize_quantile_plan()
        self.plan_by_field = self._make_plan(
            mode="bidirectional",
            slice_defs=cigna.build_slice_definitions([]),
            tail_since=None,
            page_count=self.effective_page_count,
        )
        cp_started = time.monotonic()
        async with self.directory.source_checkpoint_transaction(self.directory.db, schema=self.directory._schema()):
            await self._persist_checkpoint(self.request.checkpoint_start_url)
        self.checkpoint_persist_elapsed_seconds += max(0.0, time.monotonic() - cp_started)
        return None

    def _collect_commit_rows(
        self,
        buffered_pages: list[_BufferedPage],
        other_last: str | None,
        initial_last_id: str | None,
        initial_next_url: str | None,
        *,
        is_descending: bool,
    ) -> tuple[list[dict[str, Any]], int, str | None, str | None, bool]:
        """Filter buffered pages against the latest committed boundary and parse rows."""
        should_normalize = not bool(self.request.row_batch_handler)
        parsed_rows: list[dict[str, Any]] = []
        committed_last_id = initial_last_id
        committed_next_url = initial_next_url
        has_crossed = False
        pages_committed = 0
        for buffered_page in buffered_pages:
            pages_committed += 1
            kept_entries, has_page_crossed = _filter_entries_against_boundary(
                buffered_page.entries, self.resource_type, other_last, is_descending=is_descending
            )
            if kept_entries:
                parsed_rows.extend(
                    _parse_bundle_rows(
                        self.directory,
                        self.request,
                        kept_entries,
                        buffered_page.url,
                        should_normalize_contacts=should_normalize,
                    )
                )
                typed_resources = [
                    entry["resource"]
                    for entry in kept_entries
                    if isinstance(entry, dict)
                    and isinstance(entry.get("resource"), dict)
                    and entry["resource"].get("resourceType") == self.resource_type
                ]
                last_resource = typed_resources[-1] if typed_resources else None
                if isinstance(last_resource, dict) and isinstance(last_resource.get("id"), str):
                    committed_last_id = last_resource["id"]
            committed_next_url = buffered_page.next_url
            if has_page_crossed or buffered_page.next_url is None:
                has_crossed = True
                break
        return parsed_rows, pages_committed, committed_last_id, committed_next_url, has_crossed

    def _maybe_log_progress(self) -> None:
        total_pages, total_rows = self._plan_totals()
        if total_rows < self._next_progress_log_rows:
            return
        done_slices = sum(1 for slice_entry in self.plan_by_field["slices"] if slice_entry["s"] == "c")
        _LOGGER.info(
            "Cigna partition progress: resource=%s slices=%d/%d pages=%d rows=%d",
            self.resource_type,
            done_slices,
            len(self.plan_by_field["slices"]),
            total_pages,
            total_rows,
        )
        self._next_progress_log_rows = total_rows + _PROGRESS_LOG_ROW_INTERVAL

    async def _flush_arm_buffer(
        self,
        slice_entry: dict[str, Any],
        *,
        is_descending: bool,
        buffered_pages: list[_BufferedPage],
        is_force_exhausted: bool,
    ) -> str:
        """Durably write buffered pages and advance committed boundary/cursor atomically."""
        arm_key = "desc" if is_descending else "asc"
        other_key = "asc" if is_descending else "desc"
        async with self.checkpoint_lock:
            if slice_entry["s"] == "c" or slice_entry[arm_key]["s"] == "c":
                buffered_pages.clear()
                return "done"
            if not buffered_pages and not is_force_exhausted:
                return "continue"
            arm = slice_entry[arm_key]
            is_ordering_violated = slice_entry["id"] in self._non_monotonic_slice_ids
            other_last: str | None = (
                slice_entry[other_key]["l"] if (slice_entry["mono"] and not is_ordering_violated) else None
            )
            parsed_rows, pages_committed, committed_last_id, committed_next_url, has_crossed = (
                self._collect_commit_rows(buffered_pages, other_last, arm["l"], arm["u"], is_descending=is_descending)
            )
            is_slice_met = (has_crossed and not is_ordering_violated) or (
                is_force_exhausted and (not is_ordering_violated or not is_descending)
            )
            cp_started = time.monotonic()
            async with self.directory.source_checkpoint_transaction(self.directory.db, schema=self.directory._schema()):
                await self._write_batch_rows(parsed_rows)
                arm["p"] = int(arm["p"]) + pages_committed
                arm["r"] = int(arm["r"]) + len(parsed_rows)
                arm["l"] = committed_last_id
                if is_slice_met:
                    slice_entry["s"] = slice_entry["asc"]["s"] = slice_entry["desc"]["s"] = "c"
                    slice_entry["asc"]["u"] = slice_entry["desc"]["u"] = None
                else:
                    arm["u"] = committed_next_url
                await self._persist_checkpoint(None if self._is_plan_complete() else self.request.checkpoint_start_url)
            self.checkpoint_persist_elapsed_seconds += max(0.0, time.monotonic() - cp_started)
            buffered_pages.clear()
            self.attempt_pages += pages_committed
            self.attempt_rows += len(parsed_rows)
            self._report_timing()
            self._maybe_log_progress()
            return "done" if slice_entry["s"] == "c" else "continue"

    async def _disable_bidirectional_on_slice(self, slice_entry: dict[str, Any]) -> None:
        """Fall back to exhaustive single-arm ascending scan if ID ordering is non-monotonic."""
        self._non_monotonic_slice_ids.add(slice_entry["id"])
        async with self.checkpoint_lock:
            if not slice_entry["mono"]:
                return
            slice_entry["mono"] = False
            slice_entry["s"] = "a"
            slice_entry["desc"]["s"] = "c"
            slice_entry["desc"]["u"] = None
            slice_entry["asc"]["s"] = "a"
            slice_entry["asc"]["l"] = None
            slice_entry["asc"]["u"] = None
            cp_started = time.monotonic()
            async with self.directory.source_checkpoint_transaction(self.directory.db, schema=self.directory._schema()):
                await self._persist_checkpoint(self.request.checkpoint_start_url)
            self.checkpoint_persist_elapsed_seconds += max(0.0, time.monotonic() - cp_started)

    async def _try_reset_arm_in_checkpoint(
        self,
        slice_entry: dict[str, Any],
        *,
        is_descending: bool,
        should_downgrade_page_count: bool = False,
    ) -> str:
        """Reset one slice arm on expired continuation or CRD16-005 page downgrade."""
        arm_key = "desc" if is_descending else "asc"
        async with self.checkpoint_lock:
            if slice_entry["s"] == "c":
                return "done"
            arm = slice_entry[arm_key]
            if int(arm["x"]) >= _MAX_ARM_RESETS:
                return "exhausted"
            arm["x"] = int(arm["x"]) + 1
            arm["u"] = None
            arm["l"] = None
            if should_downgrade_page_count and int(slice_entry["pc"]) > cigna.FALLBACK_PAGE_COUNT:
                slice_entry["pc"] = cigna.FALLBACK_PAGE_COUNT
            cp_started = time.monotonic()
            async with self.directory.source_checkpoint_transaction(self.directory.db, schema=self.directory._schema()):
                await self._persist_checkpoint(self.request.checkpoint_start_url)
            self.checkpoint_persist_elapsed_seconds += max(0.0, time.monotonic() - cp_started)
            return "reset"

    async def _cancel_prefetch(self, task: asyncio.Task[_PageOutcome] | None) -> None:
        if task is None:
            return
        if not task.done():
            task.cancel()
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await task
        self.page_prefetch_discarded += 1

    async def _fetch_arm_page(self, loop_state: _ArmLoopState, url: str) -> _PageOutcome:
        """Consume matching prefetched page or fetch `url` directly."""
        if loop_state.prefetch_task is not None and loop_state.prefetch_url == url:
            wait_started = time.monotonic()
            outcome = await loop_state.prefetch_task
            self.page_prefetch_wait_seconds += max(0.0, time.monotonic() - wait_started)
            self.page_prefetch_consumed += 1
            loop_state.prefetch_task = None
            loop_state.prefetch_url = None
            return outcome
        if loop_state.prefetch_task is not None:
            await self._cancel_prefetch(loop_state.prefetch_task)
            loop_state.prefetch_task = None
            loop_state.prefetch_url = None
        return await _fetch_cigna_page(self.directory, self.request, url, self.stop_event)

    async def _handle_arm_page_failure(
        self,
        slice_entry: dict[str, Any],
        loop_state: _ArmLoopState,
        outcome: _PageOutcome,
        *,
        is_descending: bool,
    ) -> str:
        """Handle deadline, expired cursor self-heal, `_count=100->75` downgrade, or fatal error."""
        if outcome.is_deadline:
            flush_status = await self._flush_arm_buffer(
                slice_entry,
                is_descending=is_descending,
                buffered_pages=loop_state.buffered_pages,
                is_force_exhausted=False,
            )
            if flush_status == "done":
                return "stop"
            self._record_fatal_failure(outcome)
            return "stop"
        is_outcome_err = _is_operation_outcome_error(self.directory, outcome.error)
        is_expired = loop_state.current_url != loop_state.slice_start_url and (
            outcome.status_code in _EXPIRED_CURSOR_HTTP_STATUSES or is_outcome_err
        )
        is_oversized = is_outcome_err and loop_state.opened_page_count > cigna.FALLBACK_PAGE_COUNT
        if is_oversized or is_expired:
            loop_state.buffered_pages.clear()
            reset_status = await self._try_reset_arm_in_checkpoint(
                slice_entry, is_descending=is_descending, should_downgrade_page_count=is_oversized
            )
            if reset_status == "reset":
                return "restart"
            if reset_status == "done":
                return "stop"
        flush_status = await self._flush_arm_buffer(
            slice_entry, is_descending=is_descending, buffered_pages=loop_state.buffered_pages, is_force_exhausted=False
        )
        if flush_status == "done":
            return "stop"
        self._record_fatal_failure(outcome)
        return "stop"

    def _schedule_arm_prefetch(
        self,
        slice_entry: dict[str, Any],
        loop_state: _ArmLoopState,
        resolved_next: str | None,
        *,
        arm_key: str,
        is_terminal_page: bool,
    ) -> None:
        if (
            is_terminal_page
            or resolved_next is None
            or resolved_next in loop_state.seen_urls
            or not cigna.is_prefetch_enabled()
            or self.stop_event.is_set()
            or slice_entry["s"] == "c"
        ):
            return
        loop_state.prefetch_url = resolved_next
        loop_state.prefetch_task = asyncio.create_task(
            _fetch_cigna_page(self.directory, self.request, resolved_next, self.stop_event),
            name=f"cigna-prefetch-{self.resource_type}-{slice_entry['id']}-{arm_key}",
        )
        self.page_prefetch_started += 1

    async def _consume_arm_bundle(
        self,
        slice_entry: dict[str, Any],
        loop_state: _ArmLoopState,
        url: str,
        bundle: dict[str, Any],
        *,
        is_descending: bool,
    ) -> str:
        """Validate sorted entries, prefetch next page, and buffer or commit this page."""
        arm_key = "desc" if is_descending else "asc"
        other_key = "asc" if is_descending else "desc"
        entries = self.directory._bundle_entries(bundle)
        try:
            resolved_next = cigna.next_link(bundle, url, self.resource_type)
        except ValueError as exc:
            self.fatal_error = self.fatal_error or str(exc)
            self.stop_event.set()
            return "stop"
        page_last_id: str | None = None
        if slice_entry["mono"]:
            _first_id, page_last_id, is_monotonic = cigna.validate_sorted_page_ids(
                entries, self.resource_type, loop_state.local_last_id, descending=is_descending
            )
            if not is_monotonic:
                loop_state.buffered_pages.clear()
                await self._disable_bidirectional_on_slice(slice_entry)
                return "stop" if is_descending else "restart"
            if page_last_id is not None:
                loop_state.local_last_id = page_last_id
        other_last = slice_entry[other_key]["l"] if slice_entry["mono"] else None
        _preview_entries, has_preview_crossed = _filter_entries_against_boundary(
            entries, self.resource_type, other_last, is_descending=is_descending
        )
        is_terminal_page = resolved_next is None or has_preview_crossed
        self._schedule_arm_prefetch(
            slice_entry, loop_state, resolved_next, arm_key=arm_key, is_terminal_page=is_terminal_page
        )
        loop_state.buffered_pages.append(
            _BufferedPage(url=url, entries=entries, next_url=resolved_next, last_id=page_last_id)
        )
        if is_terminal_page or len(loop_state.buffered_pages) >= _COMMIT_EVERY_PAGES:
            flush_status = await self._flush_arm_buffer(
                slice_entry,
                is_descending=is_descending,
                buffered_pages=loop_state.buffered_pages,
                is_force_exhausted=(resolved_next is None),
            )
            if flush_status == "done":
                return "stop"
        loop_state.current_url = resolved_next
        return "continue" if resolved_next else "stop"

    async def _step_arm_page(
        self,
        slice_entry: dict[str, Any],
        loop_state: _ArmLoopState,
        *,
        is_descending: bool,
    ) -> str:
        """Fetch one arm page and route it to failure handling or bundle consumption."""
        arm_key = "desc" if is_descending else "asc"
        url = loop_state.current_url
        assert url is not None
        if url in loop_state.seen_urls:
            self.fatal_error = self.fatal_error or "pagination loop detected"
            self.stop_event.set()
            return "stop"
        loop_state.seen_urls.add(url)
        outcome = await self._fetch_arm_page(loop_state, url)
        self.source_fetch_elapsed_ms += outcome.elapsed_ms
        if slice_entry["s"] == "c" or slice_entry[arm_key]["s"] == "c" or self.stop_event.is_set():
            return "stop"
        if outcome.is_deadline or outcome.status_code != 200 or outcome.error or outcome.bundle is None:
            return await self._handle_arm_page_failure(slice_entry, loop_state, outcome, is_descending=is_descending)
        return await self._consume_arm_bundle(slice_entry, loop_state, url, outcome.bundle, is_descending=is_descending)

    async def _drain_arm_attempt(self, slice_entry: dict[str, Any], *, is_descending: bool) -> str:
        """Run one pass of a slice arm until completion, stop, or reset request."""
        arm_key = "desc" if is_descending else "asc"
        arm = slice_entry[arm_key]
        opened_page_count = int(slice_entry["pc"])
        slice_start = cigna.slice_start_url(
            self.resource_type, slice_entry["lo"], slice_entry["hi"], opened_page_count, descending=is_descending
        )
        loop_state = _ArmLoopState(
            slice_start_url=slice_start,
            current_url=arm["u"] or slice_start,
            local_last_id=arm["l"],
            opened_page_count=opened_page_count,
            seen_urls=set(),
            buffered_pages=[],
        )
        step_status = "continue"
        try:
            while step_status == "continue" and loop_state.current_url and not self.stop_event.is_set():
                await _check_cancelled(self.directory, self.request)
                step_status = await self._step_arm_page(slice_entry, loop_state, is_descending=is_descending)
            return step_status
        finally:
            if loop_state.prefetch_task is not None:
                await self._cancel_prefetch(loop_state.prefetch_task)
                loop_state.prefetch_task = None

    async def _run_slice_arm(
        self,
        slice_entry: dict[str, Any],
        *,
        is_descending: bool,
        shared_semaphore: asyncio.Semaphore,
    ) -> None:
        """Scan one ascending or descending arm under the shared proxy-pool semaphore."""
        arm_key = "desc" if is_descending else "asc"
        if slice_entry["s"] == "c" or slice_entry[arm_key]["s"] == "c":
            return
        async with shared_semaphore:
            if slice_entry["s"] == "c" or slice_entry[arm_key]["s"] == "c" or self.stop_event.is_set():
                return
            cursor_token = self.directory.source_proxy.PARTITION_CURSOR_KEY.set(
                f"{self.resource_type}:cigna:{slice_entry['id']}:{arm_key}"
            )
            try:
                while not self.stop_event.is_set() and slice_entry["s"] != "c" and slice_entry[arm_key]["s"] != "c":
                    step_status = await self._drain_arm_attempt(slice_entry, is_descending=is_descending)
                    if step_status != "restart":
                        return
            finally:
                self.directory.source_proxy.PARTITION_CURSOR_KEY.reset(cursor_token)

    async def _commit_tail_page(
        self,
        tail: dict[str, Any],
        entries: list[dict[str, Any]],
        page_url: str,
        resolved_next: str | None,
    ) -> None:
        """Persist one page of the post-scan `_lastUpdated` tail sweep."""
        parsed_rows = _parse_bundle_rows(
            self.directory,
            self.request,
            entries,
            page_url,
            should_normalize_contacts=not bool(self.request.row_batch_handler),
        )
        async with self.checkpoint_lock:
            cp_started = time.monotonic()
            async with self.directory.source_checkpoint_transaction(self.directory.db, schema=self.directory._schema()):
                await self._write_batch_rows(parsed_rows)
                tail["p"] = int(tail["p"]) + 1
                tail["r"] = int(tail["r"]) + len(parsed_rows)
                if resolved_next is None:
                    tail["s"] = "c"
                    tail["u"] = None
                else:
                    tail["u"] = resolved_next
                await self._persist_checkpoint(None if self._is_plan_complete() else self.request.checkpoint_start_url)
            self.checkpoint_persist_elapsed_seconds += max(0.0, time.monotonic() - cp_started)
        self.attempt_pages += 1
        self.attempt_rows += len(parsed_rows)
        self._report_timing()

    async def _try_reset_tail_in_checkpoint(
        self,
        tail: dict[str, Any],
        *,
        should_downgrade_page_count: bool,
    ) -> str:
        """Reset the tail sweep cursor on expired continuation or CRD16-005 page downgrade."""
        async with self.checkpoint_lock:
            if tail["s"] == "c":
                return "done"
            if int(tail["x"]) >= _MAX_ARM_RESETS:
                if tail["u"] is not None:
                    tail["u"] = None
                    tail["l"] = None
                    cp_started = time.monotonic()
                    async with self.directory.source_checkpoint_transaction(
                        self.directory.db, schema=self.directory._schema()
                    ):
                        await self._persist_checkpoint(self.request.checkpoint_start_url)
                    self.checkpoint_persist_elapsed_seconds += max(0.0, time.monotonic() - cp_started)
                return "exhausted"
            tail["x"] = int(tail["x"]) + 1
            tail["u"] = None
            tail["l"] = None
            if should_downgrade_page_count and int(self.plan_by_field["page_count"]) > cigna.FALLBACK_PAGE_COUNT:
                self.plan_by_field["page_count"] = cigna.FALLBACK_PAGE_COUNT
            cp_started = time.monotonic()
            async with self.directory.source_checkpoint_transaction(self.directory.db, schema=self.directory._schema()):
                await self._persist_checkpoint(self.request.checkpoint_start_url)
            self.checkpoint_persist_elapsed_seconds += max(0.0, time.monotonic() - cp_started)
            return "reset"

    async def _handle_tail_page_failure(
        self,
        tail: dict[str, Any],
        outcome: _PageOutcome,
        *,
        current_url: str,
        tail_start_url: str,
        tail_page_count: int,
    ) -> str:
        """Handle deadline, expired tail cursor reset, `_count=100->75` downgrade, or fatal error."""
        if outcome.is_deadline:
            self._record_fatal_failure(outcome)
            return "stop"
        is_outcome_err = _is_operation_outcome_error(self.directory, outcome.error)
        is_expired = current_url != tail_start_url and (
            outcome.status_code in _EXPIRED_CURSOR_HTTP_STATUSES or is_outcome_err
        )
        is_oversized = is_outcome_err and tail_page_count > cigna.FALLBACK_PAGE_COUNT
        if is_oversized or is_expired:
            reset_status = await self._try_reset_tail_in_checkpoint(tail, should_downgrade_page_count=is_oversized)
            if reset_status == "reset":
                return "restart"
            if reset_status == "done":
                return "stop"
        self._record_fatal_failure(outcome)
        return "stop"

    async def _drain_tail_cursor(self, tail: dict[str, Any]) -> None:
        """Walk the post-scan `_lastUpdated` tail sweep until exhausted or stopped."""
        seen_urls: set[str] = set()
        tail_page_count = int(self.plan_by_field["page_count"])
        tail_start_url = cigna.tail_sweep_start_url(self.resource_type, tail["since"], tail_page_count)
        url: str | None = tail["u"] or tail_start_url
        while url and not self.stop_event.is_set():
            await _check_cancelled(self.directory, self.request)
            if url in seen_urls:
                self.fatal_error = self.fatal_error or "pagination loop detected"
                self.stop_event.set()
                return
            seen_urls.add(url)
            outcome = await _fetch_cigna_page(self.directory, self.request, url, self.stop_event)
            self.source_fetch_elapsed_ms += outcome.elapsed_ms
            if outcome.is_deadline or outcome.status_code != 200 or outcome.error or outcome.bundle is None:
                failure_action = await self._handle_tail_page_failure(
                    tail,
                    outcome,
                    current_url=url,
                    tail_start_url=tail_start_url,
                    tail_page_count=tail_page_count,
                )
                if failure_action == "restart":
                    tail_page_count = int(self.plan_by_field["page_count"])
                    tail_start_url = cigna.tail_sweep_start_url(self.resource_type, tail["since"], tail_page_count)
                    url = tail_start_url
                    seen_urls.clear()
                    continue
                return
            try:
                resolved_next = cigna.next_link(outcome.bundle, url, self.resource_type)
            except ValueError as exc:
                self.fatal_error = self.fatal_error or str(exc)
                self.stop_event.set()
                return
            await self._commit_tail_page(tail, self.directory._bundle_entries(outcome.bundle), url, resolved_next)
            url = resolved_next

    async def _run_tail_sweep(self, shared_semaphore: asyncio.Semaphore) -> None:
        """Capture any records updated after `scan_started_at` once all slices finish."""
        tail = self.plan_by_field.get("tail")
        if not isinstance(tail, dict) or tail["s"] == "c" or self.stop_event.is_set():
            return
        async with shared_semaphore:
            if tail["s"] == "c" or self.stop_event.is_set():
                return
            cursor_token = self.directory.source_proxy.PARTITION_CURSOR_KEY.set(f"{self.resource_type}:cigna:tail")
            try:
                await self._drain_tail_cursor(tail)
            finally:
                self.directory.source_proxy.PARTITION_CURSOR_KEY.reset(cursor_token)

    def _build_pending_arm_tasks(self, shared_semaphore: asyncio.Semaphore) -> list[asyncio.Task[None]]:
        """Spawn tasks for all incomplete slice arms in the current plan."""
        arm_tasks: list[asyncio.Task[None]] = []
        for slice_entry in self.plan_by_field["slices"]:
            if slice_entry["s"] == "c":
                continue
            if slice_entry["asc"]["s"] != "c":
                arm_tasks.append(
                    asyncio.create_task(
                        self._run_slice_arm(slice_entry, is_descending=False, shared_semaphore=shared_semaphore),
                        name=f"cigna-arm-{self.resource_type}-{slice_entry['id']}-asc",
                    )
                )
            if slice_entry["mono"] and slice_entry["desc"]["s"] != "c":
                arm_tasks.append(
                    asyncio.create_task(
                        self._run_slice_arm(slice_entry, is_descending=True, shared_semaphore=shared_semaphore),
                        name=f"cigna-arm-{self.resource_type}-{slice_entry['id']}-desc",
                    )
                )
        return arm_tasks

    async def execute_partition_scan(self) -> ResourceFetchResult:
        """Execute all incomplete Cigna slice arms concurrently, followed by the tail sweep."""
        early_outcome = await self._prepare_plan()
        if early_outcome is not None:
            return early_outcome
        shared_semaphore = _shared_arm_semaphore(self.request.source_record)
        for _ in range(2):
            if self.stop_event.is_set() or self._has_completed_all_slices():
                break
            arm_tasks = self._build_pending_arm_tasks(shared_semaphore)
            if not arm_tasks:
                break
            try:
                await asyncio.gather(*arm_tasks)
            except BaseException:
                self.stop_event.set()
                for task in arm_tasks:
                    if not task.done():
                        task.cancel()
                await asyncio.gather(*arm_tasks, return_exceptions=True)
                raise
        if not self.stop_event.is_set() and self._has_completed_all_slices():
            await self._run_tail_sweep(shared_semaphore)
        if self.fatal_error or self.is_deadline_reached:
            return self._build_outcome(is_complete=False)
        return self._build_outcome(is_complete=self._is_plan_complete())


async def maybe_fetch_partitioned(directory, request: CignaPartitionRequest) -> ResourceFetchResult | None:
    """Run quantile `_lastUpdated` + bidirectional `_sort=_id` scan for eligible Cigna resources."""
    if not cigna.should_use_partition_scan(
        directory, request.source_record, request.resource_type, request.resume_state
    ):
        return None
    scanner = _CignaPartitionScanner(directory, request)
    return await scanner.execute_partition_scan()


async def maybe_fetch_resource_rows(directory, **request_fields: Any) -> ResourceFetchResult | None:
    """Delegate from `provider_directory_fhir` without expanding the main module."""
    return await maybe_fetch_partitioned(directory, CignaPartitionRequest(**request_fields))

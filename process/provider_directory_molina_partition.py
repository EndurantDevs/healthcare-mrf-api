# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Parallel lexicographic Solr `cursorMark` range scanner for Molina FHIR directories."""

from __future__ import annotations

import asyncio
import contextlib
import copy
import datetime
import logging
import time
from dataclasses import dataclass
from typing import Any

from process import provider_directory_molina as molina
from process.provider_directory_fetch_types import ResourceFetchResult

_LOGGER = logging.getLogger(__name__)
_TRANSIENT_RETRY_DELAYS = (2.0, 5.0, 10.0, 20.0, 30.0)
_TRANSIENT_HTTP_STATUSES = frozenset({408, 429, 500, 502, 503, 504})
_COMMIT_EVERY_PAGES = 5
_PROGRESS_LOG_ROW_INTERVAL = 250_000


@dataclass(frozen=True)
class MolinaPartitionRequest:
    """Immutable call parameters for partitioned Molina `cursorMark` acquisition."""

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


@dataclass(frozen=True)
class _PlanSeed:
    start_cm: str | None
    start_id: str | None
    first_id: str
    init_next: str | None
    total_reported: int | None


@dataclass
class _BufferedPage:
    url: str
    entries: list[dict[str, Any]]
    next_url: str | None
    last_id: str | None
    has_reached_boundary: bool


@dataclass
class _SliceLoopState:
    current_url: str | None
    local_last_id: str | None
    seen_urls: set[str]
    buffered_pages: list[_BufferedPage]
    prefetch_task: asyncio.Task[_PageOutcome] | None = None
    prefetch_url: str | None = None


def _shared_slice_semaphore(source_record: dict[str, Any]) -> asyncio.Semaphore:
    pacing_state = source_record.setdefault("_provider_directory_request_pacing_state", {})
    semaphore = pacing_state.get("molina_partition_slice_semaphore")
    if semaphore is None:
        semaphore = asyncio.Semaphore(molina.partition_concurrency())
        pacing_state["molina_partition_slice_semaphore"] = semaphore
    return semaphore


async def _check_cancelled(directory, request: MolinaPartitionRequest) -> None:
    if request.cancel_ctx is not None:
        await directory._raise_if_resource_import_cancelled(request.cancel_ctx, request.cancel_task)


def _is_transient_failure(directory, status_code: int | None, error: str | None) -> bool:
    if error == directory.SOURCE_QUOTA_EXHAUSTED_ERROR:
        return False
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


def _retry_after_iso(
    directory,
    source_record: dict[str, Any],
    status_code: int | None,
    response_payload: Any,
    *,
    max_delay_seconds: float | None,
) -> str | None:
    if not isinstance(response_payload, dict):
        return None
    quota_retry_at = directory._molina_quota_retry_not_before(source_record, status_code, response_payload)
    if quota_retry_at is not None:
        return quota_retry_at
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


def _parse_bundle_rows(
    directory,
    request: MolinaPartitionRequest,
    entries: list[dict[str, Any]],
    page_url: str,
    *,
    should_normalize_contacts: bool,
) -> list[dict[str, Any]]:
    """Parse matching resource entries from one Molina FHIR searchset page."""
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


def _coarse_numeric_upper_bound(
    coarse_results: list[tuple[str, str | None]],
    lo_num: int,
    max_num: int,
    digit_len: int,
) -> tuple[list[str], int]:
    """Collect observed boundary IDs and bracket the dense numeric upper bound tightly."""
    observed_ids: list[str] = []
    last_hit_num = lo_num
    numeric_miss_nums: list[int] = []
    for probe_id, observed_id in coarse_results:
        probe_num = int(probe_id)
        if observed_id is not None:
            observed_ids.append(observed_id)
        obs_span = molina.numeric_prefix_span(observed_id) if observed_id is not None else None
        if obs_span is not None and obs_span[0] == digit_len:
            last_hit_num = max(last_hit_num, probe_num, obs_span[1])
        else:
            numeric_miss_nums.append(probe_num)
    empty_after_hit_nums = [num for num in numeric_miss_nums if num > last_hit_num]
    first_empty_num = min(empty_after_hit_nums) if empty_after_hit_nums else max_num
    return observed_ids, max(last_hit_num, first_empty_num)


def _filter_slice_entries(
    entries: list[dict[str, Any]],
    resource_type: str,
    *,
    previous_id: str | None,
    hi_id: str | None,
) -> tuple[list[dict[str, Any]], str | None, bool, bool]:
    """Validate strictly ascending IDs across the full page and retain entries with `id <= hi_id`.

    Returns `(kept_entries, last_kept_id, has_reached_boundary, is_monotonic)`.
    """
    kept_entries: list[dict[str, Any]] = []
    last_kept_id = previous_id
    last_seen_id = previous_id
    has_reached_boundary = False
    for entry in entries:
        resource = entry.get("resource") if isinstance(entry, dict) else None
        if not isinstance(resource, dict) or resource.get("resourceType") != resource_type:
            continue
        resource_id = resource.get("id")
        if not isinstance(resource_id, str) or not resource_id:
            if not has_reached_boundary:
                kept_entries.append(entry)
            continue
        if last_seen_id is not None and resource_id <= last_seen_id:
            return kept_entries, last_kept_id, has_reached_boundary, False
        last_seen_id = resource_id
        if has_reached_boundary:
            continue
        if hi_id is not None and resource_id > hi_id:
            has_reached_boundary = True
            continue
        kept_entries.append(entry)
        last_kept_id = resource_id
        if hi_id is not None and resource_id == hi_id:
            has_reached_boundary = True
    return kept_entries, last_kept_id, has_reached_boundary, True


async def _fetch_single_molina_attempt(
    directory,
    request: MolinaPartitionRequest,
    url: str,
) -> tuple[int | None, Any, str | None, int, bool]:
    """Run one bounded HTTP fetch attempt against Molina, reporting deadline expiry."""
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


async def _fetch_molina_page(
    directory,
    request: MolinaPartitionRequest,
    url: str,
    stop_event: asyncio.Event,
) -> _PageOutcome:
    """Fetch one Molina FHIR page with bounded transient retry and quota/deadline compliance."""
    total_elapsed_ms = 0
    for attempt_index in range(len(_TRANSIENT_RETRY_DELAYS) + 1):
        await _check_cancelled(directory, request)
        if stop_event.is_set():
            return _PageOutcome(None, None, "stopped", total_elapsed_ms)
        status_code, response_payload, fetch_error, elapsed_ms, is_deadline = await _fetch_single_molina_attempt(
            directory, request, url
        )
        total_elapsed_ms += elapsed_ms
        if is_deadline:
            return _PageOutcome(None, None, None, total_elapsed_ms, is_deadline=True)
        if status_code == 200 and fetch_error is None and isinstance(response_payload, dict):
            return _PageOutcome(200, response_payload, None, total_elapsed_ms)
        max_retry_after = None if fetch_error == directory.SOURCE_QUOTA_EXHAUSTED_ERROR else 300.0
        retry_not_before = _retry_after_iso(
            directory,
            request.source_record,
            status_code,
            response_payload,
            max_delay_seconds=max_retry_after,
        )
        if not _is_transient_failure(directory, status_code, fetch_error) or attempt_index >= len(
            _TRANSIENT_RETRY_DELAYS
        ):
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
    return _PageOutcome(None, None, "stopped", total_elapsed_ms)


class _MolinaPartitionScanner:
    """Coordinate parallel Solr `cursorMark` range scanning with resumable checkpoints."""

    def __init__(self, directory, request: MolinaPartitionRequest) -> None:
        self.directory = directory
        self.request = request
        self.resource_type = request.resource_type
        self.effective_page_count = max(1, min(int(request.page_count), molina.DEFAULT_PAGE_COUNT))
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
        self.retry_not_before: str | None = None
        self.is_deadline_reached = False
        self.fallback_to_single_stream = False
        self._last_logged_rows = self.resumed_rows

    def _plan_totals(self) -> tuple[int, int]:
        base_pages = int(self.plan_by_field.get("base_pages") or 0)
        base_rows = int(self.plan_by_field.get("base_rows") or 0)
        slice_pages = sum(int(s["p"]) for s in self.plan_by_field.get("slices", ()))
        slice_rows = sum(int(s["r"]) for s in self.plan_by_field.get("slices", ()))
        return base_pages + slice_pages, base_rows + slice_rows

    def _is_plan_complete(self) -> bool:
        slices = self.plan_by_field.get("slices")
        return bool(slices) and all(slice_entry["s"] == "c" for slice_entry in slices)

    def _report_timing(self) -> None:
        callback = self.request.timing_progress_callback
        if callback is None:
            return
        total_pages, total_rows = self._plan_totals()
        callback(
            {
                "fetch_mode": "molina_cursormark_partitioned",
                "timing_scope": "molina_partitioned_loop",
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
                "page_prefetch_eligible": molina.is_prefetch_enabled(),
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
            fetch_mode="molina_cursormark_partitioned",
            fetch_diagnostic=self.fatal_diagnostic_by_field,
            source_fetch_elapsed_ms=self.source_fetch_elapsed_ms,
            stream_write_elapsed_seconds=self.stream_write_elapsed_seconds,
            checkpoint_persist_elapsed_seconds=self.checkpoint_persist_elapsed_seconds,
            page_prefetch_eligible=molina.is_prefetch_enabled(),
            page_prefetch_started=self.page_prefetch_started,
            page_prefetch_consumed=self.page_prefetch_consumed,
            page_prefetch_discarded=self.page_prefetch_discarded,
            page_prefetch_wait_seconds=self.page_prefetch_wait_seconds,
        )

    def _record_fatal_failure(self, outcome: _PageOutcome) -> None:
        if outcome.is_deadline:
            self.is_deadline_reached = True
        else:
            self.fatal_error = self.fatal_error or (outcome.error or f"http_{outcome.status_code}")
            self.fatal_diagnostic_by_field = self.fatal_diagnostic_by_field or outcome.diagnostic_by_field
        self.retry_not_before = self.retry_not_before or outcome.retry_not_before
        self.stop_event.set()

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
            completeness={molina.PARTITION_PLAN_KEY: self.plan_by_field},
        )

    def _make_plan(
        self,
        *,
        slice_defs: list[dict[str, str | None]],
        base_pages: int,
        base_rows: int,
        page_count: int,
    ) -> dict[str, Any]:
        return {
            "version": 1,
            "resource": self.resource_type,
            "page_count": page_count,
            "base_pages": base_pages,
            "base_rows": base_rows,
            "slices": [
                {
                    "id": slice_def["id"],
                    "lo_cm": slice_def["lo_cm"],
                    "lo_id": slice_def["lo_id"],
                    "hi_id": slice_def["hi_id"],
                    "s": "a",
                    "p": 0,
                    "r": 0,
                    "l": slice_def["lo_id"],
                    "u": None,
                }
                for slice_def in slice_defs
            ],
        }

    async def _probe_after_id(
        self,
        probe_id: str,
        *,
        probe_idx: int,
        shared_semaphore: asyncio.Semaphore,
    ) -> tuple[str, str | None, _PageOutcome]:
        cursor_mark = molina.encode_solr_cursormark(self.resource_type, probe_id)
        url = molina.probe_url(self.resource_type, cursor_mark)
        async with shared_semaphore:
            if self.stop_event.is_set():
                return probe_id, None, _PageOutcome(None, None, "stopped", 0)
            token = self.directory.source_proxy.PARTITION_CURSOR_KEY.set(
                f"{self.resource_type}:molina:probe:{probe_idx}"
            )
            try:
                outcome = await _fetch_molina_page(self.directory, self.request, url, self.stop_event)
            finally:
                self.directory.source_proxy.PARTITION_CURSOR_KEY.reset(token)
        self.source_fetch_elapsed_ms += outcome.elapsed_ms
        if outcome.status_code != 200 or outcome.error or outcome.bundle is None:
            return probe_id, None, outcome
        entries = self.directory._bundle_entries(outcome.bundle)
        if not entries:
            return probe_id, None, outcome
        first_resource = entries[0].get("resource") if isinstance(entries[0], dict) else None
        observed_id = (
            first_resource.get("id")
            if isinstance(first_resource, dict) and first_resource.get("resourceType") == self.resource_type
            else None
        )
        return probe_id, (observed_id if isinstance(observed_id, str) and observed_id else None), outcome

    async def _run_probe_round(
        self,
        probe_ids: list[str],
        *,
        shared_semaphore: asyncio.Semaphore,
        idx_offset: int,
    ) -> tuple[list[tuple[str, str | None]], _PageOutcome | None]:
        """Run a parallel round of `_count=1` cursorMark probes, aborting on quota/deadline."""
        if not probe_ids:
            return [], None
        tasks = [
            asyncio.create_task(
                self._probe_after_id(probe_id, probe_idx=idx_offset + offset, shared_semaphore=shared_semaphore),
                name=f"molina-probe-{self.resource_type}-{idx_offset + offset}",
            )
            for offset, probe_id in enumerate(probe_ids)
        ]
        try:
            probe_results = await asyncio.gather(*tasks)
        except BaseException:
            self.stop_event.set()
            for task in tasks:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            raise
        observed_pairs: list[tuple[str, str | None]] = []
        for probe_id, observed_id, outcome in probe_results:
            if outcome.is_deadline or outcome.error == self.directory.SOURCE_QUOTA_EXHAUSTED_ERROR:
                return observed_pairs, outcome
            if outcome.status_code == 200 and outcome.error is None:
                observed_pairs.append((probe_id, observed_id))
        return observed_pairs, None

    async def _discover_boundaries(
        self,
        first_id: str,
        *,
        shared_semaphore: asyncio.Semaphore,
    ) -> tuple[list[str], _PageOutcome | None]:
        """Discover non-empty lexicographic slice boundaries strictly greater than `first_id`."""
        span = molina.numeric_prefix_span(first_id)
        if span is None:
            return [], None
        digit_len, lo_num, max_num = span
        coarse_ids = molina.coarse_probe_ids(lo_num, max_num, digit_len)
        coarse_results, fatal_outcome = await self._run_probe_round(
            coarse_ids, shared_semaphore=shared_semaphore, idx_offset=0
        )
        if fatal_outcome is not None:
            return [], fatal_outcome
        observed_ids, upper_bound = _coarse_numeric_upper_bound(coarse_results, lo_num, max_num, digit_len)
        target_slices = molina.target_slice_count()
        dense_ids = molina.candidate_probe_ids(lo_num, upper_bound, digit_len, target_slices)
        dense_results, fatal_outcome = await self._run_probe_round(
            dense_ids, shared_semaphore=shared_semaphore, idx_offset=len(coarse_ids)
        )
        if fatal_outcome is not None:
            return [], fatal_outcome
        observed_ids.extend(observed_id for _probe_id, observed_id in dense_results if observed_id is not None)
        return [rid for rid in observed_ids if rid > first_id], None

    async def _probe_initial_entry(
        self,
        start_cm: str | None,
        start_id: str | None,
    ) -> tuple[str | None, str | None, int | None, _PageOutcome | None]:
        """Verify live Solr `cursorMark` semantics on page 0 before building a slice plan."""
        initial_url = molina.probe_url(self.resource_type, start_cm)
        token = self.directory.source_proxy.PARTITION_CURSOR_KEY.set(f"{self.resource_type}:molina:probe:init")
        try:
            outcome = await _fetch_molina_page(self.directory, self.request, initial_url, self.stop_event)
        finally:
            self.directory.source_proxy.PARTITION_CURSOR_KEY.reset(token)
        self.source_fetch_elapsed_ms += outcome.elapsed_ms
        if outcome.is_deadline or outcome.status_code != 200 or outcome.error or outcome.bundle is None:
            return None, None, None, outcome
        entries = self.directory._bundle_entries(outcome.bundle)
        try:
            init_next = molina.next_link(outcome.bundle, initial_url, self.resource_type, entries_count=len(entries))
        except ValueError:
            self.fallback_to_single_stream = True
            return None, None, None, None
        if not entries:
            if init_next is not None:
                self.fallback_to_single_stream = True
            return "", init_next, outcome.bundle.get("total"), None
        first_resource = entries[0].get("resource") if isinstance(entries[0], dict) else None
        first_id = (
            first_resource.get("id")
            if isinstance(first_resource, dict) and first_resource.get("resourceType") == self.resource_type
            else None
        )
        decoded_next_id = (
            molina.decode_solr_cursormark(molina.extract_cursormark_from_url(init_next), self.resource_type)
            if init_next is not None
            else first_id
        )
        if (
            not isinstance(first_id, str)
            or not first_id
            or (start_id is not None and first_id <= start_id)
            or decoded_next_id != first_id
        ):
            _LOGGER.warning(
                "Molina cursorMark format verification failed for %s (first_id=%r); falling back to single-stream",
                self.resource_type,
                first_id,
            )
            self.fallback_to_single_stream = True
            return None, None, None, None
        total = outcome.bundle.get("total")
        return first_id, init_next, (total if type(total) is int else None), None

    async def _complete_empty_plan(self, *, start_cm: str | None, start_id: str | None) -> ResourceFetchResult:
        self.plan_by_field = self._make_plan(
            slice_defs=[{"id": "s00", "lo_cm": start_cm, "lo_id": start_id, "hi_id": None}],
            base_pages=self.resumed_pages,
            base_rows=self.resumed_rows,
            page_count=self.effective_page_count,
        )
        self.plan_by_field["slices"][0]["s"] = "c"
        await self._persist_initial_plan(is_complete=True)
        return self._build_outcome(is_complete=True)

    async def _build_and_persist_plan(
        self,
        seed: _PlanSeed,
        *,
        shared_semaphore: asyncio.Semaphore,
    ) -> ResourceFetchResult | None:
        boundary_ids: list[str] = []
        if seed.init_next is not None and (
            seed.total_reported is None or seed.total_reported >= molina.MIN_TOTAL_FOR_PARTITION
        ):
            boundary_ids, probe_failure = await self._discover_boundaries(
                seed.first_id, shared_semaphore=shared_semaphore
            )
            if probe_failure is not None:
                self._record_fatal_failure(probe_failure)
                return self._build_outcome(is_complete=False)
        slice_defs = molina.build_disjoint_slices(
            self.resource_type,
            start_cursor_mark=seed.start_cm,
            start_id=seed.start_id,
            boundary_ids=boundary_ids,
            target_slices=molina.target_slice_count(),
        )
        self.plan_by_field = self._make_plan(
            slice_defs=slice_defs,
            base_pages=self.resumed_pages,
            base_rows=self.resumed_rows,
            page_count=self.effective_page_count,
        )
        await self._persist_initial_plan(is_complete=False)
        _LOGGER.info(
            "Molina cursorMark partition plan prepared: resource=%s slices=%s base_rows=%s first_id=%s last_boundary=%s",
            self.resource_type,
            len(slice_defs),
            self.resumed_rows,
            seed.first_id,
            slice_defs[-1]["lo_id"],
        )
        return None

    async def _prepare_plan(self, shared_semaphore: asyncio.Semaphore) -> ResourceFetchResult | None:
        """Load an existing plan or probe Molina's keyspace to persist a new disjoint plan."""
        resume_state = self.request.resume_state
        completeness = dict(resume_state.completeness) if resume_state and resume_state.completeness else {}
        existing_plan = completeness.get(molina.PARTITION_PLAN_KEY)
        if existing_plan is not None:
            if not molina.is_valid_plan(existing_plan, self.resource_type):
                self.fatal_error = "molina_cursormark_plan_invalid"
                return self._build_outcome(is_complete=False)
            self.plan_by_field = copy.deepcopy(existing_plan)
            self.effective_page_count = int(self.plan_by_field["page_count"])
            return self._build_outcome(is_complete=True) if self._is_plan_complete() else None

        start_cm = molina.extract_cursormark_from_url(resume_state.next_url) if resume_state else None
        start_id = molina.decode_solr_cursormark(start_cm, self.resource_type) if start_cm else None

        first_id, init_next, total_reported, init_failure = await self._probe_initial_entry(start_cm, start_id)
        if init_failure is not None:
            self._record_fatal_failure(init_failure)
            return self._build_outcome(is_complete=False)
        if self.fallback_to_single_stream:
            return None
        if first_id == "":
            return await self._complete_empty_plan(start_cm=start_cm, start_id=start_id)
        assert first_id is not None
        return await self._build_and_persist_plan(
            _PlanSeed(
                start_cm=start_cm,
                start_id=start_id,
                first_id=first_id,
                init_next=init_next,
                total_reported=total_reported,
            ),
            shared_semaphore=shared_semaphore,
        )

    async def _persist_initial_plan(self, *, is_complete: bool) -> None:
        cp_started = time.monotonic()
        async with self.checkpoint_lock:
            async with self.directory.source_checkpoint_transaction(self.directory.db, schema=self.directory._schema()):
                await self._persist_checkpoint(None if is_complete else self.request.checkpoint_start_url)
        self.checkpoint_persist_elapsed_seconds += max(0.0, time.monotonic() - cp_started)

    async def _cancel_prefetch(self, task: asyncio.Task[_PageOutcome]) -> None:
        if not task.done():
            task.cancel()
        with contextlib.suppress(BaseException):
            await task
        self.page_prefetch_discarded += 1

    async def _fetch_slice_page(self, loop_state: _SliceLoopState, url: str) -> _PageOutcome:
        if loop_state.prefetch_task is not None:
            task = loop_state.prefetch_task
            prefetched_url = loop_state.prefetch_url
            loop_state.prefetch_task = None
            loop_state.prefetch_url = None
            if prefetched_url == url:
                wait_started = time.monotonic()
                outcome = await task
                self.page_prefetch_wait_seconds += max(0.0, time.monotonic() - wait_started)
                self.page_prefetch_consumed += 1
                return outcome
            await self._cancel_prefetch(task)
        return await _fetch_molina_page(self.directory, self.request, url, self.stop_event)

    def _schedule_slice_prefetch(
        self,
        slice_entry: dict[str, Any],
        loop_state: _SliceLoopState,
        resolved_next: str | None,
        *,
        is_terminal_page: bool,
    ) -> None:
        if (
            is_terminal_page
            or resolved_next is None
            or resolved_next in loop_state.seen_urls
            or not molina.is_prefetch_enabled()
            or self.stop_event.is_set()
            or slice_entry["s"] == "c"
        ):
            return
        loop_state.prefetch_url = resolved_next
        loop_state.prefetch_task = asyncio.create_task(
            _fetch_molina_page(self.directory, self.request, resolved_next, self.stop_event),
            name=f"molina-prefetch-{self.resource_type}-{slice_entry['id']}",
        )
        self.page_prefetch_started += 1

    def _maybe_log_progress(self) -> None:
        _, total_rows = self._plan_totals()
        if total_rows - self._last_logged_rows < _PROGRESS_LOG_ROW_INTERVAL:
            return
        self._last_logged_rows = total_rows
        done_count = sum(1 for plan_slice in self.plan_by_field["slices"] if plan_slice["s"] == "c")
        _LOGGER.info(
            "Molina partitioned scan progress: resource=%s rows=%s slices_done=%s/%s",
            self.resource_type,
            total_rows,
            done_count,
            len(self.plan_by_field["slices"]),
        )

    def _collect_buffered_rows(
        self,
        slice_entry: dict[str, Any],
        buffered_pages: list[_BufferedPage],
        *,
        is_force_exhausted: bool,
    ) -> tuple[list[dict[str, Any]], int, str | None, str | None, bool]:
        should_normalize = not bool(self.request.row_batch_handler)
        parsed_rows: list[dict[str, Any]] = []
        pages_count = len(buffered_pages)
        last_id: str | None = slice_entry["l"]
        next_url: str | None = slice_entry["u"]
        is_slice_exhausted = is_force_exhausted
        for page in buffered_pages:
            parsed_rows.extend(
                _parse_bundle_rows(
                    self.directory,
                    self.request,
                    page.entries,
                    page.url,
                    should_normalize_contacts=should_normalize,
                )
            )
            if page.last_id is not None:
                last_id = page.last_id
            next_url = page.next_url
            if page.has_reached_boundary or page.next_url is None:
                is_slice_exhausted = True
        buffered_pages.clear()
        return parsed_rows, pages_count, last_id, next_url, is_slice_exhausted

    async def _flush_slice_buffer(
        self,
        slice_entry: dict[str, Any],
        buffered_pages: list[_BufferedPage],
        *,
        is_force_exhausted: bool,
    ) -> str:
        """Atomically stream buffered rows and advance the slice checkpoint."""
        if not buffered_pages and not is_force_exhausted:
            return "continue"
        parsed_rows, pages_count, last_id, next_url, is_slice_exhausted = self._collect_buffered_rows(
            slice_entry, buffered_pages, is_force_exhausted=is_force_exhausted
        )
        async with self.checkpoint_lock:
            if slice_entry["s"] == "c":
                return "done"
            cp_started = time.monotonic()
            async with self.directory.source_checkpoint_transaction(self.directory.db, schema=self.directory._schema()):
                await self._write_batch_rows(parsed_rows)
                slice_entry["p"] = int(slice_entry["p"]) + pages_count
                slice_entry["r"] = int(slice_entry["r"]) + len(parsed_rows)
                slice_entry["l"] = last_id
                if is_slice_exhausted:
                    slice_entry["s"] = "c"
                    slice_entry["u"] = None
                else:
                    slice_entry["u"] = next_url
                await self._persist_checkpoint(None if self._is_plan_complete() else self.request.checkpoint_start_url)
            self.checkpoint_persist_elapsed_seconds += max(0.0, time.monotonic() - cp_started)
        self.attempt_pages += pages_count
        self.attempt_rows += len(parsed_rows)
        self._report_timing()
        self._maybe_log_progress()
        return "done" if is_slice_exhausted else "continue"

    async def _step_slice_page(self, slice_entry: dict[str, Any], loop_state: _SliceLoopState) -> str:
        url = loop_state.current_url
        assert url is not None
        if url in loop_state.seen_urls:
            self.fatal_error = self.fatal_error or "pagination loop detected"
            self.stop_event.set()
            return "stop"
        loop_state.seen_urls.add(url)
        outcome = await self._fetch_slice_page(loop_state, url)
        self.source_fetch_elapsed_ms += outcome.elapsed_ms
        if outcome.retry_not_before and not self.retry_not_before:
            self.retry_not_before = outcome.retry_not_before
        if slice_entry["s"] == "c" or self.stop_event.is_set():
            return "stop"
        if outcome.is_deadline or outcome.status_code != 200 or outcome.error or outcome.bundle is None:
            self._record_fatal_failure(outcome)
            return "stop"
        entries = self.directory._bundle_entries(outcome.bundle)
        try:
            resolved_next = molina.next_link(outcome.bundle, url, self.resource_type, entries_count=len(entries))
        except ValueError as exc:
            self.fatal_error = self.fatal_error or str(exc)
            self.stop_event.set()
            return "stop"

        kept_entries, next_last_id, has_reached_boundary, is_monotonic = _filter_slice_entries(
            entries,
            self.resource_type,
            previous_id=loop_state.local_last_id,
            hi_id=slice_entry["hi_id"],
        )
        if not is_monotonic:
            self.fatal_error = self.fatal_error or "molina_cursormark_non_monotonic_page"
            self.stop_event.set()
            return "stop"
        loop_state.local_last_id = next_last_id
        is_terminal_page = resolved_next is None or has_reached_boundary
        self._schedule_slice_prefetch(slice_entry, loop_state, resolved_next, is_terminal_page=is_terminal_page)
        loop_state.buffered_pages.append(
            _BufferedPage(
                url=url,
                entries=kept_entries,
                next_url=None if is_terminal_page else resolved_next,
                last_id=next_last_id,
                has_reached_boundary=has_reached_boundary,
            )
        )
        if is_terminal_page or len(loop_state.buffered_pages) >= _COMMIT_EVERY_PAGES:
            flush_status = await self._flush_slice_buffer(
                slice_entry,
                loop_state.buffered_pages,
                is_force_exhausted=is_terminal_page,
            )
            if flush_status == "done":
                return "stop"
        loop_state.current_url = None if is_terminal_page else resolved_next
        return "continue" if loop_state.current_url else "stop"

    async def _run_slice(self, slice_entry: dict[str, Any], *, shared_semaphore: asyncio.Semaphore) -> None:
        """Scan one `(lo_id, hi_id]` slice under the shared proxy-pool semaphore."""
        if slice_entry["s"] == "c" or self.stop_event.is_set():
            return
        async with shared_semaphore:
            if slice_entry["s"] == "c" or self.stop_event.is_set():
                return
            token = self.directory.source_proxy.PARTITION_CURSOR_KEY.set(
                f"{self.resource_type}:molina:{slice_entry['id']}"
            )
            start_url = slice_entry["u"] or molina.slice_start_url(
                self.resource_type, slice_entry["lo_cm"], self.effective_page_count
            )
            loop_state = _SliceLoopState(
                current_url=start_url,
                local_last_id=slice_entry["l"],
                seen_urls=set(),
                buffered_pages=[],
            )
            try:
                step_status = "continue"
                while step_status == "continue" and loop_state.current_url and not self.stop_event.is_set():
                    await _check_cancelled(self.directory, self.request)
                    step_status = await self._step_slice_page(slice_entry, loop_state)
                if loop_state.buffered_pages and slice_entry["s"] != "c":
                    await _check_cancelled(self.directory, self.request)
                    await self._flush_slice_buffer(slice_entry, loop_state.buffered_pages, is_force_exhausted=False)
            finally:
                if loop_state.prefetch_task is not None:
                    await self._cancel_prefetch(loop_state.prefetch_task)
                    loop_state.prefetch_task = None
                self.directory.source_proxy.PARTITION_CURSOR_KEY.reset(token)

    async def execute_partition_scan(self) -> ResourceFetchResult | None:
        """Prepare or resume the Molina `cursorMark` plan and execute all incomplete slices."""
        shared_semaphore = _shared_slice_semaphore(self.request.source_record)
        early_outcome = await self._prepare_plan(shared_semaphore)
        if self.fallback_to_single_stream:
            return None
        if early_outcome is not None:
            return early_outcome

        slice_tasks = [
            asyncio.create_task(
                self._run_slice(slice_entry, shared_semaphore=shared_semaphore),
                name=f"molina-slice-{self.resource_type}-{slice_entry['id']}",
            )
            for slice_entry in self.plan_by_field["slices"]
            if slice_entry["s"] != "c"
        ]
        if slice_tasks:
            try:
                await asyncio.gather(*slice_tasks)
            except BaseException:
                self.stop_event.set()
                for task in slice_tasks:
                    if not task.done():
                        task.cancel()
                await asyncio.gather(*slice_tasks, return_exceptions=True)
                raise
        if self.fatal_error or self.is_deadline_reached:
            return self._build_outcome(is_complete=False)
        return self._build_outcome(is_complete=self._is_plan_complete())


async def maybe_fetch_partitioned(directory, request: MolinaPartitionRequest) -> ResourceFetchResult | None:
    """Run parallel Solr `cursorMark` range scanning for eligible Molina resources."""
    if not molina.should_use_partition_scan(
        directory, request.source_record, request.resource_type, request.resume_state
    ):
        return None
    scanner = _MolinaPartitionScanner(directory, request)
    return await scanner.execute_partition_scan()


async def maybe_fetch_resource_rows(directory, **request_fields: Any) -> ResourceFetchResult | None:
    """Delegate from `provider_directory_fhir` without expanding the main module."""
    return await maybe_fetch_partitioned(directory, MolinaPartitionRequest(**request_fields))

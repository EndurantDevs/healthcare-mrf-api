# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Parallel partitioned and _id-batched FHIR scanner for Lifetime Healthcare (Excellus / Univera)."""

from __future__ import annotations

import asyncio
import copy
import datetime
import logging
import math
import string
import time
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlsplit

from process import provider_directory_excellus as excellus
from process import provider_directory_source_proxy as source_proxy
from process.provider_directory_fetch_types import ResourceFetchResult

_LOGGER = logging.getLogger(__name__)

ALPHABET = tuple(string.ascii_uppercase)
DIGITS = tuple(string.digits)
_TRANSIENT_COOLDOWN_DELAYS = (2.0, 5.0, 15.0, 30.0, 60.0)
_MAX_COMMIT_BATCH_ROWS = 4000
_CHUNK_PAGES = 16
_WINDOW_BATCHES = 16
_AFFILIATION_NETWORK_WINDOW = 8
_MAX_LETTER_WORKERS = 4
_MAX_TAIL_PAGES = 100
_MAX_COMMITTED_ID_CACHE = 4_000_000
_MAX_ACTIVE_RUNTIMES = 4
_PROGRESS_LOG_ROW_INTERVAL = 50_000
_COOLDOWN_DEFERRED_ERROR = "excellus_cooldown_deferred"
_TRANSIENT_HTTP_STATUSES = frozenset({408, 429, 500, 502, 503, 504})


@dataclass
class _SharedCooldownGate:
    """Coordinate shared throttle pauses and single-probe recovery across workers."""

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
    """Run-scoped concurrency semaphore, commit lock, cooldown gate, and ID caches."""

    concurrency: int
    semaphore: asyncio.Semaphore = field(init=False)
    checkpoint_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    cooldown_gate: _SharedCooldownGate = field(default_factory=_SharedCooldownGate)
    committed_ids: set[tuple[str, str]] = field(default_factory=set)
    discovered_network_ids: list[str] | None = None

    def __post_init__(self) -> None:
        self.semaphore = asyncio.Semaphore(self.concurrency)


_RUNTIMES_BY_KEY: dict[tuple[int, str, str], _RunRuntime] = {}


def _run_runtime(
    request: ExcellusPartitionRequest,
    profile: excellus.LifetimeEndpointProfile = excellus.EXCELLUS_PROFILE,
) -> _RunRuntime:
    loop_id = id(asyncio.get_running_loop())
    root_run_id = getattr(request.checkpoint_context, "acquisition_root_run_id", None) or request.run_id or "default"
    key = (loop_id, str(request.source_record.get("source_id") or profile.source_id), str(root_run_id))
    runtime = _RUNTIMES_BY_KEY.get(key)
    desired_concurrency = excellus.partition_concurrency(profile)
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
    """Release committed-ID dedup memory after one run completes."""
    target_source = str(source_id or excellus.SOURCE_ID)
    for key in [k for k in _RUNTIMES_BY_KEY if k[1] == target_source and (run_id is None or k[2] == str(run_id))]:
        _RUNTIMES_BY_KEY.pop(key, None)


@dataclass(frozen=True)
class ExcellusPartitionRequest:
    """Immutable parameters for one Excellus resource acquisition scan."""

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
class _FetchOutcome:
    status_code: int | None
    body: dict[str, Any] | None
    error: str | None
    elapsed_ms: int
    is_deadline: bool = False
    retry_not_before: str | None = None
    diagnostic_by_field: dict[str, Any] | None = None


async def _is_stopped_during_sleep(stop_event: asyncio.Event, delay_seconds: float) -> bool:
    if delay_seconds <= 0:
        return stop_event.is_set()
    try:
        await asyncio.wait_for(stop_event.wait(), timeout=delay_seconds)
        return True
    except TimeoutError:
        return stop_event.is_set()


def _extract_next_link(bundle: dict[str, Any]) -> str | None:
    links = bundle.get("link")
    if not isinstance(links, list):
        return None
    for link in links:
        if isinstance(link, dict) and link.get("relation") == "next":
            url = link.get("url")
            if isinstance(url, str) and url.strip():
                return url.strip()
    return None


def _extract_searchmeta_and_pagesize(next_url: str | None, default_page_size: int) -> tuple[str | None, int]:
    if not next_url:
        return None, default_page_size
    params_by_name = dict(parse_qsl(urlsplit(next_url).query, keep_blank_values=False))
    searchmeta = params_by_name.get("_searchmeta") or None
    raw_pagesize = params_by_name.get("_pagesize") or params_by_name.get("_count")
    try:
        parsed_size = int(raw_pagesize) if raw_pagesize else default_page_size
    except ValueError:
        parsed_size = default_page_size
    return searchmeta, max(1, min(excellus.PAGE_COUNT, parsed_size))


def _build_search_page_url(
    resource_type: str,
    param_name: str,
    param_value: str,
    *,
    page_number: int,
    page_size: int,
    searchmeta: str | None,
    api_base: str = excellus.API_BASE,
) -> str:
    if page_number <= 1 or not searchmeta:
        query = urlencode({param_name: param_value, "_count": page_size})
        return f"{api_base}/{resource_type}?{query}"
    query = urlencode(
        {
            param_name: param_value,
            "_searchmeta": searchmeta,
            "_pagesize": page_size,
            "_page": page_number,
        }
    )
    return f"{api_base}/{resource_type}?{query}"


def _valid_batch_bundle(
    directory: Any,
    resource_type: str,
    requested_ids: list[str],
    bundle: dict[str, Any],
) -> dict[str, dict[str, Any]] | None:
    """Validate an _id batch Bundle; return id -> entry map or None on any anomaly."""
    if bundle.get("resourceType") != "Bundle" or _extract_next_link(bundle) is not None:
        return None
    entries = directory._bundle_entries(bundle)
    total = bundle.get("total")
    if isinstance(total, int) and (total < 0 or total > len(requested_ids) or total != len(entries)):
        return None
    requested_set = set(requested_ids)
    entries_by_id: dict[str, dict[str, Any]] = {}
    for entry in entries:
        resource = entry.get("resource")
        if not isinstance(resource, dict) or resource.get("resourceType") != resource_type:
            return None
        rid = resource.get("id")
        if not excellus.is_valid_id(rid) or rid not in requested_set or rid in entries_by_id:
            return None
        if excellus.is_subsetted_resource(resource):
            return None
        entries_by_id[rid] = entry
    return entries_by_id


def _is_failed_bundle_outcome(outcome: _FetchOutcome) -> bool:
    return (
        outcome.is_deadline
        or outcome.error is not None
        or outcome.status_code != 200
        or not isinstance(outcome.body, dict)
        or outcome.body.get("resourceType") != "Bundle"
    )


class ExcellusPartitionRunner:
    """Execute one checkpointed Lifetime Healthcare A6 collection scan."""

    def __init__(
        self,
        directory: Any,
        request: ExcellusPartitionRequest,
        *,
        profile: excellus.LifetimeEndpointProfile = excellus.EXCELLUS_PROFILE,
    ) -> None:
        self.directory = directory
        self.request = request
        self.profile = profile
        self.runtime = _run_runtime(request, profile)
        self.started_at = time.monotonic()
        self.page_size = min(request.page_count or excellus.PAGE_COUNT, excellus.PAGE_COUNT)
        self.commit_batch_rows = max(1, min(request.row_batch_size or _MAX_COMMIT_BATCH_ROWS, _MAX_COMMIT_BATCH_ROWS))
        self.request_timeout = max(request.timeout, excellus.REQUEST_TIMEOUT_SECONDS)
        self.plan_by_field: dict[str, Any] = {}
        self.checkpoint_lock = self.runtime.checkpoint_lock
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

    def _plan_totals(self) -> tuple[int, int]:
        if not self.plan_by_field:
            if self.request.resume_state is None:
                return 0, 0
            return self.request.resume_state.pages_processed, self.request.resume_state.rows_processed
        if self.plan_by_field.get("kind") == "alphabet_prefix":
            parts = self.plan_by_field.get("partitions") or []
            return sum(int(part["p"]) for part in parts), sum(int(part["r"]) for part in parts)
        return int(self.plan_by_field.get("p", 0)), int(self.plan_by_field.get("r", 0))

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

    def _record_failure(self, outcome: _FetchOutcome) -> None:
        if outcome.is_deadline:
            self.is_deadline_reached = True
            if outcome.retry_not_before:
                self.retry_not_before = outcome.retry_not_before
            self.stop_event.set()
            return
        if self.fatal_error is None:
            self.fatal_error = outcome.error or f"http_{outcome.status_code or 'unknown'}"
            self.fatal_diagnostic_by_field = outcome.diagnostic_by_field
            if outcome.retry_not_before:
                self.retry_not_before = outcome.retry_not_before
        self.stop_event.set()

    def _error_code(self, suffix: str) -> str:
        return f"{self.profile.error_prefix}_{suffix}"

    def _search_url(
        self,
        resource_type: str,
        param_name: str,
        param_value: str,
        *,
        page_number: int = 1,
        page_size: int | None = None,
        searchmeta: str | None = None,
    ) -> str:
        return _build_search_page_url(
            resource_type,
            param_name,
            param_value,
            page_number=page_number,
            page_size=self.page_size if page_size is None else page_size,
            searchmeta=searchmeta,
            api_base=self.profile.api_base,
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
            completeness={self.profile.partition_plan_key: self.plan_by_field},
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
                    if gate.cooldown_until > time.monotonic() or (not is_probe and gate.is_recovering):
                        return None, None, _COOLDOWN_DEFERRED_ERROR, 0, False
                    status_code, response_body, error, elapsed_ms = await self.directory._fetch_source_json(
                        self.request.source_record, url, timeout=self.request_timeout
                    )
                    return status_code, response_body, error, max(0, int(elapsed_ms or 0)), False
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
    ) -> _FetchOutcome:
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
        return _FetchOutcome(
            status_code, response_body, error, total_elapsed_ms, False, retry_not_before, diagnostic_by_field
        )

    async def _run_recovery_probe(
        self, url: str, cursor_key: str, attempt: int, total_elapsed_ms: int
    ) -> tuple[_FetchOutcome | None, int, bool]:
        gate = self.runtime.cooldown_gate
        async with gate.probe_lock:
            is_deadline, is_stopped, wait_rnb = await self._wait_for_cooldown()
            if is_deadline or is_stopped:
                err = None if is_deadline else self._error_code("scan_stopped")
                return _FetchOutcome(None, None, err, total_elapsed_ms, is_deadline, wait_rnb), total_elapsed_ms, False
            if not gate.is_recovering:
                return None, total_elapsed_ms, False
            generation = gate.throttle_generation
            status_code, response_body, error, elapsed_ms, is_req_deadline = await self._fetch_once(
                url, cursor_key, is_probe=True
            )
            total_elapsed_ms += elapsed_ms
            if is_req_deadline:
                return _FetchOutcome(None, None, None, total_elapsed_ms, is_deadline=True), total_elapsed_ms, True
            if error == _COOLDOWN_DEFERRED_ERROR:
                return None, total_elapsed_ms, False
            if status_code == 200 and not error and isinstance(response_body, dict):
                gate.record_success(expected_generation=generation)
                return _FetchOutcome(status_code, response_body, None, total_elapsed_ms), total_elapsed_ms, True
            if excellus.is_confirmed_not_found(status_code, response_body):
                gate.record_success(expected_generation=generation)
                return _FetchOutcome(status_code, response_body, None, total_elapsed_ms), total_elapsed_ms, True
            if not self._is_retryable(status_code, error) or attempt >= len(_TRANSIENT_COOLDOWN_DELAYS):
                return (
                    self._terminal_outcome(url, status_code, response_body, error, attempt, total_elapsed_ms),
                    total_elapsed_ms,
                    True,
                )
            gate.record_throttle(_TRANSIENT_COOLDOWN_DELAYS[attempt])
            return None, total_elapsed_ms, True

    async def _fetch_json(self, url: str, cursor_key: str, *, is_not_found_allowed: bool = False) -> _FetchOutcome:
        total_elapsed_ms = 0
        gate = self.runtime.cooldown_gate
        attempt = 0
        while attempt <= len(_TRANSIENT_COOLDOWN_DELAYS):
            if self.request.cancel_ctx is not None:
                await self.directory._raise_if_resource_import_cancelled(
                    self.request.cancel_ctx, self.request.cancel_task
                )
            if self.request.deadline_at is not None and time.monotonic() >= self.request.deadline_at:
                return _FetchOutcome(None, None, None, total_elapsed_ms, is_deadline=True)
            is_deadline, is_stopped, wait_rnb = await self._wait_for_cooldown()
            if is_deadline or is_stopped:
                err = None if is_deadline else self._error_code("scan_stopped")
                return _FetchOutcome(None, None, err, total_elapsed_ms, is_deadline, wait_rnb)
            attempt_key = cursor_key if attempt == 0 else f"{cursor_key}:t{attempt}"
            if gate.is_recovering:
                probe_out, total_elapsed_ms, has_probed = await self._run_recovery_probe(
                    url, attempt_key, attempt, total_elapsed_ms
                )
                if probe_out is not None:
                    self.source_fetch_elapsed_ms += total_elapsed_ms
                    return probe_out
                if has_probed:
                    attempt += 1
                continue
            status_code, response_body, error, elapsed_ms, is_req_deadline = await self._fetch_once(url, attempt_key)
            total_elapsed_ms += elapsed_ms
            if is_req_deadline:
                self.source_fetch_elapsed_ms += total_elapsed_ms
                return _FetchOutcome(None, None, None, total_elapsed_ms, is_deadline=True)
            if error == _COOLDOWN_DEFERRED_ERROR:
                continue
            if status_code == 200 and not error and isinstance(response_body, dict):
                self.source_fetch_elapsed_ms += total_elapsed_ms
                return _FetchOutcome(status_code, response_body, None, total_elapsed_ms)
            if is_not_found_allowed and excellus.is_confirmed_not_found(status_code, response_body):
                self.source_fetch_elapsed_ms += total_elapsed_ms
                return _FetchOutcome(status_code, response_body, None, total_elapsed_ms)
            if not self._is_retryable(status_code, error) or attempt >= len(_TRANSIENT_COOLDOWN_DELAYS):
                self.source_fetch_elapsed_ms += total_elapsed_ms
                return self._terminal_outcome(url, status_code, response_body, error, attempt, total_elapsed_ms)
            delay = _TRANSIENT_COOLDOWN_DELAYS[attempt]
            gate.record_throttle(delay)
            if self.request.deadline_at is not None and time.monotonic() + delay >= self.request.deadline_at:
                rnb = self.directory._retry_not_before_timestamp(datetime.datetime.now(datetime.UTC), delay)
                self.source_fetch_elapsed_ms += total_elapsed_ms
                return _FetchOutcome(None, None, None, total_elapsed_ms, True, rnb)
            attempt += 1
        self.source_fetch_elapsed_ms += total_elapsed_ms
        return _FetchOutcome(None, None, self._error_code("transient_exhausted"), total_elapsed_ms)

    async def _fetch_direct_resource(
        self, resource_type: str, resource_id: str, cursor_key: str
    ) -> tuple[str, dict[str, Any] | None, _FetchOutcome | None]:
        url = excellus.build_direct_read_url(resource_type, resource_id, api_base=self.profile.api_base)
        outcome = await self._fetch_json(url, cursor_key, is_not_found_allowed=True)
        if outcome.is_deadline or (outcome.error is not None and outcome.status_code not in {404, 410}):
            return "failed", None, outcome
        if excellus.is_confirmed_not_found(outcome.status_code, outcome.body):
            return "not_found", None, None
        resource_body = outcome.body
        if (
            outcome.status_code != 200
            or not isinstance(resource_body, dict)
            or resource_body.get("resourceType") != resource_type
            or resource_body.get("id") != resource_id
            or excellus.is_subsetted_resource(resource_body)
        ):
            return (
                "failed",
                None,
                _FetchOutcome(outcome.status_code, resource_body, self._error_code("invalid_direct_read"), 0),
            )
        return "found", {"resource": resource_body, "fullUrl": url}, None

    async def _fetch_id_batch_entries(
        self,
        resource_type: str,
        resource_ids: list[str],
        cursor_key: str,
        *,
        should_verify_missing: bool,
    ) -> tuple[list[tuple[dict[str, Any], str]] | None, _FetchOutcome | None]:
        """Fetch an _id batch with direct-GET fallback on anomaly or missing-ID verification."""
        url = excellus.build_id_batch_url(
            resource_type,
            resource_ids,
            count=max(self.page_size, len(resource_ids)),
            api_base=self.profile.api_base,
        )
        outcome = await self._fetch_json(url, cursor_key)
        if outcome.is_deadline:
            return None, outcome
        entries_by_id = (
            _valid_batch_bundle(self.directory, resource_type, resource_ids, outcome.body)
            if outcome.status_code == 200 and outcome.error is None and isinstance(outcome.body, dict)
            else None
        )
        if entries_by_id is None:
            return await self._fallback_direct_reads(resource_type, resource_ids, cursor_key)
        batch_entries = [(entries_by_id[rid], url) for rid in resource_ids if rid in entries_by_id]
        if not should_verify_missing or len(entries_by_id) == len(resource_ids):
            return batch_entries, None
        missing_ids = [rid for rid in resource_ids if rid not in entries_by_id]
        fallback_entries, fallback_err = await self._fallback_direct_reads(resource_type, missing_ids, cursor_key)
        if fallback_err is not None or fallback_entries is None:
            return None, fallback_err
        return [*batch_entries, *fallback_entries], None

    async def _fallback_direct_reads(
        self, resource_type: str, resource_ids: list[str], cursor_key: str
    ) -> tuple[list[tuple[dict[str, Any], str]] | None, _FetchOutcome | None]:
        found_entries: list[tuple[dict[str, Any], str]] = []
        for index, rid in enumerate(resource_ids):
            status_label, entry, failure = await self._fetch_direct_resource(
                resource_type, rid, f"{cursor_key}:direct:{index}"
            )
            if status_label == "failed":
                return None, failure
            if status_label == "found" and entry is not None:
                found_entries.append((entry, entry["fullUrl"]))
        return found_entries, None

    def _parse_entries(self, entry_url_pairs: list[tuple[dict[str, Any], str]]) -> list[dict[str, Any]]:
        source_id = self.request.source_record["source_id"]
        parsed_rows: list[dict[str, Any]] = []
        for entry, page_url in entry_url_pairs:
            raw_res = entry.get("resource")
            if not isinstance(raw_res, dict) or raw_res.get("resourceType") != self.request.resource_type:
                continue
            rid = raw_res.get("id")
            if not isinstance(rid, str) or not rid:
                continue
            if not self.request.retain_rows and (self.request.resource_type, rid) in self.runtime.committed_ids:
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

    async def _write_rows(self, raw_rows: list[dict[str, Any]]) -> list[tuple[str, str]]:
        deduped_rows: list[dict[str, Any]] = []
        seen_ids: set[str] = set()
        committed_keys: list[tuple[str, str]] = []
        for parsed_row in raw_rows:
            rid = parsed_row.get("resource_id")
            if not isinstance(rid, str) or not rid:
                continue
            if rid in seen_ids or (self.request.resource_type, rid) in self.runtime.committed_ids:
                continue
            seen_ids.add(rid)
            deduped_rows.append(parsed_row)
            committed_keys.append((self.request.resource_type, rid))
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
        return committed_keys

    def _record_committed_keys(self, committed_keys: list[tuple[str, str]]) -> None:
        cache = self.runtime.committed_ids
        if len(cache) + len(committed_keys) <= _MAX_COMMITTED_ID_CACHE:
            cache.update(committed_keys)

    async def _commit_batch(
        self,
        batch_rows: list[dict[str, Any]],
        *,
        plan_updater: Any,
        added_pages: int,
        added_rows: int,
        next_url: str | None = None,
    ) -> None:
        checkpoint_next = self.request.checkpoint_start_url if next_url is None else next_url
        cp_started = time.monotonic()
        async with self.checkpoint_lock:
            if self.stop_event.is_set():
                return
            plan_snapshot = copy.deepcopy(self.plan_by_field)
            try:
                async with self.directory.source_checkpoint_transaction(
                    self.directory.db, schema=self.directory._schema()
                ):
                    committed_keys = await self._write_rows(batch_rows)
                    plan_updater()
                    await self._persist_checkpoint(checkpoint_next)
            except BaseException:
                self.stop_event.set()
                self.plan_by_field.clear()
                self.plan_by_field.update(plan_snapshot)
                raise
            self._record_committed_keys(committed_keys)
            self.checkpoint_persist_elapsed_seconds += max(0.0, time.monotonic() - cp_started)
            self.attempt_pages += added_pages
            self.attempt_rows += added_rows
            self._maybe_log_progress()
            self._report_timing()

    def _maybe_log_progress(self) -> None:
        total_pages, total_rows = self._plan_totals()
        if total_rows < self.next_row_log:
            return
        elapsed = max(0.001, time.monotonic() - self.started_at)
        _LOGGER.info(
            "%s %s progress: pages=%d rows=%d written=%d elapsed=%.1fs",
            self.profile.label,
            self.request.resource_type,
            total_pages,
            total_rows,
            self.primary_rows_written,
            elapsed,
        )
        self.next_row_log = ((total_rows // _PROGRESS_LOG_ROW_INTERVAL) + 1) * _PROGRESS_LOG_ROW_INTERVAL

    def _load_saved_plan(self, expected_kind: str) -> dict[str, Any] | None:
        resume = self.request.resume_state
        if resume is None or not isinstance(resume.completeness, dict):
            return None
        saved = resume.completeness.get(self.profile.partition_plan_key)
        if isinstance(saved, dict) and saved.get("kind") == expected_kind:
            return copy.deepcopy(saved)
        return None

    async def _finalize_checkpoint(self) -> None:
        cp_started = time.monotonic()
        async with (
            self.checkpoint_lock,
            self.directory.source_checkpoint_transaction(self.directory.db, schema=self.directory._schema()),
        ):
            await self._persist_checkpoint(None)
        self.checkpoint_persist_elapsed_seconds += max(0.0, time.monotonic() - cp_started)
        self._report_timing()

    async def _fetch_payer_organizations(self) -> None:
        """Read known Excellus and Univera payer Organizations directly by logical ID."""
        payer_entries: list[tuple[dict[str, Any], str]] = []
        for payer_id in self.profile.payer_org_ids:
            status_label, entry, failure = await self._fetch_direct_resource(
                "Organization", payer_id, f"org:payer:{payer_id}"
            )
            if status_label == "failed":
                self._record_failure(failure or _FetchOutcome(None, None, self._error_code("payer_fetch_failed"), 0))
                return
            if status_label == "not_found":
                if payer_id == self.profile.primary_payer_org_id:
                    self._record_failure(_FetchOutcome(404, None, self._error_code("primary_payer_missing"), 0))
                    return
                continue
            assert entry is not None
            payer_entries.append((entry, entry["fullUrl"]))
        payer_rows = self._parse_entries(payer_entries)

        def _mark_payers() -> None:
            self.plan_by_field["payers_done"] = True
            self.plan_by_field["p"] += len(self.profile.payer_org_ids)
            self.plan_by_field["r"] += len(payer_rows)

        await self._commit_batch(
            payer_rows,
            plan_updater=_mark_payers,
            added_pages=len(self.profile.payer_org_ids),
            added_rows=len(payer_rows),
        )

    async def _collect_network_block_window(
        self, block_indices: list[int]
    ) -> tuple[list[tuple[dict[str, Any], str]], list[str]] | None:
        outcomes = await asyncio.gather(*(self._fetch_network_block(block_index) for block_index in block_indices))
        window_entries: list[tuple[dict[str, Any], str]] = []
        window_net_ids: list[str] = []
        for entries_list, failure in outcomes:
            if failure is not None or entries_list is None:
                self._record_failure(failure or _FetchOutcome(None, None, self._error_code("network_block_failed"), 0))
                return None
            for entry, page_url in entries_list:
                window_entries.append((entry, page_url))
                rid = entry["resource"]["id"]
                if excellus.is_network_organization(self.directory, entry["resource"]) or rid.startswith(
                    excellus.NETWORK_ID_PREFIX
                ):
                    window_net_ids.append(rid)
        return window_entries, window_net_ids

    async def _scan_organization_networks(self) -> None:
        """Fetch payer Organizations and discover every live 10-50-XXXX network Organization."""
        total_blocks = math.ceil(excellus.NETWORK_ID_RANGE_END / excellus.NETWORK_BATCH_SIZE)
        saved = self._load_saved_plan("organization_networks")
        is_resumed = saved is not None and int(saved.get("next_block", 0)) > 0
        self.plan_by_field = saved or {
            "kind": "organization_networks",
            "payers_done": False,
            "next_block": 0,
            "total_blocks": total_blocks,
            "p": 0,
            "r": 0,
            "n": 0,
        }
        discovered_nets: set[str] = set()
        if not self.plan_by_field["payers_done"]:
            await self._fetch_payer_organizations()
            if self.stop_event.is_set():
                return
        next_block = int(self.plan_by_field["next_block"])
        while next_block < total_blocks and not self.stop_event.is_set():
            window_end = min(total_blocks, next_block + _WINDOW_BATCHES)
            block_indices = list(range(next_block, window_end))
            collected = await self._collect_network_block_window(block_indices)
            if collected is None:
                return
            window_entries, window_net_ids = collected
            parsed_rows = self._parse_entries(window_entries)
            discovered_nets.update(window_net_ids)

            def _advance_blocks(
                end_idx: int = window_end,
                added_p: int = len(block_indices),
                batch_rows: list[dict[str, Any]] = parsed_rows,
                net_count: int = len(window_net_ids),
            ) -> None:
                self.plan_by_field["next_block"] = end_idx
                self.plan_by_field["p"] += added_p
                self.plan_by_field["r"] += len(batch_rows)
                self.plan_by_field["n"] += net_count

            await self._commit_batch(
                parsed_rows,
                plan_updater=_advance_blocks,
                added_pages=len(block_indices),
                added_rows=len(parsed_rows),
            )
            next_block = window_end
        if self.stop_event.is_set():
            return
        if int(self.plan_by_field["n"]) <= 0:
            await self._reset_cursor_and_fail("next_block", self._error_code("network_discovery_empty"))
            return
        if not is_resumed and discovered_nets:
            self.runtime.discovered_network_ids = sorted(discovered_nets)

    async def _reset_cursor_and_fail(self, cursor_key: str, error_code: str) -> None:
        """Reset an exhausted empty discovery cursor so a retry re-queries upstream."""

        def _reset_cursor() -> None:
            self.plan_by_field[cursor_key] = 0

        await self._commit_batch([], plan_updater=_reset_cursor, added_pages=0, added_rows=0)
        self._record_failure(_FetchOutcome(None, None, error_code, 0))

    async def _fetch_network_block(
        self, block_index: int
    ) -> tuple[list[tuple[dict[str, Any], str]] | None, _FetchOutcome | None]:
        start_num = block_index * excellus.NETWORK_BATCH_SIZE
        end_num = min(excellus.NETWORK_ID_RANGE_END, start_num + excellus.NETWORK_BATCH_SIZE)
        ids = [f"{excellus.NETWORK_ID_PREFIX}{num:04d}" for num in range(start_num, end_num)]
        return await self._fetch_id_batch_entries(
            "Organization",
            ids,
            f"org:netblock:{block_index}",
            should_verify_missing=False,
        )

    async def _load_stored_resource_ids(self, resource_type: str) -> set[str]:
        from process import provider_directory_uhc_scan as uhc_scan

        dataset_id = self.directory._clean_text(self.request.source_record.get("_endpoint_dataset_id"))
        if not dataset_id:
            return set()
        stored_ids: set[str] = set()
        async for stored_row in uhc_scan._stored_rows(self.directory, dataset_id, resource_type):
            rid = stored_row.get("resource_id")
            if isinstance(rid, str) and excellus.is_valid_id(rid):
                stored_ids.add(rid)
        return stored_ids

    async def _load_discovered_network_ids(self) -> list[str]:
        if self.runtime.discovered_network_ids:
            return list(self.runtime.discovered_network_ids)
        stored_org_ids = await self._load_stored_resource_ids("Organization")
        sorted_ids = sorted(rid for rid in stored_org_ids if rid.startswith(excellus.NETWORK_ID_PREFIX))
        if sorted_ids:
            self.runtime.discovered_network_ids = sorted_ids
        return sorted_ids

    def _extract_affiliation_ids(self, bundle_body: dict[str, Any]) -> set[str]:
        extracted_ids: set[str] = set()
        for entry in self.directory._bundle_entries(bundle_body):
            resource = entry.get("resource")
            if isinstance(resource, dict) and resource.get("resourceType") == "OrganizationAffiliation":
                rid = resource.get("id")
                if excellus.is_valid_id(rid):
                    extracted_ids.add(rid)
        return extracted_ids

    async def _discover_network_affiliation_tail(
        self,
        network_id: str,
        next_page: int,
        page_size: int,
        searchmeta: str | None,
        last_next: str | None,
    ) -> tuple[set[str] | None, int, _FetchOutcome | None]:
        found_ids: set[str] = set()
        pages_fetched = 0
        current_next = last_next
        while current_next and pages_fetched < _MAX_TAIL_PAGES and not self.stop_event.is_set():
            tail_url = (
                self._search_url(
                    "OrganizationAffiliation",
                    "network",
                    network_id,
                    page_number=next_page,
                    page_size=page_size,
                    searchmeta=searchmeta,
                )
                if searchmeta
                else self.directory._resolved_fhir_next_url(
                    self.request.source_record, f"{self.profile.api_base}/OrganizationAffiliation", current_next
                )
            )
            page_outcome = await self._fetch_json(tail_url, f"oa:net:{network_id}:tail:{next_page}")
            if _is_failed_bundle_outcome(page_outcome):
                return None, pages_fetched, page_outcome
            assert page_outcome.body is not None
            pages_fetched += 1
            found_ids.update(self._extract_affiliation_ids(page_outcome.body))
            current_next = _extract_next_link(page_outcome.body)
            next_page += 1
        if not self.stop_event.is_set() and current_next is not None:
            return (
                None,
                pages_fetched,
                _FetchOutcome(None, None, self._error_code(f"affiliation_{network_id}_tail_exceeded"), 0),
            )
        return found_ids, pages_fetched, None

    async def _discover_network_affiliation_chunks(
        self,
        network_id: str,
        expected_pages: int,
        page_size: int,
        searchmeta: str,
        next_url: str,
    ) -> tuple[set[str] | None, int, int, str | None, _FetchOutcome | None]:
        found_ids: set[str] = set()
        pages_fetched = 0
        next_page = 2
        last_next: str | None = next_url
        while next_page <= expected_pages and not self.stop_event.is_set():
            chunk_end = min(expected_pages, next_page + _CHUNK_PAGES - 1)
            page_nums = list(range(next_page, chunk_end + 1))
            page_outcomes = await asyncio.gather(
                *(
                    self._fetch_json(
                        self._search_url(
                            "OrganizationAffiliation",
                            "network",
                            network_id,
                            page_number=pg,
                            page_size=page_size,
                            searchmeta=searchmeta,
                        ),
                        f"oa:net:{network_id}:p{pg}",
                    )
                    for pg in page_nums
                )
            )
            for page_outcome in page_outcomes:
                if _is_failed_bundle_outcome(page_outcome):
                    return None, pages_fetched, next_page, last_next, page_outcome
                assert page_outcome.body is not None
                found_ids.update(self._extract_affiliation_ids(page_outcome.body))
                last_next = _extract_next_link(page_outcome.body)
                pages_fetched += 1
            next_page = chunk_end + 1
        return found_ids, pages_fetched, next_page, last_next, None

    async def _discover_network_affiliation_ids(
        self, network_id: str
    ) -> tuple[set[str] | None, int, _FetchOutcome | None]:
        """Collect every OrganizationAffiliation logical ID belonging to one network."""
        first_url = self._search_url("OrganizationAffiliation", "network", network_id)
        first_outcome = await self._fetch_json(first_url, f"oa:net:{network_id}:p1")
        if _is_failed_bundle_outcome(first_outcome):
            return None, 0, first_outcome
        assert first_outcome.body is not None
        found_ids = self._extract_affiliation_ids(first_outcome.body)
        pages_fetched = 1
        next_url = _extract_next_link(first_outcome.body)
        if not next_url:
            return found_ids, pages_fetched, None
        searchmeta, page_size = _extract_searchmeta_and_pagesize(next_url, self.page_size)
        next_page = 2
        last_next: str | None = next_url
        if searchmeta:
            total = first_outcome.body.get("total")
            expected_pages = math.ceil(total / page_size) if isinstance(total, int) and total > 0 else 2
            chunk_ids, chunk_pages, next_page, last_next, chunk_err = await self._discover_network_affiliation_chunks(
                network_id, expected_pages, page_size, searchmeta, next_url
            )
            if chunk_err is not None or chunk_ids is None:
                return None, pages_fetched + chunk_pages, chunk_err
            found_ids.update(chunk_ids)
            pages_fetched += chunk_pages
        tail_ids, tail_pages, tail_err = await self._discover_network_affiliation_tail(
            network_id, next_page, page_size, searchmeta, last_next
        )
        if tail_err is not None or tail_ids is None:
            return None, pages_fetched + tail_pages, tail_err
        found_ids.update(tail_ids)
        return found_ids, pages_fetched + tail_pages, None

    async def _hydrate_affiliation_chunks(
        self,
        new_ids: list[str],
        *,
        cursor_prefix: str,
        hydrated_ids: set[str],
    ) -> None:
        """Hydrate canonical OrganizationAffiliations in bounded chunks to cap memory and preserve progress."""
        batch_size = excellus.AFFILIATION_BATCH_SIZE
        batches = [new_ids[offset : offset + batch_size] for offset in range(0, len(new_ids), batch_size)]
        for win_start in range(0, len(batches), _WINDOW_BATCHES):
            if self.stop_event.is_set():
                return
            window = batches[win_start : win_start + _WINDOW_BATCHES]
            outcomes = await asyncio.gather(
                *(
                    self._fetch_id_batch_entries(
                        "OrganizationAffiliation",
                        batch_ids,
                        f"{cursor_prefix}:{win_start + idx}",
                        should_verify_missing=True,
                    )
                    for idx, batch_ids in enumerate(window)
                )
            )
            chunk_entries: list[tuple[dict[str, Any], str]] = []
            for entries_list, failure in outcomes:
                if failure is not None or entries_list is None:
                    self._record_failure(
                        failure
                        or _FetchOutcome(None, None, self._error_code("OrganizationAffiliation_batch_failed"), 0)
                    )
                    return
                chunk_entries.extend(entries_list)
            parsed_rows = self._parse_entries(chunk_entries)
            chunk_pages = len(window)

            def _record_chunk(added_p: int = chunk_pages, added_r: int = len(parsed_rows)) -> None:
                self.plan_by_field["p"] += added_p
                self.plan_by_field["r"] += added_r

            await self._commit_batch(
                parsed_rows,
                plan_updater=_record_chunk,
                added_pages=chunk_pages,
                added_rows=len(parsed_rows),
            )
            for batch_ids in window:
                hydrated_ids.update(batch_ids)

    async def _process_affiliation_network_window(
        self,
        window_networks: list[str],
        next_net_idx: int,
        window_end: int,
        hydrated_ids: set[str],
    ) -> None:
        discover_outcomes = await asyncio.gather(
            *(self._discover_network_affiliation_ids(nid) for nid in window_networks)
        )
        window_ids: set[str] = set()
        discover_pages = 0
        for ids_found, net_pages, failure in discover_outcomes:
            if failure is not None or ids_found is None:
                self._record_failure(
                    failure or _FetchOutcome(None, None, self._error_code("affiliation_discover_failed"), 0)
                )
                return
            window_ids.update(ids_found)
            discover_pages += net_pages
        new_ids = sorted(window_ids - hydrated_ids)
        if new_ids:
            await self._hydrate_affiliation_chunks(
                new_ids,
                cursor_prefix=f"oa:win:{next_net_idx}",
                hydrated_ids=hydrated_ids,
            )
            if self.stop_event.is_set():
                return

        def _advance_networks() -> None:
            self.plan_by_field["next_net_idx"] = window_end
            self.plan_by_field["p"] += discover_pages

        await self._commit_batch(
            [],
            plan_updater=_advance_networks,
            added_pages=discover_pages,
            added_rows=0,
        )

    async def _scan_organization_affiliations(self) -> None:
        """Discover OrganizationAffiliations per network window and hydrate canonical _id records."""
        network_ids = await self._load_discovered_network_ids()
        if not network_ids:
            self._record_failure(_FetchOutcome(None, None, self._error_code("networks_missing_for_affiliations"), 0))
            return
        saved = self._load_saved_plan("organization_affiliation")
        self.plan_by_field = saved or {
            "kind": "organization_affiliation",
            "next_net_idx": 0,
            "total_networks": len(network_ids),
            "p": 0,
            "r": 0,
        }
        next_net_idx = int(self.plan_by_field.get("next_net_idx", 0))
        hydrated_ids = await self._load_stored_resource_ids("OrganizationAffiliation") if saved is not None else set()
        while next_net_idx < len(network_ids) and not self.stop_event.is_set():
            window_end = min(len(network_ids), next_net_idx + _AFFILIATION_NETWORK_WINDOW)
            await self._process_affiliation_network_window(
                network_ids[next_net_idx:window_end], next_net_idx, window_end, hydrated_ids
            )
            next_net_idx = window_end
        if not self.stop_event.is_set() and int(self.plan_by_field["r"]) <= 0:
            await self._reset_cursor_and_fail("next_net_idx", self._error_code("affiliations_empty"))

    async def _scan_sorted_id_batches(
        self,
        resource_type: str,
        sorted_ids: list[str],
        *,
        batch_size: int,
        cursor_prefix: str,
    ) -> None:
        """Scan sorted logical IDs in checkpointed _id batch windows."""
        last_id = self.plan_by_field.get("last_id")
        remaining_ids = [rid for rid in sorted_ids if last_id is None or rid > last_id]
        batches = [remaining_ids[offset : offset + batch_size] for offset in range(0, len(remaining_ids), batch_size)]
        for win_start in range(0, len(batches), _WINDOW_BATCHES):
            if self.stop_event.is_set():
                return
            window = batches[win_start : win_start + _WINDOW_BATCHES]
            outcomes = await asyncio.gather(
                *(
                    self._fetch_id_batch_entries(
                        resource_type,
                        batch_ids,
                        f"{cursor_prefix}:{win_start + idx}",
                        should_verify_missing=True,
                    )
                    for idx, batch_ids in enumerate(window)
                )
            )
            window_entries: list[tuple[dict[str, Any], str]] = []
            for entries_list, failure in outcomes:
                if failure is not None or entries_list is None:
                    self._record_failure(
                        failure or _FetchOutcome(None, None, self._error_code(f"{resource_type}_batch_failed"), 0)
                    )
                    return
                window_entries.extend(entries_list)
            parsed_rows = self._parse_entries(window_entries)
            window_last_id = window[-1][-1]

            def _advance_id_cursor(
                new_last: str = window_last_id,
                added_p: int = len(window),
                batch_rows: list[dict[str, Any]] = parsed_rows,
            ) -> None:
                self.plan_by_field["last_id"] = new_last
                self.plan_by_field["p"] += added_p
                self.plan_by_field["r"] += len(batch_rows)

            await self._commit_batch(
                parsed_rows,
                plan_updater=_advance_id_cursor,
                added_pages=len(window),
                added_rows=len(parsed_rows),
            )

    async def _scan_practitioner_roles(self) -> None:
        """Fetch PractitionerRoles 1:1 from all stored Practitioner logical IDs."""
        dataset_id = self.directory._clean_text(self.request.source_record.get("_endpoint_dataset_id"))
        if not dataset_id:
            self._record_failure(_FetchOutcome(None, None, self._error_code("dataset_id_required"), 0))
            return
        practitioner_ids = await self._load_stored_resource_ids("Practitioner")
        if not practitioner_ids:
            self._record_failure(_FetchOutcome(None, None, self._error_code("practitioners_missing_for_roles"), 0))
            return
        sorted_ids = sorted(practitioner_ids)
        saved = self._load_saved_plan("id_batch")
        self.plan_by_field = saved or {
            "kind": "id_batch",
            "last_id": None,
            "total_ids": len(sorted_ids),
            "p": 0,
            "r": 0,
        }
        self.plan_by_field["total_ids"] = len(sorted_ids)
        await self._scan_sorted_id_batches(
            "PractitionerRole",
            sorted_ids,
            batch_size=excellus.ROLE_BATCH_SIZE,
            cursor_prefix="pr:batch",
        )

    async def _scan_referenced_locations(self) -> None:
        """Fetch all Locations referenced by stored PractitionerRoles and OrganizationAffiliations."""
        from process import provider_directory_uhc_scan as uhc_scan

        dataset_id = self.directory._clean_text(self.request.source_record.get("_endpoint_dataset_id"))
        if not dataset_id:
            self._record_failure(_FetchOutcome(None, None, self._error_code("dataset_id_required"), 0))
            return
        location_ids: set[str] = set()
        for source_type in ("PractitionerRole", "OrganizationAffiliation"):
            async for stored_row in uhc_scan._stored_rows(self.directory, dataset_id, source_type):
                for ref in stored_row.get("location_refs") or ():
                    key = self.directory._reference_resource_key(ref, "Location")
                    if key and excellus.is_valid_id(key[1]):
                        location_ids.add(key[1])
        if not location_ids:
            self._record_failure(_FetchOutcome(None, None, self._error_code("location_references_missing"), 0))
            return
        sorted_ids = sorted(location_ids)
        saved = self._load_saved_plan("id_batch")
        self.plan_by_field = saved or {
            "kind": "id_batch",
            "last_id": None,
            "total_ids": len(sorted_ids),
            "p": 0,
            "r": 0,
        }
        self.plan_by_field["total_ids"] = len(sorted_ids)
        await self._scan_sorted_id_batches(
            "Location",
            sorted_ids,
            batch_size=excellus.LOCATION_BATCH_SIZE,
            cursor_prefix="loc:batch",
        )

    async def _fetch_letter_first_page(self, part: dict[str, Any], param_name: str) -> None:
        letter = part["id"]
        resource_type = self.request.resource_type
        url = self._search_url(resource_type, param_name, letter)
        outcome = await self._fetch_json(url, f"{resource_type}:{letter}:p1")
        if _is_failed_bundle_outcome(outcome):
            self._record_failure(outcome)
            return
        assert outcome.body is not None
        entries = self.directory._bundle_entries(outcome.body)
        parsed_rows = self._parse_entries([(entry, url) for entry in entries])
        total = outcome.body.get("total")
        next_url = _extract_next_link(outcome.body)
        searchmeta, page_size = _extract_searchmeta_and_pagesize(next_url, self.page_size)
        is_done = next_url is None

        def _apply_p1() -> None:
            part["t"] = total if isinstance(total, int) else None
            part["sm"] = searchmeta
            part["nu"] = None if searchmeta else next_url
            part["ps"] = page_size
            part["np"] = 2
            part["p"] += 1
            part["r"] += len(parsed_rows)
            if is_done:
                part["s"] = "c"

        await self._commit_batch(parsed_rows, plan_updater=_apply_p1, added_pages=1, added_rows=len(parsed_rows))

    async def _fetch_letter_expected_chunks(
        self, part: dict[str, Any], param_name: str, expected_pages: int
    ) -> str | None:
        letter = part["id"]
        resource_type = self.request.resource_type
        page_size = int(part.get("ps") or self.page_size)
        searchmeta = part.get("sm")
        last_next: str | None = "pending"
        while not self.stop_event.is_set() and part["s"] == "a" and int(part["np"]) <= expected_pages:
            start_pg = int(part["np"])
            end_pg = min(expected_pages, start_pg + _CHUNK_PAGES - 1)
            page_nums = list(range(start_pg, end_pg + 1))
            page_urls = [
                self._search_url(
                    resource_type, param_name, letter, page_number=pg, page_size=page_size, searchmeta=searchmeta
                )
                for pg in page_nums
            ]
            outcomes = await asyncio.gather(
                *(
                    self._fetch_json(pg_url, f"{resource_type}:{letter}:p{pg}")
                    for pg, pg_url in zip(page_nums, page_urls, strict=True)
                )
            )
            chunk_entries: list[tuple[dict[str, Any], str]] = []
            for pg_url, pg_out in zip(page_urls, outcomes, strict=True):
                if _is_failed_bundle_outcome(pg_out):
                    self._record_failure(pg_out)
                    return None
                assert pg_out.body is not None
                for entry in self.directory._bundle_entries(pg_out.body):
                    chunk_entries.append((entry, pg_url))
                last_next = _extract_next_link(pg_out.body)
            parsed_rows = self._parse_entries(chunk_entries)
            is_chunk_done = end_pg >= expected_pages and last_next is None

            def _apply_chunk(
                next_pg: int = end_pg + 1,
                count_p: int = len(page_nums),
                is_done: bool = is_chunk_done,
                batch_rows: list[dict[str, Any]] = parsed_rows,
            ) -> None:
                part["np"] = next_pg
                part["p"] += count_p
                part["r"] += len(batch_rows)
                if is_done:
                    part["s"] = "c"

            await self._commit_batch(
                parsed_rows, plan_updater=_apply_chunk, added_pages=len(page_nums), added_rows=len(parsed_rows)
            )
        return last_next

    async def _fetch_letter_tail_pages(self, part: dict[str, Any], param_name: str, last_next: str | None) -> None:
        letter = part["id"]
        resource_type = self.request.resource_type
        page_size = int(part.get("ps") or self.page_size)
        searchmeta = part.get("sm")
        current_next = last_next
        tail_steps = 0
        while (
            not self.stop_event.is_set()
            and part["s"] == "a"
            and current_next is not None
            and tail_steps < _MAX_TAIL_PAGES
        ):
            pg = int(part["np"])
            tail_url = (
                self._search_url(
                    resource_type, param_name, letter, page_number=pg, page_size=page_size, searchmeta=searchmeta
                )
                if searchmeta
                else self.directory._resolved_fhir_next_url(
                    self.request.source_record, f"{self.profile.api_base}/{resource_type}", current_next
                )
            )
            pg_out = await self._fetch_json(tail_url, f"{resource_type}:{letter}:tail:{pg}")
            if _is_failed_bundle_outcome(pg_out):
                self._record_failure(pg_out)
                return
            assert pg_out.body is not None
            entries = self.directory._bundle_entries(pg_out.body)
            parsed_rows = self._parse_entries([(entry, tail_url) for entry in entries])
            current_next = _extract_next_link(pg_out.body)
            is_tail_done = current_next is None

            def _apply_tail(
                next_pg: int = pg + 1,
                is_done: bool = is_tail_done,
                next_link: str | None = current_next,
                batch_rows: list[dict[str, Any]] = parsed_rows,
            ) -> None:
                part["np"] = next_pg
                part["nu"] = None if searchmeta else next_link
                part["p"] += 1
                part["r"] += len(batch_rows)
                if is_done:
                    part["s"] = "c"

            await self._commit_batch(parsed_rows, plan_updater=_apply_tail, added_pages=1, added_rows=len(parsed_rows))
            tail_steps += 1
        if not self.stop_event.is_set() and part["s"] != "c":
            self._record_failure(
                _FetchOutcome(None, None, self._error_code(f"{resource_type}_{letter}_tail_exceeded"), 0)
            )

    async def _run_letter_partition(self, part: dict[str, Any], param_name: str) -> None:
        """Scan one A-Z prefix partition via parallel _searchmeta pages plus tail catch-up."""
        if part["np"] == 1:
            await self._fetch_letter_first_page(part, param_name)
            if self.stop_event.is_set() or part["s"] == "c":
                return
        if not part.get("sm"):
            await self._fetch_letter_tail_pages(part, param_name, part.get("nu"))
            return
        page_size = int(part.get("ps") or self.page_size)
        total = part.get("t")
        expected_pages = math.ceil(total / page_size) if isinstance(total, int) and total > 0 else int(part["np"])
        last_next = await self._fetch_letter_expected_chunks(part, param_name, expected_pages)
        if not self.stop_event.is_set() and part["s"] == "a":
            await self._fetch_letter_tail_pages(part, param_name, last_next)

    def _new_prefix_partition(self, prefix: str) -> dict[str, Any]:
        return {
            "id": prefix,
            "s": "a",
            "t": None,
            "sm": None,
            "nu": None,
            "ps": self.page_size,
            "np": 1,
            "p": 0,
            "r": 0,
        }

    async def _scan_alphabet_prefix(self, param_name: str, *, prefixes: tuple[str, ...] = ALPHABET) -> None:
        """Scan prefix partitions concurrently with per-prefix checkpoints."""
        saved = self._load_saved_plan("alphabet_prefix")
        if saved and saved.get("param") == param_name:
            self.plan_by_field = saved
            existing_ids = {part["id"] for part in self.plan_by_field.get("partitions", [])}
            self.plan_by_field["partitions"].extend(
                self._new_prefix_partition(prefix) for prefix in prefixes if prefix not in existing_ids
            )
        else:
            self.plan_by_field = {
                "kind": "alphabet_prefix",
                "param": param_name,
                "partitions": [self._new_prefix_partition(prefix) for prefix in prefixes],
            }
        queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
        for part in self.plan_by_field["partitions"]:
            if part["s"] == "a":
                queue.put_nowait(part)

        async def _letter_worker() -> None:
            while not self.stop_event.is_set():
                try:
                    part = queue.get_nowait()
                except asyncio.QueueEmpty:
                    return
                await self._run_letter_partition(part, param_name)

        worker_count = max(1, min(_MAX_LETTER_WORKERS, self.runtime.concurrency, queue.qsize() or 1))
        tasks = [asyncio.create_task(_letter_worker()) for _ in range(worker_count)]
        try:
            await asyncio.gather(*tasks)
        except BaseException:
            self.stop_event.set()
            for task in tasks:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            raise
        if (
            not self.stop_event.is_set()
            and self.fatal_error is None
            and not self.is_deadline_reached
            and not all(part["s"] == "c" for part in self.plan_by_field["partitions"])
        ):
            self._record_failure(_FetchOutcome(None, None, self._error_code("alphabet_incomplete"), 0))

    async def execute_scan(self) -> ResourceFetchResult:
        """Dispatch the requested Lifetime Healthcare A6 resource family and finalize its checkpoint."""
        resource_type = self.request.resource_type
        handlers_by_type: dict[str, Any] = {
            "Organization": self._scan_organization_networks,
            "OrganizationAffiliation": self._scan_organization_affiliations,
            "Practitioner": lambda: self._scan_alphabet_prefix("family", prefixes=ALPHABET),
            "PractitionerRole": self._scan_practitioner_roles,
            "Location": self._scan_referenced_locations,
            "InsurancePlan": lambda: self._scan_alphabet_prefix("name", prefixes=(*ALPHABET, *DIGITS)),
        }
        handler = handlers_by_type.get(resource_type)
        if handler is None:
            self._record_failure(
                _FetchOutcome(None, None, self._error_code(f"unsupported_resource_{resource_type}"), 0)
            )
            return self._build_outcome(is_complete=False)
        await handler()
        if not self.stop_event.is_set() and self.fatal_error is None and not self.is_deadline_reached:
            await self._finalize_checkpoint()
            return self._build_outcome(is_complete=True)
        return self._build_outcome(is_complete=False)


async def maybe_fetch_partitioned(
    directory: Any,
    request: ExcellusPartitionRequest,
    *,
    profile: excellus.LifetimeEndpointProfile = excellus.EXCELLUS_PROFILE,
) -> ResourceFetchResult | None:
    """Dispatch eligible Lifetime Healthcare A6 collections to parallel checkpointed acquisition."""
    if not excellus.is_source(directory, request.source_record, profile=profile):
        return None
    if request.resource_type not in excellus.FETCH_ORDER:
        return None
    return await ExcellusPartitionRunner(directory, request, profile=profile).execute_scan()

# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Parallel type-, offset-, and network-partitioned FHIR scanner for Medica."""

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

from process import provider_directory_medica as medica
from process import provider_directory_medica_plan as medica_plan
from process import provider_directory_source_proxy as source_proxy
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
_MAX_ACTIVE_RUNTIMES = 4
_COOLDOWN_DEFERRED_ERROR = "medica_cooldown_deferred"
_MAX_PARTITION_TRANSIENT_RETRIES = 4
_EMPTY_RETRY_FALLBACK_COUNTS = {2: 25, 3: 10, 4: 10}


def _committed_digest(resource_type: str, resource_id: str) -> int:
    raw_bytes = hashlib.blake2b(f"{resource_type}\0{resource_id}".encode(), digest_size=12).digest()
    return int.from_bytes(raw_bytes, "big")


@dataclass
class _SharedCooldownGate:
    """Coordinate shared throttle pauses and single-probe recovery across Medica workers."""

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
    network_ids_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    discovered_network_raw_ids: list[str] | None = None

    def __post_init__(self) -> None:
        self.semaphore = asyncio.Semaphore(self.concurrency)


_RUNTIMES_BY_KEY: dict[tuple[int, str, str], _RunRuntime] = {}


def _run_runtime(request: MedicaPartitionRequest) -> _RunRuntime:
    loop_id = id(asyncio.get_running_loop())
    root_run_id = getattr(request.checkpoint_context, "acquisition_root_run_id", None) or request.run_id or "default"
    key = (loop_id, str(request.source_record.get("source_id") or medica.SOURCE_ID), str(root_run_id))
    runtime = _RUNTIMES_BY_KEY.get(key)
    desired_concurrency = medica.partition_concurrency()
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
    target_source = str(source_id or medica.SOURCE_ID)
    for key in [k for k in _RUNTIMES_BY_KEY if k[1] == target_source and (run_id is None or k[2] == str(run_id))]:
        _RUNTIMES_BY_KEY.pop(key, None)


@dataclass(frozen=True)
class MedicaPartitionRequest:
    """Immutable call parameters for partitioned Medica acquisition."""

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
    """In-memory cursor for one Medica offset, type-offset, or network-offset partition."""

    part: dict[str, Any]
    offset: int
    pages: int
    rows: int
    buffered_by_model: dict[type, list[dict[str, Any]]] = field(default_factory=dict)
    buffered_primary_count: int = 0
    buffered_total_count: int = 0
    added_pages: int = 0
    added_primary_rows: int = 0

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
    prepared_chunks: list[medica_plan.PreparedCompactChunk] | None = None
    committed_digests: list[int] | None = None


@dataclass
class _VerifiedPage:
    primary: list[dict[str, Any]] = field(default_factory=list)
    included: list[dict[str, Any]] = field(default_factory=list)
    resolved_next: str | None = None
    page_url: str = ""
    requested_page_count: int = 1
    is_verified_end: bool = False
    failure: _PageFetchOutcome | None = None


async def _is_stopped_during_sleep(stop_event: asyncio.Event, delay_seconds: float) -> bool:
    if stop_event.is_set():
        return True
    try:
        await asyncio.wait_for(stop_event.wait(), timeout=delay_seconds)
        return True
    except TimeoutError:
        return stop_event.is_set()


class MedicaPartitionRunner:
    """Coordinate parallel Medica workers, false-empty verification, and coalesced commits."""

    def __init__(self, directory: Any, request: MedicaPartitionRequest) -> None:
        self.directory = directory
        self.request = request
        self.runtime = _run_runtime(request)
        self.fast_path = medica_plan.detect_compact_v2_fast_path(directory, request)
        self.started_at = time.monotonic()
        self.page_count_cap = directory._source_resource_page_count(
            request.source_record, request.resource_type, medica.PAGE_COUNT
        )
        self.effective_page_count = min(request.page_count, self.page_count_cap, medica.PAGE_COUNT)
        self.commit_batch_rows = max(1, min(request.row_batch_size or _MAX_COMMIT_BATCH_ROWS, _MAX_COMMIT_BATCH_ROWS))
        self.request_timeout = max(request.timeout, medica.REQUEST_TIMEOUT_SECONDS)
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
        completeness[medica.PARTITION_PLAN_KEY] = self.plan_by_field
        return completeness

    async def _persist_checkpoint(self, next_url: str | None) -> None:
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

    async def _send_once(
        self,
        url: str,
        *,
        cursor_key: str,
    ) -> tuple[int | None, dict[str, Any] | None, str | None, int]:
        cursor_token = source_proxy.PARTITION_CURSOR_KEY.set(cursor_key)
        try:
            async with self.runtime.semaphore:
                return await self.directory._fetch_source_json(
                    self.request.source_record, url, timeout=self.request_timeout
                )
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
            wait_seconds = max(0.0, gate.cooldown_until - time.monotonic())
            if wait_seconds > 0:
                if not self._can_sleep(wait_seconds):
                    return self._deferred_outcome(wait_seconds, 0)
                if await self._is_stopped_during_cooldown(wait_seconds):
                    return _PageFetchOutcome(None, None, "medica_scan_stopped", 0, is_deadline=self.is_deadline_reached)
            generation = gate.throttle_generation
            status, payload, error, elapsed = await self._send_once(url, cursor_key=f"{cursor_key}:probe")
            if status == 200 and not error and isinstance(payload, dict):
                gate.record_success(is_data_page=is_data_page, expected_generation=generation)
                return _PageFetchOutcome(status, payload, None, elapsed)
            return _PageFetchOutcome(status, payload if isinstance(payload, dict) else None, error, elapsed)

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
            await self._check_cancelled()
            if self._is_stopped():
                return _PageFetchOutcome(
                    None, None, "medica_scan_stopped", total_elapsed_ms, is_deadline=self.is_deadline_reached
                )
            if gate.is_recovering:
                probed = await self._probe_cooldown_recovery(url, cursor_key=cursor_key, is_data_page=is_data_page)
                if probed is not None:
                    total_elapsed_ms += probed.elapsed_ms
                    if probed.status_code == 200 and not probed.error and probed.bundle is not None:
                        return _PageFetchOutcome(200, probed.bundle, None, total_elapsed_ms)
                    if probed.is_deadline or probed.error == "medica_scan_stopped":
                        return probed
                    status, response_body, error = probed.status_code, probed.bundle, probed.error
                else:
                    continue
            else:
                status, response_body, error, elapsed = await self._send_once(url, cursor_key=cursor_key)
                total_elapsed_ms += elapsed
                if status == 200 and not error and isinstance(response_body, dict):
                    gate.record_success(is_data_page=is_data_page)
                    return _PageFetchOutcome(200, response_body, None, total_elapsed_ms)
            bundle = response_body if isinstance(response_body, dict) else None
            if status == 403 and not gate.has_prior_success:
                return _PageFetchOutcome(status, bundle, error or "http_403", total_elapsed_ms)
            if not self._is_retryable(status, error) or attempt >= len(_TRANSIENT_COOLDOWN_DELAYS):
                return _PageFetchOutcome(status, bundle, error or f"http_{status}", total_elapsed_ms)
            delay = self._cooldown_delay(attempt, bundle)
            gate.record_throttle(delay)
            if not self._can_sleep(delay):
                return self._deferred_outcome(delay, total_elapsed_ms)
            if await self._is_stopped_during_cooldown(delay):
                return _PageFetchOutcome(
                    None, None, "medica_scan_stopped", total_elapsed_ms, is_deadline=self.is_deadline_reached
                )
        return _PageFetchOutcome(None, None, "medica_transient_exhausted", total_elapsed_ms)

    def _split_bundle_entries(self, bundle: dict[str, Any]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        raw_entries = self.directory._bundle_entries(bundle)
        primary_entries: list[dict[str, Any]] = []
        included_entries: list[dict[str, Any]] = []
        for entry in raw_entries:
            resource = entry.get("resource")
            if not isinstance(resource, dict):
                continue
            resource_type = resource.get("resourceType")
            if resource_type == self.request.resource_type:
                primary_entries.append(entry)
            elif resource_type in medica.RESOURCES:
                included_entries.append(entry)
        return primary_entries, included_entries

    async def _probe_offset_populated(
        self,
        *,
        offset: int,
        network_raw_id: str | None,
        org_type: str | None,
        cursor_prefix: str,
    ) -> tuple[bool, _PageFetchOutcome | None]:
        url = medica.build_partition_url(
            self.request.resource_type,
            offset=offset,
            page_count=1,
            network_raw_id=network_raw_id,
            org_type=org_type,
            include_related=False,
        )
        confirmed_fast_empties = 0
        for attempt in range(3):
            cursor_key = f"{cursor_prefix}:p{offset}" + (f":r{attempt}" if attempt else "")
            outcome = await self._fetch_url(url, cursor_key=cursor_key, is_data_page=True)
            self.source_fetch_elapsed_ms += outcome.elapsed_ms
            if outcome.is_deadline or outcome.status_code != 200 or outcome.error or outcome.bundle is None:
                return False, outcome
            primary, _included = self._split_bundle_entries(outcome.bundle)
            if primary:
                return True, None
            confirmed_fast_empties = confirmed_fast_empties + 1 if outcome.elapsed_ms < _SUSPECT_TIMEOUT_MS else 0
            if confirmed_fast_empties >= 2:
                return False, None
            if attempt < 2 and await _is_stopped_during_sleep(self.stop_event, _FALSE_EMPTY_RETRY_DELAYS[attempt]):
                return False, _PageFetchOutcome(None, None, "medica_scan_stopped", 0)
        return False, _PageFetchOutcome(None, None, "medica_probe_false_empty_exhausted", 0)

    async def _estimate_ceiling(
        self,
        *,
        network_raw_id: str | None,
        org_type: str | None,
        initial_step: int,
        max_ceiling: int,
        cursor_prefix: str,
    ) -> tuple[int | None, _PageFetchOutcome | None]:
        """Fallback exponential + bounded binary probe when Bundle.total is unavailable."""
        populated, failure = await self._probe_offset_populated(
            offset=initial_step, network_raw_id=network_raw_id, org_type=org_type, cursor_prefix=cursor_prefix
        )
        if failure is not None:
            return None, failure
        if not populated:
            return initial_step, None
        low, high = initial_step, initial_step * 2
        while high <= max_ceiling:
            populated, failure = await self._probe_offset_populated(
                offset=high, network_raw_id=network_raw_id, org_type=org_type, cursor_prefix=cursor_prefix
            )
            if failure is not None:
                return None, failure
            if not populated:
                break
            low, high = high, high * 2
        for _ in range(3):
            if high - low <= medica.WINDOW_SIZE:
                break
            mid = ((low + high) // 2 // medica.PAGE_COUNT) * medica.PAGE_COUNT
            if mid <= low:
                break
            populated, failure = await self._probe_offset_populated(
                offset=mid, network_raw_id=network_raw_id, org_type=org_type, cursor_prefix=cursor_prefix
            )
            if failure is not None:
                return None, failure
            if populated:
                low = mid
            else:
                high = mid
        return high, None

    async def _get_network_raw_ids(self) -> tuple[list[str] | None, _PageFetchOutcome | None]:
        async with self.runtime.network_ids_lock:
            if self.runtime.discovered_network_raw_ids is not None:
                return list(self.runtime.discovered_network_raw_ids), None
            _entries, raw_ids, failure = await medica_plan.discover_networks(self)
            if failure is not None or raw_ids is None:
                return None, failure
            self.runtime.discovered_network_raw_ids = list(raw_ids)
            return list(raw_ids), None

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

    async def _write_prepared_chunks(self, chunks: list[medica_plan.PreparedCompactChunk]) -> int:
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
        if medica.PARTITION_PLAN_KEY in completeness:
            validated = medica.validate_partition_plan(
                completeness[medica.PARTITION_PLAN_KEY], self.request.resource_type, self.page_count_cap
            )
            self.plan_by_field = copy.deepcopy(validated)
            if all(part["s"] == "c" for part in self.plan_by_field["partitions"]):
                return self._build_outcome(is_complete=True)
            return None
        seed_rows: list[dict[str, Any]] = []
        if self.request.resource_type == "Organization":
            plan, seed_rows, failure = await medica_plan.initialize_organization_plan(self)
        elif self.request.resource_type == "OrganizationAffiliation":
            plan, failure = await medica_plan.initialize_affiliation_plan(self)
        else:
            plan, failure = await medica_plan.initialize_role_plan(self)
        if failure is not None or plan is None:
            return self._record_plan_failure(failure)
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

    def _record_plan_failure(self, failure: _PageFetchOutcome | None) -> ResourceFetchResult:
        if failure is not None and failure.is_deadline:
            self.is_deadline_reached = True
            self.retry_not_before = failure.retry_not_before
        elif failure is not None:
            self.fatal_error = failure.error or f"http_{failure.status_code}"
            self.fatal_diagnostic_by_field = failure.diagnostic_by_field
            self.retry_not_before = failure.retry_not_before
        else:
            self.fatal_error = "medica_plan_initialization_failed"
        return self._build_outcome(is_complete=False)

    def _is_committed_raw_resource(self, raw_resource: dict[str, Any]) -> bool:
        raw_rt = raw_resource.get("resourceType")
        raw_id = raw_resource.get("id")
        if not isinstance(raw_rt, str) or not isinstance(raw_id, str):
            return False
        return _committed_digest(raw_rt, medica.normalize_id(raw_id)) in self.runtime.committed_ids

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

    async def _write_group_rows(self, group: list[_PendingFlush], *, has_prepared: bool) -> tuple[int, list[int]]:
        if has_prepared:
            all_chunks = [chunk for pending_flush in group for chunk in (pending_flush.prepared_chunks or ())]
            fast_written = await self._write_prepared_chunks(all_chunks) if all_chunks else 0
            digests = [digest for pending_flush in group for digest in (pending_flush.committed_digests or ())]
            return fast_written, digests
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
            "Medica %s progress: partitions=%s/%s rows=%s pages=%s written=%s included=%s rate=%.0f rows/s",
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
        if cursor.buffered_total_count == 0 and cursor.added_pages == 0 and not mark_complete:
            return
        rows_by_model = {model: list(model_rows) for model, model_rows in cursor.buffered_by_model.items()}
        total_row_count = cursor.buffered_total_count
        added_pages = cursor.added_pages
        added_primary_rows = cursor.added_primary_rows
        new_offset = cursor.offset
        new_pages = cursor.pages
        new_rows = cursor.rows
        cursor.clear_buffers()
        prepared_chunks: list[medica_plan.PreparedCompactChunk] | None = None
        committed_digests: list[int] | None = None
        if self.fast_path is not None:
            deduped_by_model, committed_digests = self._dedup_rows_by_model(rows_by_model)
            if deduped_by_model:
                prepared_chunks = await asyncio.to_thread(
                    medica_plan.prepare_compact_v2_chunks, self.directory, self.fast_path, deduped_by_model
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
        url = medica.build_partition_url(
            self.request.resource_type,
            offset=cursor.offset,
            page_count=desired_count,
            network_raw_id=part.get("n"),
            org_type=part.get("t"),
            include_related=True,
        )
        return url, desired_count

    async def _fetch_verified_page(self, cursor: _PartitionCursor) -> _VerifiedPage:
        """Fetch one page and verify empty HTTP 200 responses against silent gateway timeouts."""
        part = cursor.part
        is_bounded_window = part["en"] is not None and cursor.offset < part["en"]
        confirmed_fast_empties = 0
        for empty_retry in range(len(_FALSE_EMPTY_RETRY_DELAYS) + 1):
            fallback_count = _EMPTY_RETRY_FALLBACK_COUNTS.get(empty_retry)
            page_url, requested_count = self._build_current_url(cursor, page_count_override=fallback_count)
            cursor_key = f"{self.request.resource_type}:{part['id']}" + (f":e{empty_retry}" if empty_retry else "")
            outcome = await self._fetch_url(page_url, cursor_key=cursor_key, is_data_page=True)
            self.source_fetch_elapsed_ms += outcome.elapsed_ms
            if outcome.is_deadline or outcome.status_code != 200 or outcome.error or outcome.bundle is None:
                return _VerifiedPage(page_url=page_url, requested_page_count=requested_count, failure=outcome)
            primary, included = self._split_bundle_entries(outcome.bundle)
            try:
                resolved_next = medica.next_link(self.directory, self.request.source_record, page_url, outcome.bundle)
            except ValueError as exc:
                err = _PageFetchOutcome(None, None, str(exc), 0)
                return _VerifiedPage(page_url=page_url, requested_page_count=requested_count, failure=err)
            if primary:
                return _VerifiedPage(primary, included, resolved_next, page_url, requested_count)
            confirmed_fast_empties = confirmed_fast_empties + 1 if outcome.elapsed_ms < _SUSPECT_TIMEOUT_MS else 0
            if confirmed_fast_empties >= (3 if is_bounded_window else 2):
                return _VerifiedPage(page_url=page_url, requested_page_count=requested_count, is_verified_end=True)
            if empty_retry >= len(_FALSE_EMPTY_RETRY_DELAYS):
                break
            _LOGGER.info(
                "Medica empty HTTP 200 retry: resource=%s part=%s offset=%s ms=%s attempt=%s/%s",
                self.request.resource_type,
                part["id"],
                cursor.offset,
                outcome.elapsed_ms,
                empty_retry + 1,
                len(_FALSE_EMPTY_RETRY_DELAYS),
            )
            if await _is_stopped_during_sleep(self.stop_event, _FALSE_EMPTY_RETRY_DELAYS[empty_retry]):
                err = _PageFetchOutcome(None, None, "medica_scan_stopped", 0, is_deadline=self.is_deadline_reached)
                return _VerifiedPage(page_url=page_url, requested_page_count=requested_count, failure=err)
        return _VerifiedPage(failure=_PageFetchOutcome(None, None, "medica_false_empty_exhausted", 0))

    def _is_retryable_partition_failure(self, failure: _PageFetchOutcome) -> bool:
        return failure.error in {"medica_false_empty_exhausted", "medica_transient_exhausted"} or self._is_retryable(
            failure.status_code, failure.error
        )

    async def _handle_partition_failure(self, cursor: _PartitionCursor, failure: _PageFetchOutcome) -> None:
        await self._flush_cursor(cursor, mark_complete=False)
        if failure.is_deadline or failure.error == _COOLDOWN_DEFERRED_ERROR:
            self.is_deadline_reached = True
            self.retry_not_before = failure.retry_not_before
            self.stop_event.set()
            return
        if failure.error == "medica_scan_stopped":
            return
        part_id = str(cursor.part["id"])
        retries_used = self.transient_retries_by_part.get(part_id, 0)
        if self._is_retryable_partition_failure(failure) and retries_used < _MAX_PARTITION_TRANSIENT_RETRIES:
            self.transient_retries_by_part[part_id] = retries_used + 1
            await self.active_queue.put(cursor.part)
            return
        self.fatal_error = failure.error or f"http_{failure.status_code}"
        self.fatal_diagnostic_by_field = failure.diagnostic_by_field
        self.retry_not_before = failure.retry_not_before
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
                return
            primary_count = self._parse_and_buffer(cursor, verified.primary, verified.included, verified.page_url)
            cursor.offset += len(verified.primary)
            cursor.pages += 1
            cursor.rows += primary_count
            cursor.added_pages += 1
            cursor.added_primary_rows += primary_count
            is_window_done = part["en"] is not None and cursor.offset >= part["en"]
            is_short_tail = verified.resolved_next is None and len(verified.primary) < verified.requested_page_count
            if is_window_done or is_short_tail:
                await self._flush_cursor(cursor, mark_complete=True)
                return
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

    async def fetch_partitioned_rows(self) -> ResourceFetchResult:
        """Initialize or resume the Medica partition plan and drive parallel workers."""
        early_result = await self._prepare_plan()
        if early_result is not None:
            return early_result
        partitions = self.plan_by_field["partitions"]
        self.total_partitions = len(partitions)
        self.completed_partitions = sum(1 for part in partitions if part["s"] == "c")
        for part in partitions:
            if part["s"] == "a":
                self.active_queue.put_nowait(part)
        worker_count = max(1, min(medica.partition_concurrency(), self.active_queue.qsize() or 1))
        workers = [asyncio.create_task(self._worker_loop()) for _ in range(worker_count)]
        try:
            await asyncio.gather(*workers)
        except BaseException:
            self.stop_event.set()
            for worker in workers:
                worker.cancel()
            await asyncio.gather(*workers, return_exceptions=True)
            raise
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
    """Handle Medica partitioned collections; return None for standard REST collections."""
    source_record = request_fields["source_record"]
    resource_type = request_fields["resource_type"]
    if not medica.is_source(directory, source_record) or resource_type not in medica.PARTITIONED_RESOURCES:
        return None
    request = MedicaPartitionRequest(**request_fields)
    return await MedicaPartitionRunner(directory, request).fetch_partitioned_rows()

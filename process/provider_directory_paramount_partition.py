# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Parallel bidirectional _id-sorted FHIR partition scanner for Paramount Health Care."""

from __future__ import annotations

import asyncio
import contextlib
import copy
import datetime
import functools
import hashlib
import logging
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import quote

from process import provider_directory_paramount as paramount
from process import provider_directory_source_proxy as source_proxy
from process.provider_directory_fetch_types import ResourceFetchResult

_LOGGER = logging.getLogger(__name__)
_TRANSIENT_COOLDOWN_DELAYS = (3.0, 8.0, 20.0, 45.0, 90.0)
_MAX_COMMIT_BATCH_ROWS = 4096
_WORKER_FLUSH_THRESHOLD_ROWS = 4000
_COMPACT_V2_CHUNK_ROWS = 4096
_MAX_COMMITTED_ID_CACHE = 10_000_000
_PROGRESS_LOG_PARTITION_INTERVAL = 5
_PROGRESS_LOG_ROW_INTERVAL = 50_000
_MAX_ACTIVE_RUNTIMES = 4
_COOLDOWN_DEFERRED_ERROR = "paramount_cooldown_deferred"
_MAX_PARTITION_TRANSIENT_RETRIES = 4
_MAX_MIDPOINT_BRIDGE_ROUNDS = 20


def _committed_digest(resource_type: str, resource_id: str) -> int:
    raw_bytes = hashlib.blake2b(f"{resource_type}\0{resource_id}".encode(), digest_size=12).digest()
    return int.from_bytes(raw_bytes, "big")


@dataclass(frozen=True)
class CompactV2FastPath:
    """Validated parameters enabling off-lock compact-v2 and proof-shard pre-preparation."""

    source_id: str
    dataset_id: str
    endpoint_id: str
    acquisition_root_run_id: str
    source_ids: tuple[str, ...]
    resource_hash_contract: str
    semantic_projection_as_of: str | None
    partial_progress: Any
    group_key: Any


@dataclass(frozen=True)
class PreparedCompactChunk:
    """One pre-prepared compact-v2 batch and its content-addressed proof shard."""

    model: type
    rows: list[dict[str, Any]]
    prepared_v2: Any
    built_proof: tuple[dict[str, Any], bytes]


@dataclass
class _SharedCooldownGate:
    """Coordinate shared throttle pauses and single-probe recovery across Paramount workers."""

    is_recovering: bool = False
    cooldown_until: float = 0.0
    throttle_generation: int = 0
    probe_lock: asyncio.Lock = field(default_factory=asyncio.Lock)

    def record_success(self, *, expected_generation: int | None = None) -> None:
        """Clear throttle recovery unless a newer throttle fired while probing."""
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
    """Run-scoped concurrency semaphores, commit lock, cooldown gate, and digest dedup set."""

    concurrency: int
    semaphore: asyncio.Semaphore = field(init=False)
    deep_semaphore: asyncio.Semaphore = field(init=False)
    checkpoint_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    cooldown_gate: _SharedCooldownGate = field(default_factory=_SharedCooldownGate)
    committed_ids: set[int] = field(default_factory=set)

    def __post_init__(self) -> None:
        self.semaphore = asyncio.Semaphore(self.concurrency)
        self.deep_semaphore = asyncio.Semaphore(min(self.concurrency, paramount.DEEP_PAGE_CONCURRENCY))


_RUNTIMES_BY_KEY: dict[tuple[int, str, str], _RunRuntime] = {}


def _run_runtime(request: ParamountPartitionRequest) -> _RunRuntime:
    loop_id = id(asyncio.get_running_loop())
    root_run_id = getattr(request.checkpoint_context, "acquisition_root_run_id", None) or request.run_id or "default"
    key = (loop_id, str(request.source_record.get("source_id") or paramount.SOURCE_ID), str(root_run_id))
    runtime = _RUNTIMES_BY_KEY.get(key)
    desired_concurrency = paramount.partition_concurrency()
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
    """Drop committed-ID dedup memory for one completed Paramount run."""
    target_source = str(source_id or paramount.SOURCE_ID)
    for key in [k for k in _RUNTIMES_BY_KEY if k[1] == target_source and (run_id is None or k[2] == str(run_id))]:
        _RUNTIMES_BY_KEY.pop(key, None)


@dataclass(frozen=True)
class ParamountPartitionRequest:
    """Immutable call parameters for partitioned Paramount acquisition."""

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
    """In-memory cursor for one Paramount sorted page window."""

    part: dict[str, Any]
    current_page: int
    pages: int
    rows: int
    buffered_rows: list[dict[str, Any]] = field(default_factory=list)
    added_pages: int = 0
    added_rows: int = 0
    asc_max_id: str | None = None
    desc_min_id: str | None = None
    is_slice_exhausted: bool = False

    @classmethod
    def from_part(cls, part: dict[str, Any]) -> _PartitionCursor:
        """Create an in-memory cursor from a persisted partition entry."""
        return cls(
            part=part,
            current_page=int(part["cp"]),
            pages=int(part["p"]),
            rows=int(part["r"]),
        )

    def clear_buffers(self) -> None:
        """Reset buffered row and delta counters after queueing a flush."""
        self.buffered_rows = []
        self.added_pages = 0
        self.added_rows = 0


@dataclass
class _PendingFlush:
    """One partition flush waiting to join a coalesced checkpoint transaction."""

    part: dict[str, Any]
    new_page: int
    new_pages: int
    new_rows: int
    added_pages: int
    added_rows: int
    mark_complete: bool
    asc_max_id: str | None
    desc_min_id: str | None
    is_slice_exhausted: bool
    parsed_rows: list[dict[str, Any]]
    total_row_count: int
    outcome_future: asyncio.Future[None]
    prepared_chunks: list[PreparedCompactChunk] | None = None
    committed_digests: list[int] | None = None


def detect_compact_v2_fast_path(directory: Any, request: ParamountPartitionRequest) -> CompactV2FastPath | None:
    """Enable off-lock compact-v2 pre-preparation only on live deferred source-storage runs."""
    handler = request.row_batch_handler
    if (
        request.retain_rows
        or handler is None
        or not directory.is_source_storage_required()
        or not isinstance(handler, functools.partial)
        or getattr(handler.func, "__name__", None) != "persist_batch"
    ):
        return None
    scan_runner = getattr(handler.func, "__self__", None)
    options = getattr(scan_runner, "options", None)
    if (
        scan_runner is None
        or options is None
        or not getattr(options, "deferred_materialization", False)
        or getattr(options, "stale_cleanup", True)
        or getattr(options, "linked_resource_limit", 0) > 0
        or getattr(options, "scan_role_reverse_lookup_planned", False)
        or not callable(getattr(scan_runner, "partial_progress", None))
    ):
        return None
    dataset_scope = directory._endpoint_dataset_write_scope(request.source_record)
    checkpoint_ctx = request.checkpoint_context
    if (
        dataset_scope is None
        or not dataset_scope.dataset_id
        or not dataset_scope.resource_hash_contract
        or checkpoint_ctx is None
        or getattr(checkpoint_ctx, "dataset_id", None) != dataset_scope.dataset_id
        or not getattr(checkpoint_ctx, "endpoint_id", None)
        or not getattr(checkpoint_ctx, "acquisition_root_run_id", None)
        or not getattr(checkpoint_ctx, "source_ids", None)
    ):
        return None
    return CompactV2FastPath(
        source_id=str(request.source_record["source_id"]),
        dataset_id=str(dataset_scope.dataset_id),
        endpoint_id=str(checkpoint_ctx.endpoint_id),
        acquisition_root_run_id=str(checkpoint_ctx.acquisition_root_run_id),
        source_ids=tuple(checkpoint_ctx.source_ids),
        resource_hash_contract=str(dataset_scope.resource_hash_contract),
        semantic_projection_as_of=dataset_scope.semantic_projection_as_of,
        partial_progress=scan_runner.partial_progress,
        group_key=scan_runner.group_key,
    )


def prepare_compact_v2_chunks(
    directory: Any,
    fast_path: CompactV2FastPath,
    model: type,
    deduped_rows: list[dict[str, Any]],
) -> list[PreparedCompactChunk]:
    """Build single-family compact-v2 segments and proof shards off the event loop and write lock."""
    from process.provider_directory_compact_v2 import prepare_v2_batch_rows
    from process.provider_directory_proof_store import build_dataset_proof_shard

    if not deduped_rows:
        return []
    source_ids_list = list(fast_path.source_ids)
    compat_rows = directory._rows_for_compatibility_source(deduped_rows, fast_path.source_id)
    compat_rows = directory._resource_rows_with_location_contacts(model, compat_rows)
    retained_rows = directory._endpoint_dataset_resource_rows(
        model,
        compat_rows,
        dataset_id=fast_path.dataset_id,
        resource_hash_contract=fast_path.resource_hash_contract,
    )
    retained_rows = directory.merged_role_rows(retained_rows, compat_rows, fast_path.resource_hash_contract)
    if not retained_rows:
        return []
    directory._assert_practitioner_semantic_projection_as_of(
        model,
        compat_rows,
        fast_path.resource_hash_contract,
        fast_path.semantic_projection_as_of,
    )
    chunks: list[PreparedCompactChunk] = []
    for offset in range(0, len(retained_rows), _COMPACT_V2_CHUNK_ROWS):
        slice_rows = retained_rows[offset : offset + _COMPACT_V2_CHUNK_ROWS]
        built_proof = build_dataset_proof_shard(
            slice_rows,
            dataset_id=fast_path.dataset_id,
            endpoint_id=fast_path.endpoint_id,
            acquisition_root_run_id=fast_path.acquisition_root_run_id,
            source_ids=source_ids_list,
            resource_hash_contract=fast_path.resource_hash_contract,
        )
        prepared_v2 = prepare_v2_batch_rows(fast_path.dataset_id, slice_rows)
        chunks.append(
            PreparedCompactChunk(model=model, rows=slice_rows, prepared_v2=prepared_v2, built_proof=built_proof)
        )
    return chunks


async def _is_stopped_during_sleep(stop_event: asyncio.Event, seconds: float) -> bool:
    if seconds <= 0:
        return stop_event.is_set()
    try:
        await asyncio.wait_for(stop_event.wait(), timeout=seconds)
        return True
    except TimeoutError:
        return False


def _retry_not_before_iso(delay_seconds: float) -> str:
    resume_at = datetime.datetime.now(datetime.UTC) + datetime.timedelta(seconds=max(1.0, delay_seconds))
    return resume_at.isoformat()


def _effective_partition_page_count(requested_page_count: int) -> int:
    if requested_page_count >= paramount.PAGE_COUNT:
        return paramount.PARTITION_PAGE_COUNT
    return max(1, int(requested_page_count))


class ParamountPartitionRunner:
    """Coordinate census planning, parallel bidirectional sorted page scans, and checkpoints."""

    def __init__(self, directory: Any, request: ParamountPartitionRequest) -> None:
        self.directory = directory
        self.request = request
        self.runtime = _run_runtime(request)
        self.checkpoint_lock = self.runtime.checkpoint_lock
        self.fast_path = detect_compact_v2_fast_path(directory, request)
        self.commit_batch_rows = max(1000, min(_MAX_COMMIT_BATCH_ROWS, int(request.row_batch_size or 4096)))
        self.effective_page_count = _effective_partition_page_count(request.page_count)
        self.page_count_cap = max(paramount.PARTITION_PAGE_COUNT, self.effective_page_count)
        self.stop_event = asyncio.Event()
        self.active_queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
        self.pending_flushes: deque[_PendingFlush] = deque()
        self.plan_by_field: dict[str, Any] = {}
        self.retained_rows: list[dict[str, Any]] = []
        self.rows_written = 0
        self.attempt_pages = 0
        self.attempt_rows = 0
        self.source_fetch_elapsed_ms = 0
        self.stream_write_elapsed_seconds = 0.0
        self.checkpoint_persist_elapsed_seconds = 0.0
        self.started_at = time.monotonic()
        self.next_row_log = _PROGRESS_LOG_ROW_INTERVAL
        self.total_partitions = 0
        self.completed_partitions = 0
        self.fatal_error: str | None = None
        self.fatal_diagnostic_by_field: dict[str, Any] | None = None
        self.retry_not_before: str | None = None
        self.is_deadline_reached = False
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
        existing = dict(resume.completeness) if resume and resume.completeness else {}
        existing[paramount.PARTITION_PLAN_KEY] = copy.deepcopy(self.plan_by_field)
        return existing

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
                "partitions_completed": self.completed_partitions,
                "partitions_total": self.total_partitions,
                "source_fetch_elapsed_ms": self.source_fetch_elapsed_ms,
                "stream_write_elapsed_seconds": self.stream_write_elapsed_seconds,
                "checkpoint_persist_elapsed_seconds": self.checkpoint_persist_elapsed_seconds,
                "elapsed_seconds": max(0.0, time.monotonic() - self.started_at),
            }
        )

    def _remaining_request_timeout(self) -> int | None:
        base_timeout = max(1, int(self.request.timeout or paramount.REQUEST_TIMEOUT_SECONDS))
        if self.request.deadline_at is None:
            return base_timeout
        remaining = int(self.request.deadline_at - time.monotonic())
        return None if remaining <= 0 else max(1, min(base_timeout, remaining))

    def _can_sleep(self, delay_seconds: float) -> bool:
        if self.request.deadline_at is None:
            return True
        return time.monotonic() + delay_seconds + 1.0 < self.request.deadline_at

    def _deferred_outcome(self, delay_seconds: float, elapsed_ms: int) -> _PageFetchOutcome:
        return _PageFetchOutcome(
            None,
            None,
            _COOLDOWN_DEFERRED_ERROR,
            elapsed_ms,
            is_deadline=True,
            retry_not_before=_retry_not_before_iso(delay_seconds),
        )

    def _is_retryable(self, status_code: int | None, error: str | None) -> bool:
        if status_code in {429, 500, 502, 503, 504}:
            return True
        if status_code is not None:
            return False
        lowered = (error or "").lower()
        return any(
            marker in lowered
            for marker in ("timeout", "timed out", "connect", "reset", "closed", "client", "eof", "server")
        )

    def _terminal_outcome(self, url: str, status: int | None, error: str | None, elapsed_ms: int) -> _PageFetchOutcome:
        diagnostic_by_field = self.directory._terminal_source_fetch_diagnostic(self.request.source_record, url) or {
            "status_code": status,
            "error": error,
        }
        return _PageFetchOutcome(
            status, None, error or f"http_{status}", elapsed_ms, diagnostic_by_field=diagnostic_by_field
        )

    async def _send_once(
        self,
        url: str,
        *,
        cursor_key: str,
        is_deep_page: bool = False,
    ) -> tuple[int | None, dict[str, Any] | None, str | None, int]:
        timeout = self._remaining_request_timeout()
        if timeout is None:
            return None, None, "deadline_reached", 0
        deep_ctx = self.runtime.deep_semaphore if is_deep_page else contextlib.nullcontext()
        async with deep_ctx, self.runtime.semaphore:
            if self._is_stopped():
                return None, None, "paramount_scan_stopped", 0
            cursor_token = source_proxy.PARTITION_CURSOR_KEY.set(cursor_key)
            try:
                return await self.directory._fetch_source_json(self.request.source_record, url, timeout=timeout)
            finally:
                source_proxy.PARTITION_CURSOR_KEY.reset(cursor_token)

    async def _probe_after_cooldown(self, url: str, *, cursor_key: str, is_deep_page: bool) -> _PageFetchOutcome | None:
        gate = self.runtime.cooldown_gate
        async with gate.probe_lock:
            if not gate.is_recovering:
                return None
            wait_seconds = max(0.0, gate.cooldown_until - time.monotonic())
            if wait_seconds > 0:
                if not self._can_sleep(wait_seconds):
                    return self._deferred_outcome(wait_seconds, 0)
                if await self._is_stopped_during_cooldown(wait_seconds):
                    return _PageFetchOutcome(
                        None, None, "paramount_scan_stopped", 0, is_deadline=self.is_deadline_reached
                    )
            generation = gate.throttle_generation
            status, body, error, elapsed = await self._send_once(
                url, cursor_key=f"{cursor_key}:probe", is_deep_page=is_deep_page
            )
            if status == 200 and not error and isinstance(body, dict):
                gate.record_success(expected_generation=generation)
                return _PageFetchOutcome(status, body, None, elapsed)
            if self._is_retryable(status, error):
                next_delay = _TRANSIENT_COOLDOWN_DELAYS[min(generation, len(_TRANSIENT_COOLDOWN_DELAYS) - 1)]
                gate.record_throttle(next_delay)
                return None
            gate.record_success(expected_generation=generation)
            return self._terminal_outcome(url, status, error, elapsed)

    async def _fetch_url(self, url: str, *, cursor_key: str, is_deep_page: bool = False) -> _PageFetchOutcome:
        gate = self.runtime.cooldown_gate
        total_elapsed_ms = 0
        for attempt in range(len(_TRANSIENT_COOLDOWN_DELAYS) + 1):
            await self._check_cancelled()
            if self._is_stopped():
                return _PageFetchOutcome(
                    None, None, "paramount_scan_stopped", total_elapsed_ms, is_deadline=self.is_deadline_reached
                )
            if gate.is_recovering:
                probed = await self._probe_after_cooldown(url, cursor_key=cursor_key, is_deep_page=is_deep_page)
                if probed is not None:
                    total_elapsed_ms += probed.elapsed_ms
                    return _PageFetchOutcome(
                        probed.status_code,
                        probed.bundle,
                        probed.error,
                        total_elapsed_ms,
                        is_deadline=probed.is_deadline,
                        retry_not_before=probed.retry_not_before,
                        diagnostic_by_field=probed.diagnostic_by_field,
                    )
                if gate.is_recovering:
                    # The probe failed retryably and set a new cooldown: wait it out instead of sending now.
                    continue
            generation = gate.throttle_generation
            status, body, error, elapsed = await self._send_once(url, cursor_key=cursor_key, is_deep_page=is_deep_page)
            total_elapsed_ms += elapsed
            if error == "deadline_reached" or self._is_deadline_exceeded():
                self.is_deadline_reached = True
                self.stop_event.set()
                return _PageFetchOutcome(None, None, "deadline_reached", total_elapsed_ms, is_deadline=True)
            if status == 200 and not error and isinstance(body, dict):
                gate.record_success(expected_generation=generation)
                return _PageFetchOutcome(status, body, None, total_elapsed_ms)
            if not self._is_retryable(status, error):
                return self._terminal_outcome(url, status, error, total_elapsed_ms)
            if attempt >= len(_TRANSIENT_COOLDOWN_DELAYS):
                break
            delay = _TRANSIENT_COOLDOWN_DELAYS[attempt]
            gate.record_throttle(delay)
            if not self._can_sleep(delay):
                return self._deferred_outcome(delay, total_elapsed_ms)
            if await self._is_stopped_during_cooldown(delay):
                return _PageFetchOutcome(
                    None, None, "paramount_scan_stopped", total_elapsed_ms, is_deadline=self.is_deadline_reached
                )
        return _PageFetchOutcome(None, None, "paramount_transient_exhausted", total_elapsed_ms)

    async def _fetch_census_bundle(
        self, query: str, label: str
    ) -> tuple[dict[str, Any] | None, _PageFetchOutcome | None]:
        resource_type = self.request.resource_type
        url = f"{paramount.API_BASE}/{resource_type}?{query}"
        outcome = await self._fetch_url(url, cursor_key=f"census:{resource_type}:{label}")
        self.source_fetch_elapsed_ms += outcome.elapsed_ms
        if outcome.is_deadline or outcome.status_code != 200 or outcome.error or outcome.bundle is None:
            return None, outcome
        return outcome.bundle, None

    async def _fetch_count(self, query: str, label: str) -> tuple[int | None, _PageFetchOutcome | None]:
        bundle, failure = await self._fetch_census_bundle(query, label)
        if bundle is None:
            return None, failure
        raw_total = bundle.get("total")
        if type(raw_total) is int and raw_total >= 0:
            return raw_total, None
        return None, _PageFetchOutcome(200, None, "paramount_census_total_missing", 0)

    async def _fetch_total(self, active_filter: str | None = None) -> tuple[int | None, _PageFetchOutcome | None]:
        if active_filter == "missing":
            query = "active:missing=true&_count=1"
        elif active_filter in {"true", "false"}:
            query = f"active={active_filter}&_count=1"
        else:
            query = "_count=1"
        return await self._fetch_count(query, active_filter or "all")

    async def _fetch_source_watermark(self) -> tuple[str | None, _PageFetchOutcome | None]:
        """Read the server's newest meta.lastUpdated; any later change means the offset scan saw a moving set."""
        bundle, failure = await self._fetch_census_bundle("_sort=-_lastUpdated&_count=1", "watermark")
        if bundle is None:
            return None, failure
        entries = self.directory._bundle_entries(bundle)
        if not entries:
            return None, None
        last_updated = ((entries[0].get("resource") or {}).get("meta") or {}).get("lastUpdated")
        if not isinstance(last_updated, str) or not last_updated:
            return None, _PageFetchOutcome(200, None, "paramount_source_watermark_missing", 0)
        return last_updated, None

    async def _initialize_plan(self) -> tuple[dict[str, Any] | None, _PageFetchOutcome | None]:
        resource_type = self.request.resource_type
        page_count = self.effective_page_count
        total_count, failure = await self._fetch_total()
        if failure is not None or total_count is None:
            return None, failure
        source_watermark, watermark_failure = await self._fetch_source_watermark()
        if watermark_failure is not None:
            return None, watermark_failure
        slice_specs: list[tuple[str, str | None, int]] = []
        if resource_type == "PractitionerRole" and total_count > page_count * paramount.BIDIRECTIONAL_MIN_PAGES:
            inactive_total, inactive_failure = await self._fetch_total("false")
            if inactive_failure is not None or inactive_total is None:
                return None, inactive_failure
            missing_total, missing_failure = await self._fetch_total("missing")
            if missing_failure is not None or missing_total is None:
                return None, missing_failure
            active_total = max(0, total_count - inactive_total - missing_total)
            if inactive_total > 0:
                slice_specs.append(("active_false", "false", inactive_total))
            if active_total > 0:
                slice_specs.append(("active_true", "true", active_total))
            if missing_total > 0:
                slice_specs.append(("active_missing", "missing", missing_total))
        if not slice_specs:
            slice_specs.append(("all", None, total_count))
        all_partitions: list[dict[str, Any]] = []
        slices_by_key: dict[str, dict[str, Any]] = {}
        for slice_key, active_filter, expected_total in slice_specs:
            parts, slice_meta = paramount.build_slice_partitions(
                slice_key=slice_key,
                active_filter=active_filter,
                expected_total=expected_total,
                page_count=page_count,
            )
            all_partitions.extend(parts)
            slices_by_key[slice_key] = slice_meta
        plan_by_field = {
            "version": 1,
            "resource_type": resource_type,
            "page_count": page_count,
            "census_total": total_count,
            "source_watermark": source_watermark,
            "bridge_rounds": 0,
            "slices": slices_by_key,
            "partitions": all_partitions,
        }
        return plan_by_field, None

    async def _prepare_plan(self) -> ResourceFetchResult | None:
        resume = self.request.resume_state
        completeness = dict(resume.completeness) if resume and resume.completeness else {}
        if paramount.PARTITION_PLAN_KEY in completeness:
            validated = paramount.validate_partition_plan(
                completeness[paramount.PARTITION_PLAN_KEY], self.request.resource_type, self.page_count_cap
            )
            self.plan_by_field = copy.deepcopy(validated)
            return None
        plan, failure = await self._initialize_plan()
        if failure is not None or plan is None:
            return self._record_plan_failure(failure)
        self.plan_by_field = plan
        cp_started = time.monotonic()
        async with (
            self.checkpoint_lock,
            self.directory.source_checkpoint_transaction(self.directory.db, schema=self.directory._schema()),
        ):
            await self._persist_checkpoint(self.request.checkpoint_start_url)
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
            self.fatal_error = "paramount_plan_initialization_failed"
        return self._build_outcome(is_complete=False)

    async def _is_census_unchanged(self) -> bool:
        """Fail closed unless counts and the server change watermark prove the scanned set did not move.

        Pages are _id-sorted offsets: a deletion changes a count, and an insert or update (including an
        active flip between PractitionerRole slices) shows a meta.lastUpdated after the planned watermark.
        """
        checks: list[tuple[str, str | None, int]] = [("total", None, int(self.plan_by_field["census_total"]))]
        if set(self.plan_by_field["slices"]) != {"all"}:
            checks.extend(
                (slice_key, slice_meta["active_filter"], int(slice_meta["expected_total"]))
                for slice_key, slice_meta in self.plan_by_field["slices"].items()
            )
        for check_key, active_filter, planned_total in checks:
            current_total, failure = await self._fetch_total(active_filter)
            if failure is not None or current_total is None:
                self._record_plan_failure(failure)
                return False
            if current_total != planned_total:
                await self._discard_moved_plan(
                    {"check": check_key, "planned_total": planned_total, "current_total": current_total}
                )
                return False
        watermark = self.plan_by_field.get("source_watermark")
        if watermark is None:
            if self.plan_by_field["census_total"] > 0:
                await self._discard_moved_plan({"check": "watermark", "planned_watermark": None})
                return False
            return True
        changed_total, failure = await self._fetch_count(
            f"_lastUpdated=gt{quote(watermark, safe='')}&_count=1", "changed"
        )
        if failure is not None or changed_total is None:
            self._record_plan_failure(failure)
            return False
        if changed_total:
            await self._discard_moved_plan(
                {"check": "watermark", "planned_watermark": watermark, "changed_since": changed_total}
            )
            return False
        return True

    async def _discard_moved_plan(self, diagnostic_by_field: dict[str, Any]) -> None:
        """Discard the moved plan and its staged rows so the next attempt plans again from current totals."""
        self.fatal_error = "paramount_collection_changed_during_scan"
        self.fatal_diagnostic_by_field = diagnostic_by_field
        start_url = self.request.checkpoint_start_url
        await self.directory._reset_pagination_checkpoint(
            self.request.checkpoint_context,
            self.request.resource_type,
            start_url,
            hashlib.sha256(start_url.encode("utf-8")).hexdigest(),
        )
        # The reset deleted this family's staged rows; the retry must not skip them as already committed.
        self.runtime.committed_ids.clear()

    def _dedup_rows(self, raw_rows: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], list[int]]:
        resource_type_name = self.request.resource_type
        deduped_rows: list[dict[str, Any]] = []
        committed_digests: list[int] = []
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
        return deduped_rows, committed_digests

    async def _write_rows(self, raw_rows: list[dict[str, Any]]) -> list[int]:
        deduped_rows, committed_digests = self._dedup_rows(raw_rows)
        if not deduped_rows:
            return []
        if self.request.retain_rows:
            self.retained_rows.extend(deduped_rows)
        if self.request.row_batch_handler:
            wr_started = time.monotonic()
            try:
                written = await self.request.row_batch_handler(self.request.model, deduped_rows)
                self.rows_written += int(written or 0)
            finally:
                self.stream_write_elapsed_seconds += max(0.0, time.monotonic() - wr_started)
        return committed_digests

    async def _write_prepared_chunks(self, chunks: list[PreparedCompactChunk]) -> int:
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
                self.rows_written += count
        finally:
            self.stream_write_elapsed_seconds += max(0.0, time.monotonic() - wr_started)
        return total_written

    def _record_committed_digests(self, committed_digests: list[int]) -> None:
        cache = self.runtime.committed_ids
        for digest in committed_digests:
            if len(cache) >= _MAX_COMMITTED_ID_CACHE:
                break
            cache.add(digest)

    def _parse_and_buffer(self, cursor: _PartitionCursor, entries: list[dict[str, Any]], page_url: str) -> int:
        source_id = self.request.source_record["source_id"]
        sort_dir = cursor.part["d"]
        parsed_count = 0
        for entry in entries:
            raw_res = entry.get("resource")
            if not isinstance(raw_res, dict) or raw_res.get("resourceType") != self.request.resource_type:
                continue
            raw_id = raw_res.get("id")
            if isinstance(raw_id, str) and raw_id:
                if sort_dir == "asc" and (cursor.asc_max_id is None or raw_id > cursor.asc_max_id):
                    cursor.asc_max_id = raw_id
                if sort_dir == "desc" and (cursor.desc_min_id is None or raw_id < cursor.desc_min_id):
                    cursor.desc_min_id = raw_id
                if not self.request.retain_rows and (
                    _committed_digest(self.request.resource_type, raw_id) in self.runtime.committed_ids
                ):
                    parsed_count += 1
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
                cursor.buffered_rows.append(parsed[1])
                parsed_count += 1
        return parsed_count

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
        slices_by_key = self.plan_by_field["slices"]
        for pending_flush in group:
            part = pending_flush.part
            is_already_complete = part["s"] == "c"
            part["cp"] = pending_flush.new_page
            part["p"] = pending_flush.new_pages
            part["r"] = pending_flush.new_rows
            if pending_flush.mark_complete:
                part["s"] = "c"
                if not is_already_complete:
                    completed_delta += 1
            slice_meta = slices_by_key[part["sl"]]
            if pending_flush.asc_max_id is not None and (
                slice_meta["asc_max_id"] is None or pending_flush.asc_max_id > slice_meta["asc_max_id"]
            ):
                slice_meta["asc_max_id"] = pending_flush.asc_max_id
            if pending_flush.desc_min_id is not None and (
                slice_meta["desc_min_id"] is None or pending_flush.desc_min_id < slice_meta["desc_min_id"]
            ):
                slice_meta["desc_min_id"] = pending_flush.desc_min_id
            if pending_flush.is_slice_exhausted:
                if part["d"] == "asc":
                    slice_meta["asc_exhausted"] = True
                else:
                    slice_meta["desc_exhausted"] = True
        return completed_delta

    async def _write_coalesced_group(self, group: list[_PendingFlush]) -> int:
        part_snapshots = [(pending.part, copy.deepcopy(pending.part)) for pending in group]
        slices_snapshot = copy.deepcopy(self.plan_by_field["slices"])
        has_prepared = self.fast_path is not None and all(pending.prepared_chunks is not None for pending in group)
        cp_started = time.monotonic()
        fast_written = 0
        committed_digests: list[int] = []
        try:
            async with self.directory.source_checkpoint_transaction(self.directory.db, schema=self.directory._schema()):
                if has_prepared:
                    await self._drop_already_committed_prepared_rows(group)
                    all_chunks = [chunk for pending in group for chunk in (pending.prepared_chunks or ())]
                    fast_written = await self._write_prepared_chunks(all_chunks) if all_chunks else 0
                    committed_digests = [digest for pending in group for digest in (pending.committed_digests or ())]
                else:
                    merged_rows = [row_by_field for pending in group for row_by_field in pending.parsed_rows]
                    committed_digests = await self._write_rows(merged_rows)
                completed_delta = self._apply_flush_metadata(group)
                await self._persist_checkpoint(self.request.checkpoint_start_url)
        except BaseException:
            for part, snap in part_snapshots:
                part.clear()
                part.update(snap)
            self.plan_by_field["slices"] = slices_snapshot
            raise
        self._record_committed_digests(committed_digests)
        self.checkpoint_persist_elapsed_seconds += max(0.0, time.monotonic() - cp_started)
        self.attempt_pages += sum(pending.added_pages for pending in group)
        self.attempt_rows += sum(pending.added_rows for pending in group)
        self.completed_partitions += completed_delta
        self._maybe_log_progress(completed_delta > 0)
        self._report_timing()
        return fast_written

    async def _drop_already_committed_prepared_rows(self, group: list[_PendingFlush]) -> None:
        """Recheck off-lock dedup under the write lock: overlapping windows can prepare one row twice."""
        assert self.fast_path is not None
        resource_type = self.request.resource_type
        group_digests: set[int] = set()
        for pending in group:
            digests = pending.committed_digests or []
            if not any(
                row_digest in self.runtime.committed_ids or row_digest in group_digests for row_digest in digests
            ):
                group_digests.update(digests)
                continue
            kept_rows: list[dict[str, Any]] = []
            kept_digests: list[int] = []
            for chunk in pending.prepared_chunks or ():
                for resource_row in chunk.rows:
                    digest = _committed_digest(resource_type, resource_row["resource_id"])
                    if digest in self.runtime.committed_ids or digest in group_digests:
                        continue
                    group_digests.add(digest)
                    kept_rows.append(resource_row)
                    kept_digests.append(digest)
            pending.prepared_chunks = (
                await asyncio.to_thread(
                    prepare_compact_v2_chunks, self.directory, self.fast_path, self.request.model, kept_rows
                )
                if kept_rows
                else []
            )
            pending.committed_digests = kept_digests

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
            "Paramount %s progress: partitions=%s/%s rows=%s pages=%s written=%s rate=%.0f rows/s",
            self.request.resource_type,
            self.completed_partitions,
            self.total_partitions,
            total_rows,
            total_pages,
            self.rows_written,
            self.attempt_rows / elapsed,
        )
        while total_rows >= self.next_row_log:
            self.next_row_log += _PROGRESS_LOG_ROW_INTERVAL

    def _resolve_flush_group(self, group: list[_PendingFlush], error: BaseException | None = None) -> None:
        for pending in group:
            if pending.outcome_future.done():
                continue
            if error is not None:
                pending.outcome_future.set_exception(error)
            else:
                pending.outcome_future.set_result(None)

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
        if not cursor.buffered_rows and cursor.added_pages == 0 and not mark_complete:
            return
        parsed_rows = list(cursor.buffered_rows)
        total_row_count = len(parsed_rows)
        added_pages = cursor.added_pages
        added_rows = cursor.added_rows
        new_page = cursor.current_page
        new_pages = cursor.pages
        new_rows = cursor.rows
        asc_max_id = cursor.asc_max_id
        desc_min_id = cursor.desc_min_id
        is_slice_exhausted = cursor.is_slice_exhausted
        cursor.clear_buffers()
        prepared_chunks: list[PreparedCompactChunk] | None = None
        committed_digests: list[int] | None = None
        if self.fast_path is not None:
            deduped_rows, committed_digests = self._dedup_rows(parsed_rows)
            if deduped_rows:
                prepared_chunks = await asyncio.to_thread(
                    prepare_compact_v2_chunks, self.directory, self.fast_path, self.request.model, deduped_rows
                )
            else:
                prepared_chunks = []
            parsed_rows = []
        pending = _PendingFlush(
            part=cursor.part,
            new_page=new_page,
            new_pages=new_pages,
            new_rows=new_rows,
            added_pages=added_pages,
            added_rows=added_rows,
            mark_complete=mark_complete,
            asc_max_id=asc_max_id,
            desc_min_id=desc_min_id,
            is_slice_exhausted=is_slice_exhausted,
            parsed_rows=parsed_rows,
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

    async def _handle_partition_failure(self, cursor: _PartitionCursor, failure: _PageFetchOutcome) -> None:
        await self._flush_cursor(cursor, mark_complete=False)
        if failure.is_deadline or failure.error == _COOLDOWN_DEFERRED_ERROR:
            self.is_deadline_reached = True
            self.retry_not_before = failure.retry_not_before
            self.stop_event.set()
            return
        if failure.error == "paramount_scan_stopped":
            return
        part_id = str(cursor.part["id"])
        retries_used = self.transient_retries_by_part.get(part_id, 0)
        is_retryable = failure.error == "paramount_transient_exhausted" or self._is_retryable(
            failure.status_code, failure.error
        )
        if is_retryable and retries_used < _MAX_PARTITION_TRANSIENT_RETRIES:
            self.transient_retries_by_part[part_id] = retries_used + 1
            await self.active_queue.put(cursor.part)
            return
        self.fatal_error = failure.error or f"http_{failure.status_code}"
        self.fatal_diagnostic_by_field = failure.diagnostic_by_field
        self.retry_not_before = failure.retry_not_before
        self.stop_event.set()

    async def _run_partition(self, part: dict[str, Any]) -> None:
        cursor = _PartitionCursor.from_part(part)
        plan_page_count = int(self.plan_by_field["page_count"])
        while not self._is_stopped():
            await self._check_cancelled()
            if part["ep"] is not None and cursor.current_page > part["ep"]:
                await self._flush_cursor(cursor, mark_complete=True)
                return
            page_url = paramount.build_partition_url(
                self.request.resource_type,
                page=cursor.current_page,
                page_count=plan_page_count,
                sort_dir=part["d"],
                active_filter=part["af"],
            )
            is_deep = (cursor.current_page - 1) * plan_page_count >= paramount.DEEP_OFFSET_THRESHOLD
            outcome = await self._fetch_url(
                page_url,
                cursor_key=f"{self.request.resource_type}:{part['id']}:p{cursor.current_page}",
                is_deep_page=is_deep,
            )
            self.source_fetch_elapsed_ms += outcome.elapsed_ms
            if outcome.is_deadline or outcome.status_code != 200 or outcome.error or outcome.bundle is None:
                await self._handle_partition_failure(cursor, outcome)
                return
            entries = self.directory._bundle_entries(outcome.bundle)
            if not entries:
                cursor.is_slice_exhausted = True
                await self._flush_cursor(cursor, mark_complete=True)
                return
            parsed_count = self._parse_and_buffer(cursor, entries, page_url)
            cursor.current_page += 1
            cursor.pages += 1
            cursor.rows += parsed_count
            cursor.added_pages += 1
            cursor.added_rows += parsed_count
            is_short_page = len(entries) < plan_page_count
            if is_short_page:
                cursor.is_slice_exhausted = True
            is_window_done = part["ep"] is not None and cursor.current_page > part["ep"]
            if is_window_done or is_short_page:
                await self._flush_cursor(cursor, mark_complete=True)
                return
            if len(cursor.buffered_rows) >= _WORKER_FLUSH_THRESHOLD_ROWS:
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

    def _slices_needing_bridge(self) -> list[str]:
        unbridged_keys: list[str] = []
        for slice_key, slice_meta in self.plan_by_field.get("slices", {}).items():
            if not slice_meta.get("bidirectional"):
                continue
            if slice_meta.get("asc_exhausted") or slice_meta.get("desc_exhausted"):
                continue
            asc_max_id = slice_meta.get("asc_max_id")
            desc_min_id = slice_meta.get("desc_min_id")
            if asc_max_id is None or desc_min_id is None or asc_max_id < desc_min_id:
                unbridged_keys.append(slice_key)
        return unbridged_keys

    async def _has_enqueued_midpoint_bridges(self) -> bool:
        unbridged_keys = self._slices_needing_bridge()
        if not unbridged_keys:
            return False
        bridge_round = int(self.plan_by_field.get("bridge_rounds", 0))
        if bridge_round >= _MAX_MIDPOINT_BRIDGE_ROUNDS:
            self.fatal_error = "paramount_midpoint_bridge_incomplete"
            return False
        self.plan_by_field["bridge_rounds"] = bridge_round + 1
        new_parts: list[dict[str, Any]] = []
        for slice_key in unbridged_keys:
            slice_meta = self.plan_by_field["slices"][slice_key]
            start_page = int(slice_meta["next_asc_page"])
            end_page = start_page + paramount.WINDOW_PAGES - 1
            slice_meta["next_asc_page"] = end_page + 1
            bridge_part_by_field = {
                "id": f"{slice_key}:asc:bridge{bridge_round}",
                "sl": slice_key,
                "d": "asc",
                "af": slice_meta["active_filter"],
                "s": "a",
                "sp": start_page,
                "ep": end_page,
                "cp": start_page,
                "p": 0,
                "r": 0,
            }
            self.plan_by_field["partitions"].append(bridge_part_by_field)
            new_parts.append(bridge_part_by_field)
        self.total_partitions = len(self.plan_by_field["partitions"])
        async with (
            self.checkpoint_lock,
            self.directory.source_checkpoint_transaction(self.directory.db, schema=self.directory._schema()),
        ):
            await self._persist_checkpoint(self.request.checkpoint_start_url)
        for part in new_parts:
            self.active_queue.put_nowait(part)
        _LOGGER.info(
            "Paramount %s enqueued midpoint bridge round %d for slices=%s",
            self.request.resource_type,
            bridge_round + 1,
            unbridged_keys,
        )
        return True

    async def _run_active_queue(self) -> None:
        worker_count = max(1, min(paramount.partition_concurrency(), self.active_queue.qsize() or 1))
        workers = [asyncio.create_task(self._worker_loop()) for _ in range(worker_count)]
        try:
            await asyncio.gather(*workers)
        except BaseException:
            self.stop_event.set()
            for worker in workers:
                worker.cancel()
            await asyncio.gather(*workers, return_exceptions=True)
            raise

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
        """Initialize or resume the Paramount partition plan and drive parallel workers."""
        early_result = await self._prepare_plan()
        if early_result is not None:
            return early_result
        partitions = self.plan_by_field["partitions"]
        self.total_partitions = len(partitions)
        self.completed_partitions = sum(1 for part in partitions if part["s"] == "c")
        for part in partitions:
            if part["s"] == "a":
                self.active_queue.put_nowait(part)
        while not self._is_stopped():
            if not self.active_queue.empty():
                await self._run_active_queue()
            if self._is_stopped() or self.fatal_error is not None:
                break
            all_done = all(part["s"] == "c" for part in self.plan_by_field["partitions"])
            if not all_done:
                break
            if not await self._has_enqueued_midpoint_bridges():
                break
        is_complete = (
            self.fatal_error is None
            and not self.is_deadline_reached
            and all(part["s"] == "c" for part in self.plan_by_field["partitions"])
            and not self._slices_needing_bridge()
            and await self._is_census_unchanged()
        )
        if is_complete:
            cp_started = time.monotonic()
            async with (
                self.checkpoint_lock,
                self.directory.source_checkpoint_transaction(self.directory.db, schema=self.directory._schema()),
            ):
                await self._persist_checkpoint(None)
            self.checkpoint_persist_elapsed_seconds += max(0.0, time.monotonic() - cp_started)
        return self._build_outcome(is_complete=is_complete)


async def maybe_fetch_resource_rows(directory: Any, **request_fields: Any) -> ResourceFetchResult | None:
    """Dispatch partitioned Paramount collection scans; leave InsurancePlan on standard single-page fetch."""
    source_record = request_fields["source_record"]
    checkpoint_context = request_fields.get("checkpoint_context")
    resource_type = request_fields["resource_type"]
    if not paramount.is_source(directory, source_record) or checkpoint_context is None:
        return None
    if resource_type not in paramount.PARTITIONED_RESOURCES:
        return None
    request = ParamountPartitionRequest(**request_fields)
    return await ParamountPartitionRunner(directory, request).fetch_partitioned_rows()

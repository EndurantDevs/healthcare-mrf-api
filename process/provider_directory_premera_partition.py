# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Parallel offset- and postal-prefix-partitioned Opala FHIR scanner for Premera Blue Cross."""

from __future__ import annotations

import asyncio
import copy
import datetime
import functools
import hashlib
import logging
import string
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Any

from process import provider_directory_premera as premera
from process import provider_directory_source_proxy as source_proxy
from process.provider_directory_fetch_types import ResourceFetchResult

_LOGGER = logging.getLogger(__name__)
_TRANSIENT_COOLDOWN_DELAYS = (5.0, 15.0, 30.0, 60.0, 120.0)
_FALSE_EMPTY_RETRY_DELAYS = (1.0, 3.0, 8.0)
_SUSPECT_EMPTY_MS = 5_000
_COMPACT_V2_CHUNK_ROWS = 4_096
_MAX_COMMIT_BATCH_ROWS = 4_000
_WORKER_FLUSH_THRESHOLD_ROWS = 1_000
_MAX_COMMITTED_ID_CACHE = 5_000_000
_PROGRESS_LOG_PARTITION_INTERVAL = 20
_PROGRESS_LOG_ROW_INTERVAL = 25_000
_MAX_ACTIVE_RUNTIMES = 4
_COOLDOWN_DEFERRED_ERROR = "premera_cooldown_deferred"
_MAX_PARTITION_TRANSIENT_RETRIES = 4
_TOP_POSTAL_PREFIXES = tuple(string.digits + string.ascii_uppercase)
_CHILD_POSTAL_DIGITS = tuple(string.digits)
_PREFIX_BY_RESOURCE = {
    "Organization": "org",
    "Location": "loc",
    "Practitioner": "pr",
    "HealthcareService": "hs",
    "PractitionerRole": "role",
}


def _committed_digest(resource_type: str, resource_id: str) -> int:
    raw_bytes = hashlib.blake2b(f"{resource_type}\0{resource_id}".encode(), digest_size=12).digest()
    return int.from_bytes(raw_bytes, "big")


@dataclass(frozen=True)
class _CompactV2FastPath:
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
class _PreparedCompactChunk:
    model: type
    rows: list[dict[str, Any]]
    prepared_v2: Any
    built_proof: tuple[dict[str, Any], bytes]


def _detect_compact_v2_fast_path(directory: Any, request: PremeraPartitionRequest) -> _CompactV2FastPath | None:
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
    return _CompactV2FastPath(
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


def _prepare_compact_v2_chunks(
    directory: Any,
    fast_path: _CompactV2FastPath,
    deduped_by_model: dict[type, list[dict[str, Any]]],
) -> list[_PreparedCompactChunk]:
    from process.provider_directory_compact_v2 import prepare_v2_batch_rows
    from process.provider_directory_proof_store import build_dataset_proof_shard

    chunks: list[_PreparedCompactChunk] = []
    source_ids_list = list(fast_path.source_ids)
    for model, model_rows in deduped_by_model.items():
        if not model_rows:
            continue
        compat_rows = directory._rows_for_compatibility_source(model_rows, fast_path.source_id)
        compat_rows = directory._resource_rows_with_location_contacts(model, compat_rows)
        retained_rows = directory._endpoint_dataset_resource_rows(
            model,
            compat_rows,
            dataset_id=fast_path.dataset_id,
            resource_hash_contract=fast_path.resource_hash_contract,
        )
        retained_rows = directory.merged_role_rows(retained_rows, compat_rows, fast_path.resource_hash_contract)
        if not retained_rows:
            continue
        directory._assert_practitioner_semantic_projection_as_of(
            model,
            compat_rows,
            fast_path.resource_hash_contract,
            fast_path.semantic_projection_as_of,
        )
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
                _PreparedCompactChunk(model=model, rows=slice_rows, prepared_v2=prepared_v2, built_proof=built_proof)
            )
    return chunks


@dataclass
class _SharedCooldownGate:
    """Coordinate shared throttle recovery across concurrent Premera workers."""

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


def _run_runtime(request: PremeraPartitionRequest) -> _RunRuntime:
    loop_id = id(asyncio.get_running_loop())
    root_run_id = getattr(request.checkpoint_context, "acquisition_root_run_id", None) or request.run_id or "default"
    key = (loop_id, str(request.source_record.get("source_id") or premera.SOURCE_ID), str(root_run_id))
    runtime = _RUNTIMES_BY_KEY.get(key)
    desired_concurrency = premera.partition_concurrency()
    if runtime is None or runtime.concurrency != desired_concurrency:
        if len(_RUNTIMES_BY_KEY) >= _MAX_ACTIVE_RUNTIMES:
            _RUNTIMES_BY_KEY.pop(next(iter(_RUNTIMES_BY_KEY)), None)
        runtime = _RunRuntime(concurrency=desired_concurrency)
        _RUNTIMES_BY_KEY[key] = runtime
    return runtime


def clear_runtimes() -> None:
    """Clear run-scoped caches (used in tests and after run completion)."""
    _RUNTIMES_BY_KEY.clear()


@dataclass(frozen=True)
class PremeraPartitionRequest:
    """Immutable call parameters for partitioned Premera Opala acquisition."""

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
    """In-memory cursor for one Premera offset or postal-prefix offset window."""

    part_by_field: dict[str, Any]
    offset: int
    pages: int
    row_count: int
    next_cursor_url: str | None = None
    buffered_by_model: dict[type, list[dict[str, Any]]] = field(default_factory=dict)
    buffered_row_count: int = 0
    added_pages: int = 0
    added_rows: int = 0

    @classmethod
    def from_part(cls, part_by_field: dict[str, Any]) -> _PartitionCursor:
        """Create an in-memory cursor from a persisted partition entry."""
        return cls(
            part_by_field=part_by_field,
            offset=int(part_by_field["o"]),
            pages=int(part_by_field["p"]),
            row_count=int(part_by_field["r"]),
        )

    def clear_buffers(self) -> None:
        """Reset uncommitted row buffers and delta counters after queueing a flush."""
        self.buffered_by_model.clear()
        self.buffered_row_count = 0
        self.added_pages = 0
        self.added_rows = 0


@dataclass
class _PendingFlush:
    part_by_field: dict[str, Any]
    new_offset: int
    new_pages: int
    new_rows: int
    added_pages: int
    added_rows: int
    mark_complete: bool
    rows_by_model: dict[type, list[dict[str, Any]]]
    total_row_count: int
    outcome_future: asyncio.Future[None]
    prepared_chunks: list[_PreparedCompactChunk] | None = None
    committed_digests: list[int] | None = None


@dataclass
class _VerifiedPage:
    entries: list[dict[str, Any]] = field(default_factory=list)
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


class PremeraPartitionRunner:
    """Coordinate parallel Opala windows, opaque q continuations, census checks, and coalesced commits."""

    def __init__(self, directory: Any, request: PremeraPartitionRequest) -> None:
        self.directory = directory
        self.request = request
        self.runtime = _run_runtime(request)
        self.fast_path = _detect_compact_v2_fast_path(directory, request)
        self.started_at = time.monotonic()
        self.page_count_cap = directory._source_resource_page_count(
            request.source_record, request.resource_type, premera.PAGE_COUNT
        )
        self.effective_page_count = min(request.page_count, self.page_count_cap, premera.PAGE_COUNT)
        self.commit_batch_rows = max(1, min(request.row_batch_size or _MAX_COMMIT_BATCH_ROWS, _MAX_COMMIT_BATCH_ROWS))
        self.request_timeout = max(request.timeout, premera.REQUEST_TIMEOUT_SECONDS)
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
        self.rows_written = 0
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
        completeness_by_key = dict(resume.completeness) if resume and resume.completeness else {}
        completeness_by_key[premera.PARTITION_PLAN_KEY] = self.plan_by_field
        return completeness_by_key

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
        self, url: str, *, cursor_key: str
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
        self, url: str, *, cursor_key: str, is_data_page: bool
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
                    return _PageFetchOutcome(
                        None, None, "premera_scan_stopped", 0, is_deadline=self.is_deadline_reached
                    )
            generation = gate.throttle_generation
            status, body_by_field, error, elapsed = await self._send_once(url, cursor_key=f"{cursor_key}:probe")
            if status == 200 and not error and isinstance(body_by_field, dict):
                gate.record_success(is_data_page=is_data_page, expected_generation=generation)
                return _PageFetchOutcome(status, body_by_field, None, elapsed)
            return _PageFetchOutcome(status, body_by_field if isinstance(body_by_field, dict) else None, error, elapsed)

    async def _fetch_url(self, url: str, *, cursor_key: str, is_data_page: bool = True) -> _PageFetchOutcome:
        gate = self.runtime.cooldown_gate
        total_elapsed_ms = 0
        for attempt in range(len(_TRANSIENT_COOLDOWN_DELAYS) + 1):
            await self._check_cancelled()
            if self._is_stopped():
                return _PageFetchOutcome(
                    None, None, "premera_scan_stopped", total_elapsed_ms, is_deadline=self.is_deadline_reached
                )
            if gate.is_recovering:
                probed = await self._probe_cooldown_recovery(url, cursor_key=cursor_key, is_data_page=is_data_page)
                if probed is None:
                    continue
                total_elapsed_ms += probed.elapsed_ms
                if probed.status_code == 200 and not probed.error and probed.bundle is not None:
                    return _PageFetchOutcome(200, probed.bundle, None, total_elapsed_ms)
                if probed.is_deadline or probed.error == "premera_scan_stopped":
                    return probed
                status, response_body, error = probed.status_code, probed.bundle, probed.error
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
                    None, None, "premera_scan_stopped", total_elapsed_ms, is_deadline=self.is_deadline_reached
                )
        return _PageFetchOutcome(None, None, "premera_transient_exhausted", total_elapsed_ms)

    async def _probe_total(
        self, *, postal_prefix: str | None = None, cursor_key: str
    ) -> tuple[int | None, _PageFetchOutcome | None]:
        url = premera.build_count_url(self.request.resource_type, postal_prefix=postal_prefix)
        outcome = await self._fetch_url(url, cursor_key=cursor_key, is_data_page=False)
        self.source_fetch_elapsed_ms += outcome.elapsed_ms
        if outcome.is_deadline or outcome.status_code != 200 or outcome.error or outcome.bundle is None:
            return None, outcome
        raw_total = outcome.bundle.get("total")
        if type(raw_total) is int and raw_total >= 0:
            return raw_total, None
        return None, _PageFetchOutcome(200, outcome.bundle, "premera_count_total_missing", outcome.elapsed_ms)

    async def _probe_prefix_counts(
        self, prefixes: tuple[str, ...], *, cursor_tag: str
    ) -> tuple[dict[str, int] | None, _PageFetchOutcome | None]:
        async def _probe_one(prefix: str) -> tuple[str, int | None, _PageFetchOutcome | None]:
            count, failure = await self._probe_total(postal_prefix=prefix, cursor_key=f"{cursor_tag}:{prefix}")
            return prefix, count, failure

        probe_outcomes = await asyncio.gather(*(_probe_one(prefix) for prefix in prefixes))
        counts_by_prefix: dict[str, int] = {}
        for prefix, count, failure in probe_outcomes:
            if failure is not None or count is None:
                return None, failure
            counts_by_prefix[prefix] = count
        return counts_by_prefix, None

    async def _plan_location_postal_partitions(
        self, pre_total: int
    ) -> tuple[str, list[dict[str, Any]] | None, _PageFetchOutcome | None]:
        top_counts_by_prefix, failure = await self._probe_prefix_counts(_TOP_POSTAL_PREFIXES, cursor_tag="loc-top")
        if failure is not None or top_counts_by_prefix is None:
            return "postal_prefix", None, failure
        if sum(top_counts_by_prefix.values()) != pre_total:
            _LOGGER.info(
                "Premera Location postal prefix sum (%s) != unfiltered total (%s); falling back to offset windows",
                sum(top_counts_by_prefix.values()),
                pre_total,
            )
            fallback_parts = premera.build_offset_partitions(
                prefix="loc", total=pre_total, window_size=premera.LOCATION_WINDOW_SIZE
            )
            return "offset_windows", fallback_parts, None

        leaf_counts: list[tuple[str, int]] = []
        pending_splits: deque[tuple[str, int]] = deque(
            (prefix, count) for prefix, count in sorted(top_counts_by_prefix.items()) if count > 0
        )
        while pending_splits:
            prefix, parent_count = pending_splits.popleft()
            if (
                parent_count <= premera.LOCATION_POSTAL_PREFIX_CEILING
                or len(prefix) >= premera.LOCATION_POSTAL_MAX_DEPTH
            ):
                leaf_counts.append((prefix, parent_count))
                continue
            child_prefixes = tuple(f"{prefix}{digit}" for digit in _CHILD_POSTAL_DIGITS)
            child_counts_by_prefix, child_failure = await self._probe_prefix_counts(
                child_prefixes, cursor_tag=f"loc-sub-{prefix}"
            )
            if child_failure is not None or child_counts_by_prefix is None:
                return "postal_prefix", None, child_failure
            if sum(child_counts_by_prefix.values()) != parent_count:
                leaf_counts.append((prefix, parent_count))
                continue
            for child_prefix, child_count in sorted(child_counts_by_prefix.items()):
                if child_count > 0:
                    pending_splits.append((child_prefix, child_count))

        partitions: list[dict[str, Any]] = []
        for postal_prefix, leaf_total in sorted(leaf_counts):
            partitions.extend(
                premera.build_offset_partitions(
                    prefix=f"loc-zp-{postal_prefix}",
                    total=leaf_total,
                    window_size=premera.LOCATION_WINDOW_SIZE,
                    postal_prefix=postal_prefix,
                )
            )
        return "postal_prefix", partitions, None

    async def _initialize_plan(self) -> tuple[dict[str, Any] | None, _PageFetchOutcome | None]:
        resource_type = self.request.resource_type
        pre_total, failure = await self._probe_total(cursor_key=f"{resource_type}:pre-total")
        if failure is not None or pre_total is None:
            return None, failure
        if pre_total == 0:
            plan_by_field = {
                "version": 1,
                "resource_type": resource_type,
                "page_count": self.effective_page_count,
                "mode": "offset_windows",
                "pre_total": 0,
                "partitions": [],
            }
            return plan_by_field, None
        if resource_type == "Location":
            mode, partitions, loc_failure = await self._plan_location_postal_partitions(pre_total)
            if loc_failure is not None or partitions is None:
                return None, loc_failure
        else:
            mode = "offset_windows"
            prefix = _PREFIX_BY_RESOURCE.get(resource_type, resource_type.lower())
            partitions = premera.build_offset_partitions(
                prefix=prefix, total=pre_total, window_size=premera.DEFAULT_WINDOW_SIZE
            )
        plan_by_field = {
            "version": 1,
            "resource_type": resource_type,
            "page_count": self.effective_page_count,
            "mode": mode,
            "pre_total": pre_total,
            "partitions": partitions,
        }
        _LOGGER.info(
            "Premera %s plan ready: mode=%s pre_total=%s partitions=%s",
            resource_type,
            mode,
            pre_total,
            len(partitions),
        )
        return plan_by_field, None

    def _record_plan_failure(self, failure: _PageFetchOutcome | None) -> ResourceFetchResult:
        if failure is not None and failure.is_deadline:
            self.is_deadline_reached = True
            self.retry_not_before = failure.retry_not_before
        elif failure is not None:
            self.fatal_error = failure.error or f"http_{failure.status_code}"
            self.fatal_diagnostic_by_field = failure.diagnostic_by_field
            self.retry_not_before = failure.retry_not_before
        else:
            self.fatal_error = "premera_plan_initialization_failed"
        return self._build_outcome(is_complete=False)

    async def _prepare_plan(self) -> ResourceFetchResult | None:
        resume = self.request.resume_state
        completeness_by_key = dict(resume.completeness) if resume and resume.completeness else {}
        if premera.PARTITION_PLAN_KEY in completeness_by_key:
            validated = premera.validate_partition_plan(
                completeness_by_key[premera.PARTITION_PLAN_KEY], self.request.resource_type, self.page_count_cap
            )
            self.plan_by_field = copy.deepcopy(validated)
            return None
        plan_by_field, failure = await self._initialize_plan()
        if failure is not None or plan_by_field is None:
            return self._record_plan_failure(failure)
        self.plan_by_field = plan_by_field
        cp_started = time.monotonic()
        async with (
            self.checkpoint_lock,
            self.directory.source_checkpoint_transaction(self.directory.db, schema=self.directory._schema()),
        ):
            await self._persist_checkpoint(self.request.checkpoint_start_url)
        self.checkpoint_persist_elapsed_seconds += max(0.0, time.monotonic() - cp_started)
        return None

    def _extract_primary_entries(self, bundle: dict[str, Any]) -> list[dict[str, Any]]:
        raw_entries = self.directory._bundle_entries(bundle)
        primary_entries: list[dict[str, Any]] = []
        for entry in raw_entries:
            resource = entry.get("resource")
            if isinstance(resource, dict) and resource.get("resourceType") == self.request.resource_type:
                primary_entries.append(entry)
        return primary_entries

    def _dedup_rows_by_model(
        self, rows_by_model: dict[type, list[dict[str, Any]]]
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
                    self.rows_written += int(written or 0)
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

    def _is_committed_raw_resource(self, raw_resource: dict[str, Any]) -> bool:
        raw_rt = raw_resource.get("resourceType")
        raw_id = raw_resource.get("id")
        if not isinstance(raw_rt, str) or not isinstance(raw_id, str):
            return False
        return _committed_digest(raw_rt, raw_id) in self.runtime.committed_ids

    def _parse_and_buffer(self, cursor: _PartitionCursor, primary_entries: list[dict[str, Any]], page_url: str) -> int:
        source_id = self.request.source_record["source_id"]
        parsed_count = 0
        for entry in primary_entries:
            raw_res = entry["resource"]
            if not self.request.retain_rows and self._is_committed_raw_resource(raw_res):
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
                cursor.buffered_by_model.setdefault(parsed[0], []).append(parsed[1])
                cursor.buffered_row_count += 1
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
            part_id = pending.part_by_field["id"]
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
            is_already_complete = pending_flush.part_by_field["s"] == "c"
            pending_flush.part_by_field["o"] = pending_flush.new_offset
            pending_flush.part_by_field["p"] = pending_flush.new_pages
            pending_flush.part_by_field["r"] = pending_flush.new_rows
            if pending_flush.mark_complete:
                pending_flush.part_by_field["s"] = "c"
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
        snapshots = [
            (pending_flush.part_by_field, copy.deepcopy(pending_flush.part_by_field)) for pending_flush in group
        ]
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
            for part_by_field, snap in snapshots:
                part_by_field.clear()
                part_by_field.update(snap)
            raise
        self._record_committed_digests(committed_digests)
        self.checkpoint_persist_elapsed_seconds += max(0.0, time.monotonic() - cp_started)
        self.attempt_pages += sum(pending_flush.added_pages for pending_flush in group)
        self.attempt_rows += sum(pending_flush.added_rows for pending_flush in group)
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
            "Premera %s progress: partitions=%s/%s rows=%s pages=%s written=%s rate=%.0f rows/s",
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
        if cursor.buffered_row_count == 0 and cursor.added_pages == 0 and not mark_complete:
            return
        rows_by_model = {model: list(model_rows) for model, model_rows in cursor.buffered_by_model.items()}
        total_row_count = cursor.buffered_row_count
        added_pages = cursor.added_pages
        added_rows = cursor.added_rows
        new_offset = cursor.offset
        new_pages = cursor.pages
        new_rows = cursor.row_count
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
            part_by_field=cursor.part_by_field,
            new_offset=new_offset,
            new_pages=new_pages,
            new_rows=new_rows,
            added_pages=added_pages,
            added_rows=added_rows,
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

    def _current_page_url(self, cursor: _PartitionCursor, *, allow_cursor_link: bool) -> tuple[str, int]:
        part_by_field = cursor.part_by_field
        plan_page_count = int(self.plan_by_field["page_count"])
        end_offset = part_by_field["en"]
        remaining_in_window = (end_offset - cursor.offset) if end_offset is not None else plan_page_count
        desired_count = max(1, min(plan_page_count, remaining_in_window))
        if allow_cursor_link and cursor.next_cursor_url and desired_count == plan_page_count:
            return cursor.next_cursor_url, desired_count
        url = premera.build_partition_url(
            self.request.resource_type,
            offset=cursor.offset,
            page_count=desired_count,
            postal_prefix=part_by_field.get("zp"),
        )
        return url, desired_count

    async def _fetch_verified_page(self, cursor: _PartitionCursor) -> _VerifiedPage:
        part_by_field = cursor.part_by_field
        is_bounded_window = part_by_field["en"] is not None and cursor.offset < part_by_field["en"]
        confirmed_fast_empties = 0
        for empty_retry in range(len(_FALSE_EMPTY_RETRY_DELAYS) + 1):
            page_url, requested_count = self._current_page_url(cursor, allow_cursor_link=(empty_retry == 0))
            cursor_key = f"{self.request.resource_type}:{part_by_field['id']}" + (
                f":e{empty_retry}" if empty_retry else ""
            )
            outcome = await self._fetch_url(page_url, cursor_key=cursor_key, is_data_page=True)
            self.source_fetch_elapsed_ms += outcome.elapsed_ms
            if outcome.is_deadline or outcome.status_code != 200 or outcome.error or outcome.bundle is None:
                return _VerifiedPage(page_url=page_url, requested_page_count=requested_count, failure=outcome)
            primary_entries = self._extract_primary_entries(outcome.bundle)
            try:
                resolved_next = premera.next_link(self.directory, self.request.source_record, page_url, outcome.bundle)
            except ValueError as exc:
                err = _PageFetchOutcome(None, None, str(exc), 0)
                return _VerifiedPage(page_url=page_url, requested_page_count=requested_count, failure=err)
            if primary_entries:
                return _VerifiedPage(primary_entries, resolved_next, page_url, requested_count)
            is_fast_empty = resolved_next is None and outcome.elapsed_ms < _SUSPECT_EMPTY_MS
            confirmed_fast_empties = confirmed_fast_empties + 1 if is_fast_empty else 0
            if confirmed_fast_empties >= (2 if is_bounded_window else 1):
                return _VerifiedPage(page_url=page_url, requested_page_count=requested_count, is_verified_end=True)
            if empty_retry >= len(_FALSE_EMPTY_RETRY_DELAYS):
                break
            cursor.next_cursor_url = None
            if await self._is_stopped_during_cooldown(_FALSE_EMPTY_RETRY_DELAYS[empty_retry]):
                err = _PageFetchOutcome(None, None, "premera_scan_stopped", 0, is_deadline=self.is_deadline_reached)
                return _VerifiedPage(page_url=page_url, requested_page_count=requested_count, failure=err)
        return _VerifiedPage(failure=_PageFetchOutcome(None, None, "premera_false_empty_exhausted", 0))

    def _is_retryable_partition_failure(self, failure: _PageFetchOutcome) -> bool:
        return failure.error in {"premera_false_empty_exhausted", "premera_transient_exhausted"} or self._is_retryable(
            failure.status_code, failure.error
        )

    async def _handle_partition_failure(self, cursor: _PartitionCursor, failure: _PageFetchOutcome) -> None:
        await self._flush_cursor(cursor, mark_complete=False)
        if failure.is_deadline or failure.error == _COOLDOWN_DEFERRED_ERROR:
            self.is_deadline_reached = True
            self.retry_not_before = failure.retry_not_before
            self.stop_event.set()
            return
        if failure.error == "premera_scan_stopped":
            return
        part_id = str(cursor.part_by_field["id"])
        retries_used = self.transient_retries_by_part.get(part_id, 0)
        if self._is_retryable_partition_failure(failure) and retries_used < _MAX_PARTITION_TRANSIENT_RETRIES:
            self.transient_retries_by_part[part_id] = retries_used + 1
            await self.active_queue.put(cursor.part_by_field)
            return
        self.fatal_error = failure.error or f"http_{failure.status_code}"
        self.fatal_diagnostic_by_field = failure.diagnostic_by_field
        self.retry_not_before = failure.retry_not_before
        self.stop_event.set()

    async def _run_partition(self, part_by_field: dict[str, Any]) -> None:
        cursor = _PartitionCursor.from_part(part_by_field)
        while not self._is_stopped():
            await self._check_cancelled()
            if part_by_field["en"] is not None and cursor.offset >= part_by_field["en"]:
                await self._flush_cursor(cursor, mark_complete=True)
                return
            verified = await self._fetch_verified_page(cursor)
            if verified.failure is not None:
                await self._handle_partition_failure(cursor, verified.failure)
                return
            if verified.is_verified_end:
                await self._flush_cursor(cursor, mark_complete=True)
                return
            parsed_count = self._parse_and_buffer(cursor, verified.entries, verified.page_url)
            cursor.offset += len(verified.entries)
            cursor.pages += 1
            cursor.row_count += parsed_count
            cursor.added_pages += 1
            cursor.added_rows += parsed_count
            cursor.next_cursor_url = verified.resolved_next
            is_window_done = part_by_field["en"] is not None and cursor.offset >= part_by_field["en"]
            is_natural_end = verified.resolved_next is None
            if is_window_done or is_natural_end:
                await self._flush_cursor(cursor, mark_complete=True)
                return
            if cursor.buffered_row_count >= _WORKER_FLUSH_THRESHOLD_ROWS:
                await self._flush_cursor(cursor, mark_complete=False)
        await self._flush_cursor(cursor, mark_complete=False)

    async def _worker_loop(self) -> None:
        while not self._is_stopped():
            await self._check_cancelled()
            try:
                part_by_field = self.active_queue.get_nowait()
            except asyncio.QueueEmpty:
                return
            try:
                await self._run_partition(part_by_field)
            finally:
                self.active_queue.task_done()

    async def _is_post_census_complete(self) -> bool:
        post_total, failure = await self._probe_total(cursor_key=f"{self.request.resource_type}:post-total")
        if failure is not None or post_total is None:
            if failure is not None and failure.is_deadline:
                self.is_deadline_reached = True
                self.retry_not_before = failure.retry_not_before
            else:
                self.fatal_error = (failure.error if failure else None) or "premera_post_census_failed"
            return False
        self.plan_by_field["post_total"] = post_total
        pre_total = int(self.plan_by_field.get("pre_total") or 0)
        _total_pages, total_rows = self._plan_totals()
        min_expected = min(pre_total, post_total)
        if total_rows < min_expected or (pre_total == 0 and post_total > 0):
            self.fatal_error = (
                f"premera_census_incomplete:{self.request.resource_type}:"
                f"fetched={total_rows}:pre={pre_total}:post={post_total}"
            )
            return False
        return True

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
        """Initialize or resume the Premera Opala partition plan and drive parallel workers."""
        early_result = await self._prepare_plan()
        if early_result is not None:
            return early_result
        partitions = self.plan_by_field["partitions"]
        self.total_partitions = len(partitions)
        self.completed_partitions = sum(1 for part_entry in partitions if part_entry["s"] == "c")
        for part_entry in partitions:
            if part_entry["s"] == "a":
                self.active_queue.put_nowait(part_entry)
        if not self.active_queue.empty():
            worker_count = max(1, min(premera.partition_concurrency(), self.active_queue.qsize()))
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
        all_done = bool(
            self.fatal_error is None
            and not self.is_deadline_reached
            and all(part_entry["s"] == "c" for part_entry in partitions)
        )
        is_complete = all_done and await self._is_post_census_complete()
        if is_complete:
            async with (
                self.checkpoint_lock,
                self.directory.source_checkpoint_transaction(self.directory.db, schema=self.directory._schema()),
            ):
                await self._persist_checkpoint(None)
        return self._build_outcome(is_complete=is_complete)


async def maybe_fetch_resource_rows(directory: Any, **request_fields: Any) -> ResourceFetchResult | None:
    """Handle Premera partitioned collections; return None for standard REST collections."""
    source_record = request_fields["source_record"]
    resource_type = request_fields["resource_type"]
    if not premera.is_source(directory, source_record) or resource_type not in premera.PARTITIONED_RESOURCES:
        return None
    request = PremeraPartitionRequest(**request_fields)
    return await PremeraPartitionRunner(directory, request).fetch_partitioned_rows()

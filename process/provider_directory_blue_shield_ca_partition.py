# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Checkpointed indexed-predicate FHIR scanner for Blue Shield of California."""

from __future__ import annotations

import asyncio
import copy
import datetime
import hashlib
import logging
import time
from dataclasses import dataclass, field
from typing import Any

from process import provider_directory_blue_shield_ca as bsca
from process import provider_directory_source_proxy as source_proxy
from process.provider_directory_fetch_types import ResourceFetchResult

_LOGGER = logging.getLogger(__name__)

_TRANSIENT_COOLDOWN_DELAYS = (2.0, 5.0, 15.0, 30.0, 60.0, 120.0)
_FALSE_EMPTY_RETRY_DELAYS = (2.0, 5.0)
_MAX_COMMIT_BATCH_ROWS = 4000
_MAX_COMMITTED_DIGEST_CACHE = 4_000_000
_MAX_ACTIVE_RUNTIMES = 4
_PROGRESS_LOG_ROW_INTERVAL = 25_000
_COOLDOWN_DEFERRED_ERROR = "blue_shield_ca_cooldown_deferred"
_TRANSIENT_HTTP_STATUSES = frozenset({408, 429, 500, 502, 503, 504})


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
    """Run-scoped concurrency semaphore, cooldown gate, and 96-bit dedup digest cache."""

    concurrency: int
    semaphore: asyncio.Semaphore = field(init=False)
    cooldown_gate: _SharedCooldownGate = field(default_factory=_SharedCooldownGate)
    committed_digests: set[bytes] = field(default_factory=set)

    def __post_init__(self) -> None:
        self.semaphore = asyncio.Semaphore(self.concurrency)


_RUNTIMES_BY_KEY: dict[tuple[int, str, str], _RunRuntime] = {}


def _run_runtime(request: BlueShieldCaPartitionRequest) -> _RunRuntime:
    loop_id = id(asyncio.get_running_loop())
    root_run_id = getattr(request.checkpoint_context, "acquisition_root_run_id", None) or request.run_id or "default"
    key = (loop_id, str(request.source_record.get("source_id") or bsca.SOURCE_ID), str(root_run_id))
    runtime = _RUNTIMES_BY_KEY.get(key)
    desired_concurrency = bsca.partition_concurrency()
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
    target_source = str(source_id or bsca.SOURCE_ID)
    for key in [k for k in _RUNTIMES_BY_KEY if k[1] == target_source and (run_id is None or k[2] == str(run_id))]:
        _RUNTIMES_BY_KEY.pop(key, None)


def _resource_digest(resource_type: str, resource_id: str) -> bytes:
    return hashlib.blake2b(f"{resource_type}:{resource_id}".encode(), digest_size=12).digest()


def _url_digest(url: str) -> str:
    return hashlib.blake2b(url.encode("utf-8"), digest_size=12).hexdigest()


@dataclass(frozen=True)
class BlueShieldCaPartitionRequest:
    """Immutable parameters for one Blue Shield of California collection scan."""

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
class _PartitionBatch:
    """Mutable page buffer flushed atomically to compact-v2 storage and pagination checkpoints."""

    rows: list[dict[str, Any]] = field(default_factory=list)
    pages: int = 0
    rows_count: int = 0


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


def _is_failed_bundle_outcome(outcome: _FetchOutcome) -> bool:
    return (
        outcome.is_deadline
        or outcome.error is not None
        or outcome.status_code != 200
        or not isinstance(outcome.body, dict)
        or outcome.body.get("resourceType") != "Bundle"
    )


def _initial_partition_specs(resource_type: str, page_size: int) -> list[tuple[str, str]]:
    """Build deterministic indexed-predicate partitions that avoid unfiltered Smile CDR scans."""
    if resource_type == "Endpoint":
        return [
            (f"status:{status}", bsca.build_filtered_search_url("Endpoint", "status", status, count=page_size))
            for status in bsca.ENDPOINT_STATUSES
        ]
    if resource_type == "InsurancePlan":
        return [
            (f"status:{status}", bsca.build_filtered_search_url("InsurancePlan", "status", status, count=page_size))
            for status in bsca.INSURANCE_PLAN_STATUSES
        ]
    if resource_type == "Practitioner":
        return [
            (f"gender:{gender}", bsca.build_filtered_search_url("Practitioner", "gender", gender, count=page_size))
            for gender in bsca.PRACTITIONER_GENDERS
        ]
    if resource_type == "Organization":
        return [
            ("type:payer", bsca.build_filtered_search_url("Organization", "type", "payer", count=page_size)),
            ("type:ntwk", bsca.build_filtered_search_url("Organization", "type", "ntwk", count=page_size)),
            (
                "partof:payer",
                bsca.build_filtered_search_url("Organization", "partof", bsca.PAYER_ORG_REF, count=page_size),
            ),
            (
                "endpoint:bsca",
                bsca.build_filtered_search_url("Organization", "endpoint", bsca.ENDPOINT_REF, count=page_size),
            ),
        ]
    return [
        ("endpoint:bsca", bsca.build_filtered_search_url(resource_type, "endpoint", bsca.ENDPOINT_REF, count=page_size))
    ]


def build_initial_plan(resource_type: str, page_size: int) -> dict[str, Any]:
    """Create a fresh durable partition plan for one Blue Shield of California collection."""
    partitions = [
        {"k": part_key, "u": initial_url, "nu": initial_url, "s": "a", "p": 0, "r": 0}
        for part_key, initial_url in _initial_partition_specs(resource_type, page_size)
    ]
    return {"kind": "bsca_indexed_partitions_v1", "resource_type": resource_type, "partitions": partitions}


class BlueShieldCaPartitionRunner:
    """Execute one checkpointed Blue Shield of California R8 collection scan."""

    def __init__(self, directory: Any, request: BlueShieldCaPartitionRequest) -> None:
        self.directory = directory
        self.request = request
        self.runtime = _run_runtime(request)
        self.started_at = time.monotonic()
        self.page_size = min(request.page_count or bsca.PAGE_COUNT, bsca.PAGE_COUNT)
        self.commit_batch_rows = max(1, min(request.row_batch_size or _MAX_COMMIT_BATCH_ROWS, _MAX_COMMIT_BATCH_ROWS))
        self.request_timeout = max(request.timeout, bsca.REQUEST_TIMEOUT_SECONDS)
        self.plan_by_field: dict[str, Any] = {}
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
        if self.request.deadline_at is not None and time.monotonic() >= self.request.deadline_at:
            self.is_deadline_reached = True
            self.stop_event.set()
            return True
        return self.stop_event.is_set()

    def _plan_totals(self) -> tuple[int, int]:
        partitions = self.plan_by_field.get("partitions") or []
        if not partitions:
            if self.request.resume_state is None:
                return 0, 0
            return self.request.resume_state.pages_processed, self.request.resume_state.rows_processed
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

    async def _persist_checkpoint(self, next_url: str | None) -> None:
        total_pages, total_rows = self._plan_totals()
        await self.directory._save_pagination_checkpoint(
            self.request.checkpoint_context,
            self.request.resource_type,
            next_url=next_url,
            pages_processed=total_pages,
            rows_processed=total_rows,
            recent_url_hashes=[],
            completeness={bsca.PARTITION_PLAN_KEY: self.plan_by_field},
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
                err = None if is_deadline else "blue_shield_ca_scan_stopped"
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
            if not self._is_retryable(status_code, error) or attempt >= len(_TRANSIENT_COOLDOWN_DELAYS):
                return (
                    self._terminal_outcome(url, status_code, response_body, error, attempt, total_elapsed_ms),
                    total_elapsed_ms,
                    True,
                )
            gate.record_throttle(_TRANSIENT_COOLDOWN_DELAYS[attempt])
            return None, total_elapsed_ms, True

    async def _fetch_bundle(self, url: str, cursor_key: str) -> _FetchOutcome:
        total_elapsed_ms = 0
        gate = self.runtime.cooldown_gate
        attempt = 0
        while attempt <= len(_TRANSIENT_COOLDOWN_DELAYS):
            await self._check_cancelled()
            if self._is_stopped():
                err = None if self.is_deadline_reached else "blue_shield_ca_scan_stopped"
                return _FetchOutcome(None, None, err, total_elapsed_ms, is_deadline=self.is_deadline_reached)
            is_deadline, is_stopped, wait_rnb = await self._wait_for_cooldown()
            if is_deadline or is_stopped:
                err = None if is_deadline else "blue_shield_ca_scan_stopped"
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
            if not self._is_retryable(status_code, error) or attempt >= len(_TRANSIENT_COOLDOWN_DELAYS):
                self.source_fetch_elapsed_ms += total_elapsed_ms
                return self._terminal_outcome(url, status_code, response_body, error, attempt, total_elapsed_ms)
            delay = _TRANSIENT_COOLDOWN_DELAYS[attempt]
            gate.record_throttle(delay)
            if self.request.deadline_at is not None and time.monotonic() + delay >= self.request.deadline_at:
                retry_at = self.directory._retry_not_before_timestamp(datetime.datetime.now(datetime.UTC), delay)
                self.source_fetch_elapsed_ms += total_elapsed_ms
                return _FetchOutcome(None, None, None, total_elapsed_ms, True, retry_at)
            attempt += 1
        self.source_fetch_elapsed_ms += total_elapsed_ms
        return _FetchOutcome(None, None, "blue_shield_ca_transient_exhausted", total_elapsed_ms)

    async def _fetch_verified_page(
        self, url: str, cursor_key: str, *, is_continuation: bool
    ) -> tuple[_FetchOutcome, list[dict[str, Any]], str | None]:
        """Fetch one Bundle page and re-verify unexpected 0-entry continuations."""
        outcome = await self._fetch_bundle(url, cursor_key)
        if _is_failed_bundle_outcome(outcome):
            return outcome, [], None
        assert outcome.body is not None
        entries = self.directory._bundle_entries(outcome.body)
        next_link = _extract_next_link(outcome.body)
        if not is_continuation or entries or next_link is not None:
            return outcome, entries, next_link
        for retry_idx, delay_seconds in enumerate(_FALSE_EMPTY_RETRY_DELAYS, start=1):
            await self._check_cancelled()
            if await _is_stopped_during_sleep(self.stop_event, delay_seconds):
                return outcome, entries, next_link
            recheck = await self._fetch_bundle(url, f"{cursor_key}:empty{retry_idx}")
            if _is_failed_bundle_outcome(recheck):
                return recheck, [], None
            assert recheck.body is not None
            entries = self.directory._bundle_entries(recheck.body)
            next_link = _extract_next_link(recheck.body)
            outcome = recheck
            if entries or next_link is not None:
                return outcome, entries, next_link
        return outcome, entries, next_link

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
            digest = _resource_digest(self.request.resource_type, rid)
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
            digest = _resource_digest(self.request.resource_type, rid)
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
            "Blue Shield CA %s progress: pages=%d rows=%d written=%d elapsed=%.1fs",
            self.request.resource_type,
            total_pages,
            total_rows,
            self.primary_rows_written,
            elapsed,
        )
        self.next_row_log = ((total_rows // _PROGRESS_LOG_ROW_INTERVAL) + 1) * _PROGRESS_LOG_ROW_INTERVAL

    async def _commit_partition_progress(
        self,
        part: dict[str, Any],
        pending_rows: list[dict[str, Any]],
        *,
        next_url: str | None,
        is_part_complete: bool,
        added_pages: int,
        added_rows: int,
    ) -> None:
        cp_started = time.monotonic()
        async with self.checkpoint_lock:
            plan_snapshot = copy.deepcopy(self.plan_by_field)
            try:
                async with self.directory.source_checkpoint_transaction(
                    self.directory.db, schema=self.directory._schema()
                ):
                    committed_digests = await self._write_rows(pending_rows)
                    part["nu"] = next_url
                    part["p"] = int(part["p"]) + added_pages
                    part["r"] = int(part["r"]) + added_rows
                    if is_part_complete:
                        part["s"] = "c"
                    await self._persist_checkpoint(self.request.checkpoint_start_url)
            except BaseException:
                self.stop_event.set()
                self.plan_by_field.clear()
                self.plan_by_field.update(plan_snapshot)
                raise
            self._record_committed_digests(committed_digests)
            self.checkpoint_persist_elapsed_seconds += max(0.0, time.monotonic() - cp_started)
            self.attempt_pages += added_pages
            self.attempt_rows += added_rows
            self._maybe_log_progress()
            self._report_timing()

    async def _flush_pending_partition(
        self,
        part: dict[str, Any],
        batch: _PartitionBatch,
        *,
        next_url: str | None,
        is_part_complete: bool,
    ) -> None:
        if not batch.rows and batch.pages <= 0 and not is_part_complete:
            return
        await self._commit_partition_progress(
            part,
            batch.rows,
            next_url=next_url,
            is_part_complete=is_part_complete,
            added_pages=batch.pages,
            added_rows=batch.rows_count,
        )
        batch.rows.clear()
        batch.pages = 0
        batch.rows_count = 0

    async def _scan_partition(self, part: dict[str, Any]) -> None:
        """Advance one indexed partition across JWE cursors with periodic atomic checkpoints."""
        part_key = str(part["k"])
        initial_url = str(part["u"])
        current_url = part.get("nu")
        seen_url_hashes: set[str] = set()
        batch = _PartitionBatch()

        while isinstance(current_url, str) and current_url and not self._is_stopped():
            await self._check_cancelled()
            url_hash = _url_digest(current_url)
            if url_hash in seen_url_hashes:
                self._record_failure(_FetchOutcome(None, None, "blue_shield_ca_pagination_loop", 0))
                return
            seen_url_hashes.add(url_hash)
            cursor_key = f"{self.request.resource_type}:{part_key}:p{int(part['p']) + batch.pages + 1}"
            outcome, entries, next_link = await self._fetch_verified_page(
                current_url, cursor_key, is_continuation=current_url != initial_url
            )
            if _is_failed_bundle_outcome(outcome):
                await self._flush_pending_partition(part, batch, next_url=current_url, is_part_complete=False)
                self._record_failure(outcome)
                return
            parsed_page_rows = self._parse_bundle_entries(entries, current_url)
            batch.rows.extend(parsed_page_rows)
            batch.pages += 1
            batch.rows_count += len(parsed_page_rows)

            resolved_next = (
                bsca.resolved_next_url(bsca.API_BASE, current_url, next_link) if next_link is not None else None
            )
            if next_link is not None and resolved_next is None:
                self._record_failure(_FetchOutcome(None, None, "blue_shield_ca_untrusted_next_url", 0))
                return
            current_url = resolved_next
            if current_url is None or len(batch.rows) >= self.commit_batch_rows:
                await self._flush_pending_partition(
                    part, batch, next_url=current_url, is_part_complete=current_url is None
                )

        if current_url is not None:
            await self._flush_pending_partition(part, batch, next_url=current_url, is_part_complete=False)

    def _load_or_init_plan(self) -> dict[str, Any]:
        resume = self.request.resume_state
        if resume is not None and isinstance(resume.completeness, dict):
            saved = resume.completeness.get(bsca.PARTITION_PLAN_KEY)
            if (
                isinstance(saved, dict)
                and saved.get("kind") == "bsca_indexed_partitions_v1"
                and saved.get("resource_type") == self.request.resource_type
                and isinstance(saved.get("partitions"), list)
                and saved["partitions"]
            ):
                return copy.deepcopy(saved)
        return build_initial_plan(self.request.resource_type, self.page_size)

    async def _finalize_checkpoint(self) -> None:
        cp_started = time.monotonic()
        async with (
            self.checkpoint_lock,
            self.directory.source_checkpoint_transaction(self.directory.db, schema=self.directory._schema()),
        ):
            await self._persist_checkpoint(None)
        self.checkpoint_persist_elapsed_seconds += max(0.0, time.monotonic() - cp_started)
        self._report_timing()

    async def fetch_partitioned_rows(self) -> ResourceFetchResult:
        """Initialize or resume the BSCA indexed-partition plan and run partition workers."""
        self.plan_by_field = self._load_or_init_plan()
        partitions = self.plan_by_field["partitions"]
        active_parts = [part for part in partitions if part.get("s") != "c"]
        if active_parts:
            tasks = [asyncio.create_task(self._scan_partition(part)) for part in active_parts]
            try:
                await asyncio.gather(*tasks)
            except BaseException:
                self.stop_event.set()
                for task in tasks:
                    if not task.done():
                        task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
                raise
        await self._check_cancelled()
        is_complete = bool(
            self.fatal_error is None
            and not self.is_deadline_reached
            and all(part.get("s") == "c" for part in partitions)
        )
        if is_complete:
            await self._finalize_checkpoint()
        return self._build_outcome(is_complete=is_complete)


async def maybe_fetch_resource_rows(directory: Any, **request_fields: Any) -> ResourceFetchResult | None:
    """Dispatch Blue Shield of California full-refresh collection scans to the partition runner."""
    source_record = request_fields["source_record"]
    resource_type = request_fields["resource_type"]
    if not bsca.is_source(directory, source_record) or resource_type not in bsca.RESOURCES:
        return None
    request = BlueShieldCaPartitionRequest(**request_fields)
    return await BlueShieldCaPartitionRunner(directory, request).fetch_partitioned_rows()

# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Bounded-memory, range-resumable Bulk FHIR $export NDJSON scanner for UPMC Health Plan."""

from __future__ import annotations

import asyncio
import datetime
import json
import logging
import re
import time
import urllib.parse
from dataclasses import dataclass, field
from typing import Any

import aiohttp

from process import provider_directory_upmc as upmc
from process.provider_directory_fetch_types import ResourceFetchResult

_LOGGER = logging.getLogger(__name__)

STREAM_READ_CHUNK_BYTES = 65_536
FLUSH_BATCH_ROWS = 4_000
MAX_STATUS_POLLS = 10
DEFAULT_POLL_DELAY_SECONDS = 2.0
MAX_OUTPUT_ATTEMPTS = 4
RETRY_BACKOFF_SECONDS = (2.0, 5.0, 15.0)
PROGRESS_LOG_ROW_INTERVAL = 25_000
DUPLICATE_ID_SAMPLE_LIMIT = 5
_MAX_CACHED_MANIFESTS = 8
_CONTENT_RANGE_PROBE_RE = re.compile(r"bytes 0-0/(\d+)")
_CONTENT_RANGE_RESUME_RE = re.compile(r"bytes (\d+)-(\d+)/(\d+)")
_MANIFEST_CACHE: dict[tuple[int, str], UpmcBulkManifest] = {}
_MANIFEST_LOCKS: dict[tuple[int, str], asyncio.Lock] = {}


@dataclass(frozen=True)
class UpmcBulkManifest:
    """Validated UPMC Bulk FHIR Group/ProviderDirectory/$export manifest."""

    export_request_url: str
    status_url: str
    transaction_time: str
    outputs_by_type: dict[str, tuple[str, ...]]


@dataclass(frozen=True)
class UpmcOutputValidator:
    """Immutable byte-range validator for one UPMC NDJSON output file."""

    url: str
    etag: str
    content_length_bytes: int
    last_modified: str | None


@dataclass(frozen=True)
class UpmcBulkRequest:
    """Immutable call parameters for checkpointed UPMC Bulk NDJSON ingestion."""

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
    row_batch_size: int = FLUSH_BATCH_ROWS
    retain_rows: bool = False
    cancel_ctx: Any = None
    cancel_task: Any = None
    timing_progress_callback: Any = None


@dataclass
class _BulkStreamProgress:
    """Mutable checkpointed byte and row counters for one NDJSON output."""

    manifest: UpmcBulkManifest
    validator: UpmcOutputValidator
    committed_bytes: int
    processed_bytes: int
    committed_rows: int
    rows_fetched: int
    rows_written: int
    batches_committed: int
    retained_rows: list[dict[str, Any]] = field(default_factory=list)
    committed_retained_count: int = 0
    pending_rows: list[dict[str, Any]] = field(default_factory=list)
    buffer: bytes = b""
    next_log_rows: int = PROGRESS_LOG_ROW_INTERVAL
    source_fetch_elapsed_ms: int = 0
    stream_write_elapsed_seconds: float = 0.0
    checkpoint_persist_elapsed_seconds: float = 0.0
    started_at: float = field(default_factory=time.monotonic)
    # UPMC repeats ids within one output; the first copy wins, later copies are counted and skipped.
    committed_ids: set[str] = field(default_factory=set)
    pending_ids: set[str] = field(default_factory=set)
    committed_duplicate_rows: int = 0
    duplicate_rows_skipped: int = 0
    duplicate_id_samples: list[str] = field(default_factory=list)


def clear_manifest_cache() -> None:
    """Drop cached run manifests (used after completion and in tests)."""
    _MANIFEST_CACHE.clear()
    _MANIFEST_LOCKS.clear()


def _header_map(headers: Any) -> dict[str, str]:
    return {str(name).lower(): str(value) for name, value in headers.items()}


def _valid_iso_timestamp(raw_value: Any) -> str:
    text = str(raw_value or "").strip()
    if not text:
        raise ValueError("upmc_bulk_manifest_missing_transaction_time")
    try:
        parsed = datetime.datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError("upmc_bulk_manifest_invalid_transaction_time") from exc
    if parsed.tzinfo is None:
        raise ValueError("upmc_bulk_manifest_invalid_transaction_time")
    return text


def _validate_manifest_payload(
    manifest_payload: Any,
    *,
    status_url: str,
) -> UpmcBulkManifest:
    if not isinstance(manifest_payload, dict):
        raise ValueError("upmc_bulk_manifest_invalid_payload")
    if manifest_payload.get("requiresAccessToken") is not False:
        raise ValueError("upmc_bulk_manifest_requires_access_token")
    errors = manifest_payload.get("error")
    if errors not in (None, []):
        raise ValueError("upmc_bulk_manifest_contains_errors")
    transaction_time = _valid_iso_timestamp(manifest_payload.get("transactionTime"))
    export_request_url = str(manifest_payload.get("request") or upmc.GROUP_EXPORT_URL).strip()
    if not upmc.is_allowed_export_url(export_request_url):
        raise ValueError("upmc_bulk_manifest_untrusted_request_url")
    raw_outputs = manifest_payload.get("output")
    if not isinstance(raw_outputs, list) or not raw_outputs:
        raise ValueError("upmc_bulk_manifest_empty_output")
    urls_by_type: dict[str, list[str]] = {}
    for entry in raw_outputs:
        if not isinstance(entry, dict):
            raise ValueError("upmc_bulk_manifest_invalid_output")
        entry_type = str(entry.get("type") or "").strip()
        entry_url = str(entry.get("url") or "").strip()
        if not entry_type or not entry_url or not upmc.is_allowed_output_url(entry_url):
            raise ValueError("upmc_bulk_manifest_untrusted_output_url")
        urls_by_type.setdefault(entry_type, []).append(entry_url)
    return UpmcBulkManifest(
        export_request_url=export_request_url,
        status_url=status_url,
        transaction_time=transaction_time,
        outputs_by_type={key: tuple(urls) for key, urls in urls_by_type.items()},
    )


def _json_headers(directory: Any, *, prefer_async: bool = False) -> dict[str, str]:
    header_map = {
        "Accept": "application/fhir+json, application/json;q=0.9, */*;q=0.1",
        "User-Agent": directory.USER_AGENT,
    }
    if prefer_async:
        header_map["Prefer"] = "respond-async"
    return header_map


def _ndjson_headers(directory: Any, *, etag: str | None = None, byte_range: str | None = None) -> dict[str, str]:
    header_map = {
        "Accept": "application/fhir+ndjson, application/x-ndjson;q=0.9, text/plain;q=0.5, */*;q=0.1",
        "Accept-Encoding": "identity",
        "User-Agent": directory.USER_AGENT,
    }
    if etag is not None:
        header_map["If-Match"] = etag
    if byte_range is not None:
        header_map["Range"] = byte_range
    return header_map


def _parse_probe_validator(output_url: str, headers: dict[str, str]) -> UpmcOutputValidator:
    encoding = (headers.get("content-encoding") or "identity").strip().lower()
    if encoding not in {"", "identity"}:
        raise ValueError("upmc_bulk_output_encoding_unsupported")
    etag = (headers.get("etag") or "").strip()
    if not etag or etag.lower().startswith("w/"):
        raise ValueError("upmc_bulk_output_strong_etag_required")
    match = _CONTENT_RANGE_PROBE_RE.fullmatch((headers.get("content-range") or "").strip())
    if not match or int(match[1]) <= 0:
        raise ValueError("upmc_bulk_output_content_range_invalid")
    raw_len = (headers.get("content-length") or "").strip()
    if raw_len != "1":
        raise ValueError("upmc_bulk_output_content_range_invalid")
    last_modified = (headers.get("last-modified") or "").strip() or None
    return UpmcOutputValidator(
        url=output_url,
        etag=etag,
        content_length_bytes=int(match[1]),
        last_modified=last_modified,
    )


def _stream_response_error(
    status_code: int,
    headers: dict[str, str],
    validator: UpmcOutputValidator,
    *,
    resume_offset: int,
) -> str | None:
    expected_status = 206 if resume_offset > 0 else 200
    if status_code != expected_status:
        return (
            "upmc_bulk_output_range_response_invalid"
            if status_code in {200, 206}
            else f"upmc_bulk_output_http_{status_code}"
        )
    encoding = (headers.get("content-encoding") or "identity").strip().lower()
    if encoding not in {"", "identity"}:
        return "upmc_bulk_output_encoding_unsupported"
    if (headers.get("etag") or "").strip() != validator.etag:
        return "upmc_bulk_output_etag_mismatch"
    raw_len = (headers.get("content-length") or "").strip()
    try:
        reported_len = int(raw_len)
    except ValueError:
        return "upmc_bulk_output_length_invalid"
    if resume_offset == 0:
        return None if reported_len == validator.content_length_bytes else "upmc_bulk_output_length_mismatch"
    match = _CONTENT_RANGE_RESUME_RE.fullmatch((headers.get("content-range") or "").strip())
    if not match:
        return "upmc_bulk_output_content_range_invalid"
    start_byte, end_byte, total_bytes = map(int, match.groups())
    expected_remaining = validator.content_length_bytes - resume_offset
    if (
        start_byte != resume_offset
        or end_byte != validator.content_length_bytes - 1
        or total_bytes != validator.content_length_bytes
        or reported_len != expected_remaining
    ):
        return "upmc_bulk_output_content_range_invalid"
    return None


def _retry_after_seconds(headers: dict[str, str]) -> float:
    raw = (headers.get("retry-after") or "").strip()
    if raw.isdigit():
        return float(max(0, min(int(raw), 30)))
    return DEFAULT_POLL_DELAY_SECONDS


async def _poll_export_status(
    directory: Any,
    session: aiohttp.ClientSession,
    status_url: str,
    *,
    timeout: int,
) -> tuple[UpmcBulkManifest | None, str | None]:
    client_timeout = aiohttp.ClientTimeout(total=max(1, timeout))
    headers = _json_headers(directory, prefer_async=False)
    for _poll in range(MAX_STATUS_POLLS):
        async with session.get(
            status_url,
            headers=headers,
            timeout=client_timeout,
            allow_redirects=False,
            ssl=directory._ssl_context(),
        ) as response:
            resp_headers = _header_map(response.headers)
            body = await response.read()
            if response.status == 202:
                await asyncio.sleep(_retry_after_seconds(resp_headers))
                continue
            if response.status != 200:
                return None, f"upmc_bulk_status_http_{response.status}"
            status_payload = directory._decode_json_body(body)
            try:
                return _validate_manifest_payload(status_payload, status_url=status_url), None
            except ValueError as exc:
                return None, str(exc)
    return None, "upmc_bulk_status_poll_timeout"


async def discover_export_manifest(
    directory: Any,
    *,
    timeout: int,
    session: aiohttp.ClientSession | None = None,
) -> tuple[UpmcBulkManifest | None, str | None]:
    """Kick off UPMC Group/ProviderDirectory/$export and read its validated manifest."""
    should_close_session = session is None
    active_session = session or directory._bulk_client_session()
    client_timeout = aiohttp.ClientTimeout(total=max(1, timeout))
    try:
        async with active_session.get(
            upmc.GROUP_EXPORT_URL,
            headers=_json_headers(directory, prefer_async=True),
            timeout=client_timeout,
            allow_redirects=False,
            ssl=directory._ssl_context(),
        ) as response:
            resp_headers = _header_map(response.headers)
            body = await response.read()
            if response.status == 200:
                immediate_payload = directory._decode_json_body(body)
                try:
                    return _validate_manifest_payload(immediate_payload, status_url=upmc.GROUP_EXPORT_URL), None
                except ValueError as exc:
                    return None, str(exc)
            if response.status != 202:
                return None, f"upmc_bulk_start_http_{response.status}"
            raw_location = (resp_headers.get("content-location") or resp_headers.get("location") or "").strip()
            if not raw_location:
                return None, "upmc_bulk_missing_status_url"
            status_url = urllib.parse.urljoin(upmc.GROUP_EXPORT_URL, raw_location)
            if not upmc.is_allowed_export_url(status_url):
                return None, "upmc_bulk_untrusted_status_url"
        return await _poll_export_status(directory, active_session, status_url, timeout=timeout)
    except (aiohttp.ClientError, TimeoutError, OSError) as exc:
        return None, f"upmc_bulk_transport_{type(exc).__name__.lower()}"
    finally:
        if should_close_session:
            await active_session.close()


async def _shared_run_manifest(
    directory: Any,
    session: aiohttp.ClientSession,
    cache_key: tuple[int, str],
    *,
    timeout: int,
) -> tuple[UpmcBulkManifest | None, str | None]:
    cached = _MANIFEST_CACHE.get(cache_key)
    if cached is not None:
        return cached, None
    lock = _MANIFEST_LOCKS.setdefault(cache_key, asyncio.Lock())
    async with lock:
        cached = _MANIFEST_CACHE.get(cache_key)
        if cached is not None:
            return cached, None
        manifest, error = await discover_export_manifest(directory, timeout=timeout, session=session)
        if manifest is not None and error is None:
            if len(_MANIFEST_CACHE) >= _MAX_CACHED_MANIFESTS:
                oldest_key = next(iter(_MANIFEST_CACHE))
                _MANIFEST_CACHE.pop(oldest_key, None)
                _MANIFEST_LOCKS.pop(oldest_key, None)
            _MANIFEST_CACHE[cache_key] = manifest
        return manifest, error


def _stored_checkpoint_state(resume_state: Any) -> dict[str, Any]:
    completeness = getattr(resume_state, "completeness", None)
    if isinstance(completeness, dict) and isinstance(completeness.get(upmc.CHECKPOINT_STATE_KEY), dict):
        return dict(completeness[upmc.CHECKPOINT_STATE_KEY])
    return {}


def _checkpoint_completeness_payload(
    resume_state: Any,
    state_by_field: dict[str, Any],
) -> dict[str, Any]:
    base = dict(resume_state.completeness) if resume_state and isinstance(resume_state.completeness, dict) else {}
    base[upmc.CHECKPOINT_STATE_KEY] = state_by_field
    return base


def _diagnostic_payload(
    manifest: UpmcBulkManifest,
    *,
    output_url: str | None,
    etag: str | None,
    last_modified: str | None,
    content_length_bytes: int,
    committed_bytes: int,
    optional_missing_http_404: bool = False,
) -> dict[str, Any]:
    return {
        "export_request_url": manifest.export_request_url,
        "status_url": manifest.status_url,
        "transaction_time": manifest.transaction_time,
        "output_url": output_url,
        "etag": etag,
        "last_modified": last_modified,
        "content_length_bytes": content_length_bytes,
        "committed_bytes": committed_bytes,
        "optional_missing_http_404": optional_missing_http_404,
    }


def _is_retryable_stream_error(error: str) -> bool:
    if error.startswith("upmc_bulk_transport_"):
        return True
    return error in {
        "upmc_bulk_output_http_429",
        "upmc_bulk_output_http_500",
        "upmc_bulk_output_http_502",
        "upmc_bulk_output_http_503",
        "upmc_bulk_output_http_504",
    }


class UpmcBulkScanner:
    """Stream one UPMC Bulk NDJSON collection into compact-v2 with durable byte checkpoints."""

    def __init__(self, directory: Any, request: UpmcBulkRequest) -> None:
        self.directory = directory
        self.request = request
        self.flush_batch_rows = max(1, min(request.row_batch_size or FLUSH_BATCH_ROWS, FLUSH_BATCH_ROWS))
        self.semantic_as_of = directory._source_semantic_projection_as_of(request.source_record)

    def _is_deadline_exceeded(self) -> bool:
        return self.request.deadline_at is not None and time.monotonic() >= self.request.deadline_at

    async def _check_cancelled(self) -> None:
        if self.request.cancel_ctx is not None:
            await self.directory._raise_if_resource_import_cancelled(self.request.cancel_ctx, self.request.cancel_task)

    def _active_next_url(self, committed_bytes: int) -> str:
        return f"{upmc.API_BASE}/{self.request.resource_type}?_offset={committed_bytes}"

    async def _persist_checkpoint_state(
        self,
        *,
        next_url: str | None,
        pages_processed: int,
        rows_processed: int,
        state_by_field: dict[str, Any],
    ) -> None:
        if self.request.checkpoint_context is None:
            return
        await self.directory._save_pagination_checkpoint(
            self.request.checkpoint_context,
            self.request.resource_type,
            next_url=next_url,
            pages_processed=pages_processed,
            rows_processed=rows_processed,
            recent_url_hashes=[],
            completeness=_checkpoint_completeness_payload(self.request.resume_state, state_by_field),
        )

    def _build_result(
        self,
        *,
        complete: bool,
        error: str | None = None,
        deadline_reached: bool = False,
        diagnostic: dict[str, Any] | None = None,
        progress: _BulkStreamProgress | None = None,
    ) -> ResourceFetchResult:
        if progress is not None:
            retained_rows = (
                progress.retained_rows[: progress.committed_retained_count] if self.request.retain_rows else []
            )
            rows_fetched = progress.committed_rows
            rows_written = progress.rows_written
            pages_fetched = progress.batches_committed
            source_fetch_elapsed_ms = progress.source_fetch_elapsed_ms
            stream_write_elapsed_seconds = progress.stream_write_elapsed_seconds
            checkpoint_persist_elapsed_seconds = progress.checkpoint_persist_elapsed_seconds
        else:
            retained_rows = []
            rows_fetched = int(getattr(self.request.resume_state, "rows_processed", 0) or 0)
            rows_written = 0
            pages_fetched = int(getattr(self.request.resume_state, "pages_processed", 0) or 0)
            source_fetch_elapsed_ms = 0
            stream_write_elapsed_seconds = 0.0
            checkpoint_persist_elapsed_seconds = 0.0
        return ResourceFetchResult(
            model=self.request.model,
            rows=retained_rows,
            rows_fetched=rows_fetched,
            rows_written=rows_written,
            pages_fetched=pages_fetched,
            complete=complete,
            row_limit_reached=False,
            page_limit_reached=False,
            hard_page_limit_reached=False,
            next_url_remaining=not complete,
            error=error,
            deadline_reached=deadline_reached,
            fetch_mode="bulk_export",
            fetch_diagnostic=diagnostic,
            source_fetch_elapsed_ms=source_fetch_elapsed_ms,
            stream_write_elapsed_seconds=stream_write_elapsed_seconds,
            checkpoint_persist_elapsed_seconds=checkpoint_persist_elapsed_seconds,
        )

    def _failure_result(self, error: str) -> ResourceFetchResult:
        return self._build_result(complete=False, error=error)

    async def _probe_output(
        self,
        session: aiohttp.ClientSession,
        output_url: str,
        *,
        expected_etag: str | None,
    ) -> tuple[int | None, UpmcOutputValidator | None, str | None]:
        client_timeout = aiohttp.ClientTimeout(total=max(1, self.request.timeout))
        headers = _ndjson_headers(self.directory, etag=expected_etag, byte_range="bytes=0-0")
        try:
            async with session.get(
                output_url,
                headers=headers,
                timeout=client_timeout,
                allow_redirects=False,
                ssl=self.directory._ssl_context(),
            ) as response:
                resp_headers = _header_map(response.headers)
                await response.read()
                if response.status == 404:
                    return 404, None, f"upmc_bulk_output_http_404:{self.request.resource_type}"
                if response.status == 412:
                    return 412, None, "upmc_bulk_output_changed"
                if response.status != 206:
                    error = (
                        "upmc_bulk_output_range_response_invalid"
                        if response.status == 200
                        else f"upmc_bulk_output_http_{response.status}"
                    )
                    return response.status, None, error
                try:
                    return 206, _parse_probe_validator(output_url, resp_headers), None
                except ValueError as exc:
                    return 206, None, str(exc)
        except (aiohttp.ClientError, TimeoutError, OSError) as exc:
            return None, None, f"upmc_bulk_transport_{type(exc).__name__.lower()}"

    async def _complete_optional_missing(
        self,
        manifest: UpmcBulkManifest,
        output_url: str | None,
    ) -> ResourceFetchResult:
        diagnostic = _diagnostic_payload(
            manifest,
            output_url=output_url,
            etag=None,
            last_modified=None,
            content_length_bytes=0,
            committed_bytes=0,
            optional_missing_http_404=True,
        )
        await self._persist_checkpoint_state(
            next_url=None,
            pages_processed=1,
            rows_processed=0,
            state_by_field={**diagnostic, "complete": True},
        )
        _LOGGER.info(
            "UPMC optional bulk NDJSON absent (HTTP 404): resource=%s url=%s",
            self.request.resource_type,
            output_url,
        )
        return ResourceFetchResult(
            model=self.request.model,
            rows=[],
            rows_fetched=0,
            rows_written=0,
            pages_fetched=1,
            complete=True,
            row_limit_reached=False,
            page_limit_reached=False,
            hard_page_limit_reached=False,
            next_url_remaining=False,
            error=None,
            deadline_reached=False,
            fetch_mode="bulk_export",
            fetch_diagnostic=diagnostic,
        )

    def _parse_ndjson_line(self, raw_line: bytes, output_url: str) -> tuple[dict[str, Any] | None, str | None]:
        line = raw_line.strip()
        if not line:
            return None, None
        try:
            resource = json.loads(line.decode("utf-8-sig"))
        except UnicodeDecodeError, json.JSONDecodeError:
            return None, "invalid_ndjson"
        if not isinstance(resource, dict):
            return None, "invalid_ndjson"
        if resource.get("resourceType") != self.request.resource_type:
            return None, "upmc_bulk_output_resource_type_mismatch"
        raw_id = self.directory._clean_text(resource.get("id"))
        resource_url = f"{upmc.API_BASE}/{self.request.resource_type}/{raw_id}" if raw_id else output_url
        parsed = self.directory.parse_fhir_resource(
            self.request.source_record["source_id"],
            resource,
            resource_url=resource_url,
            acquisition=self.directory.FHIRAcquisitionContext(
                self_url=resource_url,
                fetch_url=output_url,
                fetch_mode="bulk_ndjson",
                semantic_projection_as_of=self.semantic_as_of,
            ),
            run_id=self.request.run_id,
            normalize_location_contacts=not (
                self.request.resource_type == "Location" and self.request.row_batch_handler is not None
            ),
        )
        if parsed is None or parsed[0] is not self.request.model:
            return None, None
        return parsed[1], None

    def _maybe_report_progress(self, progress: _BulkStreamProgress, *, force: bool = False) -> None:
        callback = self.request.timing_progress_callback
        if callable(callback):
            callback(
                {
                    "fetch_mode": "bulk_export",
                    "pages_fetched": progress.batches_committed,
                    "rows_fetched": progress.rows_fetched,
                    "source_fetch_elapsed_ms": progress.source_fetch_elapsed_ms,
                    "stream_write_elapsed_seconds": progress.stream_write_elapsed_seconds,
                    "checkpoint_persist_elapsed_seconds": progress.checkpoint_persist_elapsed_seconds,
                    "committed_bytes": progress.committed_bytes,
                    "content_length_bytes": progress.validator.content_length_bytes,
                }
            )
        if not force and progress.rows_fetched < progress.next_log_rows:
            return
        elapsed = max(0.001, time.monotonic() - progress.started_at)
        pct = 100.0 * progress.committed_bytes / max(1, progress.validator.content_length_bytes)
        _LOGGER.info(
            "UPMC %s bulk progress: rows=%s written=%s bytes=%s/%s (%.1f%%) rate=%.0f rows/s",
            self.request.resource_type,
            progress.rows_fetched,
            progress.rows_written,
            progress.committed_bytes,
            progress.validator.content_length_bytes,
            pct,
            progress.rows_fetched / elapsed,
        )
        while progress.rows_fetched >= progress.next_log_rows:
            progress.next_log_rows += PROGRESS_LOG_ROW_INTERVAL

    async def _flush_batch(
        self,
        progress: _BulkStreamProgress,
        *,
        mark_complete: bool,
    ) -> None:
        batch_rows = list(progress.pending_rows)
        next_batches = progress.batches_committed + (1 if batch_rows or mark_complete else 0)
        committed_bytes = progress.processed_bytes
        state_by_field = {
            **_diagnostic_payload(
                progress.manifest,
                output_url=progress.validator.url,
                etag=progress.validator.etag,
                last_modified=progress.validator.last_modified,
                content_length_bytes=progress.validator.content_length_bytes,
                committed_bytes=committed_bytes,
            ),
            "complete": mark_complete,
            "duplicate_rows_skipped": progress.duplicate_rows_skipped,
        }
        next_url = None if mark_complete else self._active_next_url(committed_bytes)
        context = self.request.checkpoint_context
        dataset_ids = (context.dataset_id,) if context and context.dataset_id else ()
        root_run_ids = (context.acquisition_root_run_id,) if context and context.acquisition_root_run_id else ()
        written_now = 0
        async with self.directory.source_checkpoint_transaction(
            self.directory.db,
            schema=self.directory._schema(),
            dataset_ids=dataset_ids,
            root_run_ids=root_run_ids,
        ):
            if self.request.row_batch_handler is not None and batch_rows:
                write_started = time.monotonic()
                written_now = await self.request.row_batch_handler(self.request.model, batch_rows)
                progress.stream_write_elapsed_seconds += max(0.0, time.monotonic() - write_started)
            cp_started = time.monotonic()
            await self._persist_checkpoint_state(
                next_url=next_url,
                pages_processed=next_batches,
                rows_processed=progress.rows_fetched,
                state_by_field=state_by_field,
            )
            progress.checkpoint_persist_elapsed_seconds += max(0.0, time.monotonic() - cp_started)
        progress.pending_rows.clear()
        progress.committed_ids |= progress.pending_ids
        progress.pending_ids.clear()
        progress.committed_duplicate_rows = progress.duplicate_rows_skipped
        progress.rows_written += written_now
        progress.committed_bytes = committed_bytes
        progress.committed_rows = progress.rows_fetched
        progress.committed_retained_count = len(progress.retained_rows)
        progress.batches_committed = next_batches
        self._maybe_report_progress(progress, force=mark_complete)

    def _record_parsed_row(self, progress: _BulkStreamProgress, parsed_row: dict[str, Any]) -> None:
        resource_id = parsed_row.get("resource_id")
        if resource_id in progress.committed_ids or resource_id in progress.pending_ids:
            progress.duplicate_rows_skipped += 1
            if len(progress.duplicate_id_samples) < DUPLICATE_ID_SAMPLE_LIMIT:
                progress.duplicate_id_samples.append(str(resource_id))
            return
        progress.pending_ids.add(resource_id)
        progress.rows_fetched += 1
        if self.request.retain_rows:
            progress.retained_rows.append(parsed_row)
        if self.request.row_batch_handler is not None:
            progress.pending_rows.append(parsed_row)

    async def _consume_chunk(self, progress: _BulkStreamProgress, chunk: bytes) -> str | None:
        progress.buffer += chunk
        while b"\n" in progress.buffer:
            raw_line, progress.buffer = progress.buffer.split(b"\n", 1)
            progress.processed_bytes += len(raw_line) + 1
            parsed_row, parse_error = self._parse_ndjson_line(raw_line, progress.validator.url)
            if parse_error:
                return parse_error
            if parsed_row is None:
                continue
            self._record_parsed_row(progress, parsed_row)
            if self.request.row_batch_handler is not None and len(progress.pending_rows) >= self.flush_batch_rows:
                await self._check_cancelled()
                await self._flush_batch(progress, mark_complete=False)
                if self._is_deadline_exceeded():
                    return "upmc_bulk_deadline_reached"
        return None

    def _consume_trailing_buffer(self, progress: _BulkStreamProgress) -> str | None:
        if not progress.buffer:
            return None
        progress.processed_bytes += len(progress.buffer)
        parsed_row, parse_error = self._parse_ndjson_line(progress.buffer, progress.validator.url)
        progress.buffer = b""
        if parse_error:
            return parse_error
        if parsed_row is not None:
            self._record_parsed_row(progress, parsed_row)
        return None

    async def _stream_once(
        self,
        session: aiohttp.ClientSession,
        progress: _BulkStreamProgress,
    ) -> str | None:
        """Stream NDJSON bytes from committed offset to EOF under strong ETag validation."""
        resume_offset = progress.committed_bytes
        progress.processed_bytes = resume_offset
        progress.rows_fetched = progress.committed_rows
        del progress.retained_rows[progress.committed_retained_count :]
        progress.buffer = b""
        progress.pending_rows.clear()
        progress.pending_ids.clear()
        progress.duplicate_rows_skipped = progress.committed_duplicate_rows
        byte_range = f"bytes={resume_offset}-" if resume_offset > 0 else None
        headers = _ndjson_headers(self.directory, etag=progress.validator.etag, byte_range=byte_range)
        client_timeout = aiohttp.ClientTimeout(
            total=None,
            sock_connect=max(1, self.request.timeout),
            sock_read=max(1, self.request.timeout),
        )
        started = time.monotonic()
        try:
            async with session.get(
                progress.validator.url,
                headers=headers,
                timeout=client_timeout,
                allow_redirects=False,
                ssl=self.directory._ssl_context(),
            ) as response:
                header_error = _stream_response_error(
                    response.status, _header_map(response.headers), progress.validator, resume_offset=resume_offset
                )
                if header_error:
                    return header_error
                async for chunk in response.content.iter_chunked(STREAM_READ_CHUNK_BYTES):
                    await self._check_cancelled()
                    if self._is_deadline_exceeded():
                        return "upmc_bulk_deadline_reached"
                    chunk_error = await self._consume_chunk(progress, chunk)
                    if chunk_error:
                        return chunk_error
        except (aiohttp.ClientError, TimeoutError, OSError) as exc:
            return f"upmc_bulk_transport_{type(exc).__name__.lower()}"
        finally:
            progress.source_fetch_elapsed_ms += int((time.monotonic() - started) * 1000)
        trailing_error = self._consume_trailing_buffer(progress)
        if trailing_error:
            return trailing_error
        if progress.processed_bytes != progress.validator.content_length_bytes:
            return "upmc_bulk_output_length_mismatch"
        await self._flush_batch(progress, mark_complete=True)
        return None

    async def _resolve_output_and_validator(
        self,
        session: aiohttp.ClientSession,
        manifest: UpmcBulkManifest,
        stored_state: dict[str, Any],
    ) -> tuple[UpmcOutputValidator | None, ResourceFetchResult | None]:
        """Resolve the single NDJSON output URL and validate its strong ETag and byte length."""
        output_urls = manifest.outputs_by_type.get(self.request.resource_type, ())
        if not output_urls:
            if self.request.resource_type in upmc.OPTIONAL_RESOURCES:
                return None, await self._complete_optional_missing(manifest, None)
            return None, self._failure_result(f"upmc_bulk_output_missing:{self.request.resource_type}")
        if len(output_urls) != 1:
            return None, self._failure_result(f"upmc_bulk_unexpected_output_count:{len(output_urls)}")
        output_url = output_urls[0]
        stored_etag = self.directory._clean_text(stored_state.get("etag"))
        stored_length = stored_state.get("content_length_bytes")
        status_code, validator, probe_error = await self._probe_output(session, output_url, expected_etag=stored_etag)
        if status_code == 404 and self.request.resource_type in upmc.OPTIONAL_RESOURCES:
            return None, await self._complete_optional_missing(manifest, output_url)
        if probe_error or validator is None:
            return None, self._failure_result(probe_error or "upmc_bulk_output_probe_failed")
        is_validator_changed = bool(
            stored_etag
            and (
                validator.etag != stored_etag
                or not isinstance(stored_length, int)
                or validator.content_length_bytes != stored_length
            )
        )
        if is_validator_changed:
            return None, self._failure_result("upmc_bulk_output_changed")
        return validator, None

    async def _stream_validated_output(
        self,
        session: aiohttp.ClientSession,
        manifest: UpmcBulkManifest,
        validator: UpmcOutputValidator,
        stored_state: dict[str, Any],
    ) -> ResourceFetchResult:
        committed_bytes = max(0, int(stored_state.get("committed_bytes") or 0))
        if committed_bytes > validator.content_length_bytes:
            return self._failure_result("upmc_bulk_checkpoint_offset_invalid")
        resumed_rows = int(getattr(self.request.resume_state, "rows_processed", 0) or 0)
        progress = _BulkStreamProgress(
            manifest=manifest,
            validator=validator,
            committed_bytes=committed_bytes,
            processed_bytes=committed_bytes,
            committed_rows=resumed_rows,
            rows_fetched=resumed_rows,
            rows_written=0,
            batches_committed=int(getattr(self.request.resume_state, "pages_processed", 0) or 0),
            committed_duplicate_rows=int(stored_state.get("duplicate_rows_skipped") or 0),
            duplicate_rows_skipped=int(stored_state.get("duplicate_rows_skipped") or 0),
        )
        if committed_bytes > 0:
            progress.committed_ids = await self._stored_resource_ids()
        if committed_bytes == validator.content_length_bytes:
            await self._flush_batch(progress, mark_complete=True)
            stream_error: str | None = None
        else:
            stream_error = await self._stream_with_retries(session, progress)
        diagnostic = _diagnostic_payload(
            manifest,
            output_url=validator.url,
            etag=validator.etag,
            last_modified=validator.last_modified,
            content_length_bytes=validator.content_length_bytes,
            committed_bytes=progress.committed_bytes,
        )
        diagnostic["duplicate_rows_skipped"] = progress.committed_duplicate_rows
        diagnostic["duplicate_id_samples"] = progress.duplicate_id_samples
        is_deadline = stream_error == "upmc_bulk_deadline_reached"
        return self._build_result(
            complete=stream_error is None,
            error=None if is_deadline else stream_error,
            deadline_reached=is_deadline,
            diagnostic=diagnostic,
            progress=progress,
        )

    async def _stored_resource_ids(self) -> set[str]:
        """Reseed first-copy ids from rows already committed to the dataset before a resume."""
        from process import provider_directory_uhc_scan as uhc_scan

        context = self.request.checkpoint_context
        dataset_id = getattr(context, "dataset_id", None)
        if not dataset_id:
            return set()
        stored_ids: set[str] = set()
        async for stored_row in uhc_scan._stored_rows(self.directory, dataset_id, self.request.resource_type):
            stored_ids.add(stored_row.get("resource_id"))
        return stored_ids

    async def fetch(self) -> ResourceFetchResult:
        """Discover manifest, validate byte identity, and stream NDJSON into compact-v2."""
        stored_state = _stored_checkpoint_state(self.request.resume_state)
        if stored_state.get("complete") is True and getattr(self.request.resume_state, "complete", False):
            diagnostic_by_field = {field: val for field, val in stored_state.items() if field != "complete"}
            return self._build_result(complete=True, diagnostic=diagnostic_by_field)
        loop_id = id(asyncio.get_running_loop())
        root_run_id = (
            getattr(self.request.checkpoint_context, "acquisition_root_run_id", None)
            or self.request.run_id
            or "default"
        )
        async with self.directory._bulk_client_session() as session:
            manifest, manifest_error = await _shared_run_manifest(
                self.directory, session, (loop_id, str(root_run_id)), timeout=self.request.timeout
            )
            if manifest_error or manifest is None:
                return self._failure_result(manifest_error or "upmc_bulk_manifest_unavailable")
            validator, early_result = await self._resolve_output_and_validator(session, manifest, stored_state)
            if early_result is not None:
                return early_result
            assert validator is not None
            return await self._stream_validated_output(session, manifest, validator, stored_state)

    async def _stream_with_retries(
        self,
        session: aiohttp.ClientSession,
        progress: _BulkStreamProgress,
    ) -> str | None:
        stream_error: str | None = None
        for attempt in range(MAX_OUTPUT_ATTEMPTS):
            stream_error = await self._stream_once(session, progress)
            if stream_error is None or stream_error == "upmc_bulk_deadline_reached":
                return stream_error
            if not _is_retryable_stream_error(stream_error) or attempt + 1 >= MAX_OUTPUT_ATTEMPTS:
                return stream_error
            delay = RETRY_BACKOFF_SECONDS[min(attempt, len(RETRY_BACKOFF_SECONDS) - 1)]
            _LOGGER.warning(
                "UPMC %s bulk retry %d/%d from byte %d after %s (sleep %.1fs)",
                self.request.resource_type,
                attempt + 1,
                MAX_OUTPUT_ATTEMPTS - 1,
                progress.committed_bytes,
                stream_error,
                delay,
            )
            await asyncio.sleep(delay)
        return stream_error


async def maybe_fetch_resource_rows(directory: Any, **request_fields: Any) -> ResourceFetchResult | None:
    """Handle UPMC Bulk FHIR $export NDJSON collections."""
    source_record = request_fields["source_record"]
    if not upmc.is_source(directory, source_record):
        return None
    request = UpmcBulkRequest(**request_fields)
    return await UpmcBulkScanner(directory, request).fetch()

# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Bulk export NDJSON response streaming, chunk parsing, and batch emission state."""

from __future__ import annotations

import asyncio
import json
import re
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any

import aiohttp

from process import provider_directory_bulk_parallel as bulk_parallel
from process import provider_directory_incremental_baseline as incremental_baseline
from process.control_cancel import ImportCancelledError
from process.importers.provider_directory.acquisition import _source_semantic_projection_as_of
from process.importers.provider_directory.bulk_export.http_probe import (
    _assert_bulk_identity_encoding,
    _bulk_capability_log_identity,
    _bulk_content_length,
    _bulk_export_log,
    _bulk_ndjson_headers,
    _bulk_strong_etag,
    _bulk_transport_error,
)
from process.importers.provider_directory.bulk_export.security import _bulk_export_output_request_options
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.options import ResourceImportControlPlaneFailure
from process.importers.provider_directory.pagination import BulkOutputRequest, BulkOutputResumeOptions

__all__ = (
    "_BulkOutputStreamContext",
    "_BulkOutputStreamState",
    "_bulk_output_response_error",
    "_bulk_output_stream_request",
    "_bulk_response_error_for_request",
    "_bulk_stream_error",
    "_consume_bulk_stream_chunk",
    "_read_bulk_output_response",
    "_stream_bulk_export_output_rows",
    "_stream_bulk_output_response",
)


def _bulk_output_response_error(
    status_code: int,
    headers: dict[str, str],
    *,
    resume_offset: int,
    expected_etag: str | None,
    expected_content_length: int | None,
) -> str | None:
    expected_status = 206 if resume_offset > 0 else 200
    if status_code != expected_status:
        return (
            f"bulk_export_output_http_{status_code}"
            if status_code not in {200, 206}
            else "bulk_export_output_range_response_invalid"
        )
    if expected_etag is None or expected_content_length is None:
        return None
    try:
        monolith_override("_assert_bulk_identity_encoding", _assert_bulk_identity_encoding)(headers)
        if monolith_override("_bulk_strong_etag", _bulk_strong_etag)(headers) != expected_etag:
            return "bulk_export_output_etag_mismatch"
        if resume_offset == 0:
            if monolith_override("_bulk_content_length", _bulk_content_length)(headers) != expected_content_length:
                return "bulk_export_output_length_mismatch"
            return None
        content_range = monolith_attr("_clean_text")(headers.get("content-range")) or ""
        match = monolith_override("re", re).fullmatch(r"bytes (\d+)-(\d+)/(\d+)", content_range)
        if not match:
            return "bulk_export_output_content_range_invalid"
        range_start, range_end, range_total = map(int, match.groups())
        expected_remaining = expected_content_length - resume_offset
        if (
            range_start != resume_offset
            or range_end != expected_content_length - 1
            or range_total != expected_content_length
            or monolith_override("_bulk_content_length", _bulk_content_length)(headers) != expected_remaining
        ):
            return "bulk_export_output_content_range_invalid"
    except ValueError as exc:
        return str(exc)
    return None


def _bulk_output_stream_request(
    source: dict[str, Any],
    url: str,
    *,
    requires_access_token: bool | None,
    resume_options: BulkOutputResumeOptions,
) -> BulkOutputRequest:
    request_options = monolith_override("_bulk_export_output_request_options", _bulk_export_output_request_options)(
        source,
        url,
        requires_access_token=requires_access_token,
    )
    request_headers = monolith_override("_bulk_ndjson_headers", _bulk_ndjson_headers)()
    request_headers.update(request_options["headers"])
    if resume_options.expected_etag is not None:
        request_headers["If-Match"] = resume_options.expected_etag
    if resume_options.resume_offset > 0:
        request_headers["Range"] = f"bytes={resume_options.resume_offset}-"
    fetch_url = monolith_attr("_url_with_query_params")(url, request_options["query_params"])
    return monolith_override("BulkOutputRequest", BulkOutputRequest)(fetch_url, request_headers)


def _bulk_response_error_for_request(
    response: Any,
    resume_options: BulkOutputResumeOptions,
) -> str | None:
    response_headers_by_name = {
        str(header_name).lower(): str(header_value)
        for header_name, header_value in getattr(response, "headers", {}).items()
    }
    return monolith_override("_bulk_output_response_error", _bulk_output_response_error)(
        response.status,
        response_headers_by_name,
        resume_offset=resume_options.resume_offset,
        expected_etag=resume_options.expected_etag,
        expected_content_length=resume_options.expected_content_length,
    )


@dataclass(frozen=True)
class _BulkOutputStreamContext:
    session: aiohttp.ClientSession
    source_record: dict[str, Any]
    url: str
    model: type
    resource_type: str
    per_resource_limit: int
    timeout: int
    run_id: str | None
    row_batch_handler: Callable[[type, list[dict[str, Any]]], Awaitable[int]] | None
    row_batch_size: int
    retain_rows: bool
    resume_options: BulkOutputResumeOptions = BulkOutputResumeOptions(
        row_progress_handler=None,
        resume_offset=0,
        expected_etag=None,
        expected_content_length=None,
    )
    requires_access_token: bool | None = None
    bulk_observation: Any | None = None


@dataclass
class _BulkOutputStreamState:
    context: _BulkOutputStreamContext
    retained_rows: list[dict[str, Any]] = field(default_factory=list)
    pending_rows: list[dict[str, Any]] = field(default_factory=list)
    rows_fetched: int = 0
    rows_written: int = 0
    row_limit_reached: bool = False
    processed_bytes: int = field(init=False)
    committed_bytes: int = field(init=False)
    buffer: bytes = b""

    def __post_init__(self) -> None:
        resume_offset = max(0, self.context.resume_options.resume_offset)
        self.processed_bytes = resume_offset
        self.committed_bytes = resume_offset

    def result(self, error: str | None) -> tuple[list[dict[str, Any]], int, int, bool, str | None]:
        """Return the retained rows and counters in the legacy stream tuple shape."""
        return (
            self.retained_rows,
            self.rows_fetched,
            self.rows_written,
            self.row_limit_reached,
            error,
        )

    async def flush_pending_rows(self, committed_boundary: int) -> None:
        """Commit the bounded payload and durable byte boundary in one owner transaction."""
        handler = self.context.row_batch_handler
        progress_handler = self.context.resume_options.row_progress_handler
        pending_rows = list(self.pending_rows)
        rows_written = self.rows_written
        committed_bytes = self.committed_bytes
        scope = monolith_override("bulk_parallel", bulk_parallel).batch_transaction(monolith_module(), progress_handler)
        async with (
            monolith_override("bulk_parallel", bulk_parallel).write_slot(monolith_module(), self.context.source_record),
            scope,
        ):
            if handler and pending_rows:
                rows_written += await handler(self.context.model, pending_rows)
            if progress_handler and committed_boundary > committed_bytes:
                await progress_handler(rows_written, committed_boundary)
                committed_bytes = committed_boundary
        # Failed/cancelled checkpoints cannot discard pending input or advance
        # the in-memory boundary after their payload transaction rolled back.
        if handler:
            self.pending_rows.clear()
        self.rows_written = rows_written
        self.committed_bytes = committed_bytes

    def handle_line(self, raw_line: bytes) -> str | None:
        """Parse and stage one NDJSON resource without changing error semantics."""
        line = raw_line.strip()
        if not line:
            return None
        try:
            resource = monolith_override("json", json).loads(line.decode("utf-8-sig", errors="replace"))
        except monolith_override("json", json).JSONDecodeError:
            return "invalid_ndjson"
        progress_handler = self.context.resume_options.row_progress_handler
        if not isinstance(resource, dict):
            return "invalid_ndjson" if progress_handler is not None else None
        if resource.get("resourceType") != self.context.resource_type:
            return "bulk_export_output_resource_type_mismatch" if progress_handler is not None else None
        parsed = self._parse_resource(resource)
        if not parsed or parsed[0] is not self.context.model:
            return None
        parsed_row = parsed[1]
        self.rows_fetched += 1
        if self.context.retain_rows:
            self.retained_rows.append(parsed_row)
        if self.context.row_batch_handler:
            self.pending_rows.append(parsed_row)
        self.row_limit_reached = not monolith_attr("_can_limit_accept_more")(
            self.rows_fetched, self.context.per_resource_limit
        )
        return None

    def _parse_resource(self, resource: dict[str, Any]) -> tuple[type, dict[str, Any]] | None:
        context = self.context
        log_identity = monolith_override("_bulk_capability_log_identity", _bulk_capability_log_identity)(context.url)
        return monolith_attr("parse_fhir_resource")(
            context.source_record["source_id"],
            resource,
            resource_url=log_identity,
            acquisition=monolith_attr("FHIRAcquisitionContext")(
                fetch_url=log_identity,
                fetch_mode="bulk_ndjson",
                semantic_projection_as_of=(
                    monolith_override("_source_semantic_projection_as_of", _source_semantic_projection_as_of)(
                        context.source_record
                    )
                ),
            ),
            run_id=context.run_id,
            normalize_location_contacts=not (context.resource_type == "Location" and context.row_batch_handler),
        )


async def _consume_bulk_stream_chunk(state: _BulkOutputStreamState, chunk: bytes) -> tuple[bool, str | None]:
    state.buffer += chunk
    while b"\n" in state.buffer:
        line, state.buffer = state.buffer.split(b"\n", 1)
        state.processed_bytes += len(line) + 1
        error = state.handle_line(line)
        if error:
            return True, error
        context = state.context
        if context.row_batch_handler and len(state.pending_rows) >= max(1, context.row_batch_size):
            await state.flush_pending_rows(state.processed_bytes)
        if state.row_limit_reached:
            await state.flush_pending_rows(state.processed_bytes)
            return True, None
    return False, None


async def _read_bulk_output_response(
    response: Any,
    state: _BulkOutputStreamState,
) -> tuple[list[dict[str, Any]], int, int, bool, str | None]:
    response_error = monolith_override("_bulk_response_error_for_request", _bulk_response_error_for_request)(
        response, state.context.resume_options
    )
    if response_error:
        return state.result(response_error)
    async for chunk in response.content.iter_chunked(monolith_attr("READ_CHUNK_BYTES")):
        cancel_probe = state.context.resume_options.cancel_probe
        if cancel_probe is not None:
            await cancel_probe()
        complete, error = await monolith_override("_consume_bulk_stream_chunk", _consume_bulk_stream_chunk)(
            state, chunk
        )
        if complete:
            return state.result(error)
    if state.buffer:
        state.processed_bytes += len(state.buffer)
        error = state.handle_line(state.buffer)
        if error:
            return state.result(error)
    expected_length = state.context.resume_options.expected_content_length
    if expected_length is not None and state.processed_bytes != expected_length:
        return state.result("bulk_export_output_length_mismatch")
    await state.flush_pending_rows(state.processed_bytes)
    if state.context.bulk_observation is not None and state.context.resume_options.resume_offset == 0:
        monolith_override("incremental_baseline", incremental_baseline).observe_http_bulk_headers(
            state.context.bulk_observation,
            response,
            state.rows_fetched,
            resource_type=state.context.resource_type,
            output_url=state.context.url,
        )
    return state.result(None)


async def _stream_bulk_output_response(
    context: _BulkOutputStreamContext,
    state: _BulkOutputStreamState,
) -> tuple[list[dict[str, Any]], int, int, bool, str | None]:
    cancel_probe = context.resume_options.cancel_probe
    if cancel_probe is not None:
        await cancel_probe()
    output_request = monolith_override("_bulk_output_stream_request", _bulk_output_stream_request)(
        context.source_record,
        context.url,
        requires_access_token=context.requires_access_token,
        resume_options=context.resume_options,
    )
    monolith_override("_bulk_export_log", _bulk_export_log)(
        "stream_start",
        source_id=context.source_record.get("source_id"),
        resource=context.resource_type,
        output_url=monolith_override("_bulk_capability_log_identity", _bulk_capability_log_identity)(context.url),
        row_batch_size=context.row_batch_size,
    )
    client_timeout = monolith_override("aiohttp", aiohttp).ClientTimeout(
        total=None,
        sock_connect=context.timeout,
        sock_read=context.timeout,
    )
    async with monolith_override("bulk_parallel", bulk_parallel).request(
        monolith_module(),
        context.source_record,
        context.session,
        output_request.fetch_url,
        headers=output_request.headers_by_name,
        timeout=client_timeout,
        allow_redirects=False,
        ssl=monolith_attr("_ssl_context")(),
    ) as response:
        return await monolith_override("_read_bulk_output_response", _read_bulk_output_response)(response, state)


def _bulk_stream_error(exc: Exception) -> str | None:
    if isinstance(exc, ValueError):
        return str(exc)
    if isinstance(exc, RuntimeError):
        error = str(exc)
        if error in monolith_attr("BULK_EXPORT_FENCING_ERRORS"):
            return None
        if error == monolith_attr("BULK_EXPORT_STATUS_DEADLINE_EXCEEDED"):
            return error
        return monolith_override("_bulk_transport_error", _bulk_transport_error)(exc)
    if isinstance(exc, OSError):
        if str(exc) == "bulk_export_non_public_dns_address":
            return "bulk_export_non_public_dns_address"
        return monolith_override("_bulk_transport_error", _bulk_transport_error)(exc)
    if "bulk_export_non_public_dns_address" in str(exc):
        return "bulk_export_non_public_dns_address"
    return monolith_override("_bulk_transport_error", _bulk_transport_error)(exc)


async def _stream_bulk_export_output_rows(
    session: aiohttp.ClientSession,
    source_record: dict[str, Any],
    url: str,
    **stream_fields: Any,
) -> tuple[list[dict[str, Any]], int, int, bool, str | None]:
    """Stream bulk export output rows without retaining the full export in memory."""
    context = monolith_override("_BulkOutputStreamContext", _BulkOutputStreamContext)(
        session=session,
        source_record=source_record,
        url=url,
        **stream_fields,
    )
    state = monolith_override("_BulkOutputStreamState", _BulkOutputStreamState)(context)
    try:
        return await monolith_override("_stream_bulk_output_response", _stream_bulk_output_response)(context, state)
    except (
        monolith_override("asyncio", asyncio).CancelledError,
        monolith_override("ImportCancelledError", ImportCancelledError),
        monolith_override("ResourceImportControlPlaneFailure", ResourceImportControlPlaneFailure),
    ):
        raise
    except Exception as exc:
        error = monolith_override("_bulk_stream_error", _bulk_stream_error)(exc)
        if error is None:
            raise
        return state.result(error)

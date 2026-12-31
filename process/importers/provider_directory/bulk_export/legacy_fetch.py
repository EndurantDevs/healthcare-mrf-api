# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Legacy bulk export acquisition flow and unified bulk export resource fetch entrypoint."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from functools import partial
from typing import Any

import aiohttp

from process import provider_directory_incremental_baseline as incremental_baseline
from process.importers.provider_directory.bulk_export.checkpoint_runner import (
    _fetch_checkpointed_bulk_export_resource_rows,
)
from process.importers.provider_directory.bulk_export.http_probe import (
    _bulk_capability_log_identity,
    _bulk_export_log,
    _bulk_export_log_url,
    _bulk_http_get_json,
)
from process.importers.provider_directory.bulk_export.manifest import (
    _bulk_export_output_urls,
    _bulk_export_payload_error,
    _is_bulk_export_status_payload,
    _should_bulk_export_pre_stream_fallback,
)
from process.importers.provider_directory.bulk_export.output_stream import _stream_bulk_export_output_rows
from process.importers.provider_directory.bulk_export.polling import (
    _bulk_cancel_probe,
    _bulk_deadline_at,
    _bulk_export_poll_outputs,
)
from process.importers.provider_directory.bulk_export.security import (
    _bulk_client_session,
    _bulk_export_start_url,
    _is_durable_bulk_checkpoint_context,
    _resolved_bulk_export_status_url,
)
from process.importers.provider_directory.compat import monolith_attr, monolith_override
from process.importers.provider_directory.pagination import (
    DEFAULT_BULK_EXPORT_MAX_PENDING_SECONDS,
    BulkExportFetchOptions,
    BulkExportRuntimeOptions,
    BulkExportStreamState,
    BulkOutputResumeOptions,
)
from process.provider_directory_fetch_types import ResourceFetchResult

__all__ = (
    "_LegacyBulkExportOutputs",
    "_checkpointed_bulk_fetch_options",
    "_collect_legacy_bulk_export_outputs",
    "_fetch_bulk_export_resource_rows",
    "_fetch_legacy_bulk_export_resource_rows",
    "_legacy_bulk_cancel_probe",
    "_legacy_bulk_export_outputs",
    "_legacy_bulk_export_result",
    "_poll_legacy_bulk_export_outputs",
    "_ready_legacy_bulk_export_outputs",
)


_LegacyBulkExportOutputs = tuple[list[str], bool | None, int]


def _legacy_bulk_cancel_probe(
    runtime_options: BulkExportRuntimeOptions,
) -> Callable[[], Awaitable[None]]:
    """Build the cancellation probe shared by legacy bulk requests."""

    return monolith_override("partial", partial)(
        monolith_override("_bulk_cancel_probe", _bulk_cancel_probe),
        runtime_options.cancel_ctx,
        runtime_options.cancel_task,
        monolith_override("_bulk_deadline_at", _bulk_deadline_at)(runtime_options.deadline_seconds),
    )


def _legacy_bulk_export_result(
    model: type,
    stream_state: BulkExportStreamState,
    polls: int,
    *,
    has_next_url_remaining: bool | None = None,
    fetch_diagnostic: dict[str, Any] | None = None,
) -> ResourceFetchResult:
    """Build the legacy bulk result without changing its accounting contract."""

    is_complete = not stream_state.error and not stream_state.row_limit_reached
    return monolith_override("ResourceFetchResult", ResourceFetchResult)(
        model=model,
        rows=stream_state.retained_resource_rows,
        rows_fetched=stream_state.rows_fetched_this_run,
        rows_written=stream_state.rows_written_this_run,
        pages_fetched=stream_state.outputs_processed + polls,
        complete=is_complete,
        row_limit_reached=stream_state.row_limit_reached,
        page_limit_reached=False,
        hard_page_limit_reached=False,
        next_url_remaining=(
            stream_state.row_limit_reached if has_next_url_remaining is None else has_next_url_remaining
        ),
        error=stream_state.error,
        fetch_mode="bulk_export",
        fetch_diagnostic=fetch_diagnostic if is_complete else None,
    )


def _ready_legacy_bulk_export_outputs(
    response_payload: dict[str, Any] | None,
    resource_type: str,
    model: type,
) -> _LegacyBulkExportOutputs | ResourceFetchResult | None:
    """Read output URLs from an immediately ready bulk response."""

    if (
        not monolith_override("_is_bulk_export_status_payload", _is_bulk_export_status_payload)(response_payload)
        or response_payload is None
    ):
        return None
    output_urls = monolith_override("_bulk_export_output_urls", _bulk_export_output_urls)(
        response_payload, resource_type
    )
    requires_access_token = (
        response_payload["requiresAccessToken"]
        if isinstance(response_payload.get("requiresAccessToken"), bool)
        else None
    )
    payload_error = monolith_override("_bulk_export_payload_error", _bulk_export_payload_error)(response_payload)
    if payload_error and not output_urls:
        return monolith_override("_legacy_bulk_export_result", _legacy_bulk_export_result)(
            model,
            monolith_override("BulkExportStreamState", BulkExportStreamState)(error=payload_error),
            1,
        )
    return output_urls, requires_access_token, 0


async def _poll_legacy_bulk_export_outputs(
    session: aiohttp.ClientSession,
    source_record: dict[str, Any],
    resource_type: str,
    model: type,
    start_url: str,
    status_location: str | None,
    timeout: int,
    cancel_probe: Callable[[], Awaitable[None]],
) -> _LegacyBulkExportOutputs | ResourceFetchResult:
    """Resolve and poll one accepted legacy bulk export."""

    try:
        status_url = monolith_override("_resolved_bulk_export_status_url", _resolved_bulk_export_status_url)(
            source_record,
            start_url,
            status_location,
        )
    except ValueError as exc:
        return monolith_override("_legacy_bulk_export_result", _legacy_bulk_export_result)(
            model,
            monolith_override("BulkExportStreamState", BulkExportStreamState)(error=str(exc)),
            1,
        )
    output_urls, poll_error, polls = await monolith_override("_bulk_export_poll_outputs", _bulk_export_poll_outputs)(
        session,
        source_record,
        status_url,
        resource_type=resource_type,
        timeout=timeout,
        cancel_probe=cancel_probe,
    )
    if poll_error is not None:
        return monolith_override("_legacy_bulk_export_result", _legacy_bulk_export_result)(
            model,
            monolith_override("BulkExportStreamState", BulkExportStreamState)(error=poll_error),
            max(1, polls),
            has_next_url_remaining=True,
        )
    return output_urls, None, polls


async def _legacy_bulk_export_outputs(
    session: aiohttp.ClientSession,
    source_record: dict[str, Any],
    resource_type: str,
    model: type,
    start_url: str,
    timeout: int,
    cancel_probe: Callable[[], Awaitable[None]],
) -> _LegacyBulkExportOutputs | ResourceFetchResult | None:
    """Start one legacy bulk export and return its output URLs."""

    status_code, headers, response_payload, error = await monolith_override("_bulk_http_get_json", _bulk_http_get_json)(
        session,
        source_record,
        start_url,
        timeout=timeout,
        prefer_async=True,
    )
    status_location = monolith_attr("_clean_text")(headers.get("content-location") or headers.get("location"))
    monolith_override("_bulk_export_log", _bulk_export_log)(
        "start",
        source_id=source_record.get("source_id"),
        resource=resource_type,
        status=status_code,
        error=error,
        start_url=monolith_override("_bulk_export_log_url", _bulk_export_log_url)(start_url),
        status_url=monolith_override("_bulk_capability_log_identity", _bulk_capability_log_identity)(status_location),
    )
    if monolith_override("_should_bulk_export_pre_stream_fallback", _should_bulk_export_pre_stream_fallback)(
        status_code, error
    ):
        return None
    if status_code == 200:
        return monolith_override("_ready_legacy_bulk_export_outputs", _ready_legacy_bulk_export_outputs)(
            response_payload,
            resource_type,
            model,
        )
    return await monolith_override("_poll_legacy_bulk_export_outputs", _poll_legacy_bulk_export_outputs)(
        session,
        source_record,
        resource_type,
        model,
        start_url,
        status_location,
        timeout,
        cancel_probe,
    )


async def _collect_legacy_bulk_export_outputs(
    output_urls: list[str],
    source_record: dict[str, Any],
    resource_type: str,
    model: type,
    polls: int,
    per_resource_limit: int,
    stream_output: Callable[..., Awaitable[tuple[list[dict[str, Any]], int, int, bool, str | None]]],
) -> ResourceFetchResult | None:
    """Collect legacy output rows while preserving bounded-stop semantics."""

    stream_state = monolith_override("BulkExportStreamState", BulkExportStreamState)()
    bulk_observation = monolith_override("incremental_baseline", incremental_baseline).CollectionScanObservation(
        mode="bulk_etag"
    )
    for output_url in output_urls:
        remaining_limit = (
            max(0, per_resource_limit - stream_state.rows_fetched_this_run) if per_resource_limit > 0 else 0
        )
        batch_rows, fetched, written, limited, error = await stream_output(
            output_url,
            per_resource_limit=remaining_limit,
            bulk_observation=bulk_observation,
        )
        stream_state.outputs_processed += 1
        monolith_override("_bulk_export_log", _bulk_export_log)(
            "stream_output",
            source_id=source_record.get("source_id"),
            resource=resource_type,
            fetched=fetched,
            written=written,
            limited=limited,
            error=error,
        )
        stream_state.retained_resource_rows.extend(batch_rows)
        stream_state.rows_fetched_this_run += fetched
        stream_state.rows_written_this_run += written
        if error:
            stream_state.error = error
            break
        if limited:
            stream_state.row_limit_reached = True
            break
    if stream_state.error and stream_state.rows_fetched_this_run == 0 and stream_state.rows_written_this_run == 0:
        return None
    return monolith_override("_legacy_bulk_export_result", _legacy_bulk_export_result)(
        model,
        stream_state,
        polls,
        fetch_diagnostic={"incremental_observation": bulk_observation.to_diagnostic_dict()},
    )


async def _fetch_legacy_bulk_export_resource_rows(
    source_record: dict[str, Any],
    resource_type: str,
    *,
    per_resource_limit: int,
    timeout: int,
    run_id: str | None,
    row_batch_handler: Callable[[type, list[dict[str, Any]]], Awaitable[int]] | None = None,
    runtime_options: BulkExportRuntimeOptions = BulkExportRuntimeOptions(),
) -> ResourceFetchResult | None:
    """Fetch rows from the non-checkpointed bulk export path."""

    model = monolith_attr("RESOURCE_MODELS_BY_TYPE").get(resource_type)
    start_url = monolith_override("_bulk_export_start_url", _bulk_export_start_url)(source_record, resource_type)
    if model is None or not start_url:
        return None
    cancel_probe = monolith_override("_legacy_bulk_cancel_probe", _legacy_bulk_cancel_probe)(runtime_options)
    await cancel_probe()
    async with monolith_override("_bulk_client_session", _bulk_client_session)() as session:
        output_result = await monolith_override("_legacy_bulk_export_outputs", _legacy_bulk_export_outputs)(
            session,
            source_record,
            resource_type,
            model,
            start_url,
            timeout,
            cancel_probe,
        )
        if not isinstance(output_result, tuple):
            return output_result
        output_urls, requires_access_token, polls = output_result
        stream_output = monolith_override("partial", partial)(
            monolith_override("_stream_bulk_export_output_rows", _stream_bulk_export_output_rows),
            session,
            source_record,
            model=model,
            resource_type=resource_type,
            timeout=timeout,
            run_id=run_id,
            row_batch_handler=row_batch_handler,
            row_batch_size=runtime_options.row_batch_size,
            retain_rows=runtime_options.retain_rows,
            requires_access_token=requires_access_token,
            resume_options=monolith_override("BulkOutputResumeOptions", BulkOutputResumeOptions)(
                row_progress_handler=None,
                resume_offset=0,
                expected_etag=None,
                expected_content_length=None,
                cancel_probe=cancel_probe,
            ),
        )
        return await monolith_override("_collect_legacy_bulk_export_outputs", _collect_legacy_bulk_export_outputs)(
            output_urls,
            source_record,
            resource_type,
            model,
            polls,
            per_resource_limit,
            stream_output,
        )


def _checkpointed_bulk_fetch_options(
    source_record: dict[str, Any],
    timeout: int,
    run_id: str | None,
    row_batch_handler: Callable[[type, list[dict[str, Any]]], Awaitable[int]],
    runtime_options: BulkExportRuntimeOptions,
) -> BulkExportFetchOptions:
    """Build the durable checkpoint options from shared runtime controls."""

    return monolith_override("BulkExportFetchOptions", BulkExportFetchOptions)(
        timeout=timeout,
        bulk_export_max_pending_seconds=max(
            1,
            int(
                source_record.get("_bulk_export_max_pending_seconds")
                or monolith_override("DEFAULT_BULK_EXPORT_MAX_PENDING_SECONDS", DEFAULT_BULK_EXPORT_MAX_PENDING_SECONDS)
            ),
        ),
        run_id=run_id,
        row_batch_handler=row_batch_handler,
        row_batch_size=runtime_options.row_batch_size,
        retain_rows=runtime_options.retain_rows,
        cancel_ctx=runtime_options.cancel_ctx,
        cancel_task=runtime_options.cancel_task,
        deadline_seconds=runtime_options.deadline_seconds,
    )


async def _fetch_bulk_export_resource_rows(
    source_record: dict[str, Any],
    resource_type: str,
    *,
    per_resource_limit: int,
    timeout: int,
    run_id: str | None,
    row_batch_handler: Callable[[type, list[dict[str, Any]]], Awaitable[int]] | None = None,
    runtime_options: BulkExportRuntimeOptions = BulkExportRuntimeOptions(),
) -> ResourceFetchResult | None:
    """Fetch bulk export resource rows for provider-directory ingestion."""

    checkpoint_context = source_record.get("_pagination_checkpoint_context")
    if (
        per_resource_limit <= 0
        and row_batch_handler is not None
        and monolith_override("_is_durable_bulk_checkpoint_context", _is_durable_bulk_checkpoint_context)(
            checkpoint_context
        )
    ):
        return await monolith_override(
            "_fetch_checkpointed_bulk_export_resource_rows", _fetch_checkpointed_bulk_export_resource_rows
        )(
            source_record,
            resource_type,
            checkpoint_context,
            monolith_override("_checkpointed_bulk_fetch_options", _checkpointed_bulk_fetch_options)(
                source_record,
                timeout,
                run_id,
                row_batch_handler,
                runtime_options,
            ),
        )
    return await monolith_override("_fetch_legacy_bulk_export_resource_rows", _fetch_legacy_bulk_export_resource_rows)(
        source_record,
        resource_type,
        per_resource_limit=per_resource_limit,
        timeout=timeout,
        run_id=run_id,
        row_batch_handler=row_batch_handler,
        runtime_options=runtime_options,
    )

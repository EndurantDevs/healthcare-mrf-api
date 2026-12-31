# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Bulk export status polling, pacing boundaries, deadlines, and manifest poll orchestration."""

from __future__ import annotations

import asyncio
import datetime
import time
from collections.abc import Awaitable, Callable, Mapping
from typing import Any

import aiohttp

from process import provider_directory_bulk_parallel as bulk_parallel
from process import provider_directory_fhir_response as fhir_response
from process.importers.provider_directory.bulk_export.http_probe import (
    _bulk_capability_log_identity,
    _bulk_export_log,
    _bulk_http_get_json,
)
from process.importers.provider_directory.bulk_export.manifest import (
    _bulk_export_now_utc,
    _bulk_export_output_urls,
    _bulk_export_payload_error,
    _bulk_export_pending_deadline,
    _bulk_export_retry_after_seconds,
    _bulk_export_utc_datetime,
    _is_bulk_export_status_payload,
    _retry_after_seconds,
)
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.ingestion import _raise_if_resource_import_cancelled
from process.importers.provider_directory.pagination import BulkExportPollContext, BulkExportPollOptions

__all__ = (
    "_bulk_cancel_probe",
    "_bulk_checkpoint_runtime_probe",
    "_bulk_deadline_at",
    "_bulk_export_finished_poll_result",
    "_bulk_export_log_poll_error",
    "_bulk_export_log_poll_http_error",
    "_bulk_export_pending_poll_times",
    "_bulk_export_poll_context",
    "_bulk_export_poll_manifest",
    "_bulk_export_poll_outputs",
    "_bulk_export_poll_ready_result",
    "_bulk_export_poll_settings",
    "_bulk_export_poll_timeout",
    "_bulk_export_sleep_after_poll_wait",
    "_handle_bulk_export_pending_poll",
    "_next_bulk_export_poll_at",
    "_wait_for_bulk_export_poll_boundary",
)


def _bulk_export_poll_settings() -> tuple[int, int]:
    return (
        monolith_attr("_env_int")(
            "HLTHPRT_PROVIDER_DIRECTORY_BULK_EXPORT_MAX_POLLS",
            monolith_attr("DEFAULT_BULK_EXPORT_MAX_POLLS"),
        ),
        monolith_attr("DEFAULT_BULK_EXPORT_POLL_SECONDS"),
    )


def _bulk_deadline_at(deadline_seconds: int) -> float | None:
    return monolith_override("time", time).monotonic() + max(1, deadline_seconds) if deadline_seconds > 0 else None


async def _bulk_cancel_probe(
    cancel_ctx: dict[str, Any] | None,
    cancel_task: dict[str, Any] | None,
    deadline_at: float | None,
) -> None:
    if cancel_ctx is not None:
        await monolith_override("_raise_if_resource_import_cancelled", _raise_if_resource_import_cancelled)(
            cancel_ctx, cancel_task
        )
    if deadline_at is not None and monolith_override("time", time).monotonic() >= deadline_at:
        raise RuntimeError(monolith_attr("BULK_EXPORT_STATUS_DEADLINE_EXCEEDED"))


async def _bulk_checkpoint_runtime_probe(
    ownership_probe: Callable[[], Awaitable[None]],
    cancel_ctx: dict[str, Any] | None,
    cancel_task: dict[str, Any] | None,
    deadline_at: float | None,
) -> None:
    await ownership_probe()
    await monolith_override("_bulk_cancel_probe", _bulk_cancel_probe)(cancel_ctx, cancel_task, deadline_at)


def _bulk_export_poll_timeout(
    source_record: Mapping[str, Any],
    resource_type: str,
    max_polls: int,
    status_url: str,
) -> tuple[None, str, int]:
    """Log and return the terminal Bulk Data poll-timeout result."""
    final_poll_count = max(1, max_polls)
    monolith_override("_bulk_export_log", _bulk_export_log)(
        "poll_timeout",
        source_id=source_record.get("source_id"),
        resource=resource_type,
        polls=final_poll_count,
        max_polls=max_polls,
        status_url=monolith_override("_bulk_capability_log_identity", _bulk_capability_log_identity)(status_url),
    )
    return None, "bulk_export_timeout", final_poll_count


async def _bulk_export_poll_outputs(
    session: aiohttp.ClientSession,
    source_record: dict[str, Any],
    status_url: str,
    *,
    resource_type: str,
    timeout: int,
    cancel_probe: Callable[[], Awaitable[None]] | None = None,
) -> tuple[list[str] | None, str | None, int]:
    """Poll a Bulk Data status URL until output URLs, an error, or timeout."""
    max_polls, poll_seconds = monolith_override("_bulk_export_poll_settings", _bulk_export_poll_settings)()
    for poll in range(1, max(1, max_polls) + 1):
        if cancel_probe is not None:
            await cancel_probe()
        status_code, headers, status_payload, error = await monolith_override(
            "_bulk_http_get_json", _bulk_http_get_json
        )(session, source_record, status_url, timeout=timeout)
        if error:
            await monolith_override("fhir_response", fhir_response).clear_bulk_export_wait(has_primary_error=True)
            monolith_override("_bulk_export_log_poll_error", _bulk_export_log_poll_error)(
                source_record, resource_type, poll, max_polls, error
            )
            return None, error, poll
        if status_code == 202:
            await monolith_override("_bulk_export_sleep_after_poll_wait", _bulk_export_sleep_after_poll_wait)(
                source_record, resource_type, poll, max_polls, headers, poll_seconds, status_url
            )
            if cancel_probe is not None:
                await cancel_probe()
            continue
        if status_code == 200:
            output_urls, payload_error = monolith_override(
                "_bulk_export_poll_ready_result", _bulk_export_poll_ready_result
            )(source_record, resource_type, poll, status_payload)
            await monolith_override("fhir_response", fhir_response).clear_bulk_export_wait(
                has_primary_error=bool(payload_error)
            )
            return output_urls, payload_error, poll
        await monolith_override("fhir_response", fhir_response).clear_bulk_export_wait(has_primary_error=True)
        monolith_override("_bulk_export_log_poll_http_error", _bulk_export_log_poll_http_error)(
            source_record, resource_type, poll, status_code
        )
        return None, f"bulk_export_status_http_{status_code}", poll
    await monolith_override("fhir_response", fhir_response).clear_bulk_export_wait(has_primary_error=True)
    return monolith_override("_bulk_export_poll_timeout", _bulk_export_poll_timeout)(
        source_record, resource_type, max_polls, status_url
    )


def _bulk_export_pending_poll_times(
    options: BulkExportPollOptions,
) -> tuple[datetime.datetime | None, datetime.datetime | None]:
    pending_deadline = (
        monolith_override("_bulk_export_pending_deadline", _bulk_export_pending_deadline)(
            options.accepted_at,
            options.max_pending_seconds,
        )
        if options.accepted_at is not None
        else None
    )
    next_poll_at = (
        monolith_override("_bulk_export_utc_datetime", _bulk_export_utc_datetime)(
            options.next_poll_at,
            error="bulk_export_checkpoint_next_poll_at_invalid",
        )
        if options.next_poll_at is not None
        else None
    )
    return pending_deadline, next_poll_at


async def _wait_for_bulk_export_poll_boundary(
    next_poll_at: datetime.datetime | None,
    pending_deadline: datetime.datetime | None,
) -> str | None:
    current_time = monolith_override("_bulk_export_now_utc", _bulk_export_now_utc)()
    if pending_deadline is not None and current_time >= pending_deadline:
        return monolith_attr("BULK_EXPORT_STATUS_DEADLINE_EXCEEDED")
    if next_poll_at is None or current_time >= next_poll_at:
        return None
    sleep_until = min(next_poll_at, pending_deadline) if pending_deadline is not None else next_poll_at
    await monolith_override("asyncio", asyncio).sleep(max(0.0, (sleep_until - current_time).total_seconds()))
    if (
        pending_deadline is not None
        and monolith_override("_bulk_export_now_utc", _bulk_export_now_utc)() >= pending_deadline
    ):
        return monolith_attr("BULK_EXPORT_STATUS_DEADLINE_EXCEEDED")
    return None


def _next_bulk_export_poll_at(
    retry_after: str | None,
    poll_seconds: int,
    current_time: datetime.datetime,
    pending_deadline: datetime.datetime | None,
) -> datetime.datetime:
    retry_after_seconds = monolith_override("_bulk_export_retry_after_seconds", _bulk_export_retry_after_seconds)(
        retry_after,
        now_utc=current_time,
    )
    delay_seconds = retry_after_seconds if retry_after_seconds is not None else max(0, poll_seconds)
    next_poll_at = current_time + monolith_override("datetime", datetime).timedelta(seconds=delay_seconds)
    return min(next_poll_at, pending_deadline) if pending_deadline is not None else next_poll_at


async def _handle_bulk_export_pending_poll(
    context: BulkExportPollContext,
    headers: dict[str, str],
    poll: int,
) -> tuple[datetime.datetime | None, str | None]:
    return await monolith_override("fhir_response", fhir_response).handle_bulk_export_pending_poll(
        monolith_module(), context, headers, poll
    )


def _bulk_export_finished_poll_result(
    context: BulkExportPollContext,
    poll: int,
    status_code: int | None,
    status_payload: dict[str, Any] | None,
    request_error: str | None,
) -> tuple[dict[str, Any] | None, str | None, int]:
    if request_error:
        monolith_override("_bulk_export_log_poll_error", _bulk_export_log_poll_error)(
            context.source_record,
            context.resource_type,
            poll,
            context.poll_limit,
            request_error,
        )
        return None, request_error, poll
    if status_code == 200:
        if not monolith_override("_is_bulk_export_status_payload", _is_bulk_export_status_payload)(status_payload):
            return None, "bulk_export_status_non_bulk_payload", poll
        return (
            status_payload,
            monolith_override("_bulk_export_payload_error", _bulk_export_payload_error)(status_payload),
            poll,
        )
    monolith_override("_bulk_export_log_poll_http_error", _bulk_export_log_poll_http_error)(
        context.source_record,
        context.resource_type,
        poll,
        status_code,
    )
    return None, f"bulk_export_status_http_{status_code}", poll


def _bulk_export_poll_context(
    source_record: dict[str, Any],
    resource_type: str,
    status_url: str,
    options: BulkExportPollOptions,
) -> tuple[BulkExportPollContext, datetime.datetime | None]:
    max_polls, poll_seconds = monolith_override("_bulk_export_poll_settings", _bulk_export_poll_settings)()
    pending_deadline, next_poll_at = monolith_override(
        "_bulk_export_pending_poll_times", _bulk_export_pending_poll_times
    )(options)
    return (
        monolith_override("BulkExportPollContext", BulkExportPollContext)(
            source_record=source_record,
            resource_type=resource_type,
            status_url=status_url,
            poll_limit=max(1, max_polls),
            poll_seconds=poll_seconds,
            pending_deadline=pending_deadline,
            options=options,
        ),
        next_poll_at,
    )


async def _bulk_export_poll_manifest(
    session: aiohttp.ClientSession,
    source_record: dict[str, Any],
    status_url: str,
    *,
    resource_type: str,
    timeout: int,
    poll_options: BulkExportPollOptions | None = None,
) -> tuple[dict[str, Any] | None, str | None, int]:
    """Poll one accepted export while extending its ownership lease."""
    options = poll_options or monolith_override("BulkExportPollOptions", BulkExportPollOptions)()
    try:
        context, next_poll_at = monolith_override("_bulk_export_poll_context", _bulk_export_poll_context)(
            source_record, resource_type, status_url, options
        )
    except ValueError as exc:
        return None, str(exc), 0
    for poll in range(1, context.poll_limit + 1):
        if options.cancel_probe is not None:
            await options.cancel_probe()
        wait_error = await monolith_override(
            "_wait_for_bulk_export_poll_boundary", _wait_for_bulk_export_poll_boundary
        )(next_poll_at, context.pending_deadline)
        if wait_error:
            await monolith_override("fhir_response", fhir_response).clear_bulk_export_wait(has_primary_error=True)
            return None, wait_error, poll - 1
        if options.cancel_probe is not None:
            await options.cancel_probe()
        status_code, headers, status_payload, request_error = await monolith_override(
            "bulk_parallel", bulk_parallel
        ).poll_response(monolith_module(), session, context, timeout)
        if options.lease_handler:
            await options.lease_handler()
        if status_code == 202 and request_error is None:
            next_poll_at, wait_error = await monolith_override(
                "_handle_bulk_export_pending_poll", _handle_bulk_export_pending_poll
            )(context, headers, poll)
            if wait_error:
                await monolith_override("fhir_response", fhir_response).clear_bulk_export_wait(has_primary_error=True)
                return None, wait_error, poll
            continue
        await monolith_override("bulk_parallel", bulk_parallel).persist_rate_limit(
            monolith_module(), context, status_code, headers, request_error
        )
        poll_result = monolith_override("_bulk_export_finished_poll_result", _bulk_export_finished_poll_result)(
            context, poll, status_code, status_payload, request_error
        )
        await monolith_override("fhir_response", fhir_response).clear_bulk_export_wait(
            has_primary_error=bool(poll_result[1])
        )
        return poll_result
    return None, "bulk_export_timeout", context.poll_limit


def _bulk_export_log_poll_error(
    source: dict[str, Any],
    resource_type: str,
    poll: int,
    max_polls: int,
    error: str,
) -> None:
    monolith_override("_bulk_export_log", _bulk_export_log)(
        "poll_error",
        source_id=source.get("source_id"),
        resource=resource_type,
        poll=poll,
        max_polls=max_polls,
        error=error,
    )


async def _bulk_export_sleep_after_poll_wait(
    source: dict[str, Any],
    resource_type: str,
    poll: int,
    max_polls: int,
    headers: dict[str, str],
    poll_seconds: int,
    status_url: str,
) -> None:
    if poll >= max(1, max_polls):
        return
    retry_seconds = monolith_override("_retry_after_seconds", _retry_after_seconds)(headers.get("retry-after"))
    sleep_seconds = retry_seconds or poll_seconds
    wait_callback = monolith_override("fhir_response", fhir_response).BULK_EXPORT_WAIT_CALLBACK.get()
    if wait_callback is not None:
        observed_at = monolith_override("_bulk_export_now_utc", _bulk_export_now_utc)()
        next_poll_at = observed_at + monolith_override("datetime", datetime).timedelta(seconds=sleep_seconds)
        obs = monolith_override("fhir_response", fhir_response).bulk_export_wait_observation(
            resource_type, observed_at, next_poll_at
        )
        await wait_callback(obs)
    if poll == 1 or poll % 10 == 0:
        log_id = monolith_override("_bulk_capability_log_identity", _bulk_capability_log_identity)(status_url)
        fields = {"source_id": source.get("source_id"), "resource": resource_type, "poll": poll, "max_polls": max_polls}
        monolith_override("_bulk_export_log", _bulk_export_log)(
            "poll_wait", **fields, status=202, sleep_seconds=sleep_seconds, status_url=log_id
        )
    await monolith_override("asyncio", asyncio).sleep(sleep_seconds)


def _bulk_export_poll_ready_result(
    source: dict[str, Any],
    resource_type: str,
    poll: int,
    payload: dict[str, Any] | None,
) -> tuple[list[str] | None, str | None]:
    if not monolith_override("_is_bulk_export_status_payload", _is_bulk_export_status_payload)(payload):
        monolith_override("_bulk_export_log", _bulk_export_log)(
            "poll_invalid_payload",
            source_id=source.get("source_id"),
            resource=resource_type,
            poll=poll,
            status=200,
        )
        return None, "bulk_export_status_non_bulk_payload"
    output_urls = monolith_override("_bulk_export_output_urls", _bulk_export_output_urls)(payload, resource_type)
    payload_error = monolith_override("_bulk_export_payload_error", _bulk_export_payload_error)(payload)
    monolith_override("_bulk_export_log", _bulk_export_log)(
        "poll_ready",
        source_id=source.get("source_id"),
        resource=resource_type,
        poll=poll,
        status=200,
        outputs=len(output_urls),
        payload_error=payload_error,
    )
    if payload_error and not output_urls:
        return None, payload_error
    return output_urls, None


def _bulk_export_log_poll_http_error(
    source: dict[str, Any],
    resource_type: str,
    poll: int,
    status_code: int | None,
) -> None:
    monolith_override("_bulk_export_log", _bulk_export_log)(
        "poll_http_error",
        source_id=source.get("source_id"),
        resource=resource_type,
        poll=poll,
        status=status_code,
    )

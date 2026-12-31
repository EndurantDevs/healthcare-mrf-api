# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PractitionerRole reverse-lookup scanning (sequential and concurrent)."""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass, field, replace
from typing import Any

from db.models import ProviderDirectoryPractitionerRole
from process.importers.provider_directory.acquisition.http_fetch import _fetch_source_json
from process.importers.provider_directory.acquisition.pagination_links import (
    _bundle_entries,
    _next_link,
    _resolved_fhir_next_url,
    _rest_bundle_acquisition,
)
from process.importers.provider_directory.compat import monolith_attr, monolith_override
from process.importers.provider_directory.pagination.models import (
    ScanPractitionerRoleFetchOptions,
    _PractitionerRoleReverseLookupRequest,
    _StreamedResourceRowBuffer,
)
from process.provider_directory_fetch_types import ResourceFetchResult

__all__ = (
    "_build_role_lookup_result",
    "_fetch_scan_practitioner_role_rows",
    "_fetch_scan_practitioner_role_rows_concurrent",
    "_is_lookup_deadline_elapsed",
    "_new_role_lookup_request",
    "_new_role_lookup_state",
    "_parse_practitioner_role_reverse_lookup_rows",
    "_role_lookup_page_limit",
    "_run_role_lookup_tasks",
    "_scan_practitioner_role_reverse_lookup_concurrency",
)


@dataclass
class _ScanRoleLookupState:
    """Mutable state for sequential PractitionerRole reverse-lookup scanning."""

    model: type
    stream_buffer: _StreamedResourceRowBuffer
    resource_timeout: int
    deadline_at: float | None
    max_pages: int
    seen_role_ids: set[str] | None
    retained_role_rows: list[dict[str, Any]] = field(default_factory=list)
    seed_count: int = 0
    rows_fetched: int = 0
    pages: int = 0
    has_reached_row_limit: bool = False
    has_reached_page_limit: bool = False
    has_reached_hard_page_limit: bool = False
    has_next_url: bool = False
    is_deadline_reached: bool = False
    error_message: str | None = None
    reverse_error_count: int = 0


def _is_scan_role_lookup_stopped(state: _ScanRoleLookupState) -> bool:
    return (
        state.has_reached_row_limit
        or state.has_reached_page_limit
        or state.has_reached_hard_page_limit
        or state.is_deadline_reached
    )


async def _consume_scan_role_bundle_entries(
    state: _ScanRoleLookupState,
    source_record: dict[str, Any],
    options: ScanPractitionerRoleFetchOptions,
    entries: list[dict[str, Any]],
    request_url: str,
) -> None:
    parse_resource = monolith_attr("parse_fhir_resource")
    clean_text = monolith_attr("_clean_text")
    can_accept_more = monolith_attr("_can_limit_accept_more")
    rest_acquisition = monolith_override("_rest_bundle_acquisition", _rest_bundle_acquisition)
    for entry_index, entry in enumerate(entries):
        parsed = parse_resource(
            source_record["source_id"],
            entry["resource"],
            resource_url=clean_text(entry.get("fullUrl")),
            acquisition=rest_acquisition(entry, request_url, source_record),
            run_id=options.run_id,
        )
        if not parsed:
            continue
        parsed_model, practitioner_role_row = parsed
        if parsed_model is not state.model:
            continue
        role_id = clean_text(practitioner_role_row.get("resource_id"))
        if not role_id:
            continue
        if state.seen_role_ids is not None and role_id in state.seen_role_ids:
            continue
        if state.seen_role_ids is not None:
            state.seen_role_ids.add(role_id)
        if options.retain_rows:
            state.retained_role_rows.append(practitioner_role_row)
        await state.stream_buffer.add(practitioner_role_row)
        state.rows_fetched += 1
        if not can_accept_more(state.rows_fetched, options.per_resource_limit):
            state.has_reached_row_limit = entry_index < len(entries) - 1
            break


def _has_scan_role_page_stop(
    state: _ScanRoleLookupState,
    options: ScanPractitionerRoleFetchOptions,
) -> bool:
    clock = monolith_override("time", time)
    if state.deadline_at is not None and clock.monotonic() >= state.deadline_at:
        state.is_deadline_reached = True
        state.has_next_url = True
        return True
    if options.page_limit > 0 and state.pages >= options.page_limit:
        state.has_reached_page_limit = True
        state.has_next_url = True
        return True
    if state.max_pages > 0 and state.pages >= state.max_pages:
        state.has_reached_hard_page_limit = True
        state.has_next_url = True
        return True
    return False


async def _fetch_scan_role_seed_pages(
    state: _ScanRoleLookupState,
    source_record: dict[str, Any],
    options: ScanPractitionerRoleFetchOptions,
    start_url: str | None,
) -> None:
    can_accept_more = monolith_attr("_can_limit_accept_more")
    fetch_source_json = monolith_override("_fetch_source_json", _fetch_source_json)
    bundle_entries_fn = monolith_override("_bundle_entries", _bundle_entries)
    next_link_fn = monolith_override("_next_link", _next_link)
    resolved_next_url_fn = monolith_override("_resolved_fhir_next_url", _resolved_fhir_next_url)
    url = start_url
    while url and can_accept_more(state.rows_fetched, options.per_resource_limit):
        if options.cancel_ctx is not None:
            await monolith_attr("_raise_if_resource_import_cancelled")(options.cancel_ctx, options.cancel_task)
        if _has_scan_role_page_stop(state, options):
            break
        status_code, response_payload, error, _elapsed = await fetch_source_json(
            source_record, url, timeout=state.resource_timeout
        )
        if status_code != 200 or error:
            current_error = error or f"http_{status_code}"
            state.reverse_error_count += 1
            state.error_message = f"reverse_lookup_errors_{state.reverse_error_count}_last_{current_error}"
            break
        if not response_payload or response_payload.get("resourceType") != "Bundle":
            state.reverse_error_count += 1
            state.error_message = f"reverse_lookup_errors_{state.reverse_error_count}_last_non_bundle_payload"
            break
        state.pages += 1
        await _consume_scan_role_bundle_entries(state, source_record, options, bundle_entries_fn(response_payload), url)
        next_link = next_link_fn(response_payload)
        try:
            url = resolved_next_url_fn(source_record, url, next_link)
        except ValueError as exc:
            state.reverse_error_count += 1
            state.error_message = f"reverse_lookup_errors_{state.reverse_error_count}_last_{exc}"
            state.has_next_url = True
            break
        if not can_accept_more(state.rows_fetched, options.per_resource_limit) and url:
            state.has_reached_row_limit = True
            state.has_next_url = True
            break


def _scan_role_lookup_result(state: _ScanRoleLookupState) -> ResourceFetchResult:
    if state.seed_count == 0:
        return ResourceFetchResult(
            model=state.model,
            rows=[],
            rows_fetched=0,
            rows_written=0,
            pages_fetched=0,
            complete=False,
            row_limit_reached=False,
            page_limit_reached=False,
            hard_page_limit_reached=False,
            next_url_remaining=False,
            error=monolith_attr("SCAN_PRACTITIONER_ROLE_REVERSE_LOOKUP_ERROR"),
            fetch_mode="source_specific_deferred",
        )
    is_complete = (
        not state.error_message
        and not state.has_reached_row_limit
        and not state.has_reached_page_limit
        and not state.has_reached_hard_page_limit
        and not state.is_deadline_reached
        and not state.has_next_url
    )
    return ResourceFetchResult(
        model=state.model,
        rows=state.retained_role_rows,
        rows_fetched=state.rows_fetched,
        rows_written=state.stream_buffer.rows_written,
        pages_fetched=state.pages,
        complete=is_complete,
        row_limit_reached=state.has_reached_row_limit,
        page_limit_reached=state.has_reached_page_limit,
        hard_page_limit_reached=state.has_reached_hard_page_limit,
        next_url_remaining=state.has_next_url,
        error=state.error_message or ("deadline_reached" if state.is_deadline_reached else None),
        fetch_mode="source_specific_reverse_lookup",
    )


async def _fetch_scan_practitioner_role_rows(
    source_record: dict[str, Any],
    rows_by_resource: dict[str, list[dict[str, Any]]],
    options: ScanPractitionerRoleFetchOptions,
) -> ResourceFetchResult:
    """Fetch scan practitioner role rows for provider-directory ingestion."""
    if options.source is None:
        options = replace(options, source=source_record)
    await monolith_attr("_mark_checkpointed_reverse_lookup_roles_seen")(options)
    reverse_lookup_concurrency = monolith_override(
        "_scan_practitioner_role_reverse_lookup_concurrency",
        _scan_practitioner_role_reverse_lookup_concurrency,
    )()
    if reverse_lookup_concurrency > 1 and options.per_resource_limit <= 0 and options.page_limit <= 0:
        return await monolith_override(
            "_fetch_scan_practitioner_role_rows_concurrent", _fetch_scan_practitioner_role_rows_concurrent
        )(source_record, rows_by_resource, options, concurrency=reverse_lookup_concurrency)
    model = monolith_override("ProviderDirectoryPractitionerRole", ProviderDirectoryPractitionerRole)
    clock = monolith_override("time", time)
    state = _ScanRoleLookupState(
        model=model,
        stream_buffer=monolith_override("_StreamedResourceRowBuffer", _StreamedResourceRowBuffer)(
            model=model,
            row_batch_handler=options.row_batch_handler,
            row_batch_size=options.row_batch_size,
            pending_row_items=[],
        ),
        resource_timeout=monolith_attr("_source_resource_timeout")(
            options.source or source_record, "PractitionerRole", options.timeout
        ),
        deadline_at=clock.monotonic() + options.deadline_seconds if options.deadline_seconds > 0 else None,
        max_pages=monolith_override("_role_lookup_page_limit", _role_lookup_page_limit)(),
        seen_role_ids=set() if options.retain_rows else None,
    )
    can_accept_more = monolith_attr("_can_limit_accept_more")
    async for search_param, seed_resource_type, seed_resource_id in monolith_attr(
        "_iter_scan_practitioner_role_seed_rows"
    )(rows_by_resource, options):
        state.seed_count += 1
        if options.cancel_ctx is not None:
            await monolith_attr("_raise_if_resource_import_cancelled")(options.cancel_ctx, options.cancel_task)
        if not can_accept_more(state.rows_fetched, options.per_resource_limit):
            break
        if state.deadline_at is not None and clock.monotonic() >= state.deadline_at:
            state.is_deadline_reached = True
            state.has_next_url = True
            break
        start_url = monolith_attr("_scan_practitioner_role_reverse_lookup_url")(
            source_record, search_param, seed_resource_type, seed_resource_id, page_count=options.page_count
        )
        await _fetch_scan_role_seed_pages(state, source_record, options, start_url)
        if _is_scan_role_lookup_stopped(state):
            break
    await state.stream_buffer.flush()
    reverse_lookup_result = _scan_role_lookup_result(state)
    if reverse_lookup_result.complete and options.resume_completed_seeds:
        await monolith_attr("_clear_reverse_lookup_checkpoints")(options.source or source_record, run_id=options.run_id)
    return reverse_lookup_result


def _scan_practitioner_role_reverse_lookup_concurrency() -> int:
    return max(1, monolith_attr("DEFAULT_ROLE_LOOKUP_CONCURRENCY"))


def _role_lookup_page_limit() -> int:
    return max(0, monolith_attr("DEFAULT_MAX_REVERSE_LOOKUP_PAGES"))


def _is_lookup_deadline_elapsed(deadline_at: float | None) -> bool:
    return deadline_at is not None and monolith_override("time", time).monotonic() >= deadline_at


def _parse_practitioner_role_reverse_lookup_rows(
    source_id: str,
    payload: dict[str, Any],
    run_id: str | None,
    *,
    fetch_url: str,
) -> list[dict[str, Any]]:
    """Parse PractitionerRole rows from a reverse lookup Bundle payload."""
    resource_rows: list[dict[str, Any]] = []
    parse_resource = monolith_attr("parse_fhir_resource")
    clean_text = monolith_attr("_clean_text")
    rest_acquisition = monolith_override("_rest_bundle_acquisition", _rest_bundle_acquisition)
    role_model = monolith_override("ProviderDirectoryPractitionerRole", ProviderDirectoryPractitionerRole)
    for entry in monolith_override("_bundle_entries", _bundle_entries)(payload):
        parsed = parse_resource(
            source_id,
            entry["resource"],
            resource_url=clean_text(entry.get("fullUrl")),
            acquisition=rest_acquisition(entry, fetch_url),
            run_id=run_id,
        )
        if not parsed:
            continue
        parsed_model, resource_row = parsed
        if parsed_model is role_model:
            resource_rows.append(resource_row)
    return resource_rows


def _new_role_lookup_state(
    result_model: type,
    retained_resource_rows: list[dict[str, Any]],
    streamed_rows: _StreamedResourceRowBuffer,
    options: ScanPractitionerRoleFetchOptions,
) -> Any:
    """Create shared state for concurrent PractitionerRole reverse lookup."""
    return monolith_attr("_PractitionerRoleReverseLookupState")(
        result_model=result_model,
        retained_resource_rows=retained_resource_rows,
        streamed_rows=streamed_rows,
        retain_rows=options.retain_rows,
        page_limit=monolith_override("_role_lookup_page_limit", _role_lookup_page_limit)(),
        seen_role_ids=set() if options.retain_rows else None,
    )


def _new_role_lookup_request(
    source_config: dict[str, Any],
    resource_rows_by_type: dict[str, list[dict[str, Any]]],
    options: ScanPractitionerRoleFetchOptions,
) -> _PractitionerRoleReverseLookupRequest:
    """Create immutable controls for concurrent PractitionerRole reverse lookup."""
    clock = monolith_override("time", time)
    deadline_at = clock.monotonic() + options.deadline_seconds if options.deadline_seconds > 0 else None
    return monolith_override("_PractitionerRoleReverseLookupRequest", _PractitionerRoleReverseLookupRequest)(
        source=source_config,
        rows_by_resource=resource_rows_by_type,
        options=options,
        resource_timeout=monolith_attr("_source_resource_timeout")(
            options.source or source_config, "PractitionerRole", options.timeout
        ),
        deadline_at=deadline_at,
    )


async def _run_role_lookup_tasks(
    fetch_state: Any,
    request: _PractitionerRoleReverseLookupRequest,
    concurrency: int,
) -> None:
    """Run the concurrent reverse lookup producer and workers."""
    asyncio_mod = monolith_override("asyncio", asyncio)
    seed_queue: asyncio.Queue[tuple[str, str, str] | None] = asyncio_mod.Queue(maxsize=max(concurrency * 4, 1))
    lookup_tasks = [
        asyncio_mod.create_task(fetch_state.fetch_seed_rows(request, seed_queue))
        for _unused_worker_index in range(concurrency)
    ]
    producer_task = asyncio_mod.create_task(fetch_state.produce_seed_rows(request, seed_queue, concurrency))
    try:
        await asyncio_mod.gather(producer_task, *lookup_tasks)
    finally:
        for lookup_task in lookup_tasks:
            if not lookup_task.done():
                lookup_task.cancel()
        if not producer_task.done():
            producer_task.cancel()
        await asyncio_mod.gather(producer_task, *lookup_tasks, return_exceptions=True)
        await fetch_state.flush_completed_seed_rows()


def _build_role_lookup_result(
    result_model: type,
    retained_resource_rows: list[dict[str, Any]],
    streamed_rows: _StreamedResourceRowBuffer,
    fetch_state: Any,
) -> ResourceFetchResult:
    """Build the ResourceFetchResult for concurrent PractitionerRole lookup."""
    if fetch_state.seed_count == 0:
        return ResourceFetchResult(
            model=result_model,
            rows=[],
            rows_fetched=0,
            rows_written=0,
            pages_fetched=0,
            complete=False,
            row_limit_reached=False,
            page_limit_reached=False,
            hard_page_limit_reached=False,
            next_url_remaining=False,
            error=monolith_attr("SCAN_PRACTITIONER_ROLE_REVERSE_LOOKUP_ERROR"),
            fetch_mode="source_specific_deferred",
        )
    is_complete = (
        not fetch_state.error_message
        and not fetch_state.is_hard_page_limit_reached
        and not fetch_state.is_deadline_reached
        and not fetch_state.has_next_url_remaining
    )
    return ResourceFetchResult(
        model=result_model,
        rows=retained_resource_rows,
        rows_fetched=fetch_state.fetched_count,
        rows_written=streamed_rows.rows_written,
        pages_fetched=fetch_state.page_count,
        complete=is_complete,
        row_limit_reached=False,
        page_limit_reached=False,
        hard_page_limit_reached=fetch_state.is_hard_page_limit_reached,
        next_url_remaining=fetch_state.has_next_url_remaining,
        error=fetch_state.error_message or ("deadline_reached" if fetch_state.is_deadline_reached else None),
        deadline_reached=fetch_state.is_deadline_reached,
        fetch_mode="source_specific_reverse_lookup_concurrent",
    )


async def _fetch_scan_practitioner_role_rows_concurrent(
    source_config: dict[str, Any],
    resource_rows_by_type: dict[str, list[dict[str, Any]]],
    options: ScanPractitionerRoleFetchOptions,
    *,
    concurrency: int,
) -> ResourceFetchResult:
    """Fetch reverse PractitionerRole lookups concurrently for large payer scans."""
    result_model = monolith_override("ProviderDirectoryPractitionerRole", ProviderDirectoryPractitionerRole)
    retained_resource_rows: list[dict[str, Any]] = []
    streamed_rows = monolith_override("_StreamedResourceRowBuffer", _StreamedResourceRowBuffer)(
        model=result_model,
        row_batch_handler=options.row_batch_handler,
        row_batch_size=options.row_batch_size,
        pending_row_items=[],
    )
    fetch_state = monolith_override("_new_role_lookup_state", _new_role_lookup_state)(
        result_model, retained_resource_rows, streamed_rows, options
    )
    request = monolith_override("_new_role_lookup_request", _new_role_lookup_request)(
        source_config, resource_rows_by_type, options
    )
    await monolith_override("_run_role_lookup_tasks", _run_role_lookup_tasks)(fetch_state, request, concurrency)
    await streamed_rows.flush()
    reverse_lookup_result = monolith_override("_build_role_lookup_result", _build_role_lookup_result)(
        result_model, retained_resource_rows, streamed_rows, fetch_state
    )
    if reverse_lookup_result.complete and options.resume_completed_seeds:
        await monolith_attr("_clear_reverse_lookup_checkpoints")(options.source or source_config, run_id=options.run_id)
    return reverse_lookup_result

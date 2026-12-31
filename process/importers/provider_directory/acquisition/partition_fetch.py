# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Partitioned REST pagination workers, URL identity, and checkpoint restart helpers."""

from __future__ import annotations

import asyncio
import time
import urllib.parse
import urllib.request
from collections.abc import Awaitable, Callable
from dataclasses import replace
from typing import Any

from process import provider_directory_anthem as anthem
from process import provider_directory_bcbs_minnesota as bcbs_minnesota
from process import provider_directory_fhir_response as fhir_response
from process import provider_directory_optum_pages as optum_pages
from process import provider_directory_postal_checkpoint as postal_checkpoint
from process import provider_directory_source_proxy as source_proxy
from process import provider_directory_source_selection as source_selection
from process import provider_directory_uhc_scan as uhc_scan
from process.importers.provider_directory.acquisition.pagination_links import (
    _bundle_entries,
    _is_bundle_payload,
    _next_link,
    _resolved_fhir_next_url,
    _rest_bundle_acquisition,
)
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.provider_directory_fetch_types import (
    PaginationCheckpointContext,
    PaginationResumeState,
    PartitionChainRequest,
    PartitionFetchOptions,
    PartitionFetchState,
    PartitionPageFetchResult,
    PartitionPageRequest,
    ResourceFetchResult,
)
from process.provider_directory_time_partition import mark_partition_page_fetched as _mark_partition_page_fetched

__all__ = (
    "_can_fetch_partition_url",
    "_can_restart_terminal_census_checkpoint",
    "_consume_partition_entries",
    "_enqueue_adaptive_partition_children",
    "_execute_partition_fetch_workers",
    "_fetch_partition_page",
    "_fetch_partition_url_chain",
    "_fetch_partitioned_resource_rows",
    "_fetch_valid_partition_bundle",
    "_flush_partition_resource_rows",
    "_has_cursor_mark_query_parameter",
    "_has_fhir_continuation_query",
    "_has_replay_sensitive_continuation",
    "_is_humana_continuation_token_url",
    "_mark_partition_fetch_error",
    "_page_token_query_value",
    "_pagination_url_identity",
    "_partition_page_bounded_outcome",
    "_partition_page_entries",
    "_partition_page_next_result",
    "_prepare_partition_fetch",
    "_run_partition_fetch_worker",
    "_should_continue_partition_chain",
    "_should_restart_expired_pagination_checkpoint",
    "_split_partition_page_result",
)


async def _flush_partition_resource_rows(
    state: PartitionFetchState,
    row_batch_handler: Callable[[type, list[dict[str, Any]]], Awaitable[int]] | None,
    pending_resource_rows: list[dict[str, Any]],
) -> None:
    if not row_batch_handler or not pending_resource_rows:
        return
    resource_batch_rows = list(pending_resource_rows)
    pending_resource_rows.clear()
    async with state.writer_lock:
        written_count = await row_batch_handler(state.result_model, resource_batch_rows)
    async with state.state_lock:
        state.written_count += written_count


async def _can_fetch_partition_url(
    state: PartitionFetchState,
    request_url: str,
    *,
    max_pages: int,
) -> bool:
    async with state.state_lock:
        if state.stop_event.is_set():
            return False
        if max_pages > 0 and state.page_count >= max_pages:
            state.hard_page_limit_reached = True
            state.next_url_remaining = True
            state.stop_event.set()
            return False
        request_identity = monolith_override("_pagination_url_identity", _pagination_url_identity)(request_url)
        if request_identity in state.seen_urls:
            state.error_message = (
                "pagination_cursor_repeated"
                if monolith_override("_has_replay_sensitive_continuation", _has_replay_sensitive_continuation)(
                    request_url
                )
                else "pagination loop detected"
            )
            state.next_url_remaining = True
            return False
        state.seen_urls.add(request_identity)
        return True


def _has_cursor_mark_query_parameter(url: str) -> bool:
    return any(
        key == "cursorMark"
        for key, _value in urllib.parse.parse_qsl(
            urllib.parse.urlsplit(url).query,
            keep_blank_values=True,
        )
    )


def _page_token_query_value(url: str) -> str | None:
    page_token_values = [
        query_value
        for query_name, query_value in urllib.parse.parse_qsl(
            urllib.parse.urlsplit(url).query,
            keep_blank_values=True,
        )
        if query_name.lower() == "_page_token"
    ]
    if len(page_token_values) != 1:
        return None
    return page_token_values[0]


def _has_replay_sensitive_continuation(url: str) -> bool:
    query = urllib.parse.urlsplit(url).query
    query_names = {name.lower() for name in urllib.parse.parse_qs(query, keep_blank_values=True)}
    return bool(
        monolith_override("_has_cursor_mark_query_parameter", _has_cursor_mark_query_parameter)(url)
        or monolith_override("_page_token_query_value", _page_token_query_value)(url) is not None
        or bool({"_getpages", "starting_after"}.intersection(query_names))
    )


def _pagination_url_identity(url: str) -> str:
    page_token = monolith_override("_page_token_query_value", _page_token_query_value)(url)
    if page_token is not None:
        parsed = urllib.parse.urlsplit(url)
        return urllib.parse.urlunsplit(
            (
                parsed.scheme.lower(),
                parsed.netloc.lower(),
                parsed.path,
                urllib.parse.urlencode({"_page_token": page_token}),
                "",
            )
        )
    if not monolith_override("_has_replay_sensitive_continuation", _has_replay_sensitive_continuation)(url):
        return url
    parsed = urllib.parse.urlsplit(url)
    normalized_query = urllib.parse.urlencode(
        sorted(urllib.parse.parse_qsl(parsed.query, keep_blank_values=True)),
        doseq=True,
    )
    return urllib.parse.urlunsplit(
        (
            parsed.scheme.lower(),
            parsed.netloc.lower(),
            parsed.path,
            normalized_query,
            "",
        )
    )


def _has_fhir_continuation_query(url: str) -> bool:
    return monolith_override("source_selection", source_selection).has_fhir_continuation_query(url)


def _is_humana_continuation_token_url(url: str) -> bool:
    return monolith_override("source_proxy", source_proxy).is_humana_continuation_token_url(monolith_module(), url)


def _should_restart_expired_pagination_checkpoint(
    *,
    status_code: int | None,
    fetch_error: str | None,
    request_url: str,
    resume_state: PaginationResumeState | None,
    has_restart_attempted: bool,
    is_current_version_census: bool = False,
    allow_current_version_census_restart: bool = False,
    allow_retained_pagination_reset: bool = True,
) -> bool:
    """Re-enumerate one unusable resumed collection without accepting partial data."""
    is_expired_outcome = monolith_override("source_selection", source_selection).is_expired_continuation_outcome(
        monolith_module(), status_code, fetch_error, request_url
    )
    is_expired_status = status_code in {400, 404, 410} or (
        status_code == 403
        and monolith_override("_is_humana_continuation_token_url", _is_humana_continuation_token_url)(request_url)
    )
    return bool(
        allow_retained_pagination_reset
        and not monolith_attr("_is_url_within_api_base")(request_url, monolith_override("anthem", anthem).API_BASE)
        and not monolith_attr("_is_url_within_api_base")(
            request_url, monolith_override("bcbs_minnesota", bcbs_minnesota).API_BASE
        )
        and (not is_current_version_census or allow_current_version_census_restart)
        and resume_state
        and resume_state.resumed
        and not has_restart_attempted
        and (fetch_error is None or is_expired_outcome)
        and (is_expired_status or is_expired_outcome)
        and monolith_override("_has_fhir_continuation_query", _has_fhir_continuation_query)(request_url)
    )


def _can_restart_terminal_census_checkpoint(checkpoint: dict[str, Any], context: PaginationCheckpointContext) -> bool:
    """Apply the shared terminal-census retry contract through the existing facade."""
    from process.provider_directory_fhir_census_contract import can_restart_terminal_census_checkpoint

    return can_restart_terminal_census_checkpoint(monolith_module(), checkpoint, context)


async def _mark_partition_fetch_error(
    state: PartitionFetchState,
    current_error: str,
) -> None:
    async with state.state_lock:
        state.partition_error_count += 1
        state.error_message = f"partition_errors_{state.partition_error_count}_last_{current_error}"


async def _consume_partition_entries(
    state: PartitionFetchState,
    source_record: dict[str, Any],
    resource_type: str,
    bundle_entries: list[dict[str, Any]],
    fetch_url: str,
    pending_resource_rows: list[dict[str, Any]],
    fetch_options: PartitionFetchOptions,
) -> int:
    fetched = 0
    for entry_record in bundle_entries:
        parsed_resource = monolith_attr("parse_fhir_resource")(
            source_record["source_id"],
            entry_record["resource"],
            resource_url=monolith_attr("_clean_text")(entry_record.get("fullUrl")),
            acquisition=monolith_override("_rest_bundle_acquisition", _rest_bundle_acquisition)(
                entry_record,
                fetch_url,
                source_record,
            ),
            run_id=fetch_options.run_id,
            normalize_location_contacts=not (resource_type == "Location" and fetch_options.row_batch_handler),
        )
        if not parsed_resource:
            continue
        parsed_model, resource_row = parsed_resource
        if parsed_model is not state.result_model:
            continue
        fetched += 1
        async with state.state_lock:
            state.fetched_count += 1
            if fetch_options.retain_rows:
                state.retained_resource_rows.append(resource_row)
        if fetch_options.row_batch_handler:
            pending_resource_rows.append(resource_row)
            if len(pending_resource_rows) >= max(1, fetch_options.row_batch_size):
                await monolith_override("_flush_partition_resource_rows", _flush_partition_resource_rows)(
                    state,
                    fetch_options.row_batch_handler,
                    pending_resource_rows,
                )
    return fetched


async def _partition_page_next_result(
    source_record: dict[str, Any],
    current_url: str,
    next_link: str | None,
    state: PartitionFetchState,
    is_partition_failed: bool,
) -> PartitionPageFetchResult:
    try:
        resolved_next_url = monolith_override("_resolved_fhir_next_url", _resolved_fhir_next_url)(
            source_record,
            current_url,
            next_link,
        )
    except ValueError as exc:
        await monolith_override("_mark_partition_fetch_error", _mark_partition_fetch_error)(state, str(exc))
        return PartitionPageFetchResult(next_url=None, outcome="failed")
    return PartitionPageFetchResult(
        next_url=resolved_next_url,
        outcome="failed" if is_partition_failed else "fetched",
    )


def _enqueue_adaptive_partition_children(
    source_record: dict[str, Any],
    resource_type: str,
    start_url_queue: asyncio.Queue[str],
    state: PartitionFetchState,
    current_url: str,
    fhir_payload: Any,
) -> int:
    child_urls = monolith_attr("_uhc_adaptive_partition_child_urls")(
        source_record,
        resource_type,
        current_url,
        fhir_payload,
    )
    for child_url in (
        reversed(child_urls)
        if isinstance(start_url_queue, monolith_override("asyncio", asyncio).LifoQueue)
        else child_urls
    ):
        child_identity = monolith_attr("_uhc_partition_identity")(source_record, resource_type, child_url)
        if child_identity not in state.completed_partition_identities:
            start_url_queue.put_nowait(child_url)
    return len(child_urls)


async def _partition_page_bounded_outcome(
    source_record: dict[str, Any],
    resource_type: str,
    start_url_queue: asyncio.Queue[str],
    state: PartitionFetchState,
    partition_start_url: str,
    current_url: str,
    fhir_payload: dict[str, Any],
) -> str | None:
    predicate_error = monolith_attr("_uhc_location_partition_predicate_error")(
        source_record,
        resource_type,
        partition_start_url,
        fhir_payload,
    )
    if predicate_error:
        await monolith_override("_mark_partition_fetch_error", _mark_partition_fetch_error)(state, predicate_error)
        return "predicate_failed"
    if monolith_override("_enqueue_adaptive_partition_children", _enqueue_adaptive_partition_children)(
        source_record,
        resource_type,
        start_url_queue,
        state,
        current_url,
        fhir_payload,
    ):
        return "split"
    if monolith_attr("_is_uhc_partition_cap_exhausted")(source_record, current_url, fhir_payload):
        if resource_type in monolith_override("uhc_scan", uhc_scan).BEST_EFFORT_TYPES:
            return None  # name prefixes are a bulk pass; referenced rows are read by id afterwards
        await monolith_override("_mark_partition_fetch_error", _mark_partition_fetch_error)(
            state,
            f"uhc_{resource_type.lower()}_partition_cap_exhausted",
        )
        return "cap_failed"
    return None


async def _fetch_valid_partition_bundle(
    request: PartitionPageRequest,
) -> dict[str, Any] | optum_pages.RecoveredPage | object | None:
    """Fetch one page and record bounded protocol failures."""
    fetch_result = await monolith_override("fhir_response", fhir_response).fetch_partition_response(
        monolith_module(), request
    )
    status_code, fhir_payload, fetch_error, _elapsed = fetch_result
    if status_code != 200 or fetch_error:
        recovered = await monolith_override("optum_pages", optum_pages).recover_partition_page(
            monolith_module(), request, fetch_result
        )
        if recovered is not None:
            return recovered
        if monolith_override("uhc_scan", uhc_scan).is_source(monolith_module(), request.source_record):
            monolith_override("uhc_scan", uhc_scan).defer_failed_leaf(
                monolith_module(), request, fetch_error or f"http_{status_code}"
            )
        else:
            await monolith_override("_mark_partition_fetch_error", _mark_partition_fetch_error)(
                request.state, fetch_error or f"http_{status_code}"
            )
        return None
    if not monolith_override("_is_bundle_payload", _is_bundle_payload)(fhir_payload):
        await monolith_override("_mark_partition_fetch_error", _mark_partition_fetch_error)(
            request.state, "non_bundle_payload"
        )
        return None
    await monolith_override("_mark_partition_page_fetched", _mark_partition_page_fetched)(request.state)
    return fhir_payload


async def _split_partition_page_result(
    request: PartitionPageRequest,
    fhir_payload: dict[str, Any],
) -> PartitionPageFetchResult:
    """Retain exact parent rows and continue its capped residual cursor."""
    if guard_error := await monolith_override("uhc_scan", uhc_scan).split_guard_error(monolith_module(), request):
        await monolith_override("_mark_partition_fetch_error", _mark_partition_fetch_error)(request.state, guard_error)
    residual_entries = monolith_attr("_uhc_exact_partition_entries")(
        request.resource_type,
        request.partition_start_url,
        fhir_payload,
    )
    if residual_entries is None:
        return PartitionPageFetchResult(next_url=None, outcome="split")
    await monolith_override("_consume_partition_entries", _consume_partition_entries)(
        request.state,
        request.source_record,
        request.resource_type,
        residual_entries,
        request.current_url,
        request.pending_resource_rows,
        request.fetch_options,
    )
    split_next_result = await monolith_override("_partition_page_next_result", _partition_page_next_result)(
        request.source_record,
        request.current_url,
        monolith_override("_next_link", _next_link)(fhir_payload),
        request.state,
        False,
    )
    if split_next_result.outcome == "failed":
        return split_next_result
    return PartitionPageFetchResult(
        next_url=split_next_result.next_url,
        outcome="split_residual",
    )


def _partition_page_entries(
    request: PartitionPageRequest,
    fhir_payload: dict[str, Any],
) -> list[dict[str, Any]]:
    """Return full or exact-residual entries for the current page."""
    if not request.is_residual_only:
        return monolith_override("_bundle_entries", _bundle_entries)(fhir_payload)
    return (
        monolith_attr("_uhc_exact_partition_entries")(
            request.resource_type,
            request.partition_start_url,
            fhir_payload,
        )
        or []
    )


async def _fetch_partition_page(
    request: PartitionPageRequest,
) -> PartitionPageFetchResult:
    """Fetch, validate, and consume one partition page."""
    fhir_payload = await monolith_override("_fetch_valid_partition_bundle", _fetch_valid_partition_bundle)(request)
    if fhir_payload is monolith_override("optum_pages", optum_pages).SPLIT_FIRST_PAGE:
        return PartitionPageFetchResult(next_url=None, outcome="split")
    if fhir_payload is None:
        return PartitionPageFetchResult(next_url=None, outcome="failed")
    if isinstance(fhir_payload, monolith_override("optum_pages", optum_pages).RecoveredPage):
        return await monolith_override("optum_pages", optum_pages).consume_recovered_page(
            monolith_module(), request, fhir_payload
        )
    bounded_outcome = await monolith_override("_partition_page_bounded_outcome", _partition_page_bounded_outcome)(
        request.source_record,
        request.resource_type,
        request.start_url_queue,
        request.state,
        request.partition_start_url,
        request.current_url,
        fhir_payload,
    )
    if bounded_outcome == "predicate_failed":
        return PartitionPageFetchResult(next_url=None, outcome="failed")
    if bounded_outcome == "split":
        return await monolith_override("_split_partition_page_result", _split_partition_page_result)(
            request, fhir_payload
        )
    is_partition_failed_on_page = bounded_outcome == "cap_failed"
    rows_fetched = await monolith_override("_consume_partition_entries", _consume_partition_entries)(
        request.state,
        request.source_record,
        request.resource_type,
        monolith_override("_partition_page_entries", _partition_page_entries)(request, fhir_payload),
        request.current_url,
        request.pending_resource_rows,
        request.fetch_options,
    )
    page_result = await monolith_override("_partition_page_next_result", _partition_page_next_result)(
        request.source_record,
        request.current_url,
        monolith_override("_next_link", _next_link)(fhir_payload),
        request.state,
        is_partition_failed_on_page,
    )
    reported_total = fhir_payload.get("total") if request.current_url == request.partition_start_url else None
    return replace(page_result, rows_fetched=rows_fetched, reported_total=reported_total)


async def _should_continue_partition_chain(
    request: PartitionChainRequest,
    current_url: str,
) -> bool:
    """Check cancellation, deadline, and page bounds before one request."""
    if request.fetch_options.cancel_ctx is not None:
        await monolith_attr("_raise_if_resource_import_cancelled")(
            request.fetch_options.cancel_ctx,
            request.fetch_options.cancel_task,
        )
    deadline_at = request.fetch_options.deadline_at
    if deadline_at is not None and monolith_override("time", time).monotonic() >= deadline_at:
        request.state.deadline_reached = True
        request.state.next_url_remaining = True
        request.state.stop_event.set()
        return False
    if not await monolith_override("_can_fetch_partition_url", _can_fetch_partition_url)(
        request.state, current_url, max_pages=request.fetch_options.max_pages
    ):
        return False
    request.page_identities.append(monolith_override("_pagination_url_identity", _pagination_url_identity)(current_url))
    return True


async def _fetch_partition_url_chain(request: PartitionChainRequest) -> None:
    """Fetch one partition cursor chain and checkpoint only terminal leaves."""
    pending_resource_rows: list[dict[str, Any]] = []
    partition_identity = monolith_attr("_uhc_partition_identity")(
        request.source_record,
        request.resource_type,
        request.request_url,
    )
    if partition_identity in request.state.completed_partition_identities:
        return
    is_partition_complete = is_partition_failed = has_non_slot_failure = has_split_children = is_residual_only = False
    rows_fetched = 0
    expected_total = None
    current_url: str | None = request.request_url
    while current_url and not request.state.stop_event.is_set():
        if not await monolith_override("_should_continue_partition_chain", _should_continue_partition_chain)(
            request, current_url
        ):
            break
        page_fetch_result = await monolith_override("_fetch_partition_page", _fetch_partition_page)(
            request.page_request(current_url, is_residual_only, pending_resource_rows, expected_total)
        )
        expected_total = page_fetch_result.reported_total or expected_total
        current_url = page_fetch_result.next_url
        rows_fetched += page_fetch_result.rows_fetched
        is_partition_failed = is_partition_failed or page_fetch_result.outcome == "failed"
        has_non_slot_failure = has_non_slot_failure or (
            page_fetch_result.outcome == "failed" and page_fetch_result.unreadable_slot_count == 0
        )
        if page_fetch_result.outcome == "split":
            has_split_children = True
            break
        if page_fetch_result.outcome == "split_residual":
            has_split_children = is_residual_only = True
        if not current_url and not is_partition_failed:
            is_partition_complete = True
    await monolith_override("_flush_partition_resource_rows", _flush_partition_resource_rows)(
        request.state, request.fetch_options.row_batch_handler, pending_resource_rows
    )
    await monolith_override("postal_checkpoint", postal_checkpoint).record_chain_checkpoint(
        monolith_module(),
        request,
        is_complete=is_partition_complete,
        has_split_children=has_split_children,
        has_non_slot_failure=has_non_slot_failure,
        current_url=current_url,
        rows_fetched=rows_fetched,
    )


async def _run_partition_fetch_worker(
    source_record: dict[str, Any],
    resource_type: str,
    start_url_queue: asyncio.Queue[str],
    state: PartitionFetchState,
    fetch_options: PartitionFetchOptions,
) -> None:
    while not state.stop_event.is_set():
        try:
            request_url = start_url_queue.get_nowait()
        except asyncio.QueueEmpty:
            if not state.active_chain_count:
                return
            await monolith_override("asyncio", asyncio).sleep(0.05)
            continue
        state.active_chain_count += 1
        cursor_token = monolith_override("uhc_scan", uhc_scan).enter_proxy_cursor(
            monolith_module(), source_record, resource_type, request_url
        )
        try:
            await monolith_override("_fetch_partition_url_chain", _fetch_partition_url_chain)(
                PartitionChainRequest(
                    source_record=source_record,
                    resource_type=resource_type,
                    start_url_queue=start_url_queue,
                    state=state,
                    request_url=request_url,
                    fetch_options=fetch_options,
                )
            )
        finally:
            monolith_override("source_proxy", source_proxy).PARTITION_CURSOR_KEY.reset(cursor_token)
            state.active_chain_count -= 1
            start_url_queue.task_done()


async def _prepare_partition_fetch(
    source_record: dict[str, Any],
    resource_type: str,
    model: type,
    start_urls: list[str],
    run_id: str | None,
) -> tuple[asyncio.Queue[str], PartitionFetchState]:
    return await monolith_override("postal_checkpoint", postal_checkpoint).prepare_fetch(
        monolith_module(), source_record, resource_type, model, start_urls, run_id
    )


async def _execute_partition_fetch_workers(
    source_record: dict[str, Any],
    resource_type: str,
    start_url_queue: asyncio.Queue[str],
    state: PartitionFetchState,
    fetch_options: PartitionFetchOptions,
    requested_worker_count: int,
) -> None:
    worker_count = min(monolith_attr("_partition_fetch_concurrency")(), max(1, requested_worker_count))
    worker_tasks = [
        monolith_override("asyncio", asyncio).create_task(
            monolith_override("_run_partition_fetch_worker", _run_partition_fetch_worker)(
                source_record,
                resource_type,
                start_url_queue,
                state,
                fetch_options,
            )
        )
        for _worker_index in range(worker_count)
    ]
    try:
        await monolith_override("asyncio", asyncio).gather(*worker_tasks)
    finally:
        for worker_task in worker_tasks:
            if not worker_task.done():
                worker_task.cancel()
        await monolith_override("asyncio", asyncio).gather(*worker_tasks, return_exceptions=True)
        await monolith_attr("_flush_partition_checkpoints")(state)


async def _fetch_partitioned_resource_rows(
    source_record: dict[str, Any],
    resource_type: str,
    model: type,
    start_urls: list[str],
    fetch_options: PartitionFetchOptions,
) -> ResourceFetchResult:
    """Fetch independent FHIR search partitions concurrently and merge counts."""
    start_url_queue, state = await monolith_override("_prepare_partition_fetch", _prepare_partition_fetch)(
        source_record, resource_type, model, start_urls, fetch_options.run_id
    )
    await monolith_override("_execute_partition_fetch_workers", _execute_partition_fetch_workers)(
        source_record, resource_type, start_url_queue, state, fetch_options, len(start_urls)
    )
    uhc_mod = monolith_override("uhc_scan", uhc_scan)
    await uhc_mod.retry_failed_leaves(
        monolith_module(), source_record, resource_type, start_url_queue, state, fetch_options
    )
    is_complete = (
        not state.error_message
        and not state.hard_page_limit_reached
        and not state.deadline_reached
        and start_url_queue.empty()
    )
    checkpoint_type = monolith_attr("_uhc_partition_checkpoint_type")(source_record, resource_type)
    if is_complete and checkpoint_type and state.postal_checkpoint_context is None:
        await monolith_attr("_clear_reverse_lookup_checkpoints")(
            source_record, seed_resource_type=checkpoint_type, run_id=fetch_options.run_id
        )
    diagnostic = monolith_override("optum_pages", optum_pages).unreadable_diagnostic(state) or (
        uhc_mod.unenumerable_residual(monolith_module(), source_record, resource_type, start_urls)
        if is_complete
        else None
    )
    return ResourceFetchResult(
        model=model,
        rows=state.retained_resource_rows,
        rows_fetched=state.fetched_count + state.resumed_partition_rows,
        rows_written=state.written_count,
        pages_fetched=state.page_count + state.resumed_partition_pages,
        complete=is_complete,
        row_limit_reached=False,
        page_limit_reached=False,
        hard_page_limit_reached=state.hard_page_limit_reached,
        next_url_remaining=state.next_url_remaining or not start_url_queue.empty(),
        error=state.error_message or ("deadline_reached" if state.deadline_reached else None),
        fetch_mode="partitioned_paged",
        deadline_reached=state.deadline_reached,
        fetch_diagnostic=diagnostic,
    )

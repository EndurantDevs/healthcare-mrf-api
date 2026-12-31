# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Top-level paged FHIR resource acquisition orchestrator and terminal census completion."""

from __future__ import annotations

from process import provider_directory_bcbs_minnesota as bcbs_minnesota
from process import provider_directory_incremental_baseline as incremental_baseline
from process.importers.provider_directory.acquisition.resource_fetch_models import (
    ResourceFetchRequest,
    _ResourceFetchState,
)
from process.importers.provider_directory.acquisition.resource_fetch_page import process_single_resource_page
from process.importers.provider_directory.acquisition.resource_fetch_setup import prepare_resource_fetch
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.pagination.models import CurrentVersionCensusTerminalState
from process.provider_directory_fetch_types import ResourceFetchResult
from process.provider_directory_fhir_census_execution import (
    CURRENT_VERSION_CENSUS_BLOCKED_ERROR,
    CURRENT_VERSION_CENSUS_RETRYABLE_ERROR,
)

__all__ = ("fetch_resource_rows",)


async def _run_paged_resource_loop(state: _ResourceFetchState) -> ResourceFetchResult | None:
    can_accept_more = monolith_attr("_can_limit_accept_more")
    request = state.request
    state.report_page_timing()
    while state.pending_start_urls:
        state.url = state.pending_start_urls.pop(0)
        while state.url and can_accept_more(state.rows_fetched, request.per_resource_limit):
            step_action, early_result = await process_single_resource_page(state)
            if step_action == "return":
                return early_result
            if step_action == "break":
                break
        if (
            state.has_reached_row_limit
            or state.has_reached_page_limit
            or state.has_reached_hard_page_limit
            or state.is_deadline_reached
            or (state.error_message and not state.is_partitioned_fetch)
            or not can_accept_more(state.rows_fetched, request.per_resource_limit)
        ):
            break
    return None


def _is_unbounded_terminal_page(state: _ResourceFetchState) -> bool:
    return (
        not state.error_message
        and not state.has_reached_row_limit
        and not state.has_reached_page_limit
        and not state.has_reached_hard_page_limit
        and not state.is_deadline_reached
        and not state.url
        and not state.pending_start_urls
    )


async def _finish_caresource_terminal(state: _ResourceFetchState) -> None:
    assert state.checkpoint_context is not None
    assert state.checkpoint_start_url is not None
    assert state.caresource_proof_by_field is not None
    request = state.request
    caresource_outcome = await monolith_attr("_finish_caresource_opaque_cursor_census")(
        request.source_record,
        request.resource_type,
        state.checkpoint_context,
        state.checkpoint_start_url,
        state.caresource_proof_by_field,
        timeout=state.resource_timeout,
        deadline_at=state.deadline_at,
        rows_processed=state.rows_fetched,
    )
    state.caresource_proof_by_field = caresource_outcome.proof
    if caresource_outcome.error:
        error_prefix = (
            monolith_attr("CARESOURCE_OPAQUE_CURSOR_RETRYABLE_ERROR")
            if caresource_outcome.retryable
            else monolith_attr("CARESOURCE_OPAQUE_CURSOR_BLOCKED_ERROR")
        )
        state.error_message = f"{error_prefix}:{caresource_outcome.error}"
        state.has_next_url = caresource_outcome.retryable
        state.retry_not_before = caresource_outcome.retry_not_before
        return
    await monolith_attr("_save_pagination_checkpoint")(
        state.checkpoint_context,
        request.resource_type,
        next_url=None,
        pages_processed=state.pages,
        rows_processed=state.rows_fetched,
        recent_url_hashes=state.recent_url_hashes,
    )


async def _finish_current_version_terminal(state: _ResourceFetchState) -> None:
    assert state.checkpoint_context is not None
    assert state.checkpoint_start_url is not None
    assert state.current_version_proof_by_field is not None
    assert state.current_version_page_count is not None
    assert state.current_version_terminal_page_entry_count is not None
    request = state.request
    current_version_outcome = await monolith_attr("_finish_current_version_census")(
        request.source_record,
        request.resource_type,
        state.checkpoint_context,
        CurrentVersionCensusTerminalState(
            start_url=state.checkpoint_start_url,
            proof_by_field=state.current_version_proof_by_field,
            timeout_seconds=state.resource_timeout,
            rows_processed=state.rows_fetched,
            pages_processed=state.pages,
            expected_page_count=state.current_version_page_count,
            terminal_page_entry_count=state.current_version_terminal_page_entry_count,
            recent_url_hashes=tuple(state.recent_url_hashes),
        ),
        state.resource_import_cancellation,
        state.flush_pending_rows,
    )
    state.current_version_proof_by_field = current_version_outcome.proof
    if current_version_outcome.error:
        error_prefix = (
            monolith_override("CURRENT_VERSION_CENSUS_RETRYABLE_ERROR", CURRENT_VERSION_CENSUS_RETRYABLE_ERROR)
            if current_version_outcome.retryable
            else monolith_override("CURRENT_VERSION_CENSUS_BLOCKED_ERROR", CURRENT_VERSION_CENSUS_BLOCKED_ERROR)
        )
        state.error_message = f"{error_prefix}:{current_version_outcome.error}"
        state.has_next_url = current_version_outcome.retryable
        state.retry_not_before = current_version_outcome.retry_not_before


async def _finalize_terminal_checks(state: _ResourceFetchState) -> None:
    request = state.request
    blocked_err = monolith_override("CURRENT_VERSION_CENSUS_BLOCKED_ERROR", CURRENT_VERSION_CENSUS_BLOCKED_ERROR)
    retryable_err = monolith_override("CURRENT_VERSION_CENSUS_RETRYABLE_ERROR", CURRENT_VERSION_CENSUS_RETRYABLE_ERROR)
    if (
        state.is_current_version_census_enabled
        and state.error_message
        and not state.error_message.startswith((blocked_err, retryable_err))
    ):
        state.error_message = f"{blocked_err}:{state.error_message}"
        state.has_next_url = False
        state.url = None
    if state.is_current_version_census_enabled:
        if state.error_message:
            state.pending_rows.clear()
    else:
        await state.flush_pending_rows()
    has_reached_unbounded_terminal_page = _is_unbounded_terminal_page(state)
    if state.is_minnesota_cache and has_reached_unbounded_terminal_page and state.checkpoint_context is None:
        state.error_message = await monolith_override("bcbs_minnesota", bcbs_minnesota).completion_error(
            monolith_module(),
            None,
            request.resource_type,
            state.cached_total,
            state.rows_fetched,
            state.retained_resource_rows if request.retain_rows else None,
            source_record=request.source_record,
            run_id=request.run_id,
        )
    if state.is_caresource_census_enabled and has_reached_unbounded_terminal_page:
        await _finish_caresource_terminal(state)
    if state.is_current_version_census_enabled and has_reached_unbounded_terminal_page:
        await _finish_current_version_terminal(state)
    if _is_unbounded_terminal_page(state):
        state.error_message = monolith_attr("_uhc_partition_residual_error")(
            request.source_record, request.resource_type
        )


def _build_resource_fetch_result(state: _ResourceFetchState) -> ResourceFetchResult:
    is_complete = _is_unbounded_terminal_page(state)
    state.report_page_timing()
    baseline_mod = monolith_override("incremental_baseline", incremental_baseline)
    fetch_diagnostic = (
        {**state.timestamp_proof, "transport": state.fetch_diagnostic}
        if state.timestamp_proof is not None
        else state.current_version_proof_by_field
        or state.caresource_proof_by_field
        or baseline_mod.merge_rest_scan_diagnostic(
            state.fetch_diagnostic,
            state.incremental_obs,
            is_eligible_single_pass=bool(
                is_complete and state.resumed_pages_processed == 0 and not state.is_partitioned_fetch
            ),
        )
    )
    return ResourceFetchResult(
        model=state.model,
        rows=state.retained_resource_rows,
        rows_fetched=state.rows_fetched,
        rows_written=state.rows_written,
        pages_fetched=state.pages,
        complete=is_complete,
        row_limit_reached=state.has_reached_row_limit,
        page_limit_reached=state.has_reached_page_limit,
        hard_page_limit_reached=state.has_reached_hard_page_limit,
        next_url_remaining=state.has_next_url or bool(state.url) or bool(state.pending_start_urls),
        error=state.error_message or ("deadline_reached" if state.is_deadline_reached else None),
        fetch_mode=state.active_fetch_mode(),
        deadline_reached=state.is_deadline_reached,
        retry_not_before=state.retry_not_before,
        fetch_diagnostic=fetch_diagnostic,
        pagination_cooldown_retries=state.pagination_cooldown_retries,
        pagination_cooldown_wait_seconds=state.pagination_cooldown_wait_seconds,
        is_pagination_cooldown_recovered=state.is_pagination_cooldown_recovered,
        is_pagination_cooldown_exhausted=state.is_pagination_cooldown_exhausted,
        is_pagination_cooldown_deadline_blocked=state.is_pagination_cooldown_deadline_blocked,
        source_fetch_elapsed_ms=state.source_fetch_elapsed_ms,
        stream_write_elapsed_seconds=state.stream_write_elapsed_seconds,
        checkpoint_persist_elapsed_seconds=state.checkpoint_persist_elapsed_seconds,
        page_prefetch_eligible=state.is_page_prefetch_eligible,
        page_prefetch_started=state.page_prefetch_state.started,
        page_prefetch_consumed=state.page_prefetch_state.consumed,
        page_prefetch_discarded=state.page_prefetch_state.discarded,
        page_prefetch_wait_seconds=state.page_prefetch_state.wait_seconds,
    )


async def fetch_resource_rows(request: ResourceFetchRequest) -> ResourceFetchResult | None:
    """Fetch resource rows for provider-directory ingestion across all acquisition strategies."""
    early_result, state = await prepare_resource_fetch(request)
    if state is None:
        return early_result
    loop_early_result = await _run_paged_resource_loop(state)
    if loop_early_result is not None:
        return loop_early_result
    await _finalize_terminal_checks(state)
    return _build_resource_fetch_result(state)

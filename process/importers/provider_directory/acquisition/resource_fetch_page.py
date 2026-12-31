# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Single-page REST acquisition, prefetch, recovery, parsing, and checkpoint persistence."""

from __future__ import annotations

import asyncio
import datetime
import hashlib
import math
import time
from dataclasses import dataclass, field, replace
from typing import Any

import aiohttp

from db.models import db
from process import provider_directory_anthem as anthem
from process import provider_directory_bcbs_minnesota as bcbs_minnesota
from process import provider_directory_fhir_response as fhir_response
from process import provider_directory_highmark as highmark
from process import provider_directory_source_selection as source_selection
from process import provider_directory_timestamp_recovery as timestamp_recovery
from process.importers.provider_directory.acquisition.http_fetch import (
    _checkpoint_non_bundle_retry_not_before,
    _fetch_source_json,
    _fetch_source_json_pinned_session,
    _is_rest_pagination_cooldown_failure,
    _is_transient_source_fetch_failure,
    _molina_quota_retry_not_before,
    _retry_not_before_timestamp,
    _retry_rest_pagination_after_cooldown,
    _terminal_source_fetch_diagnostic,
    _transient_source_retry_not_before,
)
from process.importers.provider_directory.acquisition.pagination_links import (
    _bundle_entries,
    _current_version_census_bundle_error,
    _current_version_census_next_link,
    _is_bundle_payload,
    _next_link,
    _parsed_current_version_census_entries,
    _resolved_fhir_next_url,
    _rest_bundle_acquisition,
    _synthetic_position_page_identity,
)
from process.importers.provider_directory.acquisition.resource_fetch_models import (
    _ResourceFetchState,
    _rest_page_prefetch_session,
)
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.pagination.urls import (
    _resolved_current_version_census_continuation,
    _synthetic_position_page_guard_completeness,
    _synthetic_position_page_guard_error,
)
from process.provider_directory_fetch_types import PaginationResumeState, ResourceFetchResult
from process.provider_directory_fhir_census_binding import current_version_census_contract
from process.provider_directory_fhir_census_execution import (
    CURRENT_VERSION_CENSUS_BLOCKED_ERROR,
    CURRENT_VERSION_CENSUS_RETRYABLE_ERROR,
    current_version_census_checkpoint_proof,
    validate_census_page_entries,
)
from process.provider_directory_source_checkpoint_control import source_checkpoint_transaction

__all__ = ("cancel_prefetched_page", "process_single_resource_page")


@dataclass
class _PageStepData:
    """Transient per-page working values shared across single-page helpers."""

    request_url: str
    request_identity: str
    request_url_hash: str
    response_payload: dict[str, Any] = field(default_factory=dict)
    highmark_next_url: str | None = None
    timestamp_page_proof: dict[str, Any] | None = None
    parsed_timestamp_entries: list[tuple[type, dict[str, Any]]] | None = None
    entries: list[dict[str, Any]] = field(default_factory=list)
    parsed_census_entries: list[tuple[type, dict[str, Any]]] | None = None
    current_version_next_link: str | None = None
    current_version_resolved_next_url: str | None = None
    current_version_continuation_identity: str | None = None
    current_version_continuation_shape_identity: str | None = None
    synthetic_page_identity: tuple[tuple[str, ...], str] | None = None
    resolved_next_url: str | None = None
    defer_caresource_terminal: bool = False
    defer_exact_census_terminal: bool = False


async def _fetch_prefetched_page(
    state: _ResourceFetchState,
    request_url: str,
    *,
    request_timeout: int,
    remaining_seconds: float | None,
    session: aiohttp.ClientSession,
) -> tuple[int | None, dict[str, Any] | None, str | None, int] | None:
    """Fetch one page without running past the active resource deadline."""
    page_fetch = monolith_override("_fetch_source_json_pinned_session", _fetch_source_json_pinned_session)(
        state.request.source_record, request_url, timeout=request_timeout, session=session
    )
    if remaining_seconds is None:
        return await page_fetch
    try:
        return await monolith_override("asyncio", asyncio).wait_for(page_fetch, timeout=remaining_seconds)
    except TimeoutError:
        return None


async def cancel_prefetched_page(state: _ResourceFetchState) -> None:
    """Cancel and join the single speculative request, if one exists."""
    prefetch = state.page_prefetch_state
    page_fetch = prefetch.page_task
    prefetch.page_url = None
    prefetch.session = None
    prefetch.page_task = None
    if page_fetch is None:
        return
    prefetch.discarded += 1
    page_fetch.cancel()
    await monolith_override("asyncio", asyncio).gather(page_fetch, return_exceptions=True)


async def _consume_prefetched_page(
    state: _ResourceFetchState,
    request_url: str,
) -> tuple[
    bool,
    aiohttp.ClientSession | None,
    tuple[int | None, dict[str, Any] | None, str | None, int] | None,
]:
    """Consume the exact prefetched result while owning its cleanup."""
    prefetch = state.page_prefetch_state
    if prefetch.page_task is None:
        return False, None, None
    if prefetch.page_url != request_url:
        await cancel_prefetched_page(state)
        return False, None, None
    page_fetch = prefetch.page_task
    page_session = prefetch.session
    prefetch.page_url = None
    prefetch.session = None
    prefetch.page_task = None
    clock = monolith_override("time", time)
    wait_started_at = clock.monotonic()
    try:
        return True, page_session, await page_fetch
    except BaseException:
        prefetch.discarded += 1
        page_fetch.cancel()
        await monolith_override("asyncio", asyncio).gather(page_fetch, return_exceptions=True)
        raise
    finally:
        prefetch.wait_seconds += max(0.0, clock.monotonic() - wait_started_at)


async def _recover_timestamp_page(
    state: _ResourceFetchState,
    status_code: int | None,
) -> tuple[PaginationResumeState | None, str | None]:
    """Return a changed resume or a blocked-recovery reason for this response."""
    if not (
        state.is_timestamp_source
        and state.checkpoint_context
        and state.checkpoint_start_url
        and state.resume_state
        and (status_code == 403 or (status_code or 0) >= 500)
    ):
        return None, None
    from process.provider_directory_generic_source_adapters import prepare_timestamp_recovery

    observed_resume = replace(
        state.resume_state,
        next_url=state.url,
        pages_processed=state.pages,
        rows_processed=state.rows_fetched,
        recent_url_hashes=tuple(state.recent_url_hashes),
        completeness=state.timestamp_proof if state.timestamp_proof is not None else state.resume_state.completeness,
        resumed=True,
    )
    try:
        recovered_resume = await prepare_timestamp_recovery(
            monolith_module(),
            state.checkpoint_context,
            state.request.resource_type,
            state.checkpoint_start_url,
            observed_resume,
            is_failed_continuation=True,
        )
    except (ValueError, RuntimeError) as exc:
        return None, str(exc)
    ts_mod = monolith_override("timestamp_recovery", timestamp_recovery)
    if not ts_mod.marked(recovered_resume.completeness) or recovered_resume.next_url == state.url:
        return None, None
    return recovered_resume, None


async def _check_pre_fetch_stops(state: _ResourceFetchState, request_url: str) -> tuple[bool, str, str]:
    request = state.request
    if request.cancel_ctx is not None:
        try:
            await monolith_attr("_raise_if_resource_import_cancelled")(request.cancel_ctx, request.cancel_task)
        except BaseException:
            await cancel_prefetched_page(state)
            raise
    clock = monolith_override("time", time)
    if state.deadline_at is not None and clock.monotonic() >= state.deadline_at:
        await cancel_prefetched_page(state)
        state.is_deadline_reached = True
        state.has_next_url = True
        return True, "", ""
    if request.page_limit > 0 and state.pages >= request.page_limit:
        state.has_reached_page_limit = True
        state.has_next_url = True
        return True, "", ""
    if state.max_pages > 0 and state.pages >= state.max_pages:
        state.has_reached_hard_page_limit = True
        state.has_next_url = True
        return True, "", ""
    request_identity = monolith_attr("_pagination_url_identity")(request_url)
    request_url_hash = monolith_attr("_pagination_url_hash")(request_url)
    if request_identity in state.seen_urls or request_url_hash in state.persisted_url_hashes:
        state.error_message = (
            "pagination_cursor_repeated"
            if monolith_attr("_has_replay_sensitive_continuation")(request_url)
            else "pagination loop detected"
        )
        state.has_next_url = True
        return True, request_identity, request_url_hash
    state.seen_urls.add(request_identity)
    return False, request_identity, request_url_hash


async def _fetch_page_response(
    state: _ResourceFetchState,
    request_url: str,
) -> tuple[
    bool,
    bool,
    aiohttp.ClientSession | None,
    tuple[int | None, dict[str, Any] | None, str | None, int] | None,
]:
    clock = monolith_override("time", time)
    used_prefetched, prefetched_session, page_fetch_result = await _consume_prefetched_page(state, request_url)
    if used_prefetched and (
        page_fetch_result is None or (state.deadline_at is not None and clock.monotonic() >= state.deadline_at)
    ):
        state.page_prefetch_state.discarded += 1
        state.is_deadline_reached = True
        state.has_next_url = True
        return True, used_prefetched, prefetched_session, None
    if used_prefetched:
        state.page_prefetch_state.consumed += 1
    else:
        remaining_seconds = state.deadline_at - clock.monotonic() if state.deadline_at is not None else None
        asyncio_mod = monolith_override("asyncio", asyncio)
        try:
            async with asyncio_mod.timeout(remaining_seconds) as page_deadline:
                page_fetch_result = await monolith_override("_fetch_source_json", _fetch_source_json)(
                    state.request.source_record, request_url, timeout=state.resource_timeout
                )
        except TimeoutError:
            if not page_deadline.expired():
                raise
            state.is_deadline_reached = True
            state.has_next_url = True
            pacing_state = state.request.source_record.get(
                "_provider_directory_request_pacing_state", state.request.source_record
            )
            retry_after_seconds = float(pacing_state.get("retry_after_monotonic") or 0) - clock.monotonic()
            if retry_after_seconds > 0:
                datetime_mod = monolith_override("datetime", datetime)
                state.retry_not_before = monolith_override("_retry_not_before_timestamp", _retry_not_before_timestamp)(
                    datetime_mod.datetime.now(datetime_mod.UTC), retry_after_seconds
                )
            return True, used_prefetched, prefetched_session, None
    assert page_fetch_result is not None
    if state.is_current_version_census_enabled:
        await monolith_attr("_raise_if_resource_import_cancelled")(state.request.cancel_ctx, state.request.cancel_task)
    state.source_fetch_elapsed_ms += max(0, int(page_fetch_result[3]))
    return False, used_prefetched, prefetched_session, page_fetch_result


async def _apply_timestamp_recovery_step(state: _ResourceFetchState, status_code: int | None) -> str:
    recovered_resume, recovery_error = await _recover_timestamp_page(state, status_code)
    if recovery_error is not None:
        state.error_message = f"provider_directory_timestamp_recovery_blocked:{recovery_error}"
        state.has_next_url = True
        return "break"
    if recovered_resume is not None:
        ts_mod = monolith_override("timestamp_recovery", timestamp_recovery)
        state.resume_state = recovered_resume
        state.timestamp_proof = recovered_resume.completeness
        state.timestamp_identity = state.timestamp_proof[ts_mod.KEY]["identity"]
        state.url = recovered_resume.next_url
        return "continue"
    return "ok"


async def _apply_recovery_and_cooldown(
    state: _ResourceFetchState,
    request_url: str,
    used_prefetched: bool,
    prefetched_session: aiohttp.ClientSession | None,
    page_fetch_result: tuple[int | None, dict[str, Any] | None, str | None, int],
) -> tuple[str, tuple[int | None, dict[str, Any] | None, str | None, int]]:
    step_action = await _apply_timestamp_recovery_step(state, page_fetch_result[0])
    if step_action != "ok":
        return step_action, page_fetch_result
    if not (
        state.checkpoint_context
        and not state.is_current_version_census_enabled
        and monolith_override("_is_rest_pagination_cooldown_failure", _is_rest_pagination_cooldown_failure)(
            page_fetch_result[0], page_fetch_result[2], source_record=state.request.source_record
        )
    ):
        return "ok", page_fetch_result
    pinned_var = monolith_attr("_SOURCE_HTTP_PINNED_ANONYMOUS_SESSION")
    pinned_session_token = (
        pinned_var.set(prefetched_session) if used_prefetched and prefetched_session is not None else None
    )
    try:
        cooldown_result = await monolith_override(
            "_retry_rest_pagination_after_cooldown", _retry_rest_pagination_after_cooldown
        )(
            state.request.source_record,
            request_url,
            page_fetch_result,
            timeout=state.resource_timeout,
            deadline_at=state.deadline_at,
        )
    finally:
        if pinned_session_token is not None:
            pinned_var.reset(pinned_session_token)
    page_fetch_result = cooldown_result.fetch_result
    state.pagination_cooldown_retries += cooldown_result.retries
    state.pagination_cooldown_wait_seconds += cooldown_result.wait_seconds
    state.is_pagination_cooldown_recovered = state.is_pagination_cooldown_recovered or cooldown_result.recovered
    state.is_pagination_cooldown_exhausted = state.is_pagination_cooldown_exhausted or cooldown_result.exhausted
    state.is_pagination_cooldown_deadline_blocked = (
        state.is_pagination_cooldown_deadline_blocked or cooldown_result.deadline_blocked
    )
    step_action = await _apply_timestamp_recovery_step(state, page_fetch_result[0])
    return step_action, page_fetch_result


def _is_expired_checkpoint_restartable(
    state: _ResourceFetchState,
    request_url: str,
    status_code: int | None,
    error: str | None,
) -> bool:
    return bool(
        state.checkpoint_context
        and state.checkpoint_start_url
        and (
            not state.is_highmark_source or error == monolith_override("highmark", highmark).EXPIRED_CONTINUATION_ERROR
        )
        and state.timestamp_proof is None
        and monolith_attr("_should_restart_expired_pagination_checkpoint")(
            status_code=status_code,
            fetch_error=error,
            request_url=request_url,
            resume_state=state.resume_state,
            has_restart_attempted=state.has_restart_attempted,
            allow_retained_pagination_reset=state.checkpoint_context.allow_retained_pagination_reset,
            is_current_version_census=state.is_current_version_census_enabled,
            allow_current_version_census_restart=bool(
                state.checkpoint_context.retry_of_run_id
                and state.checkpoint_context.restart_expired_current_census_slice
            ),
        )
    )


def _reset_fetch_state_for_restart(state: _ResourceFetchState) -> None:
    state.retained_resource_rows.clear()
    state.pending_rows.clear()
    state.rows_fetched = 0
    state.rows_written = 0
    state.pages = 0
    state.seen_urls.clear()
    state.recent_url_hashes.clear()
    state.persisted_url_hashes.clear()
    state.previous_synthetic_resource_identities = ()
    state.recent_synthetic_page_fingerprints = ()
    state.has_restart_attempted = True
    state.url = state.checkpoint_start_url


async def _try_restart_expired_checkpoint(
    state: _ResourceFetchState,
    request_url: str,
    status_code: int | None,
    error: str | None,
) -> tuple[str, ResourceFetchResult | None]:
    if not _is_expired_checkpoint_restartable(state, request_url, status_code, error):
        return "no", None
    assert state.checkpoint_context is not None
    assert state.checkpoint_start_url is not None
    request = state.request
    await monolith_attr("_reset_pagination_checkpoint")(
        state.checkpoint_context,
        request.resource_type,
        state.checkpoint_start_url,
        hashlib.sha256(state.checkpoint_start_url.encode("utf-8")).hexdigest(),
    )
    state.resume_state = PaginationResumeState(
        next_url=state.checkpoint_start_url, pages_processed=0, rows_processed=0, recent_url_hashes=()
    )
    if state.is_caresource_census_enabled:
        prepared_census = await monolith_attr("_prepare_caresource_pre_census")(
            request.source_record,
            request.resource_type,
            state.model,
            state.checkpoint_context,
            state.resume_state,
            state.checkpoint_start_url,
            timeout=state.resource_timeout,
            deadline_at=state.deadline_at,
        )
        if isinstance(prepared_census, ResourceFetchResult):
            return "return", prepared_census
        state.caresource_proof_by_field = prepared_census
    if state.is_current_version_census_enabled:
        prepared_current = await monolith_attr("_prepare_current_version_pre_census")(
            request.source_record,
            request.resource_type,
            state.model,
            state.checkpoint_context,
            state.resume_state,
            state.checkpoint_start_url,
            timeout=state.resource_timeout,
            cancellation=state.resource_import_cancellation,
        )
        if isinstance(prepared_current, ResourceFetchResult):
            return "return", prepared_current
        state.current_version_proof_by_field = prepared_current
    _reset_fetch_state_for_restart(state)
    return "continue", None


def _compute_failed_page_retry_not_before(
    state: _ResourceFetchState,
    status_code: int | None,
    response_payload: dict[str, Any] | None,
    error: str | None,
    checkpoint_non_bundle_retry_at: str | None,
) -> str | None:
    request = state.request
    retry_not_before = (
        monolith_override("_molina_quota_retry_not_before", _molina_quota_retry_not_before)(
            request.source_record, status_code, response_payload
        )
        or monolith_override("_transient_source_retry_not_before", _transient_source_retry_not_before)(
            status_code,
            response_payload,
            error,
            retry_count=int((state.fetch_diagnostic or {}).get("retry_count") or 0),
            max_delay_seconds=(
                None
                if state.is_current_version_census_enabled
                else monolith_override("source_selection", source_selection).retry_after_limit(
                    monolith_module(), request.source_record
                )
            ),
            fallback_seconds=(
                monolith_attr("REST_PAGINATION_COOLDOWN_FALLBACK_SECONDS")
                if status_code != 429
                and (state.is_pagination_cooldown_exhausted or state.is_current_version_census_enabled)
                else monolith_attr("SOURCE_TRANSIENT_RETRY_FALLBACK_SECONDS")
            ),
            source_record=request.source_record,
        )
        or checkpoint_non_bundle_retry_at
    )
    return monolith_override("fhir_response", fhir_response).retained_census_retry_boundary(
        monolith_module(), request.source_record, retry_not_before
    )


async def _handle_failed_page_status(
    state: _ResourceFetchState,
    request_url: str,
    page_fetch_result: tuple[int | None, dict[str, Any] | None, str | None, int],
    checkpoint_non_bundle_retry_at: str | None,
) -> tuple[str, ResourceFetchResult | None]:
    status_code, response_payload, error, _elapsed = page_fetch_result
    restart_action, early_result = await _try_restart_expired_checkpoint(state, request_url, status_code, error)
    if restart_action != "no":
        return restart_action, early_result
    state.fetch_diagnostic = monolith_override("_terminal_source_fetch_diagnostic", _terminal_source_fetch_diagnostic)(
        state.request.source_record, request_url
    )
    state.retry_not_before = _compute_failed_page_retry_not_before(
        state, status_code, response_payload, error, checkpoint_non_bundle_retry_at
    )
    current_error = error or f"http_{status_code}"
    if state.is_partitioned_fetch:
        state.partition_error_count += 1
        state.error_message = f"partition_errors_{state.partition_error_count}_last_{current_error}"
        state.url = None
        return "break", None
    if state.is_current_version_census_enabled:
        is_retryable_cv = monolith_override("_is_transient_source_fetch_failure", _is_transient_source_fetch_failure)(
            status_code, error
        )
        error_prefix = (
            monolith_override("CURRENT_VERSION_CENSUS_RETRYABLE_ERROR", CURRENT_VERSION_CENSUS_RETRYABLE_ERROR)
            if is_retryable_cv
            else monolith_override("CURRENT_VERSION_CENSUS_BLOCKED_ERROR", CURRENT_VERSION_CENSUS_BLOCKED_ERROR)
        )
        state.error_message = f"{error_prefix}:{current_error}"
        state.has_next_url = is_retryable_cv
        if not is_retryable_cv:
            state.url = None
    else:
        state.error_message = current_error
    return "break", None


def _is_timestamp_page_advanced(
    state: _ResourceFetchState,
    page: _PageStepData,
    response_payload: dict[str, Any],
) -> bool:
    if state.timestamp_proof is None:
        return True
    from process.provider_directory_generic_source_adapters import timestamp_recovery_content_hash

    request = state.request
    try:
        timestamp_entries = monolith_override("_bundle_entries", _bundle_entries)(response_payload)
        page.parsed_timestamp_entries = monolith_override(
            "_parsed_current_version_census_entries", _parsed_current_version_census_entries
        )(
            request.source_record,
            request.resource_type,
            state.model,
            timestamp_entries,
            page.request_url,
            request.run_id,
            normalize_location_contacts=False,
        )
        trusted_next = monolith_override("_resolved_fhir_next_url", _resolved_fhir_next_url)(
            request.source_record,
            page.request_url,
            monolith_override("fhir_response", fhir_response).strict_search_next_link(response_payload),
            resource_type=request.resource_type,
            page_entry_count=len(timestamp_entries),
        )
        payload_for_contract = monolith_attr("_resource_payload_for_contract")
        page.timestamp_page_proof = monolith_override("timestamp_recovery", timestamp_recovery).advance(
            state.timestamp_proof,
            identity=state.timestamp_identity,
            requested_url=page.request_url,
            payload=response_payload,
            trusted_next=trusted_next,
            content_hashes={
                resource_row["resource_id"]: timestamp_recovery_content_hash(
                    monolith_module(),
                    payload_for_contract(state.model, resource_row, request.source_record["_resource_hash_contract"]),
                    request.resource_type,
                )
                for _, resource_row in page.parsed_timestamp_entries
            },
        )
    except (KeyError, TypeError, ValueError) as exc:
        state.error_message = f"provider_directory_timestamp_recovery_blocked:{exc}"
        state.has_next_url = True
        return False
    return True


def _is_bundle_and_timestamp_valid(
    state: _ResourceFetchState,
    page: _PageStepData,
    response_payload: dict[str, Any] | None,
    checkpoint_non_bundle_retry_at: str | None,
) -> bool:
    request = state.request
    if not monolith_override("_is_bundle_payload", _is_bundle_payload)(response_payload):
        state.retry_not_before = checkpoint_non_bundle_retry_at
        if state.is_partitioned_fetch:
            state.partition_error_count += 1
            state.error_message = f"partition_errors_{state.partition_error_count}_last_non_bundle_payload"
            state.url = None
            return False
        state.error_message = "non_bundle_payload"
        return False
    assert response_payload is not None
    page.response_payload = response_payload
    if state.is_highmark_source:
        try:
            page.highmark_next_url = monolith_override("highmark", highmark).search_next_link(
                monolith_module(), request.source_record, response_payload, request.resource_type, page.request_url
            )
        except ValueError as exc:
            state.error_message = str(exc)
            return False
    if (
        monolith_override("current_version_census_contract", current_version_census_contract)(request.source_record)
        is not None
    ):
        census_bundle_error = monolith_override(
            "_current_version_census_bundle_error", _current_version_census_bundle_error
        )(response_payload, request.resource_type)
        if census_bundle_error is not None:
            state.error_message = census_bundle_error
            return False
    return _is_timestamp_page_advanced(state, page, response_payload)


async def _can_process_page_entries(state: _ResourceFetchState, page: _PageStepData) -> bool:
    request = state.request
    state.pages += 1
    state.attempt_pages_fetched += 1
    child_urls = monolith_attr("_uhc_adaptive_partition_child_urls")(
        request.source_record, request.resource_type, page.request_url, page.response_payload
    )
    if child_urls:
        state.is_partitioned_fetch = True
        state.pending_start_urls = child_urls + state.pending_start_urls
        state.url = None
        return False
    if monolith_attr("_is_uhc_partition_cap_exhausted")(request.source_record, page.request_url, page.response_payload):
        state.error_message = f"uhc_{request.resource_type.lower()}_partition_cap_exhausted"
    if state.is_anthem_source:
        try:
            state.previous_anthem_id = monolith_override("anthem", anthem).validate_page(
                page.response_payload,
                page.request_url,
                request.resource_type,
                state.previous_anthem_id,
                monolith_attr("_source_resource_page_count")(
                    request.source_record, request.resource_type, state.page_count
                ),
            )
        except ValueError as exc:
            state.error_message = str(exc)
            state.has_next_url = True
            return False
    bcbs_mn = monolith_override("bcbs_minnesota", bcbs_minnesota)
    if state.source_api_base == bcbs_mn.API_BASE and request.resource_type in bcbs_mn.CACHED_RESOURCES:
        state.error_message = bcbs_mn.page_error(
            page.response_payload, request.resource_type, page.request_url, state.cached_total
        )
        if state.error_message:
            state.has_next_url = True
            return False
        if page.response_payload.get("total") is not None:
            state.cached_total = page.response_payload["total"]
    page.entries = await monolith_override("source_selection", source_selection).page_entries(
        monolith_module(),
        request.source_record,
        request.resource_type,
        page.response_payload,
        page.request_url,
        request.row_batch_handler,
        request.run_id,
    )
    state.incremental_obs.observe_bundle_payload(page.response_payload)
    return _is_page_guard_valid(state, page)


def _is_current_version_page_valid(state: _ResourceFetchState, page: _PageStepData) -> bool:
    if not state.is_current_version_census_enabled:
        return True
    assert state.current_version_page_count is not None
    assert state.current_version_proof_by_field is not None
    request = state.request
    try:
        monolith_override("validate_census_page_entries", validate_census_page_entries)(
            len(page.entries), state.current_version_page_count
        )
        page.current_version_next_link = monolith_override(
            "_current_version_census_next_link", _current_version_census_next_link
        )(page.response_payload)
        if page.current_version_next_link:
            continuation = monolith_override(
                "_resolved_current_version_census_continuation", _resolved_current_version_census_continuation
            )(
                request.source_record,
                page.request_url,
                page.current_version_next_link,
                request.resource_type,
                len(page.entries),
                int(state.current_version_proof_by_field["pre_count"]),
            )
            assert continuation is not None
            page.current_version_resolved_next_url = continuation.url
            page.current_version_continuation_identity = continuation.identity
            page.current_version_continuation_shape_identity = continuation.shape_identity
        page.parsed_census_entries = monolith_override(
            "_parsed_current_version_census_entries", _parsed_current_version_census_entries
        )(
            request.source_record,
            request.resource_type,
            state.model,
            page.entries,
            page.request_url,
            request.run_id,
            normalize_location_contacts=not (request.resource_type == "Location" and request.row_batch_handler),
        )
    except ValueError as exc:
        state.error_message = str(exc)
        state.has_next_url = True
        return False
    return True


def _is_page_guard_valid(state: _ResourceFetchState, page: _PageStepData) -> bool:
    page.parsed_census_entries = page.parsed_timestamp_entries
    if not _is_current_version_page_valid(state, page):
        return False
    page.synthetic_page_identity = monolith_override(
        "_synthetic_position_page_identity", _synthetic_position_page_identity
    )(state.request.source_record, page.entries)
    synthetic_error = monolith_override("_synthetic_position_page_guard_error", _synthetic_position_page_guard_error)(
        page.synthetic_page_identity,
        state.previous_synthetic_resource_identities,
        state.recent_synthetic_page_fingerprints,
    )
    if synthetic_error:
        state.error_message = synthetic_error
        state.has_next_url = True
        return False
    if page.synthetic_page_identity is not None:
        recent_limit = monolith_attr("PAGINATION_CHECKPOINT_RECENT_URL_LIMIT")
        state.previous_synthetic_resource_identities = page.synthetic_page_identity[0]
        state.recent_synthetic_page_fingerprints = (
            *state.recent_synthetic_page_fingerprints,
            page.synthetic_page_identity[1],
        )[-recent_limit:]
    return True


async def _is_page_entry_batch_valid(state: _ResourceFetchState, page: _PageStepData) -> bool:
    request = state.request
    parse_resource = monolith_attr("parse_fhir_resource")
    clean_text = monolith_attr("_clean_text")
    can_accept_more = monolith_attr("_can_limit_accept_more")
    rest_acquisition = monolith_override("_rest_bundle_acquisition", _rest_bundle_acquisition)
    clock = monolith_override("time", time)
    for entry_index, entry in enumerate(page.entries):
        parsed = (
            page.parsed_census_entries[entry_index]
            if page.parsed_census_entries is not None
            else parse_resource(
                request.source_record["source_id"],
                entry["resource"],
                resource_url=clean_text(entry.get("fullUrl")),
                acquisition=rest_acquisition(entry, page.request_url, request.source_record),
                run_id=request.run_id,
                normalize_location_contacts=not (request.resource_type == "Location" and request.row_batch_handler),
            )
        )
        if not parsed:
            continue
        parsed_model, parsed_resource_row = parsed
        if parsed_model is not state.model:
            continue
        state.rows_fetched += 1
        state.attempt_rows_fetched += 1
        state.incremental_obs.observe_parsed_resource(parsed_resource_row)
        if request.retain_rows:
            state.retained_resource_rows.append(parsed_resource_row)
        if request.row_batch_handler:
            state.pending_rows.append(parsed_resource_row)
            if (
                not state.is_current_version_census_enabled
                and not (state.is_anthem_source and state.checkpoint_context)
                and state.timestamp_proof is None
                and len(state.pending_rows) >= max(1, request.row_batch_size)
            ):
                await state.flush_pending_rows()
        if not can_accept_more(state.rows_fetched, request.per_resource_limit):
            state.has_reached_row_limit = entry_index < len(page.entries) - 1
            break
        if not state.checkpoint_context and state.deadline_at is not None and clock.monotonic() >= state.deadline_at:
            state.is_deadline_reached = True
            state.has_next_url = True
            break
    if (
        state.is_current_version_census_enabled
        and state.current_version_proof_by_field is not None
        and state.rows_fetched > int(state.current_version_proof_by_field["pre_count"])
    ):
        state.error_message = "provider_directory_current_version_census_processed_count_exceeds_pre_count"
        state.has_next_url = True
        return False
    return True


def _resolved_next_page_url(state: _ResourceFetchState, page: _PageStepData) -> tuple[bool, str | None]:
    request = state.request
    next_url = page.highmark_next_url if state.is_highmark_source else page.current_version_next_link
    if not state.is_current_version_census_enabled and not state.is_highmark_source:
        try:
            next_url = (
                monolith_override("anthem", anthem).next_link(page.response_payload)
                if state.is_anthem_source
                else monolith_override("_next_link", _next_link)(page.response_payload)
            )
        except ValueError as exc:
            state.error_message = str(exc)
            state.has_next_url = True
            return False, None
    selection_module = monolith_override("source_selection", source_selection)
    try:
        if state.is_highmark_source or state.is_current_version_census_enabled:
            resolved_next_url = (
                page.highmark_next_url if state.is_highmark_source else page.current_version_resolved_next_url
            )
        elif selection_module.uses_synthetic_pagination(monolith_module(), state.source_api_base):
            resolved_next_url = selection_module.synthetic_pagination_next_url(
                monolith_module(), request.source_record, page.request_url, len(page.entries)
            )
        else:
            resolved_next_url = monolith_override("_resolved_fhir_next_url", _resolved_fhir_next_url)(
                request.source_record,
                page.request_url,
                next_url,
                resource_type=request.resource_type,
                page_entry_count=len(page.entries),
            )
    except ValueError as exc:
        state.error_message = str(exc)
        state.has_next_url = True
        return False, None
    return True, resolved_next_url


def _has_resolved_page_next_url(state: _ResourceFetchState, page: _PageStepData) -> bool:
    is_resolved, resolved_next_url = _resolved_next_page_url(state, page)
    if not is_resolved:
        return False
    selection_module = monolith_override("source_selection", source_selection)
    kaiser_base = monolith_attr("kaiser").API_BASE
    if not page.entries and state.source_api_base in monolith_attr("FHIR_OFFSET_PAGINATION_BASES") - {kaiser_base}:
        resolved_next_url = None
    if page.timestamp_page_proof is not None:
        resolved_next_url = page.timestamp_page_proof[monolith_override("timestamp_recovery", timestamp_recovery).KEY][
            "url"
        ]
    if (
        state.checkpoint_context
        and not page.entries
        and resolved_next_url
        and selection_module.is_empty_self_cursor_base(state.checkpoint_context.canonical_api_base)
        and monolith_attr("_pagination_url_identity")(resolved_next_url) == page.request_identity
    ):
        resolved_next_url = None
    page.resolved_next_url = resolved_next_url
    page.defer_caresource_terminal = bool(state.is_caresource_census_enabled and resolved_next_url is None)
    page.defer_exact_census_terminal = bool(state.is_current_version_census_enabled and resolved_next_url is None)
    if state.is_current_version_census_enabled:
        assert state.current_version_proof_by_field is not None
        assert state.current_version_page_count is not None
        if resolved_next_url is not None:
            state.current_version_proof_by_field = monolith_override(
                "current_version_census_checkpoint_proof", current_version_census_checkpoint_proof
            )(
                state.current_version_proof_by_field,
                pages_processed=state.pages,
                rows_processed=state.rows_fetched,
                page_entry_count=len(page.entries),
                expected_page_count=state.current_version_page_count,
                continuation_identity_sha256=page.current_version_continuation_identity,
                continuation_shape_sha256=page.current_version_continuation_shape_identity,
            )
        else:
            state.current_version_terminal_page_entry_count = len(page.entries)
    return True


def _maybe_start_next_page_prefetch(state: _ResourceFetchState, page: _PageStepData) -> None:
    resolved_next_url = page.resolved_next_url
    if not resolved_next_url:
        return
    resolved_next_identity = monolith_attr("_pagination_url_identity")(resolved_next_url)
    resolved_next_url_hash = monolith_attr("_pagination_url_hash")(resolved_next_url)
    if not state.is_page_prefetch_eligible:
        return
    clock = monolith_override("time", time)
    prefetch_remaining_seconds = state.deadline_at - clock.monotonic() if state.deadline_at is not None else None
    prefetch_session = monolith_override("_rest_page_prefetch_session", _rest_page_prefetch_session)(
        state.request.source_record, resolved_next_url
    )
    if not (
        not page.defer_caresource_terminal
        and not state.error_message
        and resolved_next_identity not in state.seen_urls
        and resolved_next_url_hash not in state.persisted_url_hashes
        and (prefetch_remaining_seconds is None or prefetch_remaining_seconds >= 1.0)
        and prefetch_session is not None
    ):
        return
    prefetch = state.page_prefetch_state
    prefetch.started += 1
    prefetch.page_url = resolved_next_url
    prefetch.session = prefetch_session
    request_timeout = (
        state.resource_timeout
        if prefetch_remaining_seconds is None
        else min(state.resource_timeout, math.ceil(prefetch_remaining_seconds))
    )
    prefetch.page_task = monolith_override("asyncio", asyncio).create_task(
        _fetch_prefetched_page(
            state,
            resolved_next_url,
            request_timeout=request_timeout,
            remaining_seconds=prefetch_remaining_seconds,
            session=prefetch_session,
        ),
        name="provider-directory-rest-page-prefetch",
    )


def _checkpoint_completeness_payload(state: _ResourceFetchState, page: _PageStepData) -> dict[str, Any] | None:
    if page.timestamp_page_proof is not None:
        return page.timestamp_page_proof
    if page.defer_caresource_terminal:
        return state.caresource_proof_by_field
    if state.is_current_version_census_enabled:
        return state.current_version_proof_by_field
    if state.is_anthem_source:
        anthem_mod = monolith_override("anthem", anthem)
        return {**state.anthem_proof_by_field, anthem_mod.SORTED_LAST_ID_KEY: state.previous_anthem_id}
    return monolith_override(
        "_synthetic_position_page_guard_completeness", _synthetic_position_page_guard_completeness
    )(page.synthetic_page_identity, state.recent_synthetic_page_fingerprints, cached_total=state.cached_total)


async def _persist_checkpoint_transaction(state: _ResourceFetchState, page: _PageStepData) -> None:
    if page.defer_caresource_terminal:
        state.caresource_proof_by_field = monolith_override("fhir_response", fhir_response).opaque_terminal_proof(
            monolith_module(), state.caresource_proof_by_field, page.request_url, state.pages, state.rows_fetched
        )
    recent_limit = monolith_attr("PAGINATION_CHECKPOINT_RECENT_URL_LIMIT")
    state.recent_url_hashes.append(page.request_url_hash)
    state.recent_url_hashes = state.recent_url_hashes[-recent_limit:]
    clock = monolith_override("time", time)
    checkpoint_started_at = clock.monotonic()
    checkpoint_tx = monolith_override("source_checkpoint_transaction", source_checkpoint_transaction)
    active_db = monolith_override("db", db)
    request = state.request
    try:
        async with checkpoint_tx(active_db, schema=monolith_attr("_schema")()):
            await state.flush_pending_rows()
            if state.is_minnesota_cache and page.resolved_next_url is None:
                completion_error = await monolith_override("bcbs_minnesota", bcbs_minnesota).completion_error(
                    monolith_module(),
                    state.checkpoint_context,
                    request.resource_type,
                    state.cached_total,
                    state.rows_fetched,
                )
                if completion_error:
                    raise RuntimeError(completion_error)
            await monolith_attr("_save_pagination_checkpoint")(
                state.checkpoint_context,
                request.resource_type,
                next_url=page.request_url if page.defer_caresource_terminal else page.resolved_next_url,
                pages_processed=state.pages,
                rows_processed=state.rows_fetched,
                recent_url_hashes=state.recent_url_hashes,
                completeness=_checkpoint_completeness_payload(state, page),
            )
        if page.timestamp_page_proof is not None:
            state.timestamp_proof = page.timestamp_page_proof
    finally:
        state.checkpoint_persist_elapsed_seconds += max(0.0, clock.monotonic() - checkpoint_started_at)


async def _persist_page_checkpoint_and_timing(state: _ResourceFetchState, page: _PageStepData) -> None:
    try:
        if state.checkpoint_context and not page.defer_exact_census_terminal:
            await _persist_checkpoint_transaction(state, page)
        state.report_page_timing()
    except BaseException:
        await cancel_prefetched_page(state)
        raise


async def process_single_resource_page(
    state: _ResourceFetchState,
) -> tuple[str, ResourceFetchResult | None]:
    """Execute one iteration of the paged FHIR resource fetch loop."""
    assert state.url is not None
    request_url = state.url
    should_stop, request_identity, request_url_hash = await _check_pre_fetch_stops(state, request_url)
    if should_stop:
        return "break", None
    should_stop, used_prefetched, prefetched_session, page_fetch_result = await _fetch_page_response(state, request_url)
    if should_stop or page_fetch_result is None:
        return "break", None
    step_action, page_fetch_result = await _apply_recovery_and_cooldown(
        state, request_url, used_prefetched, prefetched_session, page_fetch_result
    )
    if step_action != "ok":
        return step_action, None
    status_code, response_payload, error, _elapsed = page_fetch_result
    is_checkpoint_continuation = bool(
        state.checkpoint_context
        and (
            state.pages > 0
            or (state.resume_state is not None and state.resume_state.resumed)
            or (state.checkpoint_start_url is not None and request_url != state.checkpoint_start_url)
        )
    )
    checkpoint_non_bundle_retry_at = monolith_override(
        "_checkpoint_non_bundle_retry_not_before", _checkpoint_non_bundle_retry_not_before
    )(
        state.checkpoint_context,
        is_checkpoint_continuation,
        status_code,
        response_payload,
        max_delay_seconds=monolith_override("source_selection", source_selection).retry_after_limit(
            monolith_module(), state.request.source_record
        ),
    )
    if status_code != 200 or error:
        return await _handle_failed_page_status(state, request_url, page_fetch_result, checkpoint_non_bundle_retry_at)
    page = _PageStepData(request_url=request_url, request_identity=request_identity, request_url_hash=request_url_hash)
    if not _is_bundle_and_timestamp_valid(state, page, response_payload, checkpoint_non_bundle_retry_at):
        return "break", None
    if not await _can_process_page_entries(state, page):
        return "break", None
    if not await _is_page_entry_batch_valid(state, page):
        return "break", None
    if not _has_resolved_page_next_url(state, page):
        return "break", None
    _maybe_start_next_page_prefetch(state, page)
    await _persist_page_checkpoint_and_timing(state, page)
    state.url = page.resolved_next_url
    if not monolith_attr("_can_limit_accept_more")(state.rows_fetched, state.request.per_resource_limit) and state.url:
        state.has_reached_row_limit = True
        state.has_next_url = True
        return "break", None
    return "continue", None

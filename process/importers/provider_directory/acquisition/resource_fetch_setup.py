# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Pre-loop strategy routing, checkpoint loading, and state setup for resource fetches."""

from __future__ import annotations

import hashlib
import time

from process import provider_directory_anthem as anthem
from process import provider_directory_bcbs_minnesota as bcbs_minnesota
from process import provider_directory_cigna_partition as cigna_partition
from process import provider_directory_highmark as highmark
from process import provider_directory_molina as molina
from process import provider_directory_network_traversal as network_traversal
from process import provider_directory_source_selection as source_selection
from process import provider_directory_time_partition as time_partition
from process import provider_directory_timestamp_recovery as timestamp_recovery
from process import provider_directory_uhc_scan as uhc_scan
from process.importers.provider_directory.acquisition.pagination_links import (
    _is_trusted_fhir_pagination_url,
    _synthetic_position_resume_guard_error,
)
from process.importers.provider_directory.acquisition.resource_fetch_models import (
    ResourceFetchRequest,
    _is_rest_page_prefetch_eligible,
    _report_resource_fetch_timing,
    _ResourceFetchState,
)
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.pagination.models import BulkExportRuntimeOptions
from process.importers.provider_directory.pagination.urls import (
    _current_version_census_page_count,
    _synthetic_position_resume_guard,
)
from process.provider_directory_fetch_types import (
    LastUpdatedPartitionFetchOptions,
    PaginationCheckpointContext,
    PaginationResumeState,
    PartitionFetchOptions,
    ResourceFetchResult,
    RestPagePrefetchEligibility,
)
from process.provider_directory_fhir_census_binding import current_version_census_contract
from process.provider_directory_fhir_census_execution import validated_current_version_census_resume_url

__all__ = ("prepare_resource_fetch",)


async def _try_last_updated_partition_fetch(
    request: ResourceFetchRequest,
    model: type,
    resource_timeout: int,
) -> tuple[bool, ResourceFetchResult | None]:
    raw_partition_config = monolith_attr("_source_metadata")(request.source_record).get(
        monolith_attr("LAST_UPDATED_PARTITION_METADATA_KEY")
    )
    if not (isinstance(raw_partition_config, dict) and raw_partition_config.get("enabled") is True):
        return False, None
    partition_config, partition_config_error, retained_progress = await monolith_override(
        "time_partition", time_partition
    ).resource_partition_config(
        monolith_module(), request.source_record, request.resource_type, request.pagination_checkpoint
    )
    if partition_config is None:
        if partition_config_error != "resource_not_opted_in":
            return True, monolith_attr("_last_updated_partition_failure_result")(
                model, None, partition_config_error or "resource_not_opted_in"
            )
        return False, None
    monolith_override("_report_resource_fetch_timing", _report_resource_fetch_timing)(
        request.timing_progress_callback, monolith_attr("LAST_UPDATED_PARTITION_FETCH_MODE")
    )
    start_url = (
        monolith_attr("_resource_start_url")(
            request.source_record, request.resource_type, page_count=request.page_count
        )
        or ""
    )
    partition_result = await monolith_attr("_fetch_last_updated_partition_resource_rows")(
        request.source_record,
        request.resource_type,
        model,
        partition_config,
        LastUpdatedPartitionFetchOptions(
            per_resource_limit=request.per_resource_limit,
            page_limit=request.page_limit,
            timeout=resource_timeout,
            run_id=request.run_id,
            row_batch_handler=request.row_batch_handler,
            row_batch_size=request.row_batch_size,
            retain_rows=request.retain_rows,
            cancel_ctx=request.cancel_ctx,
            cancel_task=request.cancel_task,
            deadline_seconds=request.deadline_seconds,
            pagination_checkpoint=request.pagination_checkpoint,
            deferred_materialization=request.deferred_materialization,
            window_concurrency=monolith_attr("_partition_window_concurrency")(request.source_record, start_url),
        ),
    )
    return True, monolith_override("highmark", highmark).with_retained_companion_progress(
        partition_result, retained_progress
    )


async def _try_aetna_medicaid_targeted(
    request: ResourceFetchRequest,
    model: type,
) -> tuple[ResourceFetchResult | None, int, list[str] | None]:
    if not monolith_attr("_is_aetna_medicaid_targeted_source")(request.source_record):
        return None, request.page_count, None
    page_count = monolith_attr("_source_full_refresh_page_count")(
        request.source_record, request.page_count, request.per_resource_limit, request.page_limit
    )
    start_urls = monolith_attr("_partitioned_resource_start_urls")(
        request.source_record, request.resource_type, page_count=page_count
    )
    targeted_search_error = monolith_attr("_aetna_medicaid_targeted_search_error")(request.source_record, start_urls)
    if not targeted_search_error:
        return None, page_count, start_urls
    monolith_override("_report_resource_fetch_timing", _report_resource_fetch_timing)(
        request.timing_progress_callback, "targeted_required"
    )
    return (
        ResourceFetchResult(
            model=model,
            rows=[],
            rows_fetched=0,
            rows_written=0,
            pages_fetched=0,
            complete=False,
            row_limit_reached=False,
            page_limit_reached=False,
            hard_page_limit_reached=False,
            next_url_remaining=False,
            error=targeted_search_error,
            fetch_mode="targeted_required",
        ),
        page_count,
        start_urls,
    )


async def _try_bulk_export_fetch(
    request: ResourceFetchRequest,
    resource_timeout: int,
) -> ResourceFetchResult | None:
    bulk_checkpoint_context = (
        request.pagination_checkpoint
        if (
            request.pagination_checkpoint is not None
            and request.row_batch_handler is not None
            and request.per_resource_limit <= 0
            and request.page_limit <= 0
        )
        else None
    )
    if not monolith_attr("_is_source_bulk_export_effective")(
        request.source_record,
        request.bulk_export,
        per_resource_limit=request.per_resource_limit,
        checkpoint_context=bulk_checkpoint_context,
    ):
        return None
    monolith_override("_report_resource_fetch_timing", _report_resource_fetch_timing)(
        request.timing_progress_callback,
        "checkpointed_bulk_export" if bulk_checkpoint_context else "bulk_export",
    )
    bulk_source_lookup = {
        **request.source_record,
        "_bulk_export_max_pending_seconds": request.bulk_export_max_pending_seconds,
        **({"_pagination_checkpoint_context": bulk_checkpoint_context} if bulk_checkpoint_context is not None else {}),
    }
    return await monolith_attr("_fetch_bulk_export_resource_rows")(
        bulk_source_lookup,
        request.resource_type,
        per_resource_limit=request.per_resource_limit,
        timeout=resource_timeout,
        run_id=request.run_id,
        row_batch_handler=request.row_batch_handler,
        runtime_options=BulkExportRuntimeOptions(
            cancel_ctx=request.cancel_ctx,
            cancel_task=request.cancel_task,
            deadline_seconds=request.deadline_seconds,
            row_batch_size=request.row_batch_size,
            retain_rows=request.retain_rows,
        ),
    )


async def _try_aetna_targeted_or_bulk(
    request: ResourceFetchRequest,
    model: type,
    resource_timeout: int,
) -> tuple[ResourceFetchResult | None, int, list[str] | None]:
    aetna_result, page_count, start_urls = await _try_aetna_medicaid_targeted(request, model)
    if aetna_result is not None or start_urls is not None:
        return aetna_result, page_count, start_urls
    bulk_result = await _try_bulk_export_fetch(request, resource_timeout)
    return bulk_result, page_count, None


async def _resolve_start_urls(
    request: ResourceFetchRequest,
    page_count: int,
    start_urls: list[str] | None,
) -> tuple[int, list[str]]:
    if start_urls is not None:
        return page_count, start_urls
    page_count = monolith_attr("_source_full_refresh_page_count")(
        request.source_record, page_count, request.per_resource_limit, request.page_limit
    )
    uhc_mod = monolith_override("uhc_scan", uhc_scan)
    if request.resource_type == "Location" and uhc_mod.is_source(monolith_module(), request.source_record):
        resolved = await uhc_mod.location_start_urls(monolith_module(), request.source_record, page_count)
    else:
        resolved = monolith_attr("_partitioned_resource_start_urls")(
            request.source_record, request.resource_type, page_count=page_count
        )
    return page_count, resolved


async def _load_initial_resume_state(
    request: ResourceFetchRequest,
    checkpoint_context: PaginationCheckpointContext | None,
    checkpoint_start_url: str | None,
    *,
    is_current_version_census_enabled: bool,
) -> PaginationResumeState | None:
    if not (checkpoint_context and checkpoint_start_url):
        return None
    load_checkpoint = monolith_attr("_load_or_initialize_pagination_checkpoint")
    if is_current_version_census_enabled and checkpoint_context.retry_of_run_id:
        return await load_checkpoint(
            checkpoint_context,
            request.resource_type,
            checkpoint_start_url,
            allow_terminal_census_restart=checkpoint_context.allow_retained_pagination_reset,
        )
    return await load_checkpoint(checkpoint_context, request.resource_type, checkpoint_start_url)


async def _prepare_caresource_setup(state: _ResourceFetchState) -> ResourceFetchResult | None:
    if not state.is_caresource_census_enabled:
        return None
    assert state.checkpoint_context is not None
    assert state.checkpoint_start_url is not None
    assert state.resume_state is not None
    prepared_census = await monolith_attr("_prepare_caresource_pre_census")(
        state.request.source_record,
        state.request.resource_type,
        state.model,
        state.checkpoint_context,
        state.resume_state,
        state.checkpoint_start_url,
        timeout=state.resource_timeout,
        deadline_at=state.deadline_at,
    )
    if isinstance(prepared_census, ResourceFetchResult):
        return prepared_census
    state.caresource_proof_by_field = prepared_census
    return None


async def _prepare_current_version_setup(state: _ResourceFetchState) -> ResourceFetchResult | None:
    if not state.is_current_version_census_enabled:
        return None
    assert state.checkpoint_context is not None
    assert state.checkpoint_start_url is not None
    assert state.resume_state is not None
    request = state.request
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
        return prepared_current
    state.current_version_proof_by_field = prepared_current
    if state.resume_state.complete:
        return None
    contract = monolith_override("current_version_census_contract", current_version_census_contract)(
        request.source_record
    )
    assert contract is not None
    try:
        monolith_override("validated_current_version_census_resume_url", validated_current_version_census_resume_url)(
            contract,
            request.resource_type,
            state.checkpoint_start_url,
            state.resume_state.next_url,
            pages_processed=state.resume_state.pages_processed,
            rows_processed=state.resume_state.rows_processed,
            expected_page_count=state.current_version_page_count,
            proof=state.current_version_proof_by_field,
        )
    except ValueError as exc:
        return monolith_attr("_current_version_census_error_result")(
            state.model,
            state.current_version_proof_by_field,
            str(exc),
            rows_processed=state.resume_state.rows_processed,
            pages_processed=state.resume_state.pages_processed,
            retryable=False,
            contract=contract,
        )
    return None


async def _prepare_census_pre_checks(state: _ResourceFetchState) -> ResourceFetchResult | None:
    caresource_result = await _prepare_caresource_setup(state)
    if caresource_result is not None:
        return caresource_result
    return await _prepare_current_version_setup(state)


async def _prepare_timestamp_setup(state: _ResourceFetchState) -> ResourceFetchResult | None:
    if not (
        state.is_timestamp_source and state.checkpoint_context and state.checkpoint_start_url and state.resume_state
    ):
        return None
    from process.provider_directory_generic_source_adapters import (
        prepare_timestamp_recovery,
        timestamp_recovery_identity,
    )

    ts_mod = monolith_override("timestamp_recovery", timestamp_recovery)
    try:
        state.resume_state = await prepare_timestamp_recovery(
            monolith_module(),
            state.checkpoint_context,
            state.request.resource_type,
            state.checkpoint_start_url,
            state.resume_state,
        )
    except (ValueError, RuntimeError) as exc:
        return ResourceFetchResult(
            model=state.model,
            rows=[],
            rows_fetched=state.resume_state.rows_processed,
            rows_written=0,
            pages_fetched=state.resume_state.pages_processed,
            complete=False,
            row_limit_reached=False,
            page_limit_reached=False,
            hard_page_limit_reached=False,
            next_url_remaining=True,
            error=f"provider_directory_timestamp_recovery_blocked:{exc}",
            fetch_mode=ts_mod.FETCH_MODE,
        )
    if ts_mod.marked(state.resume_state.completeness):
        state.timestamp_proof = state.resume_state.completeness
        state.timestamp_identity = timestamp_recovery_identity(
            state.checkpoint_context,
            state.request.resource_type,
            hashlib.sha256(state.checkpoint_start_url.encode()).hexdigest(),
        )
    return None


def _completed_checkpoint_result(state: _ResourceFetchState) -> ResourceFetchResult:
    assert state.resume_state is not None
    if state.is_caresource_census_enabled and (
        not state.caresource_proof_by_field or state.caresource_proof_by_field.get("verified") is not True
    ):
        return monolith_attr("_caresource_proof_error_result")(
            state.model,
            state.caresource_proof_by_field or {},
            "checkpoint_completion_proof_missing",
            rows_processed=state.resume_state.rows_processed,
            pages_processed=state.resume_state.pages_processed,
            retryable=False,
        )
    monolith_override("_report_resource_fetch_timing", _report_resource_fetch_timing)(
        state.request.timing_progress_callback,
        "checkpoint_complete",
        timing_scope="checkpoint_reuse",
        attempt_pages_fetched=0,
        attempt_rows_fetched=0,
        attempt_rows_written=0,
        resumed_pages_processed=state.resume_state.pages_processed,
        resumed_rows_processed=state.resume_state.rows_processed,
        lineage_pages_processed=state.resume_state.pages_processed,
        lineage_rows_processed=state.resume_state.rows_processed,
    )
    fetch_mode = (
        state.active_fetch_mode()
        if (
            state.timestamp_proof is not None
            or state.is_current_version_census_enabled
            or state.is_caresource_census_enabled
        )
        else "checkpoint_complete"
    )
    return ResourceFetchResult(
        model=state.model,
        rows=[],
        rows_fetched=state.resume_state.rows_processed,
        rows_written=0,
        pages_fetched=state.resume_state.pages_processed,
        complete=True,
        row_limit_reached=False,
        page_limit_reached=False,
        hard_page_limit_reached=False,
        next_url_remaining=False,
        fetch_mode=fetch_mode,
        fetch_diagnostic=(
            state.timestamp_proof or state.current_version_proof_by_field or state.caresource_proof_by_field
        ),
    )


async def _resolve_resume_guard_error(state: _ResourceFetchState) -> tuple[str | None, str | None]:
    request = state.request
    bcbs_mn = monolith_override("bcbs_minnesota", bcbs_minnesota)
    state.cached_total = (
        state.resume_state.completeness.get(bcbs_mn.CACHE_TOTAL_KEY)
        if state.is_minnesota_cache and state.resume_state is not None
        else None
    )
    canonical_base = monolith_attr("_canonical_base")(
        request.source_record.get("canonical_api_base") or request.source_record.get("api_base")
    )
    guard_error = monolith_override("molina", molina).healthcare_service_resume_error(
        canonical_base, request.resource_type, state.resume_state.next_url if state.resume_state else None
    ) or monolith_override("_synthetic_position_resume_guard_error", _synthetic_position_resume_guard_error)(
        request.source_record, state.resume_state
    )
    if (
        state.is_highmark_source
        and state.checkpoint_start_url
        and state.resume_state
        and state.resume_state.resumed
        and not state.resume_state.complete
        and state.resume_state.next_url != state.checkpoint_start_url
        and not (
            state.resume_state.next_url
            and monolith_override("_is_trusted_fhir_pagination_url", _is_trusted_fhir_pagination_url)(
                request.source_record, state.checkpoint_start_url, state.resume_state.next_url
            )
        )
    ):
        guard_error = "untrusted_pagination_link"
    state.previous_anthem_id, anthem_resume_url, state.anthem_proof_by_field, guard_error = monolith_override(
        "anthem", anthem
    ).prepare_source_acquisition(
        monolith_module(),
        request.source_record,
        state.checkpoint_start_url,
        request.resource_type,
        state.resume_state,
        is_anthem_source=state.is_anthem_source,
        existing_error=guard_error,
    )
    if state.is_minnesota_cache and state.resume_state is not None and state.resume_state.complete and not guard_error:
        guard_error = await bcbs_mn.completion_error(
            monolith_module(),
            state.checkpoint_context,
            request.resource_type,
            state.cached_total,
            state.resume_state.rows_processed,
        )
    return guard_error, anthem_resume_url


async def _validate_resume_guards(state: _ResourceFetchState) -> tuple[ResourceFetchResult | None, str | None]:
    guard_error, anthem_resume_url = await _resolve_resume_guard_error(state)
    if guard_error and state.resume_state is not None:
        return (
            ResourceFetchResult(
                model=state.model,
                rows=[],
                rows_fetched=state.resume_state.rows_processed,
                rows_written=0,
                pages_fetched=state.resume_state.pages_processed,
                complete=False,
                row_limit_reached=False,
                page_limit_reached=False,
                hard_page_limit_reached=False,
                next_url_remaining=True,
                error=guard_error,
                fetch_mode="checkpointed_paged",
            ),
            None,
        )
    if state.resume_state and state.resume_state.complete:
        return _completed_checkpoint_result(state), None
    return None, anthem_resume_url


async def _dispatch_checkpoint_partition_scan(state: _ResourceFetchState) -> ResourceFetchResult | None:
    request = state.request
    if not (
        state.checkpoint_context
        and state.checkpoint_start_url
        and request.per_resource_limit <= 0
        and request.page_limit <= 0
    ):
        return None
    partitioned = await monolith_override("source_selection", source_selection).dispatch_resource_scan(
        monolith_module(),
        is_anthem_source=state.is_anthem_source,
        source_record=request.source_record,
        resource_type=request.resource_type,
        model=state.model,
        checkpoint_context=state.checkpoint_context,
        checkpoint_start_url=state.checkpoint_start_url,
        resume_state=state.resume_state,
        page_count=state.page_count,
        timeout=state.resource_timeout,
        deadline_at=state.deadline_at,
        run_id=request.run_id,
        row_batch_handler=request.row_batch_handler,
        row_batch_size=request.row_batch_size,
        retain_rows=request.retain_rows,
        cancel_ctx=request.cancel_ctx,
        cancel_task=request.cancel_task,
        timing_progress_callback=request.timing_progress_callback,
    )
    if partitioned is not None:
        return partitioned
    if state.source_api_base == monolith_attr("CIGNA_PROVIDER_DIRECTORY_BASE"):
        cigna_partitioned = await monolith_override("cigna_partition", cigna_partition).maybe_fetch_resource_rows(
            monolith_module(),
            source_record=request.source_record,
            resource_type=request.resource_type,
            model=state.model,
            checkpoint_context=state.checkpoint_context,
            checkpoint_start_url=state.checkpoint_start_url,
            resume_state=state.resume_state,
            page_count=monolith_attr("_source_resource_page_count")(
                request.source_record, request.resource_type, state.page_count
            ),
            timeout=state.resource_timeout,
            deadline_at=state.deadline_at,
            run_id=request.run_id,
            row_batch_handler=request.row_batch_handler,
            row_batch_size=request.row_batch_size,
            retain_rows=request.retain_rows,
            cancel_ctx=request.cancel_ctx,
            cancel_task=request.cancel_task,
            timing_progress_callback=request.timing_progress_callback,
        )
        if cigna_partitioned is not None:
            return cigna_partitioned
    return None


def _checkpoint_context_for_request(
    request: ResourceFetchRequest,
    start_urls: list[str],
) -> PaginationCheckpointContext | None:
    if (
        request.pagination_checkpoint is not None
        and len(start_urls) == 1
        and request.row_batch_handler is not None
        and request.per_resource_limit <= 0
        and request.page_limit <= 0
    ):
        return request.pagination_checkpoint
    return None


async def _build_fetch_state(
    request: ResourceFetchRequest,
    model: type,
    page_count: int,
    resource_timeout: int,
    start_urls: list[str],
) -> _ResourceFetchState:
    checkpoint_context = _checkpoint_context_for_request(request, start_urls)
    is_caresource = monolith_attr("_is_caresource_opaque_cursor_census")(request.source_record, checkpoint_context)
    is_current_version = monolith_attr("_is_current_version_census_enabled")(request.source_record, checkpoint_context)
    checkpoint_start_url = start_urls[0] if checkpoint_context else None
    resume_state = await _load_initial_resume_state(
        request, checkpoint_context, checkpoint_start_url, is_current_version_census_enabled=is_current_version
    )
    current_version_page_count = (
        monolith_override("_current_version_census_page_count", _current_version_census_page_count)(
            checkpoint_start_url
        )
        if is_current_version and checkpoint_start_url
        else None
    )
    clock = monolith_override("time", time)
    source_api_base = monolith_attr("_canonical_base")(
        request.source_record.get("canonical_api_base") or request.source_record.get("api_base")
    )
    bcbs_mn = monolith_override("bcbs_minnesota", bcbs_minnesota)
    is_uhc_partition_scan = source_api_base == monolith_attr("UHC_PROVIDER_DIRECTORY_BASE") and len(start_urls) > 1
    return _ResourceFetchState(
        request=request,
        model=model,
        page_count=page_count,
        resource_timeout=resource_timeout,
        source_api_base=source_api_base,
        checkpoint_context=checkpoint_context,
        checkpoint_start_url=checkpoint_start_url,
        resume_state=resume_state,
        pending_start_urls=list(start_urls),
        is_partitioned_fetch=False,
        is_caresource_census_enabled=is_caresource,
        is_current_version_census_enabled=is_current_version,
        is_anthem_source=source_api_base == monolith_override("anthem", anthem).API_BASE,
        is_highmark_source=source_api_base in monolith_override("highmark", highmark).API_BASES,
        is_minnesota_cache=(source_api_base == bcbs_mn.API_BASE and request.resource_type in bcbs_mn.CACHED_RESOURCES),
        is_timestamp_source=(
            source_api_base == monolith_attr("INDEPENDENCE_PROVIDER_DIRECTORY_BASE")
            and request.resource_type in monolith_attr("INDEPENDENCE_TIMESTAMP_RECOVERY_RESOURCES")
        ),
        current_version_page_count=current_version_page_count,
        resource_import_cancellation=monolith_attr("_ResourceImportCancellation")(
            request.cancel_ctx, request.cancel_task
        ),
        deadline_at=(
            clock.monotonic() + request.deadline_seconds if is_caresource and request.deadline_seconds > 0 else None
        ),
        max_pages=0 if checkpoint_context or is_uhc_partition_scan else monolith_attr("DEFAULT_FULL_REFRESH_MAX_PAGES"),
    )


def _initialize_loop_counters(state: _ResourceFetchState) -> None:
    request = state.request
    clock = monolith_override("time", time)
    state.rows_fetched = state.resume_state.rows_processed if state.resume_state else 0
    state.pages = state.resume_state.pages_processed if state.resume_state else 0
    state.resumed_pages_processed = state.pages
    state.resumed_rows_processed = state.rows_fetched
    state.timing_started_at = clock.monotonic() if request.timing_progress_callback is not None else 0.0
    state.recent_url_hashes = list(state.resume_state.recent_url_hashes if state.resume_state else ())
    state.persisted_url_hashes = set(state.recent_url_hashes)
    if not state.is_caresource_census_enabled:
        state.deadline_at = clock.monotonic() + request.deadline_seconds if request.deadline_seconds > 0 else None
    (
        state.previous_synthetic_resource_identities,
        state.recent_synthetic_page_fingerprints,
    ) = monolith_override("_synthetic_position_resume_guard", _synthetic_position_resume_guard)(state.resume_state)


def _pending_start_urls_for_loop(
    state: _ResourceFetchState,
    start_urls: list[str],
    anthem_resume_url: str | None,
) -> list[str]:
    if (
        state.is_caresource_census_enabled
        and state.caresource_proof_by_field is not None
        and state.caresource_proof_by_field.get("terminal_page") is not None
    ):
        return []
    if anthem_resume_url is not None:
        return [anthem_resume_url]
    if state.resume_state and state.resume_state.next_url:
        return [state.resume_state.next_url]
    return list(start_urls)


async def _finalize_state_for_loop(
    state: _ResourceFetchState,
    start_urls: list[str],
    anthem_resume_url: str | None,
) -> tuple[bool, ResourceFetchResult | None]:
    request = state.request
    _initialize_loop_counters(state)
    partitioned_result = await _dispatch_checkpoint_partition_scan(state)
    if partitioned_result is not None:
        return True, partitioned_result
    pending_start_urls = _pending_start_urls_for_loop(state, start_urls, anthem_resume_url)
    state.pending_start_urls = pending_start_urls
    state.is_partitioned_fetch = len(pending_start_urls) > 1
    if state.is_partitioned_fetch and request.per_resource_limit <= 0 and request.page_limit <= 0:
        monolith_override("_report_resource_fetch_timing", _report_resource_fetch_timing)(
            request.timing_progress_callback, "partitioned_paged"
        )
        return True, await monolith_attr("_fetch_partitioned_resource_rows")(
            request.source_record,
            request.resource_type,
            state.model,
            pending_start_urls,
            PartitionFetchOptions(
                timeout=state.resource_timeout,
                run_id=request.run_id,
                row_batch_handler=request.row_batch_handler,
                row_batch_size=request.row_batch_size,
                retain_rows=request.retain_rows,
                deadline_at=state.deadline_at,
                max_pages=state.max_pages,
                cancel_ctx=request.cancel_ctx,
                cancel_task=request.cancel_task,
            ),
        )
    state.is_page_prefetch_eligible = bool(pending_start_urls) and monolith_override(
        "_is_rest_page_prefetch_eligible", _is_rest_page_prefetch_eligible
    )(
        request.source_record,
        pending_start_urls[0],
        RestPagePrefetchEligibility(
            checkpoint_context=state.checkpoint_context,
            start_url_count=len(pending_start_urls),
            is_partitioned_fetch=state.is_partitioned_fetch,
            row_batch_handler=request.row_batch_handler,
            row_batch_size=request.row_batch_size,
            retain_rows=request.retain_rows,
            per_resource_limit=request.per_resource_limit,
            page_limit=request.page_limit,
        ),
    )
    return False, None


def _deferred_reverse_lookup_result(request: ResourceFetchRequest, model: type) -> ResourceFetchResult:
    monolith_override("_report_resource_fetch_timing", _report_resource_fetch_timing)(
        request.timing_progress_callback, "source_specific_deferred"
    )
    return ResourceFetchResult(
        model=model,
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


async def prepare_resource_fetch(
    request: ResourceFetchRequest,
) -> tuple[ResourceFetchResult | None, _ResourceFetchState | None]:
    """Validate source routing, execute non-loop strategies, or initialize paged fetch state."""
    if monolith_override("network_traversal", network_traversal).is_registered_origin(request.source_record):
        raise ValueError("network_snapshot_requires_group_intake")
    monolith_override("_report_resource_fetch_timing", _report_resource_fetch_timing)(
        request.timing_progress_callback, "initializing"
    )
    model = monolith_attr("RESOURCE_MODELS_BY_TYPE").get(request.resource_type)
    if model is None:
        return None, None
    supported_types = monolith_attr("_source_supported_resource_types")(request.source_record)
    if supported_types is not None and request.resource_type not in supported_types:
        return None, None
    anthem_refusal = monolith_override("anthem", anthem).start_refusal_result(
        monolith_module(), request.source_record, request.resource_type, model, request.page_count
    )
    if anthem_refusal is not None:
        return anthem_refusal, None
    resource_timeout = monolith_attr("_source_resource_timeout")(
        request.source_record, request.resource_type, request.timeout
    )
    has_partition_dispatch, partition_result = await _try_last_updated_partition_fetch(request, model, resource_timeout)
    if has_partition_dispatch:
        return partition_result, None
    early_result, page_count, start_urls = await _try_aetna_targeted_or_bulk(request, model, resource_timeout)
    if early_result is not None:
        return early_result, None
    if monolith_attr("_needs_practitioner_role_reverse_lookup")(request.source_record, request.resource_type):
        return _deferred_reverse_lookup_result(request, model), None
    page_count, resolved_start_urls = await _resolve_start_urls(request, page_count, start_urls)
    if not resolved_start_urls:
        return None, None
    state = await _build_fetch_state(request, model, page_count, resource_timeout, resolved_start_urls)
    census_result = await _prepare_census_pre_checks(state)
    if census_result is not None:
        return census_result, None
    timestamp_result = await _prepare_timestamp_setup(state)
    if timestamp_result is not None:
        return timestamp_result, None
    guard_result, anthem_resume_url = await _validate_resume_guards(state)
    if guard_result is not None:
        return guard_result, None
    has_loop_dispatch, loop_dispatch_result = await _finalize_state_for_loop(
        state, resolved_start_urls, anthem_resume_url
    )
    if has_loop_dispatch:
        return loop_dispatch_result, None
    return None, state

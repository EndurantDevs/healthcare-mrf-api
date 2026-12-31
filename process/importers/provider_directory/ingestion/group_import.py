# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Per-source-group resource import dispatch, scan execution, retry, and linked acquisition."""

from __future__ import annotations

import asyncio
import time
from dataclasses import replace
from functools import partial
from typing import Any

from process import provider_directory_network_first_intake as network_first
from process import provider_directory_source_selection as source_selection
from process import provider_directory_stage2_progress as stage2_progress
from process import provider_directory_uhc_scan as uhc_scan
from process.importers.provider_directory.acquisition.linked_resources import _import_linked_resource_rows
from process.importers.provider_directory.acquisition.scan_roles import _fetch_scan_practitioner_role_rows
from process.importers.provider_directory.acquisition.uhc_plan_graph import _import_uhc_plan_graph_source_group
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.ingestion.alohr_stream import _import_alohr_graphql_source_group
from process.importers.provider_directory.ingestion.checkpoints import (
    _finalize_source_pagination_checkpoints,
    _rows_for_compatibility_source,
)
from process.importers.provider_directory.ingestion.dataset_candidates import _endpoint_dataset_selected_resources
from process.importers.provider_directory.ingestion.resource_import_models import (
    _GroupImportState,
    _make_stage2_callback,
    _maybe_report_partial_progress,
    _report_import_progress,
    _ResourceImportState,
)
from process.importers.provider_directory.ingestion.scan_runner import ResourceGroupScanRunner
from process.importers.provider_directory.ingestion.source_group_prep import (
    ResourceImportGroupResult,
    _raise_if_resource_import_cancelled,
)
from process.importers.provider_directory.options import (
    AlohrGraphQLImportOptions,
    LinkedResourceRuntimeOptions,
    ProviderDirectoryResourceWriteOptions,
    ResourceGroupScanOptions,
)
from process.importers.provider_directory.pagination import ScanPractitionerRoleFetchOptions
from process.importers.provider_directory.pagination.models import ResourceFetchResult

__all__ = ("import_one_group",)


async def _initialize_group_state(
    state: _ResourceImportState,
    source_group: list[dict[str, Any]],
) -> _GroupImportState:
    request = state.request
    await monolith_override("_raise_if_resource_import_cancelled", _raise_if_resource_import_cancelled)(
        request.cancel_ctx, request.cancel_task
    )
    group_key = id(source_group)
    source_ids = sorted(source_record["source_id"] for source_record in source_group)
    monolith_attr("_validate_provider_directory_endpoint_scope")(
        source_group, request.provider_directory_endpoint_scope
    )
    partition_source = monolith_attr("_scoped_partition_source_record")(source_group, source_ids)
    clock = monolith_override("time", time)
    async with state.progress_lock:
        state.active_group_by_key[group_key] = {
            "source_ids": source_ids[:10],
            "source_count": len(source_ids),
            "sample_source_id": partition_source.get("source_id"),
            "sample_org_name": partition_source.get("org_name"),
            "sample_plan_name": partition_source.get("plan_name"),
            "api_base": partition_source.get("canonical_api_base") or partition_source.get("api_base"),
            "current_resource": None,
            "current_resources": [],
            "resource_fetch_timing": monolith_attr("_unavailable_resource_timings")(request.resources, "not_started"),
            "started_at": monolith_attr("_now")().isoformat(timespec="seconds") + "Z",
            "started_monotonic": clock.monotonic(),
            "resource_started_at": None,
            "resource_started_monotonic": None,
        }
    await _report_import_progress(state, force=True)
    return _GroupImportState(
        group_key=group_key,
        source_group=source_group,
        source_ids=source_ids,
        partition_source=partition_source,
        source_count_by_resource={resource: 0 for resource in request.resources},
        is_scan_role_reverse_lookup_planned=monolith_attr("_is_practitioner_role_reverse_lookup_planned")(
            partition_source, request.resources
        ),
    )


async def _set_active_group_phase(
    state: _ResourceImportState,
    group_state: _GroupImportState,
    phase_label: str,
    *,
    timing_mode: str | None = None,
) -> None:
    if timing_mode is not None:
        state.active_group_by_key[group_state.group_key]["resource_fetch_timing"] = monolith_attr(
            "_unavailable_resource_timings"
        )(state.request.resources, timing_mode)
    clock = monolith_override("time", time)
    async with state.progress_lock:
        active_entry = state.active_group_by_key[group_state.group_key]
        active_entry["current_resource"] = phase_label
        active_entry["resource_started_at"] = monolith_attr("_now")().isoformat(timespec="seconds") + "Z"
        active_entry["resource_started_monotonic"] = clock.monotonic()
    await _report_import_progress(state, force=True)


async def _mark_group_stale_cleanup_ready(
    state: _ResourceImportState,
    group_state: _GroupImportState,
    resource_type: str,
    fetch_outcome: ResourceFetchResult,
) -> None:
    request = state.request
    if not request.stale_cleanup or not monolith_attr("_is_resource_fetch_complete_for_publish")(fetch_outcome):
        return
    if state.seen_stage_table:
        group_state.stale_ready_source_ids_by_resource[resource_type] = [group_state.partition_source["source_id"]]
        return
    stale_deleted = await monolith_attr("_delete_stale_resource_rows")(
        fetch_outcome.model,
        group_state.partition_source["source_id"],
        request.run_id,
        use_seen_table=True,
    )
    if stale_deleted:
        group_state.stale_count_by_resource[resource_type] = (
            group_state.stale_count_by_resource.get(resource_type, 0) + stale_deleted
        )


def _should_retry_zero_role(
    state: _ResourceImportState,
    group_state: _GroupImportState,
    deferred_outcome: ResourceFetchResult | None,
) -> bool:
    return (
        deferred_outcome is not None
        and not group_state.is_scan_role_reverse_lookup_planned
        and bool(
            monolith_attr("_resource_start_url")(
                group_state.partition_source, "PractitionerRole", page_count=state.request.page_count
            )
        )
        and deferred_outcome.complete
        and not deferred_outcome.error
        and not deferred_outcome.is_bounded
        and deferred_outcome.rows_fetched == 0
        and deferred_outcome.rows_written == 0
        and group_state.resource_stats_by_type.get("Practitioner", {}).get("rows_fetched", 0) > 0
        and group_state.resource_stats_by_type.get("Location", {}).get("rows_fetched", 0) > 0
    )


async def _persist_group_resource_rows(
    state: _ResourceImportState,
    group_state: _GroupImportState,
    model: type,
    resource_rows: list[dict[str, Any]],
) -> int:
    request = state.request
    partition_source = group_state.partition_source
    compatibility_rows = monolith_override("_rows_for_compatibility_source", _rows_for_compatibility_source)(
        resource_rows, partition_source["source_id"]
    )
    dataset_scope = monolith_attr("_endpoint_dataset_write_scope")(partition_source)
    if request.defer_typed_materialization:
        return await monolith_attr("_upsert_deferred_resource_rows")(
            model,
            compatibility_rows,
            dataset_id=(dataset_scope.dataset_id if dataset_scope else None),
            track_seen=request.stale_cleanup,
            resource_hash_contract=(dataset_scope.resource_hash_contract if dataset_scope else None),
            semantic_projection_as_of=(dataset_scope.semantic_projection_as_of if dataset_scope else None),
        )
    write_options_cls = monolith_override(
        "ProviderDirectoryResourceWriteOptions", ProviderDirectoryResourceWriteOptions
    )
    return await monolith_attr("_upsert_resource_rows")(
        model,
        compatibility_rows,
        options=write_options_cls(
            run_id=request.run_id,
            track_seen=request.stale_cleanup,
            seen_table=state.seen_stage_table,
            canonical_api_base=(partition_source.get("canonical_api_base") or partition_source.get("api_base")),
            source_ids=[partition_source["source_id"]],
            dataset_scope=dataset_scope,
        ),
    )


async def _import_network_first_group(
    state: _ResourceImportState,
    group_state: _GroupImportState,
    persist_fn: Any,
) -> ResourceImportGroupResult:
    request = state.request
    network_mod = monolith_override("network_first", network_first)
    network_mod.require(
        len(group_state.source_ids) == 1
        and set(request.resources) == set(network_mod.RESOURCE_TYPES)
        and request.defer_typed_materialization
        and request.per_resource_limit == request.page_limit == request.linked_resource_limit == 0
        and not request.stale_cleanup
        and not request.bulk_export,
        "full_deferred_acquisition_required",
    )

    async def capture_progress(details: dict[str, Any]) -> None:
        async with state.progress_lock:
            active_entry = state.active_group_by_key[group_state.group_key]
            active_entry["network_graph"] = details
            active_entry["resource_scan_concurrency_requested"] = details["concurrency_requested"]
            active_entry["resource_scan_concurrency_effective"] = details["http_concurrency_peak"]
        await _report_import_progress(state)

    import_summary = await network_mod.import_group(
        monolith_module(),
        group_state.partition_source,
        network_mod.IntakeOptions(
            request.run_id,
            request.timeout,
            request.page_count,
            request.resource_deadline_seconds,
            request.resource_scan_concurrency,
        ),
        persist=persist_fn,
        progress_callback=capture_progress,
        cancel_check=state.resource_import_cancellation.check,
    )
    for resource in network_mod.RESOURCE_TYPES:
        if request.resource_completion is not None:
            request.resource_completion.setdefault(resource, set()).update(group_state.source_ids)
    return import_summary


async def _import_search_directory_group(
    state: _ResourceImportState,
    group_state: _GroupImportState,
    persist_fn: Any,
) -> ResourceImportGroupResult:
    request = state.request
    selection_mod = monolith_override("source_selection", source_selection)
    selection_mod.require_directory_acquisition(
        group_state.partition_source,
        group_state.source_ids,
        monolith_override("_endpoint_dataset_selected_resources", _endpoint_dataset_selected_resources)(
            group_state.source_group, request.resources
        ),
        request.defer_typed_materialization
        and not (
            request.per_resource_limit or request.page_limit or request.linked_resource_limit or request.stale_cleanup
        ),
    )

    async def capture_progress(details: dict[str, Any]) -> None:
        async with state.progress_lock:
            state.active_group_by_key[group_state.group_key]["directory_capture"] = details
        await _report_import_progress(state)

    asyncio_mod = monolith_override("asyncio", asyncio)
    async with asyncio_mod.timeout(request.resource_deadline_seconds or None):
        return await selection_mod.search_directory_adapter(group_state.partition_source).import_group(
            monolith_module(),
            group_state.partition_source,
            run_id=request.run_id,
            persist=persist_fn,
            progress_callback=capture_progress,
            cancel_check=state.resource_import_cancellation.check,
        )


async def _import_alohr_or_uhc_group(
    state: _ResourceImportState,
    group_state: _GroupImportState,
    resume_required_entries: set[str] | None,
) -> tuple[bool, ResourceImportGroupResult | None]:
    request = state.request
    partition_source = group_state.partition_source
    if monolith_attr("_uses_alohr_graphql_connector")(partition_source):
        await _set_active_group_phase(state, group_state, "ALOHR GraphQL", timing_mode="graphql")
        options_cls = monolith_override("AlohrGraphQLImportOptions", AlohrGraphQLImportOptions)
        summary = await monolith_override("_import_alohr_graphql_source_group", _import_alohr_graphql_source_group)(
            group_state.source_group,
            request.resources,
            options_cls(
                per_resource_limit=request.per_resource_limit,
                page_limit=request.page_limit,
                timeout=request.timeout,
                run_id=request.run_id,
                stale_cleanup=request.stale_cleanup,
                seen_table=state.seen_stage_table,
                checkpoint_context=partition_source.get("_pagination_checkpoint_context"),
                resume_required_entries=resume_required_entries,
                dataset_id=partition_source.get("_endpoint_dataset_id"),
                resource_hash_contract=partition_source.get("_resource_hash_contract"),
                semantic_projection_as_of=partition_source.get("_semantic_projection_as_of"),
            ),
        )
        return True, summary
    if monolith_attr("_should_use_uhc_plan_graph")(
        partition_source,
        request.resources,
        per_resource_limit=request.per_resource_limit,
        page_limit=request.page_limit,
    ):
        await _set_active_group_phase(state, group_state, "InsurancePlan graph", timing_mode="plan_graph")
        import_summary = await monolith_override(
            "_import_uhc_plan_graph_source_group", _import_uhc_plan_graph_source_group
        )(
            partition_source,
            request.resources,
            page_count=request.page_count,
            timeout=request.timeout,
            run_id=request.run_id,
            deadline_seconds=request.resource_deadline_seconds,
            stale_cleanup=request.stale_cleanup,
            seen_table=state.seen_stage_table,
        )
        await monolith_override("_finalize_source_pagination_checkpoints", _finalize_source_pagination_checkpoints)(
            partition_source,
            import_summary[1],
            resume_required_entries,
            require_complete_resources=request.require_complete_resources,
            retain_complete_checkpoint=bool(partition_source.get("_endpoint_dataset_id")),
        )
        monolith_attr("_record_uhc_plan_graph_completion")(
            request.resource_completion, import_summary[0], import_summary[1]
        )
        return True, import_summary
    return False, None


async def _finalize_zero_role_retry_outcome(
    state: _ResourceImportState,
    group_state: _GroupImportState,
    deferred_outcome: ResourceFetchResult,
    retry_outcome: ResourceFetchResult | None,
    persist_fn: Any,
    *,
    use_streaming: bool,
) -> None:
    request = state.request
    empty_retry_error = monolith_attr("PRACTITIONER_ROLE_ZERO_RETRY_EMPTY_ERROR")
    if retry_outcome is None:
        retry_outcome = replace(
            deferred_outcome,
            complete=False,
            error=empty_retry_error,
            fetch_mode=f"{deferred_outcome.fetch_mode}_retry",
        )
        retry_written_total = 0
    else:
        retry_outcome = replace(retry_outcome, fetch_mode=f"{retry_outcome.fetch_mode}_retry")
        monolith_attr("_record_resource_fetch_stats")(
            group_state.resource_stats_by_type, "PractitionerRole", retry_outcome
        )
        monolith_attr("_record_resource_completion")(
            request.resource_completion, "PractitionerRole", group_state.source_ids, retry_outcome
        )
        if retry_outcome.rows or "PractitionerRole" not in group_state.rows_by_resource:
            group_state.rows_by_resource["PractitionerRole"] = retry_outcome.rows
        retry_written_total = (
            retry_outcome.rows_written if use_streaming else await persist_fn(retry_outcome.model, retry_outcome.rows)
        )
        group_state.source_count_by_resource["PractitionerRole"] = (
            group_state.source_count_by_resource.get("PractitionerRole", 0) + retry_written_total
        )
        if (
            retry_outcome.complete
            and not retry_outcome.error
            and not retry_outcome.is_bounded
            and retry_outcome.rows_fetched == 0
            and retry_written_total == 0
        ):
            retry_outcome = replace(retry_outcome, complete=False, error=empty_retry_error)
    retry_diagnostic = monolith_attr("_resource_fetch_diagnostic")(retry_outcome, rows_written=retry_written_total)
    retry_diagnostic["retry_of_zero_rows"] = True
    retry_diagnostic["retry_reason"] = monolith_attr("PRACTITIONER_ROLE_ZERO_RETRY_REASON")
    group_state.resource_diagnostic_by_type["PractitionerRole"] = retry_diagnostic
    if retry_outcome.error != empty_retry_error:
        await _mark_group_stale_cleanup_ready(state, group_state, "PractitionerRole", retry_outcome)


async def _run_zero_practitioner_role_retry(
    state: _ResourceImportState,
    group_state: _GroupImportState,
    deferred_outcome: ResourceFetchResult,
    persist_fn: Any,
) -> None:
    request = state.request
    await _set_active_group_phase(state, group_state, "PractitionerRole retry")
    use_streaming = request.stream_batch_size > 0

    async def retry_row_batch_handler(model: type, batch_entries: list[dict[str, Any]]) -> int:
        written = await persist_fn(model, batch_entries)
        await _maybe_report_partial_progress(state, group_state.group_key, "PractitionerRole", written)
        return written

    retry_outcome = await monolith_attr("_fetch_resource_rows")(
        group_state.partition_source,
        "PractitionerRole",
        per_resource_limit=request.per_resource_limit,
        page_limit=request.page_limit,
        page_count=request.page_count,
        timeout=request.timeout,
        run_id=request.run_id,
        row_batch_handler=retry_row_batch_handler if use_streaming else None,
        row_batch_size=request.stream_batch_size,
        retain_rows=request.linked_resource_limit > 0 or not use_streaming,
        cancel_ctx=request.cancel_ctx,
        cancel_task=request.cancel_task,
        bulk_export=False,
        deadline_seconds=request.resource_deadline_seconds,
        timing_progress_callback=partial(
            monolith_attr("_record_resource_group_fetch_timing"),
            state.active_group_by_key[group_state.group_key],
            "PractitionerRole",
        ),
    )
    await _finalize_zero_role_retry_outcome(
        state, group_state, deferred_outcome, retry_outcome, persist_fn, use_streaming=use_streaming
    )


async def _record_scan_role_outcome(
    state: _ResourceImportState,
    group_state: _GroupImportState,
    fetch_outcome: ResourceFetchResult,
    persist_fn: Any,
    *,
    use_streaming: bool,
) -> None:
    monolith_attr("_record_resource_fetch_stats")(group_state.resource_stats_by_type, "PractitionerRole", fetch_outcome)
    monolith_attr("_record_resource_completion")(
        state.request.resource_completion, "PractitionerRole", group_state.source_ids, fetch_outcome
    )
    written_total = (
        fetch_outcome.rows_written if use_streaming else await persist_fn(fetch_outcome.model, fetch_outcome.rows)
    )
    group_state.source_count_by_resource["PractitionerRole"] = (
        group_state.source_count_by_resource.get("PractitionerRole", 0) + written_total
    )
    group_state.rows_by_resource["PractitionerRole"] = fetch_outcome.rows
    group_state.resource_diagnostic_by_type["PractitionerRole"] = monolith_attr("_resource_fetch_diagnostic")(
        fetch_outcome, rows_written=written_total
    )
    await _mark_group_stale_cleanup_ready(state, group_state, "PractitionerRole", fetch_outcome)


async def _run_scan_role_reverse_lookup(
    state: _ResourceImportState,
    group_state: _GroupImportState,
    persist_fn: Any,
) -> None:
    request = state.request
    partition_source = group_state.partition_source
    await _set_active_group_phase(state, group_state, "PractitionerRole reverse lookup")
    use_streaming = request.stream_batch_size > 0
    scan_seed_stage_table = (
        state.seen_stage_table
        if use_streaming and state.seen_stage_table and group_state.is_scan_role_reverse_lookup_planned
        else None
    )
    if scan_seed_stage_table:
        await monolith_attr("_prepare_import_seen_stage_lookup")(scan_seed_stage_table)
        for seed_resource_type in monolith_attr("_practitioner_role_reverse_lookup_resources")(partition_source):
            group_state.rows_by_resource.pop(seed_resource_type, None)

    async def scan_role_row_batch_handler(model: type, batch_entries: list[dict[str, Any]]) -> int:
        written = await persist_fn(model, batch_entries)
        await _maybe_report_partial_progress(state, group_state.group_key, "PractitionerRole", written)
        return written

    options_cls = monolith_override("ScanPractitionerRoleFetchOptions", ScanPractitionerRoleFetchOptions)
    fetch_outcome = await monolith_override("_fetch_scan_practitioner_role_rows", _fetch_scan_practitioner_role_rows)(
        partition_source,
        group_state.rows_by_resource,
        options_cls(
            per_resource_limit=request.per_resource_limit,
            page_limit=request.page_limit,
            page_count=request.page_count,
            timeout=request.timeout,
            run_id=request.run_id,
            row_batch_handler=scan_role_row_batch_handler if use_streaming else None,
            row_batch_size=request.stream_batch_size,
            retain_rows=not use_streaming,
            cancel_ctx=request.cancel_ctx,
            cancel_task=request.cancel_task,
            deadline_seconds=request.linked_resource_deadline_seconds,
            source=partition_source,
            seed_stage_table=scan_seed_stage_table,
            seed_source_ids=((partition_source["source_id"],) if scan_seed_stage_table else ()),
            existing_seed_source_ids=((partition_source["source_id"],) if not scan_seed_stage_table else ()),
            resume_completed_seeds=request.per_resource_limit <= 0 and request.page_limit <= 0,
            seen_table=state.seen_stage_table,
        ),
    )
    await _record_scan_role_outcome(state, group_state, fetch_outcome, persist_fn, use_streaming=use_streaming)


async def _run_group_linked_resources(
    state: _ResourceImportState,
    group_state: _GroupImportState,
) -> None:
    request = state.request
    partition_source = group_state.partition_source
    await _set_active_group_phase(state, group_state, "Linked resources")

    async def linked_progress(resource_type: str, written: int) -> None:
        await _maybe_report_partial_progress(state, group_state.group_key, resource_type, written)

    linked_options_cls = monolith_override("LinkedResourceRuntimeOptions", LinkedResourceRuntimeOptions)
    group_state.linked_count_by_resource = await monolith_override(
        "_import_linked_resource_rows", _import_linked_resource_rows
    )(
        partition_source,
        group_state.rows_by_resource,
        per_source_limit=request.linked_resource_limit,
        concurrency=request.linked_resource_concurrency,
        timeout=request.timeout,
        run_id=request.run_id,
        runtime_options=linked_options_cls(
            source_ids=(partition_source["source_id"],),
            track_seen=request.stale_cleanup,
            seen_table=state.seen_stage_table,
            progress_callback=linked_progress,
            deadline_seconds=request.linked_resource_deadline_seconds,
            dataset_id=partition_source.get("_endpoint_dataset_id"),
        ),
    )


async def _run_group_post_scan_stages(
    state: _ResourceImportState,
    group_state: _GroupImportState,
    deferred_outcome: ResourceFetchResult | None,
    persist_fn: Any,
) -> None:
    request = state.request
    partition_source = group_state.partition_source
    if _should_retry_zero_role(state, group_state, deferred_outcome):
        assert deferred_outcome is not None
        await _run_zero_practitioner_role_retry(state, group_state, deferred_outcome, persist_fn)
    elif deferred_outcome is not None:
        await _mark_group_stale_cleanup_ready(state, group_state, "PractitionerRole", deferred_outcome)
    if (
        "PractitionerRole" in request.resources
        and monolith_attr("_needs_practitioner_role_reverse_lookup")(partition_source, "PractitionerRole")
        and "PractitionerRole" not in group_state.resource_diagnostic_by_type
    ):
        await _run_scan_role_reverse_lookup(state, group_state, persist_fn)
    if request.per_resource_limit <= 0 and request.page_limit <= 0:
        with monolith_override("stage2_progress", stage2_progress).stage2_progress_scope(
            _make_stage2_callback(state, group_state.group_key, group_state.source_group)
        ):
            await monolith_override("uhc_scan", uhc_scan).close_references(
                monolith_module(),
                partition_source,
                persist_fn,
                group_state.resource_diagnostic_by_type,
                group_state.source_count_by_resource,
                timeout=request.timeout,
                run_id=request.run_id,
                completion_context={
                    "stats_by_type": group_state.resource_stats_by_type,
                    "completion_by_type": request.resource_completion,
                    "source_ids": group_state.source_ids,
                },
            )
    if request.linked_resource_limit > 0 and group_state.rows_by_resource:
        await _run_group_linked_resources(state, group_state)


async def _run_group_resource_scan(
    state: _ResourceImportState,
    group_state: _GroupImportState,
    persist_resource_rows: Any,
) -> ResourceFetchResult | None:
    request = state.request
    scan_runner_cls = monolith_override("ResourceGroupScanRunner", ResourceGroupScanRunner)
    scan_options_cls = monolith_override("ResourceGroupScanOptions", ResourceGroupScanOptions)

    async def report_progress_cb(force: bool = False) -> None:
        await _report_import_progress(state, force=force)

    async def partial_progress_cb(group_key: int, resource_type: str, written: int) -> None:
        await _maybe_report_partial_progress(state, group_key, resource_type, written)

    async def mark_stale_cb(resource_type: str, fetch_outcome: ResourceFetchResult) -> None:
        await _mark_group_stale_cleanup_ready(state, group_state, resource_type, fetch_outcome)

    return await scan_runner_cls(
        source_record=group_state.partition_source,
        source_ids=group_state.source_ids,
        group_key=group_state.group_key,
        options=scan_options_cls(
            per_resource_limit=request.per_resource_limit,
            page_limit=request.page_limit,
            page_count=request.page_count,
            timeout=request.timeout,
            run_id=request.run_id,
            stream_batch_size=request.stream_batch_size,
            cancel_ctx=request.cancel_ctx,
            cancel_task=request.cancel_task,
            bulk_export=request.bulk_export,
            bulk_export_max_pending_seconds=request.bulk_export_max_pending_seconds,
            resource_deadline_seconds=request.resource_deadline_seconds,
            linked_resource_limit=request.linked_resource_limit,
            stale_cleanup=request.stale_cleanup,
            seen_stage_table=state.seen_stage_table,
            scan_role_reverse_lookup_planned=group_state.is_scan_role_reverse_lookup_planned,
            source_concurrency=request.source_concurrency,
            requested_resource_concurrency=request.resource_scan_concurrency,
            checkpointing_enabled=request.is_pagination_checkpointing_enabled,
            deferred_materialization=request.defer_typed_materialization,
        ),
        progress_lock=state.progress_lock,
        active_group_by_key=state.active_group_by_key,
        report_progress=report_progress_cb,
        persist_rows=persist_resource_rows,
        partial_progress=partial_progress_cb,
        mark_stale_ready=mark_stale_cb,
        count_by_resource=group_state.source_count_by_resource,
        stats_by_resource=group_state.resource_stats_by_type,
        resource_completion=request.resource_completion,
        rows_by_resource=group_state.rows_by_resource,
        diagnostic_by_resource=group_state.resource_diagnostic_by_type,
    ).scan(request.resources)


async def import_one_group(
    state: _ResourceImportState,
    source_group: list[dict[str, Any]],
    resume_required_entries: set[str] | None,
) -> ResourceImportGroupResult:
    """Import, validate, and finalize one provider-directory source group."""
    request = state.request
    group_state = await _initialize_group_state(state, source_group)
    partition_source = group_state.partition_source

    async def persist_resource_rows(model: type, resource_rows: list[dict[str, Any]]) -> int:
        return await _persist_group_resource_rows(state, group_state, model, resource_rows)

    if monolith_override("network_first", network_first).is_source(monolith_module(), partition_source):
        return await _import_network_first_group(state, group_state, persist_resource_rows)
    if monolith_override("source_selection", source_selection).search_directory_adapter(partition_source):
        return await _import_search_directory_group(state, group_state, persist_resource_rows)
    is_specialized, specialized_summary = await _import_alohr_or_uhc_group(state, group_state, resume_required_entries)
    if is_specialized:
        assert specialized_summary is not None
        return specialized_summary
    deferred_zero_role_cleanup = await _run_group_resource_scan(state, group_state, persist_resource_rows)
    await _run_group_post_scan_stages(state, group_state, deferred_zero_role_cleanup, persist_resource_rows)
    await monolith_override("_finalize_source_pagination_checkpoints", _finalize_source_pagination_checkpoints)(
        partition_source,
        group_state.resource_diagnostic_by_type,
        resume_required_entries,
        require_complete_resources=request.require_complete_resources,
        retain_complete_checkpoint=bool(partition_source.get("_endpoint_dataset_id")),
    )
    return (
        group_state.source_ids,
        group_state.resource_diagnostic_by_type,
        group_state.source_count_by_resource,
        group_state.linked_count_by_resource,
        group_state.resource_stats_by_type,
        group_state.stale_count_by_resource,
        group_state.stale_ready_source_ids_by_resource,
    )

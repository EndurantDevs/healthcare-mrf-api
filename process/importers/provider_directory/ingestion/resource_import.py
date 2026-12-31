# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Top-level resource ingestion coordinator decomposed from process/provider_directory_fhir.py."""

from __future__ import annotations

import asyncio
from typing import Any

import asyncpg
from sqlalchemy.exc import SQLAlchemyError

from process import provider_directory_import_completion as import_completion_policy
from process import provider_directory_incremental_probe as incremental_probe
from process import provider_directory_source_selection as source_selection
from process import provider_directory_stage2_progress as stage2_progress
from process.control_cancel import ImportCancelledError
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.ingestion.group_import import import_one_group
from process.importers.provider_directory.ingestion.resource_import_models import (
    ResourceImportRequest,
    _clear_partial_progress,
    _make_stage2_callback,
    _merge_counts,
    _merge_resource_stats,
    _merge_retry_not_before,
    _report_import_progress,
    _ResourceImportState,
    _validate_import_request,
)
from process.importers.provider_directory.ingestion.scan_runner import _merge_stale_deleted_count
from process.importers.provider_directory.ingestion.source_group_prep import (
    ResourceImportGroupResult,
    _prepare_resource_import_source_group,
    _replay_finalized_candidate_after_cancellation,
    _resource_group_pagination_checkpoint_context,
    _resource_import_group_failure,
    _retain_and_abandon_terminal_failure,
    _validate_and_finalize_import_candidate,
)
from process.importers.provider_directory.options import (
    ResourceImportControlPlaneFailure,
    ResourceImportGroupFailure,
    ResourceImportProgressFailure,
)
from process.importers.provider_directory.pagination import (
    EndpointDatasetCandidate,
    ProviderDirectoryPaginationTerminalFailure,
)
from process.provider_directory_compact_source_migration import prepare_retained_prefix

__all__ = ("import_resources",)


async def _replay_finalized_candidate(
    state: _ResourceImportState,
    candidate: EndpointDatasetCandidate,
    prepared_source_records: list[dict[str, Any]],
    record_candidate_handoff: Any,
) -> ResourceImportGroupResult:
    import_summary = await monolith_override(
        "_replay_finalized_candidate_after_cancellation", _replay_finalized_candidate_after_cancellation
    )(
        candidate,
        state.request.resource_completion,
        prepared_source_records,
        state.resource_import_cancellation,
    )
    await record_candidate_handoff(monolith_module(), candidate, state.request.source_candidate_handoffs)
    return import_summary


async def _import_candidate_group(
    state: _ResourceImportState,
    candidate: EndpointDatasetCandidate | None,
    group_sources: list[dict[str, Any]],
    resume_required: set[str] | None,
    diagnostics_by_resource: dict[str, dict[str, Any]],
    record_candidate_handoff: Any,
) -> ResourceImportGroupResult:
    request = state.request
    await monolith_override("prepare_retained_prefix", prepare_retained_prefix)(
        monolith_module(), candidate, state.resource_import_cancellation
    )
    if request.import_completion is not None:
        policy_mod = monolith_override("import_completion_policy", import_completion_policy)
        try:
            candidate, retained_diagnostics = await policy_mod.retained_completion(
                monolith_module(), candidate, request.import_completion, retry_of_run_id=request.retry_of_run_id
            )
        except ValueError as error:
            raise policy_mod.CompletionNotAccepted(str(error)) from error
        assert candidate is not None
        import_summary: ResourceImportGroupResult = (
            list(candidate.source_ids),
            retained_diagnostics,
            {},
            {},
            {},
            {},
            {},
        )
    else:
        import_summary = await import_one_group(state, group_sources, resume_required)
    diagnostics_by_resource.update(import_summary[1])
    if resume_required:
        await state.resource_import_cancellation.check()
        assert request.pagination_resume_required is not None
        request.pagination_resume_required.update(resume_required)
        return import_summary
    with monolith_override("stage2_progress", stage2_progress).stage2_progress_scope(
        _make_stage2_callback(state, id(group_sources), group_sources)
    ):
        await monolith_override("_validate_and_finalize_import_candidate", _validate_and_finalize_import_candidate)(
            candidate, group_sources, diagnostics_by_resource, state.resource_import_cancellation
        )
        await record_candidate_handoff(monolith_module(), candidate, request.source_candidate_handoffs)
    return import_summary


async def _resolve_group_incremental_probe(
    state: _ResourceImportState,
    group_sources: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], ResourceImportGroupResult | None]:
    request = state.request
    probe_mod = monolith_override("incremental_probe", incremental_probe)
    return await probe_mod.resolve_group_incremental_execution(
        monolith_module(),
        group_sources,
        request.resources,
        probe_mod.planning_options_from_task(
            request.cancel_task,
            defer_typed_materialization=request.defer_typed_materialization,
            stale_cleanup=request.stale_cleanup,
            per_resource_limit=request.per_resource_limit,
            page_limit=request.page_limit,
            linked_resource_limit=request.linked_resource_limit,
            bulk_export=request.bulk_export,
            timeout=request.timeout,
        ),
        run_id=request.run_id,
        resource_completion_by_type=request.resource_completion,
        cancel_ctx=request.cancel_ctx,
    )


async def _run_guarded_group(
    state: _ResourceImportState,
    group_sources: list[dict[str, Any]],
    prepared_source_lists: list[list[dict[str, Any]]],
    guard_lease: Any,
    record_candidate_handoff: Any,
) -> ResourceImportGroupResult:
    request = state.request
    group_resume_required = set() if request.pagination_resume_required is not None else None
    group_sources, unchanged_group_outcome = await _resolve_group_incremental_probe(state, group_sources)
    if unchanged_group_outcome is not None:
        return unchanged_group_outcome
    prepared_source_records, candidate = await monolith_override(
        "_prepare_resource_import_source_group", _prepare_resource_import_source_group
    )(
        group_sources,
        request.resources,
        run_id=request.run_id,
        retry_of_run_id=request.retry_of_run_id,
        pagination_root_run_id=request.pagination_root_run_id,
        is_checkpointing_enabled=request.is_pagination_checkpointing_enabled,
        restart_expired_current_census_slice=request.restart_expired_current_census_slice,
        allow_retained_pagination_reset=request.allow_retained_pagination_reset,
    )
    prepared_source_lists[0] = prepared_source_records
    policy_mod = monolith_override("import_completion_policy", import_completion_policy)
    policy_mod.require_candidate_request(candidate, request.import_completion)
    if monolith_attr("_is_finalized_endpoint_dataset_candidate")(candidate):
        assert candidate is not None
        return await _replay_finalized_candidate(state, candidate, prepared_source_records, record_candidate_handoff)
    diagnostics_by_resource: dict[str, dict[str, Any]] = {}
    terminal_failure_cls = monolith_override(
        "ProviderDirectoryPaginationTerminalFailure", ProviderDirectoryPaginationTerminalFailure
    )
    try:
        return await _import_candidate_group(
            state,
            candidate,
            prepared_source_records,
            group_resume_required,
            diagnostics_by_resource,
            record_candidate_handoff,
        )
    except policy_mod.CompletionNotAccepted:
        raise
    except terminal_failure_cls as failure:
        await monolith_override("_retain_and_abandon_terminal_failure", _retain_and_abandon_terminal_failure)(
            candidate, prepared_source_records, request.run_id, failure, guard_lease
        )
        raise
    except BaseException as failure:
        await monolith_attr("_mark_failed_endpoint_dataset_without_masking")(
            candidate, diagnostics_by_resource, failure
        )
        raise


async def _run_with_limit(
    state: _ResourceImportState,
    group_sources: list[dict[str, Any]],
    record_candidate_handoff: Any,
) -> ResourceImportGroupResult:
    request = state.request
    async with state.semaphore:
        prepared_source_lists = [group_sources]
        async with (
            monolith_attr("_provider_directory_import_progress_scope")(
                lambda: (state.completed_groups / max(state.total_groups, 1)) * 100,
                lambda: _clear_partial_progress(state, id(prepared_source_lists[0])),
            ),
            monolith_override("source_selection", source_selection).verified_session_scope(
                monolith_module(),
                group_sources,
                enabled=state.has_ordinary_sources,
                request_concurrency=max(
                    request.resource_scan_concurrency,
                    min(100, max(1, request.linked_resource_concurrency)) if request.linked_resource_limit > 0 else 1,
                ),
            ),
        ):
            checkpoint_guard_context = monolith_override(
                "_resource_group_pagination_checkpoint_context", _resource_group_pagination_checkpoint_context
            )(
                group_sources,
                run_id=request.run_id,
                retry_of_run_id=request.retry_of_run_id,
                pagination_root_run_id=request.pagination_root_run_id,
                is_checkpointing_enabled=request.is_pagination_checkpointing_enabled,
                restart_expired_current_census_slice=request.restart_expired_current_census_slice,
                allow_retained_pagination_reset=request.allow_retained_pagination_reset,
            )
            async with monolith_attr("_pagination_checkpoint_worker_guard")(checkpoint_guard_context) as guard_lease:
                return await _run_guarded_group(
                    state, group_sources, prepared_source_lists, guard_lease, record_candidate_handoff
                )


async def _run_isolated_group(
    state: _ResourceImportState,
    group_sources: list[dict[str, Any]],
    record_candidate_handoff: Any,
) -> ResourceImportGroupResult | ResourceImportGroupFailure:
    request = state.request
    asyncio_mod = monolith_override("asyncio", asyncio)
    import_cancelled_cls = monolith_override("ImportCancelledError", ImportCancelledError)
    asyncpg_mod = monolith_override("asyncpg", asyncpg)
    sqlalchemy_err_cls = monolith_override("SQLAlchemyError", SQLAlchemyError)
    terminal_failure_cls = monolith_override(
        "ProviderDirectoryPaginationTerminalFailure", ProviderDirectoryPaginationTerminalFailure
    )
    control_failure_cls = monolith_override("ResourceImportControlPlaneFailure", ResourceImportControlPlaneFailure)
    progress_failure_cls = monolith_override("ResourceImportProgressFailure", ResourceImportProgressFailure)
    group_failure_fn = monolith_override("_resource_import_group_failure", _resource_import_group_failure)
    try:
        assert_allowed_fn = monolith_attr("_assert_resource_acquisition_allowed")
        for source_record in group_sources:
            assert_allowed_fn(source_record, request.resources)
        return await _run_with_limit(state, group_sources, record_candidate_handoff)
    except terminal_failure_cls as failure:
        if state.total_groups == 1:
            raise
        return group_failure_fn(group_sources, failure)
    except (
        asyncio_mod.CancelledError,
        import_cancelled_cls,
        control_failure_cls,
        progress_failure_cls,
        asyncpg_mod.PostgresError,
        asyncpg_mod.InterfaceError,
        sqlalchemy_err_cls,
    ):
        raise
    except Exception as failure:
        if state.total_groups == 1:
            raise
        return group_failure_fn(group_sources, failure)


async def _consume_completed_group(
    state: _ResourceImportState,
    group_outcome: ResourceImportGroupResult | ResourceImportGroupFailure,
    failed_source_ids: set[str],
) -> None:
    request = state.request
    group_failure_cls = monolith_override("ResourceImportGroupFailure", ResourceImportGroupFailure)
    if isinstance(group_outcome, group_failure_cls):
        failed_source_ids.update(group_outcome.source_ids)
    else:
        (
            source_ids,
            source_resource_diagnostics,
            source_counts,
            source_linked_counts,
            source_resource_stats,
            source_stale_counts,
            source_stale_ready_source_ids,
        ) = group_outcome
        await monolith_attr("_update_source_resource_import_metadata")(
            source_ids, run_id=request.run_id, diagnostics=source_resource_diagnostics
        )
        _merge_counts(state.count_by_resource, source_counts)
        if request.linked_counts is not None:
            _merge_counts(request.linked_counts, source_linked_counts)
        if request.resource_fetch_stats is not None:
            _merge_resource_stats(request.resource_fetch_stats, source_resource_stats)
        if request.resource_retry_not_before is not None:
            _merge_retry_not_before(request.resource_retry_not_before, source_resource_diagnostics)
        if request.stale_counts is not None:
            _merge_counts(request.stale_counts, source_stale_counts)
        for resource_type, ready_source_ids in source_stale_ready_source_ids.items():
            state.stale_ready_source_ids_by_resource.setdefault(resource_type, set()).update(ready_source_ids)
    state.completed_groups += 1
    if request.progress_callback is not None and (
        state.completed_groups == state.total_groups or state.completed_groups % state.report_every == 0
    ):
        await _report_import_progress(state, force=True)


async def _cleanup_seen_stage_stale_rows(state: _ResourceImportState) -> None:
    if not (state.seen_stage_table and state.stale_ready_source_ids_by_resource):
        return
    request = state.request
    await monolith_attr("_prepare_import_seen_stage_lookup")(state.seen_stage_table)
    models_by_type = monolith_attr("RESOURCE_MODELS_BY_TYPE")
    delete_stale_fn = monolith_attr("_delete_stale_resource_rows")
    merge_stale_fn = monolith_override("_merge_stale_deleted_count", _merge_stale_deleted_count)
    for resource_type, ready_source_ids in state.stale_ready_source_ids_by_resource.items():
        model = models_by_type.get(resource_type)
        if model is None:
            continue
        for source_id in sorted(ready_source_ids):
            stale_deleted = await delete_stale_fn(model, source_id, request.run_id, seen_table=state.seen_stage_table)
            merge_stale_fn(request.stale_counts, resource_type, stale_deleted)


async def import_resources(request: ResourceImportRequest) -> dict[str, int]:
    """Import resources across all source groups into the provider-directory snapshot."""
    from process.provider_directory_generic_source_completion import record_candidate_handoff

    _validate_import_request(request)
    asyncio_mod = monolith_override("asyncio", asyncio)
    monolith_attr("_validate_provider_directory_endpoint_scope")(
        request.source_records, request.provider_directory_endpoint_scope
    )
    source_groups = monolith_attr("_group_resource_import_sources")(
        request.source_records, linked_resource_limit=request.linked_resource_limit
    )
    selection_mod = monolith_override("source_selection", source_selection)
    has_ordinary_sources = any(
        not selection_mod.requires_verified_session(monolith_module(), source_record)
        for source_record in request.source_records
    )
    total_groups = len(source_groups)
    state = _ResourceImportState(
        request=request,
        count_by_resource={resource: 0 for resource in request.resources},
        semaphore=asyncio_mod.Semaphore(max(1, request.source_concurrency)),
        resource_import_cancellation=monolith_attr("_ResourceImportCancellation")(
            request.cancel_ctx, request.cancel_task
        ),
        source_groups=source_groups,
        has_ordinary_sources=has_ordinary_sources,
        total_groups=total_groups,
        report_every=max(1, total_groups // 20),
        progress_lock=asyncio_mod.Lock(),
        progress_write_lock=asyncio_mod.Lock(),
    )
    state.seen_stage_table = (
        await monolith_attr("_ensure_import_seen_stage_table")(request.run_id)
        if request.stale_cleanup and request.run_id and monolith_attr("_is_seen_stage_enabled")()
        else None
    )
    tasks: list[asyncio.Task[Any]] = []
    failed_source_ids: set[str] = set()
    try:
        tasks = [
            asyncio_mod.create_task(_run_isolated_group(state, source_group, record_candidate_handoff))
            for source_group in source_groups
        ]
        for task in asyncio_mod.as_completed(tasks):
            await _consume_completed_group(state, await task, failed_source_ids)
        await _cleanup_seen_stage_stale_rows(state)
        if failed_source_ids:
            raise RuntimeError("provider_directory_source_groups_failed:" + ",".join(sorted(failed_source_ids)))
        return state.count_by_resource
    except BaseException:
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio_mod.gather(*tasks, return_exceptions=True)
        raise
    finally:
        if state.seen_stage_table and not request.preserve_seen_stage:
            await monolith_attr("_drop_import_seen_stage_table")(state.seen_stage_table)

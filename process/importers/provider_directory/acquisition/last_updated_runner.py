# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Last-updated partition state orchestration, census reconciliation, and pass runner."""

from __future__ import annotations

from dataclasses import replace
from functools import partial
from typing import Any

from db.models import db
from process import provider_directory_capped_partition as capped_partition
from process import provider_directory_highmark as highmark
from process import provider_directory_leaf_census as leaf_census
from process import provider_directory_time_partition as time_partition
from process.importers.provider_directory.acquisition.last_updated_plan import (
    _fetch_last_updated_partition_count,
    _last_updated_partition_monotonic,
    _last_updated_partition_unfiltered_count_url,
    _last_updated_partition_url,
    _load_partition_plan,
    _save_last_updated_partition_plan,
)
from process.importers.provider_directory.acquisition.last_updated_proof import (
    _assert_last_updated_partition_candidate_proof,
    _stream_last_updated_partition_staged_rows,
)
from process.importers.provider_directory.acquisition.last_updated_staging import (
    _last_updated_partition_hash_identity,
    _load_last_updated_partition_window_fingerprints,
    _partition_resource_bindings,
    _stage_last_updated_partition_window,
    _store_partition_pass_proof,
    _upsert_dataset_resource_rows_on_connection,
)
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.pagination import LastUpdatedCensusRequest as LastUpdatedCensusRequest
from process.importers.provider_directory.pagination import LastUpdatedCountFetch as LastUpdatedCountFetch
from process.importers.provider_directory.pagination import LastUpdatedPartitionConfig as LastUpdatedPartitionConfig
from process.importers.provider_directory.pagination import (
    LastUpdatedPartitionProofCounts as LastUpdatedPartitionProofCounts,
)
from process.importers.provider_directory.pagination import LastUpdatedPartitionStage as LastUpdatedPartitionStage
from process.importers.provider_directory.pagination import (
    LastUpdatedPartitionStageOptions as LastUpdatedPartitionStageOptions,
)
from process.importers.provider_directory.pagination import LastUpdatedPartitionState as LastUpdatedPartitionState
from process.importers.provider_directory.pagination import LastUpdatedWindowFetch as LastUpdatedWindowFetch
from process.importers.provider_directory.pagination import (
    PartitionCandidateStageRequest as PartitionCandidateStageRequest,
)
from process.provider_directory_fetch_types import (
    LastUpdatedPartitionFetchOptions,
    PaginationCheckpointContext,
    ResourceFetchResult,
)
from process.provider_directory_resource_hash import SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT
from process.provider_directory_time_partition import (
    CountObservation,
    PartitionPlan,
    PlanStatus,
    TimeWindow,
    WindowPass,
    partition_window_slots,
    run_partition_passes,
)

__all__ = (
    "_completed_partition_fetch_result",
    "_fetch_last_updated_partition_resource_rows",
    "_fetch_partition_plan_passes",
    "_fetch_partition_window_for_pass",
    "_finish_partition_fetch",
    "_is_partition_window_fetch_retryable",
    "_last_updated_partition_completeness_diagnostic",
    "_last_updated_partition_count_url",
    "_last_updated_partition_failure_result",
    "_last_updated_partition_retry_result",
    "_observe_next_partition_count",
    "_observe_partition_census_value",
    "_observe_partition_counts",
    "_observe_partition_post_census",
    "_observe_partition_pre_census",
    "_partition_candidate_hashes",
    "_partition_failure_from_state",
    "_partition_pass_failure",
    "_partition_preflight_failure",
    "_partition_window_retry_result",
    "_persist_completed_partition_fetch",
    "_persist_fetched_partition_pass",
    "_persist_partition_pass",
    "_prepare_partition_state",
    "_reconcile_partition_leaf_counts",
    "_record_partition_census_fetch",
    "_record_partition_window",
    "_restore_pass_one_proof",
    "_saved_partition_retry_result",
    "_saved_partition_terminal_result",
    "_seed_partition_root_count",
    "_verified_partition_proof_counts",
)


def _last_updated_partition_failure_result(
    model: type,
    plan: PartitionPlan | None,
    error: str,
    *,
    pages_fetched: int = 0,
    rows_fetched: int = 0,
    bounded: bool = False,
    terminal: bool = False,
    fetch_diagnostic: dict[str, Any] | None = None,
) -> ResourceFetchResult:
    failure = plan.failure if plan is not None else None
    failure_error = f"{failure.code}:{failure.message}" if failure is not None else error
    return ResourceFetchResult(
        model=model,
        rows=[],
        rows_fetched=rows_fetched,
        rows_written=0,
        pages_fetched=pages_fetched,
        complete=False,
        row_limit_reached=False,
        page_limit_reached=False,
        hard_page_limit_reached=bounded,
        next_url_remaining=not (terminal or bool(failure)),
        error=f"{monolith_attr('LAST_UPDATED_PARTITION_BLOCKED_ERROR')}:{failure_error}",
        fetch_mode=monolith_attr("LAST_UPDATED_PARTITION_FETCH_MODE"),
        deadline_reached=error == "deadline_reached",
        fetch_diagnostic=fetch_diagnostic,
    )


def _last_updated_partition_retry_result(
    model: type,
    state: LastUpdatedPartitionState,
    error: str,
    *,
    retry_not_before: str | None = None,
    deadline_reached: bool = False,
) -> ResourceFetchResult:
    return ResourceFetchResult(
        model=model,
        rows=[],
        rows_fetched=state.rows_fetched,
        rows_written=0,
        pages_fetched=state.pages_fetched,
        complete=False,
        row_limit_reached=False,
        page_limit_reached=False,
        hard_page_limit_reached=False,
        next_url_remaining=True,
        error=f"{monolith_attr('LAST_UPDATED_PARTITION_RETRYABLE_ERROR')}:{error}",
        fetch_mode=monolith_attr("LAST_UPDATED_PARTITION_FETCH_MODE"),
        deadline_reached=deadline_reached,
        retry_not_before=retry_not_before,
        fetch_diagnostic=monolith_override(
            "_last_updated_partition_completeness_diagnostic", _last_updated_partition_completeness_diagnostic
        )(state),
    )


def _last_updated_partition_completeness_diagnostic(
    state: LastUpdatedPartitionState,
    proof_counts: LastUpdatedPartitionProofCounts | None = None,
    *,
    verified: bool = False,
    window_fetch_error: str | None = None,
) -> dict[str, Any]:
    return monolith_override("time_partition", time_partition).last_updated_partition_completeness_diagnostic(
        monolith_module(),
        state,
        proof_counts,
        verified=verified,
        window_fetch_error=window_fetch_error,
    )


def _partition_preflight_failure(
    model: type,
    fetch_options: LastUpdatedPartitionFetchOptions,
) -> ResourceFetchResult | None:
    if fetch_options.per_resource_limit > 0 or fetch_options.page_limit > 0:
        return monolith_override("_last_updated_partition_failure_result", _last_updated_partition_failure_result)(
            model,
            None,
            "bounded_runtime_limits_not_allowed",
            bounded=True,
        )
    if fetch_options.row_batch_handler is None or fetch_options.retain_rows:
        return monolith_override("_last_updated_partition_failure_result", _last_updated_partition_failure_result)(
            model,
            None,
            "streaming_output_required",
        )
    checkpoint_context = fetch_options.pagination_checkpoint
    if (
        not isinstance(checkpoint_context, PaginationCheckpointContext)
        or not checkpoint_context.dataset_id
        or not fetch_options.run_id
    ):
        return monolith_override("_last_updated_partition_failure_result", _last_updated_partition_failure_result)(
            model,
            None,
            "durable_checkpoint_context_required",
        )
    return None


async def _prepare_partition_state(
    source_record: dict[str, Any],
    resource_type: str,
    model: type,
    config: LastUpdatedPartitionConfig,
    fetch_options: LastUpdatedPartitionFetchOptions,
) -> LastUpdatedPartitionState | ResourceFetchResult:
    start_url = monolith_attr("_resource_start_url")(
        source_record,
        resource_type,
        page_count=config.page_count,
    )
    if not start_url:
        return monolith_override("_last_updated_partition_failure_result", _last_updated_partition_failure_result)(
            model,
            None,
            "resource_start_url_missing",
        )
    checkpoint_context = fetch_options.pagination_checkpoint
    assert isinstance(checkpoint_context, PaginationCheckpointContext)
    resume = await monolith_override("_load_partition_plan", _load_partition_plan)(
        checkpoint_context,
        resource_type,
        config,
    )
    state = LastUpdatedPartitionState(
        context=checkpoint_context,
        plan=resume.plan,
        census=resume.census,
        start_url=start_url,
        pages_fetched=resume.pages_processed,
        rows_fetched=resume.rows_processed,
        deadline_at=(
            monolith_override("_last_updated_partition_monotonic", _last_updated_partition_monotonic)()
            + fetch_options.deadline_seconds
            if fetch_options.deadline_seconds > 0
            else None
        ),
    )
    if resume.plan.status is PlanStatus.FAILED or resume.census.failure:
        return monolith_override("_partition_failure_from_state", _partition_failure_from_state)(
            model,
            state,
            resume.census.failure or "planner_failed",
        )
    return state


def _partition_failure_from_state(
    model: type,
    state: LastUpdatedPartitionState,
    error: str,
    *,
    bounded: bool = False,
    window_fetch_error: str | None = None,
) -> ResourceFetchResult:
    return monolith_override("_last_updated_partition_failure_result", _last_updated_partition_failure_result)(
        model,
        state.plan,
        error,
        pages_fetched=state.pages_fetched,
        rows_fetched=state.rows_fetched,
        bounded=bounded,
        terminal=bool(state.census.failure),
        fetch_diagnostic=monolith_override(
            "_last_updated_partition_completeness_diagnostic", _last_updated_partition_completeness_diagnostic
        )(
            state,
            window_fetch_error=window_fetch_error,
        ),
    )


async def _saved_partition_retry_result(
    model: type,
    resource_type: str,
    config: LastUpdatedPartitionConfig,
    state: LastUpdatedPartitionState,
    error: str,
    *,
    retry_not_before: str | None = None,
    deadline_reached: bool = False,
) -> ResourceFetchResult:
    await monolith_override("_save_last_updated_partition_plan", _save_last_updated_partition_plan)(
        state.context,
        resource_type,
        config,
        state.plan,
        census=state.census,
        pages_processed=state.pages_fetched,
        rows_processed=state.rows_fetched,
    )
    return monolith_override("_last_updated_partition_retry_result", _last_updated_partition_retry_result)(
        model,
        state,
        error,
        retry_not_before=retry_not_before,
        deadline_reached=deadline_reached,
    )


async def _saved_partition_terminal_result(
    model: type,
    resource_type: str,
    config: LastUpdatedPartitionConfig,
    state: LastUpdatedPartitionState,
    failure: str,
) -> ResourceFetchResult:
    if state.census.failure is None:
        state.census.failure = failure
    await monolith_override("_save_last_updated_partition_plan", _save_last_updated_partition_plan)(
        state.context,
        resource_type,
        config,
        state.plan,
        census=state.census,
        pages_processed=state.pages_fetched,
        rows_processed=state.rows_fetched,
    )
    return monolith_override("_partition_failure_from_state", _partition_failure_from_state)(
        model, state, state.census.failure
    )


def _last_updated_partition_count_url(
    state: LastUpdatedPartitionState,
    config: LastUpdatedPartitionConfig,
    window: TimeWindow,
) -> str:
    return monolith_override("_last_updated_partition_url", _last_updated_partition_url)(
        state.start_url,
        window,
        page_count=config.page_count,
        count_only=True,
    )


async def _observe_partition_census_value(
    source_record: dict[str, Any],
    resource_type: str,
    model: type,
    config: LastUpdatedPartitionConfig,
    state: LastUpdatedPartitionState,
    fetch_options: LastUpdatedPartitionFetchOptions,
    census_request: LastUpdatedCensusRequest,
) -> ResourceFetchResult | None:
    """Fetch and durably record one partition census observation."""
    if getattr(state.census, census_request.field_name) is not None:
        return None
    if (
        state.deadline_at is not None
        and monolith_override("_last_updated_partition_monotonic", _last_updated_partition_monotonic)()
        >= state.deadline_at
    ):
        return await monolith_override("_saved_partition_retry_result", _saved_partition_retry_result)(
            model,
            resource_type,
            config,
            state,
            "deadline_reached",
            deadline_reached=True,
        )
    count_fetch = await monolith_override("_fetch_last_updated_partition_count", _fetch_last_updated_partition_count)(
        source_record,
        census_request.request_url,
        timeout=fetch_options.timeout,
        deadline_at=state.deadline_at,
    )
    return await monolith_override("_record_partition_census_fetch", _record_partition_census_fetch)(
        resource_type,
        model,
        config,
        state,
        census_request,
        count_fetch,
    )


async def _record_partition_census_fetch(
    resource_type: str,
    model: type,
    config: LastUpdatedPartitionConfig,
    state: LastUpdatedPartitionState,
    census_request: LastUpdatedCensusRequest,
    count_fetch: LastUpdatedCountFetch,
) -> ResourceFetchResult | None:
    field_name = census_request.field_name
    if count_fetch.transient:
        return await monolith_override("_saved_partition_retry_result", _saved_partition_retry_result)(
            model,
            resource_type,
            config,
            state,
            f"census_{field_name}:{count_fetch.error or 'transient'}",
            retry_not_before=count_fetch.retry_not_before,
        )
    state.pages_fetched += count_fetch.pages_fetched
    observed_count = count_fetch.observation.count if count_fetch.observation is not None else None
    if observed_count is None:
        return await monolith_override("_saved_partition_terminal_result", _saved_partition_terminal_result)(
            model,
            resource_type,
            config,
            state,
            f"census_{field_name}_invalid:{count_fetch.error or 'count_unknown'}",
        )
    setattr(state.census, field_name, observed_count)
    if census_request.expected_count is not None and observed_count != census_request.expected_count:
        return await monolith_override("_saved_partition_terminal_result", _saved_partition_terminal_result)(
            model,
            resource_type,
            config,
            state,
            f"census_{field_name}_mismatch:{census_request.expected_count}!={observed_count}",
        )
    await monolith_override("_save_last_updated_partition_plan", _save_last_updated_partition_plan)(
        state.context,
        resource_type,
        config,
        state.plan,
        census=state.census,
        pages_processed=state.pages_fetched,
        rows_processed=state.rows_fetched,
    )
    return None


async def _seed_partition_root_count(
    resource_type: str,
    model: type,
    config: LastUpdatedPartitionConfig,
    state: LastUpdatedPartitionState,
) -> ResourceFetchResult | None:
    ranged_root_pre = state.census.ranged_root_pre
    assert ranged_root_pre is not None
    root_window = state.plan.windows["root"]
    if root_window.count is not None:
        if root_window.count == ranged_root_pre:
            return None
        return await monolith_override("_saved_partition_terminal_result", _saved_partition_terminal_result)(
            model,
            resource_type,
            config,
            state,
            "census_ranged_root_pre_checkpoint_mismatch",
        )
    state.plan.observe_count(
        root_window.window_id,
        CountObservation.exact(ranged_root_pre),
    )
    await monolith_override("_save_last_updated_partition_plan", _save_last_updated_partition_plan)(
        state.context,
        resource_type,
        config,
        state.plan,
        census=state.census,
        pages_processed=state.pages_fetched,
        rows_processed=state.rows_fetched,
    )
    return None


async def _observe_partition_pre_census(
    source_record: dict[str, Any],
    resource_type: str,
    model: type,
    config: LastUpdatedPartitionConfig,
    state: LastUpdatedPartitionState,
    fetch_options: LastUpdatedPartitionFetchOptions,
) -> ResourceFetchResult | None:
    """Establish immutable unfiltered and ranged counts before acquisition."""
    if census_handler := monolith_override("leaf_census", leaf_census).handler(config):
        return await census_handler.pre_census(
            monolith_module(), source_record, resource_type, model, config, state, fetch_options
        )
    root_window = state.plan.windows["root"]
    census_requests = (
        LastUpdatedCensusRequest(
            field_name="unfiltered_pre",
            request_url=monolith_override(
                "_last_updated_partition_unfiltered_count_url", _last_updated_partition_unfiltered_count_url
            )(state.start_url),
            expected_count=None,
        ),
        LastUpdatedCensusRequest(
            field_name="ranged_root_pre",
            request_url=monolith_override("_last_updated_partition_count_url", _last_updated_partition_count_url)(
                state,
                config,
                root_window,
            ),
            expected_count=state.census.unfiltered_pre,
        ),
    )
    for census_request in census_requests:
        if census_request.field_name == "ranged_root_pre":
            census_request = replace(
                census_request,
                expected_count=state.census.unfiltered_pre,
            )
        failure = await monolith_override("_observe_partition_census_value", _observe_partition_census_value)(
            source_record,
            resource_type,
            model,
            config,
            state,
            fetch_options,
            census_request,
        )
        if failure is not None:
            return failure
    return await monolith_override("_seed_partition_root_count", _seed_partition_root_count)(
        resource_type,
        model,
        config,
        state,
    )


async def _reconcile_partition_leaf_counts(
    resource_type: str,
    model: type,
    config: LastUpdatedPartitionConfig,
    state: LastUpdatedPartitionState,
) -> ResourceFetchResult | None:
    if census_handler := monolith_override("leaf_census", leaf_census).handler(config):
        return await census_handler.reconcile(monolith_module(), resource_type, model, config, state)
    leaf_count_sum = sum(window.count or 0 for window in state.plan.leaf_windows())
    if leaf_count_sum == state.census.ranged_root_pre:
        return None
    return await monolith_override("_saved_partition_terminal_result", _saved_partition_terminal_result)(
        model,
        resource_type,
        config,
        state,
        f"exact_leaf_count_sum_mismatch:{state.census.ranged_root_pre}!={leaf_count_sum}",
    )


async def _observe_next_partition_count(
    source_record: dict[str, Any],
    resource_type: str,
    model: type,
    config: LastUpdatedPartitionConfig,
    state: LastUpdatedPartitionState,
    fetch_options: LastUpdatedPartitionFetchOptions,
    *,
    fetched: tuple[TimeWindow, LastUpdatedCountFetch] | None = None,
) -> ResourceFetchResult | None:
    if fetched is None:
        window = state.plan.pending_count_windows()[0]
        count_fetch = await monolith_override(
            "_fetch_last_updated_partition_count", _fetch_last_updated_partition_count
        )(
            source_record,
            monolith_override("_last_updated_partition_count_url", _last_updated_partition_count_url)(
                state, config, window
            ),
            timeout=fetch_options.timeout,
            deadline_at=state.deadline_at,
        )
    else:
        window, count_fetch = fetched
    if count_fetch.transient:
        monolith_override("leaf_census", leaf_census).record_deferred_count(
            monolith_module(), config, state, window, count_fetch
        )
        return await monolith_override("_saved_partition_retry_result", _saved_partition_retry_result)(
            model,
            resource_type,
            config,
            state,
            count_fetch.error or "count_fetch_transient",
            retry_not_before=count_fetch.retry_not_before,
        )
    state.pages_fetched += count_fetch.pages_fetched
    if count_fetch.observation is None:
        raise RuntimeError("provider_directory_last_updated_partition_count_result_invalid")
    state.plan.observe_count(window.window_id, count_fetch.observation)
    await monolith_override("_save_last_updated_partition_plan", _save_last_updated_partition_plan)(
        state.context,
        resource_type,
        config,
        state.plan,
        census=state.census,
        pages_processed=state.pages_fetched,
        rows_processed=state.rows_fetched,
    )
    if state.plan.status is PlanStatus.FAILED:
        return monolith_override("_partition_failure_from_state", _partition_failure_from_state)(
            model, state, "count_failed"
        )
    return None


async def _observe_partition_counts(
    source_record: dict[str, Any],
    resource_type: str,
    model: type,
    config: LastUpdatedPartitionConfig,
    state: LastUpdatedPartitionState,
    fetch_options: LastUpdatedPartitionFetchOptions,
) -> ResourceFetchResult | None:
    return await monolith_override("time_partition", time_partition).observe_partition_counts(
        monolith_module(), source_record, resource_type, model, config, state, fetch_options
    )


async def _restore_pass_one_proof(
    state: LastUpdatedPartitionState,
    resource_type: str,
    window: TimeWindow,
) -> None:
    pass_one_fingerprints = await monolith_override(
        "_load_last_updated_partition_window_fingerprints", _load_last_updated_partition_window_fingerprints
    )(
        state.context,
        resource_type,
        window.window_id,
        1,
    )
    if len(pass_one_fingerprints) != window.count:
        raise RuntimeError("provider_directory_last_updated_partition_pass_one_missing")
    window.passes[1] = WindowPass(pass_one_fingerprints)


async def _partition_candidate_hashes(
    request: PartitionCandidateStageRequest,
) -> LastUpdatedPartitionStage | None:
    if (
        request.pass_number != 2
        or not request.window_fetch.complete
        or request.window_fetch.bounded
        or request.state.plan.failure is not None
    ):
        return None
    assert request.fetch_options.run_id is not None
    return await monolith_override("_stage_last_updated_partition_window", _stage_last_updated_partition_window)(
        request.state.context,
        request.source_record,
        request.resource_type,
        request.model,
        request.staged_resources,
        LastUpdatedPartitionStageOptions(
            run_id=request.fetch_options.run_id,
            fetch_url=request.request_url,
            occurrence_ids=request.occurrence_ids,
            source_fingerprints_by_id=(request.source_fingerprints_by_id),
        ),
    )


async def _persist_partition_pass(
    resource_type: str,
    config: LastUpdatedPartitionConfig,
    state: LastUpdatedPartitionState,
    window: TimeWindow,
    pass_number: int,
    candidate_stage: LastUpdatedPartitionStage | None,
    occurrence_source_fingerprints_by_id: dict[str, str] | None = None,
) -> None:
    from process.provider_directory_generic_source_policy import source_transaction

    async with source_transaction(monolith_override("db", db)):
        async with monolith_override("db", db).acquire() as connection:
            if state.plan.failure is None:
                if candidate_stage is not None:
                    await monolith_override(
                        "_upsert_dataset_resource_rows_on_connection", _upsert_dataset_resource_rows_on_connection
                    )(
                        connection,
                        candidate_stage.rows,
                        persist_content_proof=True,
                        resource_hash_contract=(candidate_stage.resource_hash_contract),
                        semantic_projection_as_of=(candidate_stage.semantic_projection_as_of),
                    )
                await monolith_override("_store_partition_pass_proof", _store_partition_pass_proof)(
                    state.context,
                    resource_type,
                    window,
                    pass_number,
                    (candidate_stage.candidate_hashes_by_id if candidate_stage is not None else None),
                    candidate_proof_records_by_id=(
                        candidate_stage.candidate_proof_records_by_id if candidate_stage is not None else None
                    ),
                    occurrence_source_fingerprints_by_id=(occurrence_source_fingerprints_by_id),
                    database_connection=connection,
                )
                window.passes = {completed_pass_number: WindowPass({}) for completed_pass_number in window.passes}
            await monolith_override("_save_last_updated_partition_plan", _save_last_updated_partition_plan)(
                state.context,
                resource_type,
                config,
                state.plan,
                census=state.census,
                pages_processed=state.pages_fetched,
                rows_processed=state.rows_fetched,
                database_connection=connection,
            )


def _record_partition_window(
    state: LastUpdatedPartitionState,
    window: TimeWindow,
    pass_number: int,
    window_fetch: LastUpdatedWindowFetch,
    proof_resources: tuple[dict[str, Any], ...],
) -> None:
    state.pages_fetched += window_fetch.pages_fetched
    state.rows_fetched += len(window_fetch.resources)
    state.plan.record_pass(
        window.window_id,
        pass_number,
        proof_resources,
        complete=window_fetch.complete,
        bounded=window_fetch.bounded,
    )


async def _fetch_partition_window_for_pass(
    source_record: dict[str, Any],
    resource_type: str,
    config: LastUpdatedPartitionConfig,
    state: LastUpdatedPartitionState,
    fetch_options: LastUpdatedPartitionFetchOptions,
    window: TimeWindow,
) -> tuple[str, LastUpdatedWindowFetch]:
    return await monolith_override("time_partition", time_partition).fetch_window_for_pass(
        monolith_module(), source_record, resource_type, config, state, fetch_options, window
    )


def _is_partition_window_fetch_retryable(
    window_fetch: LastUpdatedWindowFetch,
) -> bool:
    return bool(
        window_fetch.transient
        or window_fetch.deadline_reached
        or (not window_fetch.complete and not window_fetch.bounded and window_fetch.error == "pagination_loop_detected")
    )


async def _persist_completed_partition_fetch(
    request: PartitionCandidateStageRequest,
) -> None:
    """Record and atomically persist one complete partition pass."""

    monolith_override("_record_partition_window", _record_partition_window)(
        request.state, request.window, request.pass_number, request.window_fetch, request.proof_resources
    )
    if request.state.plan.failure and await monolith_override("highmark", highmark).split_duplicate_pass(
        monolith_module(), request
    ):
        return
    candidate_stage = await monolith_override("_partition_candidate_hashes", _partition_candidate_hashes)(request)
    await monolith_override("_persist_partition_pass", _persist_partition_pass)(
        request.resource_type,
        request.config,
        request.state,
        request.window,
        request.pass_number,
        candidate_stage,
        request.source_fingerprints_by_id,
    )


async def _partition_window_retry_result(
    model: type,
    resource_type: str,
    config: LastUpdatedPartitionConfig,
    state: LastUpdatedPartitionState,
    window_fetch: LastUpdatedWindowFetch,
) -> ResourceFetchResult:
    """Persist retry state without accepting an incomplete partition window."""
    return await monolith_override("_saved_partition_retry_result", _saved_partition_retry_result)(
        model,
        resource_type,
        config,
        state,
        window_fetch.error or "window_fetch_transient",
        retry_not_before=window_fetch.retry_not_before,
        deadline_reached=window_fetch.deadline_reached,
    )


def _partition_pass_failure(
    model: type,
    state: LastUpdatedPartitionState,
    window_fetch: LastUpdatedWindowFetch,
) -> ResourceFetchResult | None:
    """Return a terminal pass failure after its durable proof write."""

    if state.plan.status is not PlanStatus.FAILED:
        return None
    return monolith_override("_partition_failure_from_state", _partition_failure_from_state)(
        model,
        state,
        window_fetch.error or "window_proof_failed",
        bounded=window_fetch.bounded,
        window_fetch_error=window_fetch.error,
    )


async def _persist_fetched_partition_pass(
    source_record: dict[str, Any],
    resource_type: str,
    model: type,
    config: LastUpdatedPartitionConfig,
    state: LastUpdatedPartitionState,
    fetch_options: LastUpdatedPartitionFetchOptions,
    window_pass: tuple[TimeWindow, int],
    fetched_window: tuple[str, LastUpdatedWindowFetch],
) -> ResourceFetchResult | None:
    """Atomically persist a fetched pass without concurrent plan mutations."""
    window, pass_number = window_pass
    request_url, window_fetch = fetched_window
    if pass_number == 2:
        await monolith_override("_restore_pass_one_proof", _restore_pass_one_proof)(state, resource_type, window)
    if await monolith_override("time_partition", time_partition).split_timed_out_window(
        monolith_module(), source_record, resource_type, config, state, window, window_fetch
    ):
        return None
    if monolith_override("_is_partition_window_fetch_retryable", _is_partition_window_fetch_retryable)(window_fetch):
        return await monolith_override("_partition_window_retry_result", _partition_window_retry_result)(
            model,
            resource_type,
            config,
            state,
            window_fetch,
        )
    partition_bindings = monolith_override("_partition_resource_bindings", _partition_resource_bindings)(
        source_record,
        resource_type,
        state.plan,
        window,
        window_fetch.resources,
    )
    staged_resources, proof_resources, occurrence_ids, source_hashes_by_id = partition_bindings
    await monolith_override("_persist_completed_partition_fetch", _persist_completed_partition_fetch)(
        PartitionCandidateStageRequest(
            source_record=source_record,
            resource_type=resource_type,
            model=model,
            state=state,
            fetch_options=fetch_options,
            config=config,
            window=window,
            window_fetch=window_fetch,
            pass_number=pass_number,
            request_url=request_url,
            staged_resources=staged_resources,
            proof_resources=proof_resources,
            occurrence_ids=occurrence_ids,
            source_fingerprints_by_id=source_hashes_by_id,
        )
    )
    return monolith_override("_partition_pass_failure", _partition_pass_failure)(model, state, window_fetch)


async def _fetch_partition_plan_passes(
    source_record: dict[str, Any],
    resource_type: str,
    model: type,
    config: LastUpdatedPartitionConfig,
    state: LastUpdatedPartitionState,
    fetch_options: LastUpdatedPartitionFetchOptions,
) -> ResourceFetchResult | None:
    """Bound window downloads while retaining one durable checkpoint writer."""
    return await monolith_override("run_partition_passes", run_partition_passes)(
        state.plan,
        partial(
            monolith_override("_fetch_partition_window_for_pass", _fetch_partition_window_for_pass),
            source_record,
            resource_type,
            config,
            state,
            fetch_options,
        ),
        partial(
            monolith_override("_persist_fetched_partition_pass", _persist_fetched_partition_pass),
            source_record,
            resource_type,
            model,
            config,
            state,
            fetch_options,
        ),
        concurrency=fetch_options.window_concurrency,
        window_slots=monolith_override("partition_window_slots", partition_window_slots)(
            monolith_module(), source_record, state.start_url
        ),
    )


async def _observe_partition_post_census(
    source_record: dict[str, Any],
    resource_type: str,
    model: type,
    config: LastUpdatedPartitionConfig,
    state: LastUpdatedPartitionState,
    fetch_options: LastUpdatedPartitionFetchOptions,
) -> ResourceFetchResult | None:
    if census_handler := monolith_override("leaf_census", leaf_census).handler(config):
        return await census_handler.post_census(
            monolith_module(), source_record, resource_type, model, config, state, fetch_options
        )
    expected_count = state.census.ranged_root_pre
    assert expected_count is not None
    root_window = state.plan.windows["root"]
    census_requests = (
        LastUpdatedCensusRequest(
            field_name="ranged_root_post",
            request_url=monolith_override("_last_updated_partition_count_url", _last_updated_partition_count_url)(
                state,
                config,
                root_window,
            ),
            expected_count=expected_count,
        ),
        LastUpdatedCensusRequest(
            field_name="unfiltered_post",
            request_url=monolith_override(
                "_last_updated_partition_unfiltered_count_url", _last_updated_partition_unfiltered_count_url
            )(state.start_url),
            expected_count=expected_count,
        ),
    )
    for census_request in census_requests:
        failure = await monolith_override("_observe_partition_census_value", _observe_partition_census_value)(
            source_record,
            resource_type,
            model,
            config,
            state,
            fetch_options,
            census_request,
        )
        if failure is not None:
            return failure
    return None


async def _verified_partition_proof_counts(
    source_record: dict[str, Any],
    resource_type: str,
    model: type,
    config: LastUpdatedPartitionConfig,
    state: LastUpdatedPartitionState,
) -> LastUpdatedPartitionProofCounts | ResourceFetchResult:
    resource_hash_contract, _semantic_projection_as_of = monolith_override(
        "_last_updated_partition_hash_identity", _last_updated_partition_hash_identity
    )(source_record)
    try:
        proof_counts = await monolith_override(
            "_assert_last_updated_partition_candidate_proof", _assert_last_updated_partition_candidate_proof
        )(
            state.context,
            resource_type,
            state.plan,
            resource_hash_contract,
        )
    except RuntimeError as exc:
        return await monolith_override("_saved_partition_terminal_result", _saved_partition_terminal_result)(
            model,
            resource_type,
            config,
            state,
            str(exc),
        )
    expected_count = monolith_override("capped_partition", capped_partition).expected_count(state.census)
    observed_counts = [
        proof_counts.leaf_count_sum,
        proof_counts.pass1_unique,
        proof_counts.pass2_unique,
    ]
    if not (
        resource_type == "Organization"
        and resource_hash_contract
        == monolith_override("SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT", SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT)
    ):
        observed_counts.append(proof_counts.staged_candidate_count)
    if expected_count is not None and all(observed_count == expected_count for observed_count in observed_counts):
        return proof_counts
    return await monolith_override("_saved_partition_terminal_result", _saved_partition_terminal_result)(
        model,
        resource_type,
        config,
        state,
        "provider_directory_last_updated_partition_completeness_proof_mismatch",
    )


async def _completed_partition_fetch_result(
    source_record: dict[str, Any],
    resource_type: str,
    model: type,
    state: LastUpdatedPartitionState,
    fetch_options: LastUpdatedPartitionFetchOptions,
    proof_counts: LastUpdatedPartitionProofCounts,
) -> ResourceFetchResult:
    row_batch_handler = fetch_options.row_batch_handler
    run_id = fetch_options.run_id
    assert row_batch_handler is not None and run_id is not None
    from process.provider_directory_generic_source_policy import is_source_storage_required

    if is_source_storage_required() or (fetch_options.deferred_materialization and resource_type == "PractitionerRole"):
        # Acquired Source is already persisted; compatibility output uses completed private stages.
        rows_written = proof_counts.staged_candidate_count
    else:
        _streamed_count, rows_written = await monolith_override(
            "_stream_last_updated_partition_staged_rows", _stream_last_updated_partition_staged_rows
        )(
            state.context,
            source_record,
            resource_type,
            model,
            state.plan,
            run_id=run_id,
            row_batch_handler=row_batch_handler,
            row_batch_size=fetch_options.row_batch_size,
        )
    return ResourceFetchResult(
        model=model,
        rows=[],
        rows_fetched=proof_counts.leaf_count_sum,
        rows_written=rows_written,
        pages_fetched=state.pages_fetched,
        complete=True,
        row_limit_reached=False,
        page_limit_reached=False,
        hard_page_limit_reached=False,
        next_url_remaining=False,
        fetch_mode=monolith_attr("LAST_UPDATED_PARTITION_FETCH_MODE"),
        fetch_diagnostic=monolith_override(
            "_last_updated_partition_completeness_diagnostic", _last_updated_partition_completeness_diagnostic
        )(
            state,
            proof_counts,
            verified=True,
        ),
    )


async def _finish_partition_fetch(
    source_record: dict[str, Any],
    resource_type: str,
    model: type,
    config: LastUpdatedPartitionConfig,
    state: LastUpdatedPartitionState,
    fetch_options: LastUpdatedPartitionFetchOptions,
) -> ResourceFetchResult:
    """Verify durable rows and post-census before releasing staged output."""
    if state.plan.status is not PlanStatus.SUCCEEDED:
        return monolith_override("_partition_failure_from_state", _partition_failure_from_state)(
            model, state, "proof_incomplete"
        )
    proof_counts = await monolith_override("_verified_partition_proof_counts", _verified_partition_proof_counts)(
        source_record,
        resource_type,
        model,
        config,
        state,
    )
    if isinstance(proof_counts, ResourceFetchResult):
        return proof_counts
    census_failure = await monolith_override("_observe_partition_post_census", _observe_partition_post_census)(
        source_record,
        resource_type,
        model,
        config,
        state,
        fetch_options,
    )
    if census_failure is not None:
        return census_failure
    return await monolith_override("_completed_partition_fetch_result", _completed_partition_fetch_result)(
        source_record,
        resource_type,
        model,
        state,
        fetch_options,
        proof_counts,
    )


async def _fetch_last_updated_partition_resource_rows(
    source_record: dict[str, Any],
    resource_type: str,
    model: type,
    config: LastUpdatedPartitionConfig,
    fetch_options: LastUpdatedPartitionFetchOptions,
) -> ResourceFetchResult:
    return await monolith_override("time_partition", time_partition).fetch_partition_resource_rows(
        monolith_module(), source_record, resource_type, model, config, fetch_options
    )

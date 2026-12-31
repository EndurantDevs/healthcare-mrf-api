# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Last-updated partition plan persistence, count queries, and window HTTP fetching."""

from __future__ import annotations

import datetime
import json
import time
from collections.abc import Mapping
from typing import Any

from db.models import db
from process import provider_directory_capped_partition as capped_partition
from process import provider_directory_fhir_response as fhir_response
from process import provider_directory_highmark as highmark
from process import provider_directory_leaf_census as leaf_census
from process import provider_directory_source_selection as source_selection
from process import provider_directory_time_partition as time_partition
from process.importers.provider_directory.acquisition.http_fetch import (
    _fetch_cooldown_checkpoint_page,
    _is_transient_source_fetch_failure,
    _molina_quota_retry_not_before,
    _terminal_source_fetch_diagnostic,
    _transient_source_retry_not_before,
)
from process.importers.provider_directory.acquisition.pagination_links import _bundle_entries
from process.importers.provider_directory.acquisition.partition_fetch import _pagination_url_identity
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.pagination import (
    LAST_UPDATED_PARTITION_STRATEGY_VERSION as LAST_UPDATED_PARTITION_STRATEGY_VERSION,
)
from process.importers.provider_directory.pagination import (
    LastUpdatedCompletenessCensus as LastUpdatedCompletenessCensus,
)
from process.importers.provider_directory.pagination import LastUpdatedCountFetch as LastUpdatedCountFetch
from process.importers.provider_directory.pagination import LastUpdatedPartitionConfig as LastUpdatedPartitionConfig
from process.importers.provider_directory.pagination import (
    LastUpdatedPartitionInitialization as LastUpdatedPartitionInitialization,
)
from process.importers.provider_directory.pagination import LastUpdatedPartitionResume as LastUpdatedPartitionResume
from process.importers.provider_directory.pagination import LastUpdatedWindowFetch as LastUpdatedWindowFetch
from process.importers.provider_directory.publication import _coerce_rowcount as _coerce_rowcount
from process.importers.provider_directory.publication import _identity_hash as _identity_hash
from process.provider_directory_fetch_types import PaginationCheckpointContext
from process.provider_directory_generic_source_policy import source_copy_executor
from process.provider_directory_source_checkpoint_control import (
    require_checkpoint_executor,
    source_checkpoint_transaction,
)
from process.provider_directory_time_partition import (
    CountObservation,
    LastUpdatedWindowPage,
    PartitionPlan,
    PartitionPlanError,
    PlanStatus,
    TimeWindow,
    WindowPass,
)

__all__ = (
    "_fetch_last_updated_partition_count",
    "_fetch_last_updated_partition_window",
    "_fetch_last_updated_window_page",
    "_format_last_updated_partition_instant",
    "_incomplete_last_updated_window_fetch",
    "_initialize_partition_plan",
    "_is_fhir_searchset_bundle",
    "_is_last_updated_partition_census_complete",
    "_last_updated_count_bundle_shape_error",
    "_last_updated_partition_checkpoint_payload",
    "_last_updated_partition_checkpoint_resource_type",
    "_last_updated_partition_fingerprint_resource_type",
    "_last_updated_partition_initialization",
    "_last_updated_partition_monotonic",
    "_last_updated_partition_plan_from_checkpoint",
    "_last_updated_partition_resource_window_error",
    "_last_updated_partition_resume_from_checkpoint",
    "_last_updated_partition_retry_not_before",
    "_last_updated_partition_start_hash",
    "_last_updated_partition_unfiltered_count_url",
    "_last_updated_partition_url",
    "_last_updated_window_hard_page_limit",
    "_last_updated_window_page_failure",
    "_last_updated_window_page_failure_result",
    "_last_updated_window_stop_result",
    "_load_partition_plan",
    "_new_last_updated_partition_plan",
    "_partition_census_from_control",
    "_partition_checkpoint_control",
    "_partition_checkpoint_windows",
    "_partition_plan_from_control",
    "_restore_partition_pass_markers",
    "_resume_partition_plan",
    "_save_last_updated_partition_plan",
    "_update_last_updated_partition_checkpoint",
    "_validate_last_updated_partition_count_payload",
    "_validated_last_updated_page_resources",
)


def _last_updated_partition_checkpoint_resource_type(resource_type: str) -> str:
    return f"{resource_type}:{monolith_attr('LAST_UPDATED_PARTITION_CHECKPOINT_SUFFIX')}"


def _last_updated_partition_checkpoint_payload(
    config: LastUpdatedPartitionConfig,
    plan: PartitionPlan,
    census: LastUpdatedCompletenessCensus | None = None,
) -> str:
    return monolith_override("capped_partition", capped_partition).checkpoint_payload(
        monolith_module(), config, plan, census
    )


def _partition_checkpoint_control(
    checkpoint_payload: str | None,
    config: LastUpdatedPartitionConfig,
) -> dict[str, Any]:
    checkpoint_dict = json.loads(checkpoint_payload or "")
    if not isinstance(checkpoint_dict, dict):
        raise ValueError("checkpoint identity mismatch")
    control_dict = checkpoint_dict.get("control")
    if (
        checkpoint_dict.get("version") != 2
        or checkpoint_dict.get("strategy_version")
        != monolith_override("LAST_UPDATED_PARTITION_STRATEGY_VERSION", LAST_UPDATED_PARTITION_STRATEGY_VERSION)
        or checkpoint_dict.get("config") != config.identity()
        or not isinstance(control_dict, dict)
    ):
        raise ValueError("checkpoint identity mismatch")
    return control_dict


def _partition_census_from_control(
    control_dict: dict[str, Any],
    versioned_search_limit: int | None = None,
    census_mode: str | None = None,
    plan: PartitionPlan | None = None,
) -> LastUpdatedCompletenessCensus:
    if census_mode == monolith_override("leaf_census", leaf_census).CONTRACT:
        return monolith_override("leaf_census", leaf_census).restore(
            monolith_module(), control_dict.get("census"), plan
        )
    if plan is not None and any(window.split_reason == "planned" for window in plan.windows.values()):
        raise ValueError("checkpoint planned split requires leaf census contract")
    return monolith_override("capped_partition", capped_partition).restore_census(
        monolith_module(), control_dict, versioned_search_limit
    )


def _partition_checkpoint_windows(
    control_dict: dict[str, Any],
) -> tuple[list[dict[str, Any]], dict[str, tuple[int, ...]]]:
    control_windows = control_dict.get("windows")
    if not isinstance(control_windows, list):
        raise ValueError("checkpoint windows missing")
    planner_windows: list[dict[str, Any]] = []
    completed_passes_by_window: dict[str, tuple[int, ...]] = {}
    for control_window in control_windows:
        if not isinstance(control_window, dict):
            raise ValueError("checkpoint window invalid")
        window_id = control_window.get("window_id")
        completed_passes = control_window.get("completed_passes")
        if (
            not isinstance(window_id, str)
            or not isinstance(completed_passes, list)
            or any(isinstance(pass_number, bool) or pass_number not in (1, 2) for pass_number in completed_passes)
            or completed_passes not in ([], [1], [1, 2])
        ):
            raise ValueError("checkpoint pass markers invalid")
        completed_passes_by_window[window_id] = tuple(completed_passes)
        planner_windows.append(
            {
                **{key: field_value for key, field_value in control_window.items() if key != "completed_passes"},
                "passes": {},
            }
        )
    return planner_windows, completed_passes_by_window


def _partition_plan_from_control(
    control_dict: dict[str, Any],
    planner_windows: list[dict[str, Any]],
    config: LastUpdatedPartitionConfig,
) -> PartitionPlan:
    config_identity = config.identity()
    return PartitionPlan.from_dict(
        {
            "version": 2,
            "config": {
                "ceiling": config.ceiling,
                "minimum_width_microseconds": config_identity["minimum_width_microseconds"],
                "boundary_precision_microseconds": config_identity["boundary_precision_microseconds"],
                "volatile_metadata_paths": list(config.volatile_metadata_paths),
            },
            "windows": planner_windows,
            "failure": control_dict.get("failure"),
        }
    )


def _restore_partition_pass_markers(
    plan: PartitionPlan,
    completed_passes_by_window: dict[str, tuple[int, ...]],
) -> PartitionPlan:
    if len(completed_passes_by_window) != len(plan.windows):
        raise ValueError("checkpoint repeats a window ID")
    for window_id, completed_passes in completed_passes_by_window.items():
        window = plan.windows[window_id]
        if completed_passes and window.count is None:
            raise ValueError("checkpoint completed an uncounted window")
        window.passes = {pass_number: WindowPass({}) for pass_number in completed_passes}
    return plan


def _last_updated_partition_plan_from_checkpoint(
    checkpoint_payload: str | None,
    config: LastUpdatedPartitionConfig,
) -> PartitionPlan:
    return monolith_override(
        "_last_updated_partition_resume_from_checkpoint", _last_updated_partition_resume_from_checkpoint
    )(
        checkpoint_payload,
        config,
    ).plan


def _last_updated_partition_resume_from_checkpoint(
    checkpoint_payload: str | None,
    config: LastUpdatedPartitionConfig,
) -> LastUpdatedPartitionResume:
    try:
        control_dict = monolith_override("_partition_checkpoint_control", _partition_checkpoint_control)(
            checkpoint_payload, config
        )
        planner_windows, completed_passes_by_window = monolith_override(
            "_partition_checkpoint_windows", _partition_checkpoint_windows
        )(control_dict)
        restored_plan = monolith_override("_partition_plan_from_control", _partition_plan_from_control)(
            control_dict,
            planner_windows,
            config,
        )
        return LastUpdatedPartitionResume(
            plan=monolith_override("_restore_partition_pass_markers", _restore_partition_pass_markers)(
                restored_plan,
                completed_passes_by_window,
            ),
            census=monolith_override("_partition_census_from_control", _partition_census_from_control)(
                control_dict, config.versioned_search_limit, config.census_mode, restored_plan
            ),
        )
    except (json.JSONDecodeError, TypeError, ValueError, PartitionPlanError) as exc:
        raise RuntimeError("provider_directory_last_updated_partition_checkpoint_invalid") from exc


def _is_last_updated_partition_census_complete(
    census: LastUpdatedCompletenessCensus,
) -> bool:
    if census.leaf_sum is not None:
        return monolith_override("leaf_census", leaf_census).validate(census)
    if census.capped is not None:
        return census.failure is None and monolith_override("capped_partition", capped_partition).complete(
            census.capped
        )
    return (
        census.failure is None
        and census.unfiltered_pre is not None
        and census.ranged_root_pre is not None
        and census.ranged_root_post is not None
        and census.unfiltered_post is not None
    )


def _last_updated_partition_start_hash(
    resource_type: str,
    config: LastUpdatedPartitionConfig,
) -> str:
    return monolith_override("_identity_hash", _identity_hash)(
        {
            "resource_type": resource_type,
            "config": config.identity(),
        }
    )


def _new_last_updated_partition_plan(
    config: LastUpdatedPartitionConfig,
    *,
    canonical_api_base: str | None = None,
) -> PartitionPlan:
    return monolith_override("time_partition", time_partition).new_partition_plan(
        config, canonical_api_base=canonical_api_base
    )


def _last_updated_partition_initialization(
    resource_type: str,
    config: LastUpdatedPartitionConfig,
    canonical_api_base: str | None = None,
) -> LastUpdatedPartitionInitialization:
    plan = monolith_override("_new_last_updated_partition_plan", _new_last_updated_partition_plan)(
        config, canonical_api_base=canonical_api_base
    )
    return LastUpdatedPartitionInitialization(
        resource_type=resource_type,
        checkpoint_resource_type=(
            monolith_override(
                "_last_updated_partition_checkpoint_resource_type", _last_updated_partition_checkpoint_resource_type
            )(resource_type)
        ),
        start_url_hash=monolith_override("_last_updated_partition_start_hash", _last_updated_partition_start_hash)(
            resource_type,
            config,
        ),
        checkpoint_payload=monolith_override(
            "_last_updated_partition_checkpoint_payload", _last_updated_partition_checkpoint_payload
        )(
            config,
            plan,
        ),
    )


async def _resume_partition_plan(
    context: PaginationCheckpointContext,
    resource_type: str,
    config: LastUpdatedPartitionConfig,
    checkpoint: dict[str, Any],
    start_hash: str,
) -> LastUpdatedPartitionResume:
    from process.provider_directory_partition_successor import resume_partition_plan

    return await resume_partition_plan(monolith_module(), context, resource_type, config, checkpoint, start_hash)


async def _initialize_partition_plan(
    context: PaginationCheckpointContext,
    resource_type: str,
    config: LastUpdatedPartitionConfig,
    start_hash: str,
) -> LastUpdatedPartitionResume:
    if context.retry_of_run_id and not context.lineage_verified:
        raise RuntimeError("provider_directory_last_updated_partition_checkpoint_retry_unverified")
    plan = monolith_override("_new_last_updated_partition_plan", _new_last_updated_partition_plan)(
        config, canonical_api_base=context.canonical_api_base
    )
    checkpoint_payload = monolith_override(
        "_last_updated_partition_checkpoint_payload", _last_updated_partition_checkpoint_payload
    )(config, plan)
    await monolith_attr("_clear_checkpoint_dataset_resource_type")(
        context,
        resource_type,
    )
    for pass_number in (1, 2):
        await monolith_attr("_clear_checkpoint_dataset_resource_type")(
            context,
            monolith_override(
                "_last_updated_partition_fingerprint_resource_type", _last_updated_partition_fingerprint_resource_type
            )(
                resource_type,
                pass_number,
            ),
        )
    await monolith_attr("_reset_pagination_checkpoint")(
        context,
        monolith_override(
            "_last_updated_partition_checkpoint_resource_type", _last_updated_partition_checkpoint_resource_type
        )(resource_type),
        checkpoint_payload,
        start_hash,
    )
    return LastUpdatedPartitionResume(plan=plan)


async def _load_partition_plan(
    context: PaginationCheckpointContext,
    resource_type: str,
    config: LastUpdatedPartitionConfig,
) -> LastUpdatedPartitionResume:
    start_hash = monolith_override("_last_updated_partition_start_hash", _last_updated_partition_start_hash)(
        resource_type, config
    )
    checkpoint = await monolith_attr("_fetch_pagination_checkpoint")(
        context,
        monolith_override(
            "_last_updated_partition_checkpoint_resource_type", _last_updated_partition_checkpoint_resource_type
        )(resource_type),
    )
    if checkpoint:
        return await monolith_override("_resume_partition_plan", _resume_partition_plan)(
            context,
            resource_type,
            config,
            checkpoint,
            start_hash,
        )
    if context.dataset_id and context.lineage_verified:
        raise RuntimeError("provider_directory_last_updated_partition_checkpoint_missing")
    return await monolith_override("_initialize_partition_plan", _initialize_partition_plan)(
        context,
        resource_type,
        config,
        start_hash,
    )


async def _update_last_updated_partition_checkpoint(
    database_executor: Any,
    checkpoint_by_field: dict[str, Any],
) -> Any:
    await monolith_override("require_checkpoint_executor", require_checkpoint_executor)(database_executor)
    database_executor = monolith_override("source_copy_executor", source_copy_executor)(database_executor)
    return await database_executor.status(
        f"""
        UPDATE {monolith_attr("_pagination_checkpoint_table_ref")()}
           SET next_url = :checkpoint_payload,
               state = :state,
               pages_processed = :pages_processed,
               rows_processed = :rows_processed,
               recent_cursor_hashes = '[]'::jsonb,
               updated_at = now(),
               completed_at = CASE WHEN :is_complete THEN now() ELSE NULL END
         WHERE canonical_api_base = :canonical_api_base
           AND resource_type = :resource_type
           AND source_scope_hash = :source_scope_hash
           AND acquisition_root_run_id = :acquisition_root_run_id
           AND owner_run_id = :owner_run_id
           AND dataset_id IS NOT DISTINCT FROM :dataset_id
           AND source_ids::jsonb = CAST(:source_ids AS jsonb);
        """,
        **checkpoint_by_field,
    )


async def _save_last_updated_partition_plan(
    context: PaginationCheckpointContext,
    resource_type: str,
    config: LastUpdatedPartitionConfig,
    plan: PartitionPlan,
    *,
    census: LastUpdatedCompletenessCensus,
    pages_processed: int,
    rows_processed: int,
    database_connection: Any | None = None,
) -> None:
    """Save planner and census state under the acquired checkpoint owner."""
    async with monolith_override("source_checkpoint_transaction", source_checkpoint_transaction)(
        monolith_override("db", db),
        schema=monolith_attr("_schema")(),
        dataset_ids=(context.dataset_id,),
        root_run_ids=(context.acquisition_root_run_id,),
    ):
        is_complete = monolith_override(
            "_is_last_updated_partition_census_complete", _is_last_updated_partition_census_complete
        )(census) and (plan.status is PlanStatus.SUCCEEDED)
        checkpoint_by_field = {
            "checkpoint_payload": monolith_override(
                "_last_updated_partition_checkpoint_payload", _last_updated_partition_checkpoint_payload
            )(
                config,
                plan,
                census,
            ),
            "state": (
                monolith_attr("PAGINATION_CHECKPOINT_COMPLETE")
                if is_complete
                else monolith_attr("PAGINATION_CHECKPOINT_ACTIVE")
            ),
            "pages_processed": pages_processed,
            "rows_processed": rows_processed,
            "is_complete": is_complete,
            "canonical_api_base": context.canonical_api_base,
            "resource_type": monolith_override(
                "_last_updated_partition_checkpoint_resource_type", _last_updated_partition_checkpoint_resource_type
            )(resource_type),
            "source_scope_hash": context.source_scope_hash,
            "acquisition_root_run_id": context.acquisition_root_run_id,
            "owner_run_id": context.owner_run_id,
            "dataset_id": context.dataset_id,
            "source_ids": json.dumps(context.source_ids),
        }
        updated = await monolith_override(
            "_update_last_updated_partition_checkpoint", _update_last_updated_partition_checkpoint
        )(
            database_connection or monolith_override("db", db),
            checkpoint_by_field,
        )
        if monolith_override("_coerce_rowcount", _coerce_rowcount)(updated) <= 0:
            raise RuntimeError("provider_directory_last_updated_partition_checkpoint_ownership_lost")


def _format_last_updated_partition_instant(value: datetime.datetime) -> str:
    return (
        value.astimezone(monolith_override("datetime", datetime).UTC)
        .isoformat(timespec="microseconds")
        .replace("+00:00", "Z")
    )


def _last_updated_partition_monotonic() -> float:
    return monolith_override("time", time).monotonic()


def _last_updated_partition_url(start_url: str, window: TimeWindow, *, page_count: int, count_only: bool) -> str:
    """Keep shared URL construction compatible with retained checkpoints."""
    return monolith_override("time_partition", time_partition).last_updated_partition_url(
        monolith_module(), start_url, window, page_count=page_count, count_only=count_only
    )


def _last_updated_partition_unfiltered_count_url(start_url: str) -> str:
    """Build the full-collection count request before recording its identity."""
    return monolith_override("time_partition", time_partition).last_updated_partition_unfiltered_count_url(
        monolith_module(), start_url
    )


def _is_fhir_searchset_bundle(payload: Any) -> bool:
    return isinstance(payload, dict) and payload.get("resourceType") == "Bundle" and payload.get("type") == "searchset"


def _last_updated_partition_retry_not_before(
    source_record: dict[str, Any],
    request_url: str,
    status_code: int | None,
    response_payload: dict[str, Any] | None,
    fetch_error: str | None,
    *,
    max_delay_seconds: float | None = 600.0,
    fallback_seconds: float | None = None,
) -> str | None:
    effective_fallback = (
        monolith_attr("SOURCE_TRANSIENT_RETRY_FALLBACK_SECONDS") if fallback_seconds is None else fallback_seconds
    )
    diagnostic = (
        monolith_override("_terminal_source_fetch_diagnostic", _terminal_source_fetch_diagnostic)(
            source_record,
            request_url,
        )
        or {}
    )
    retry_at = monolith_override("_molina_quota_retry_not_before", _molina_quota_retry_not_before)(
        source_record,
        status_code,
        response_payload,
    ) or monolith_override("_transient_source_retry_not_before", _transient_source_retry_not_before)(
        status_code,
        response_payload,
        fetch_error,
        retry_count=int(diagnostic.get("retry_count") or 0),
        max_delay_seconds=max_delay_seconds,
        fallback_seconds=effective_fallback,
    )
    return monolith_override("fhir_response", fhir_response).retained_census_retry_boundary(
        monolith_module(), source_record, retry_at
    )


async def _fetch_last_updated_partition_count(
    source_record: dict[str, Any],
    request_url: str,
    *,
    timeout: int,
    deadline_at: float | None = None,
) -> LastUpdatedCountFetch:
    return await monolith_override("fhir_response", fhir_response).fetch_last_updated_partition_count(
        monolith_module(), source_record, request_url, timeout=timeout, deadline_at=deadline_at
    )


def _validate_last_updated_partition_count_payload(
    response_payload: dict[str, Any] | None,
) -> LastUpdatedCountFetch:
    if not monolith_override("_is_fhir_searchset_bundle", _is_fhir_searchset_bundle)(response_payload):
        return LastUpdatedCountFetch(
            CountObservation.unknown("count response was not a FHIR searchset Bundle"),
            error="non_searchset_count_bundle",
        )
    assert response_payload is not None
    count_shape_error = monolith_override(
        "_last_updated_count_bundle_shape_error", _last_updated_count_bundle_shape_error
    )(response_payload)
    if count_shape_error is not None:
        error_code, error_message = count_shape_error
        return LastUpdatedCountFetch(
            CountObservation.unknown(error_message),
            error=error_code,
        )
    total = response_payload.get("total")
    if isinstance(total, bool) or not isinstance(total, int) or total < 0:
        return LastUpdatedCountFetch(
            CountObservation.unknown("Bundle.total was not an exact non-negative integer"),
            error="count_total_not_exact",
        )
    return LastUpdatedCountFetch(CountObservation.exact(total))


def _last_updated_count_bundle_shape_error(
    response_payload: dict[str, Any],
) -> tuple[str, str] | None:
    """Reject servers that paginate or populate a summary-count Bundle."""
    if response_payload.get("entry"):
        return (
            "count_bundle_contains_entries",
            "count response contained resource entries",
        )
    if any(isinstance(link, dict) and link.get("relation") == "next" for link in response_payload.get("link") or []):
        return (
            "count_bundle_has_next_link",
            "count response contained a next-page link",
        )
    return None


def _last_updated_partition_resource_window_error(
    resource: dict[str, Any],
    window: TimeWindow,
) -> str | None:
    metadata = resource.get("meta")
    if not isinstance(metadata, dict):
        return "resource_meta_missing"
    last_updated_text = metadata.get("lastUpdated")
    if not isinstance(last_updated_text, str):
        return "resource_last_updated_invalid"
    try:
        last_updated = monolith_override("datetime", datetime).datetime.fromisoformat(
            last_updated_text.replace("Z", "+00:00")
        )
        if last_updated.utcoffset() is None:
            return "resource_last_updated_invalid"
        last_updated = last_updated.astimezone(monolith_override("datetime", datetime).UTC)
    except ValueError, OverflowError:
        return "resource_last_updated_invalid"
    if last_updated < window.start or last_updated >= window.end:
        return "resource_last_updated_outside_window"
    return None


def _last_updated_window_page_failure(
    source_record: dict[str, Any],
    request_url: str,
    status_code: int | None,
    response_payload: dict[str, Any] | None,
    fetch_error: str | None,
) -> LastUpdatedWindowPage:
    is_transient = monolith_override("_is_transient_source_fetch_failure", _is_transient_source_fetch_failure)(
        status_code, fetch_error
    )
    retry_not_before = (
        monolith_override("_last_updated_partition_retry_not_before", _last_updated_partition_retry_not_before)(
            source_record,
            request_url,
            status_code,
            response_payload,
            fetch_error,
            max_delay_seconds=monolith_override("source_selection", source_selection).retry_after_limit(
                monolith_module(), source_record
            ),
            fallback_seconds=monolith_override("highmark", highmark).retry_fallback_seconds(
                fetch_error, monolith_attr("SOURCE_TRANSIENT_RETRY_FALLBACK_SECONDS")
            ),
        )
        if is_transient
        else None
    )
    return LastUpdatedWindowPage(
        resources=(),
        next_url=None,
        error=fetch_error or f"http_{status_code}",
        transient=is_transient,
        retry_not_before=retry_not_before,
    )


def _validated_last_updated_page_resources(
    response_payload: dict[str, Any],
    resource_type: str,
    window: TimeWindow,
) -> tuple[tuple[dict[str, Any], ...], str | None]:
    page_resources: list[dict[str, Any]] = []
    for resource_entry in monolith_override("_bundle_entries", _bundle_entries)(response_payload):
        fhir_resource = resource_entry.get("resource")
        if not isinstance(fhir_resource, dict) or fhir_resource.get("resourceType") != resource_type:
            return tuple(page_resources), "unexpected_resource_type"
        window_error = monolith_override(
            "_last_updated_partition_resource_window_error", _last_updated_partition_resource_window_error
        )(
            fhir_resource,
            window,
        )
        if window_error:
            return tuple(page_resources), window_error
        page_resources.append(fhir_resource)
    return tuple(page_resources), None


async def _fetch_last_updated_window_page(
    source_record: dict[str, Any],
    resource_type: str,
    request_url: str,
    window: TimeWindow,
    *,
    timeout: int,
    deadline_at: float | None = None,
) -> LastUpdatedWindowPage:
    fetch_result, _deadline_blocked = await monolith_override(
        "_fetch_cooldown_checkpoint_page", _fetch_cooldown_checkpoint_page
    )(
        source_record,
        request_url,
        (None, None, "TimeoutError: resource deadline reached before partition page", 0),
        timeout=timeout,
        deadline_at=deadline_at,
    )
    status_code, response_payload, fetch_error, _elapsed = fetch_result
    if status_code != 200 or fetch_error:
        return monolith_override("_last_updated_window_page_failure", _last_updated_window_page_failure)(
            source_record,
            request_url,
            status_code,
            response_payload,
            fetch_error,
        )
    return monolith_override("time_partition", time_partition).validate_window_page(
        monolith_module(), source_record, resource_type, request_url, window, response_payload
    )


def _incomplete_last_updated_window_fetch(
    resources: list[dict[str, Any]],
    pages_fetched: int,
    error: str,
    *,
    bounded: bool = False,
    transient: bool = False,
    retry_not_before: str | None = None,
    deadline_reached: bool = False,
) -> LastUpdatedWindowFetch:
    return LastUpdatedWindowFetch(
        resources=tuple(resources),
        pages_fetched=pages_fetched,
        complete=False,
        bounded=bounded,
        error=error,
        transient=transient,
        retry_not_before=retry_not_before,
        deadline_reached=deadline_reached,
    )


def _last_updated_window_stop_result(
    resources: list[dict[str, Any]],
    pages_fetched: int,
    hard_page_limit: int,
    current_url: str,
    seen_urls: set[str],
    deadline_at: float | None,
) -> LastUpdatedWindowFetch | None:
    if (
        deadline_at is not None
        and monolith_override("_last_updated_partition_monotonic", _last_updated_partition_monotonic)() >= deadline_at
    ):
        return monolith_override("_incomplete_last_updated_window_fetch", _incomplete_last_updated_window_fetch)(
            resources,
            pages_fetched,
            "deadline_reached",
            bounded=True,
            deadline_reached=True,
        )
    if pages_fetched >= hard_page_limit:
        return monolith_override("_incomplete_last_updated_window_fetch", _incomplete_last_updated_window_fetch)(
            resources,
            pages_fetched,
            "window_page_limit_reached",
            bounded=True,
        )
    request_identity = monolith_override("_pagination_url_identity", _pagination_url_identity)(current_url)
    if request_identity in seen_urls:
        return monolith_override("_incomplete_last_updated_window_fetch", _incomplete_last_updated_window_fetch)(
            resources,
            pages_fetched,
            "pagination_loop_detected",
        )
    seen_urls.add(request_identity)
    return None


def _last_updated_window_page_failure_result(
    resources: list[dict[str, Any]],
    pages_fetched: int,
    page: LastUpdatedWindowPage,
    expected_count: int,
) -> LastUpdatedWindowFetch | None:
    if len(resources) + len(page.resources) > expected_count:
        return monolith_override("_incomplete_last_updated_window_fetch", _incomplete_last_updated_window_fetch)(
            resources,
            pages_fetched,
            "window_resource_ceiling_reached",
            bounded=True,
        )
    resources.extend(page.resources)
    if not page.error:
        return None
    return monolith_override("_incomplete_last_updated_window_fetch", _incomplete_last_updated_window_fetch)(
        resources,
        pages_fetched,
        page.error,
        transient=page.transient,
        retry_not_before=page.retry_not_before,
    )


def _last_updated_window_hard_page_limit(
    source_record: Mapping[str, Any],
    resource_type: str,
    expected_count: int,
) -> int:
    return monolith_override("time_partition", time_partition).window_hard_page_limit(
        monolith_module(), source_record, resource_type, expected_count
    )


async def _fetch_last_updated_partition_window(
    source_record: dict[str, Any],
    resource_type: str,
    request_url: str,
    window: TimeWindow,
    *,
    timeout: int,
    cancel_ctx: dict[str, Any] | None,
    cancel_task: dict[str, Any] | None,
    deadline_at: float | None,
) -> LastUpdatedWindowFetch:
    """Fetch one exact-count window without crossing its resource bounds."""
    collected_resources: list[dict[str, Any]] = []
    seen_urls: set[str] = set()
    pages_fetched = 0
    expected_count = window.count
    if expected_count is None:
        return monolith_override("_incomplete_last_updated_window_fetch", _incomplete_last_updated_window_fetch)(
            collected_resources, pages_fetched, "window_count_missing"
        )
    hard_page_limit = monolith_override("_last_updated_window_hard_page_limit", _last_updated_window_hard_page_limit)(
        source_record, resource_type, expected_count
    )
    stop_result_fn = monolith_override("_last_updated_window_stop_result", _last_updated_window_stop_result)
    fetch_page_fn = monolith_override("_fetch_last_updated_window_page", _fetch_last_updated_window_page)
    page_failure_fn = monolith_override(
        "_last_updated_window_page_failure_result", _last_updated_window_page_failure_result
    )
    deferred_error = monolith_override("source_selection", source_selection).CENSUS_REQUEST_DEFERRED_ERROR
    current_url: str | None = request_url
    while current_url:
        if cancel_ctx is not None:
            await monolith_attr("_raise_if_resource_import_cancelled")(cancel_ctx, cancel_task)
        stop_result = stop_result_fn(
            collected_resources, pages_fetched, hard_page_limit, current_url, seen_urls, deadline_at
        )
        if stop_result is not None:
            return stop_result
        page = await fetch_page_fn(
            source_record, resource_type, current_url, window, timeout=timeout, deadline_at=deadline_at
        )
        pages_fetched += int(page.error != deferred_error)
        page_failure = page_failure_fn(collected_resources, pages_fetched, page, expected_count)
        if page_failure is not None:
            return page_failure
        current_url = page.next_url
    return LastUpdatedWindowFetch(tuple(collected_resources), pages_fetched, True)


def _last_updated_partition_fingerprint_resource_type(
    resource_type: str,
    pass_number: int,
) -> str:
    return f"LU:{resource_type}:pass:{pass_number}"

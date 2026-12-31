# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Request models, shared state, validation, and progress reporting for resource ingestion."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any

from process import provider_directory_fhir_response as fhir_response
from process import provider_directory_source_selection as source_selection
from process import provider_directory_stage2_progress as stage2_progress
from process.control_cancel import ImportCancelledError
from process.importers.provider_directory.compat import monolith_attr, monolith_override
from process.importers.provider_directory.ingestion.source_group_prep import (
    _provider_directory_progress_counts_snapshot,
)
from process.importers.provider_directory.options import ResourceImportProgressFailure
from process.importers.provider_directory.pagination import DEFAULT_BULK_EXPORT_MAX_PENDING_SECONDS

__all__ = (
    "ResourceImportRequest",
    "_GroupImportState",
    "_ResourceImportState",
    "_clear_partial_progress",
    "_make_stage2_callback",
    "_maybe_report_partial_progress",
    "_merge_counts",
    "_merge_resource_stats",
    "_merge_retry_not_before",
    "_report_import_progress",
    "_validate_import_request",
)


@dataclass(frozen=True)
class ResourceImportRequest:
    """Immutable parameter contract for one provider-directory resource import run."""

    source_records: list[dict[str, Any]]
    resources: list[str]
    per_resource_limit: int
    page_limit: int
    page_count: int
    timeout: int
    run_id: str | None
    linked_resource_limit: int = 0
    linked_resource_concurrency: int = 5
    linked_resource_deadline_seconds: int = 0
    resource_deadline_seconds: int = 0
    linked_counts: dict[str, int] | None = None
    resource_fetch_stats: dict[str, dict[str, Any]] | None = None
    source_candidate_handoffs: dict[str, dict[str, Any]] | None = None
    resource_completion: dict[str, set[str]] | None = None
    resource_retry_not_before: dict[str, str] | None = None
    stale_counts: dict[str, int] | None = None
    stale_cleanup: bool = False
    stream_batch_size: int = 0
    source_concurrency: int = 1
    resource_scan_concurrency: int = 1
    bulk_export: bool = False
    bulk_export_max_pending_seconds: int = DEFAULT_BULK_EXPORT_MAX_PENDING_SECONDS
    cancel_ctx: dict[str, Any] | None = None
    cancel_task: dict[str, Any] | None = None
    progress_callback: Callable[[int, int, dict[str, int], dict[str, Any] | None], Awaitable[None]] | None = None
    preserve_seen_stage: bool = False
    is_pagination_checkpointing_enabled: bool = False
    defer_typed_materialization: bool = False
    retry_of_run_id: str | None = None
    pagination_root_run_id: str | None = None
    pagination_resume_required: set[str] | None = None
    provider_directory_endpoint_scope: str | None = None
    require_complete_resources: bool = False
    restart_expired_current_census_slice: bool = True
    allow_retained_pagination_reset: bool = True
    import_completion: dict[str, Any] | None = None


@dataclass
class _ResourceImportState:
    """Mutable coordinator state shared across all groups in one resource import."""

    request: ResourceImportRequest
    count_by_resource: dict[str, int]
    semaphore: asyncio.Semaphore
    resource_import_cancellation: Any
    source_groups: list[list[dict[str, Any]]]
    has_ordinary_sources: bool
    total_groups: int
    report_every: int
    progress_lock: asyncio.Lock
    progress_write_lock: asyncio.Lock
    seen_stage_table: str | None = None
    completed_groups: int = 0
    active_partial_count_by_group: dict[int, dict[str, int]] = field(default_factory=dict)
    active_group_by_key: dict[int, dict[str, Any]] = field(default_factory=dict)
    progress_high_water_by_resource: dict[str, int] = field(default_factory=dict)
    progress_timer_by_name: dict[str, float] = field(default_factory=lambda: {"next_partial_progress_at": 0.0})
    stage2_counters_by_name: dict[str, int] = field(default_factory=dict)
    stale_ready_source_ids_by_resource: dict[str, set[str]] = field(default_factory=dict)


@dataclass
class _GroupImportState:
    """Mutable per-group tracking state during one source-group acquisition."""

    group_key: int
    source_group: list[dict[str, Any]]
    source_ids: list[str]
    partition_source: dict[str, Any]
    source_count_by_resource: dict[str, int]
    is_scan_role_reverse_lookup_planned: bool
    linked_count_by_resource: dict[str, int] = field(default_factory=dict)
    resource_stats_by_type: dict[str, dict[str, Any]] = field(default_factory=dict)
    resource_diagnostic_by_type: dict[str, dict[str, Any]] = field(default_factory=dict)
    stale_count_by_resource: dict[str, int] = field(default_factory=dict)
    stale_ready_source_ids_by_resource: dict[str, list[str]] = field(default_factory=dict)
    rows_by_resource: dict[str, list[dict[str, Any]]] = field(default_factory=dict)


def _validate_import_request(request: ResourceImportRequest) -> None:
    """Validate completion-mode and deferred-materialization constraints before scanning."""
    if request.import_completion is not None:
        from process.import_completion_policy import validate_completion_request

        validate_completion_request(request.import_completion)
        selection_mod = monolith_override("source_selection", source_selection)
        uses_alohr = monolith_attr("_uses_alohr_graphql_connector")
        if (
            not request.defer_typed_materialization
            or not request.is_pagination_checkpointing_enabled
            or request.stale_cleanup
            or request.bulk_export
            or request.per_resource_limit
            or request.page_limit
            or request.linked_resource_limit
            or len(request.source_records) != 1
            or request.retry_of_run_id != request.import_completion["retry_of_run_id"]
            or any(
                uses_alohr(selected_source) or selection_mod.search_directory_adapter(selected_source)
                for selected_source in request.source_records
            )
        ):
            raise ValueError("provider_directory_import_completion_mode_invalid")
    if request.defer_typed_materialization:
        if not request.is_pagination_checkpointing_enabled:
            raise ValueError("provider_directory_deferred_typed_materialization_checkpoint_required")
        if request.stale_cleanup or request.linked_resource_limit > 0:
            raise ValueError("provider_directory_deferred_typed_materialization_incompatible_mode")
        uses_alohr = monolith_attr("_uses_alohr_graphql_connector")
        use_uhc_graph = monolith_attr("_should_use_uhc_plan_graph")
        if any(
            uses_alohr(source_record)
            or use_uhc_graph(
                source_record,
                request.resources,
                per_resource_limit=request.per_resource_limit,
                page_limit=request.page_limit,
            )
            for source_record in request.source_records
        ):
            raise ValueError("provider_directory_deferred_typed_materialization_source_unsupported")


def _merge_counts(destination_counts: dict[str, int], incoming_counts: dict[str, int]) -> None:
    """Merge resource counters into aggregate import totals."""
    for resource_key, increment in incoming_counts.items():
        destination_counts[resource_key] = destination_counts.get(resource_key, 0) + increment


def _merge_resource_stats(
    destination_stats: dict[str, dict[str, Any]],
    incoming_stats: dict[str, dict[str, Any]],
) -> None:
    """Merge per-resource statistics into the aggregate run summary."""
    empty_stats_fn = monolith_attr("_empty_resource_stats")
    for resource_type, stats_entry in incoming_stats.items():
        destination_entry = destination_stats.setdefault(resource_type, empty_stats_fn())
        for metric_key, metric_amount in stats_entry.items():
            destination_entry[metric_key] = destination_entry.get(metric_key, 0) + metric_amount


def _merge_retry_not_before(
    destination_by_resource: dict[str, str],
    diagnostics_by_resource: dict[str, dict[str, Any]],
) -> None:
    """Keep the latest upstream retry boundary for each resource."""
    clean_text_fn = monolith_attr("_clean_text")
    for resource_type, diagnostic_dict in diagnostics_by_resource.items():
        retry_at = clean_text_fn(diagnostic_dict.get("retry_not_before"))
        if not retry_at:
            continue
        current_retry_at = destination_by_resource.get(resource_type)
        if current_retry_at is None or retry_at > current_retry_at:
            destination_by_resource[resource_type] = retry_at


async def _report_import_progress(state: _ResourceImportState, *, force: bool = False) -> None:
    """Publish current provider-directory import progress."""
    callback = state.request.progress_callback
    if not callback:
        return
    clock = monolith_override("time", time)
    async with state.progress_lock:
        if not force and clock.monotonic() < state.progress_timer_by_name["next_partial_progress_at"]:
            return
    async with state.progress_write_lock:
        progress_count_by_resource: dict[str, int] | None = None
        progress_detail_by_field: dict[str, Any] | None = None
        async with state.progress_lock:
            now_monotonic = clock.monotonic()
            if force or now_monotonic >= state.progress_timer_by_name["next_partial_progress_at"]:
                if not force:
                    state.progress_timer_by_name["next_partial_progress_at"] = now_monotonic + 15.0
                progress_count_by_resource = monolith_override(
                    "_provider_directory_progress_counts_snapshot", _provider_directory_progress_counts_snapshot
                )(
                    state.count_by_resource,
                    state.active_partial_count_by_group,
                    state.progress_high_water_by_resource,
                )
                active_groups = monolith_override("stage2_progress", stage2_progress).snapshot_active_source_groups(
                    state.active_group_by_key,
                    monolith_override("fhir_response", fhir_response).request_concurrency_snapshot,
                )
                progress_detail_by_field = {"active_source_groups": active_groups}
                if state.stage2_counters_by_name:
                    progress_detail_by_field["stage2_counters"] = dict(state.stage2_counters_by_name)
        if progress_count_by_resource is not None:
            asyncio_mod = monolith_override("asyncio", asyncio)
            import_cancelled_cls = monolith_override("ImportCancelledError", ImportCancelledError)
            progress_failure_cls = monolith_override("ResourceImportProgressFailure", ResourceImportProgressFailure)
            try:
                await callback(
                    state.completed_groups,
                    state.total_groups,
                    progress_count_by_resource,
                    progress_detail_by_field,
                )
            except asyncio_mod.CancelledError, import_cancelled_cls:
                raise
            except Exception as failure:
                raise progress_failure_cls("provider_directory_progress_callback_failed") from failure


def _make_stage2_callback(
    state: _ResourceImportState,
    group_key: int,
    group_sources: list[dict[str, Any]],
) -> Any:
    """Build a throttled Stage 2 callback bound to active_source_groups."""

    async def report_progress_callback(force: bool = False) -> None:
        await _report_import_progress(state, force=force)

    return monolith_override("stage2_progress", stage2_progress).build_group_stage2_callback(
        has_callback=bool(state.request.progress_callback),
        progress_lock=state.progress_lock,
        active_group_by_key=state.active_group_by_key,
        group_key=group_key,
        source_records=group_sources,
        counters_by_name=state.stage2_counters_by_name,
        now_iso_fn=lambda: monolith_attr("_now")().isoformat(timespec="seconds") + "Z",
        report_progress_fn=report_progress_callback,
    )


async def _maybe_report_partial_progress(
    state: _ResourceImportState,
    group_key: int,
    resource_type: str,
    written: int,
) -> None:
    """Report partial progress when the configured interval elapses."""
    if not state.request.progress_callback or written <= 0:
        return
    async with state.progress_lock:
        group_counts = state.active_partial_count_by_group.setdefault(group_key, {})
        group_counts[resource_type] = group_counts.get(resource_type, 0) + written
    await _report_import_progress(state)


async def _clear_partial_progress(state: _ResourceImportState, group_key: int) -> None:
    """Clear persisted partial progress for the active source group."""
    async with state.progress_lock:
        state.active_partial_count_by_group.pop(group_key, None)
        state.active_group_by_key.pop(group_key, None)

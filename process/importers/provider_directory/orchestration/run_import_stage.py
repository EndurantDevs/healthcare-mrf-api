# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Source seeding, probing, resource import execution, and post-import artifact orchestration."""

from __future__ import annotations

import contextlib
from typing import Any

from db.models import db
from process import provider_directory_incremental_baseline as incremental_baseline
from process import provider_directory_source_selection as source_selection
from process import provider_directory_stage2_progress as stage2_progress
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.orchestration.dataset_rehydrate import (
    _import_resources_with_source_http_session,
)
from process.importers.provider_directory.orchestration.run_models import _OrchestrationRunConfig
from process.importers.provider_directory.orchestration.run_modes import _ResolvedSeedCatalog
from process.importers.provider_directory.orchestration.worker_lifecycle import _scope_source_rows
from process.provider_directory_fhir_census_binding import bind_current_version_census_contract
from process.provider_directory_generic_source_policy import (
    is_isolated_source_acquisition,
    require_source_selection,
)

__all__ = (
    "_prepare_and_seed_run_sources",
    "_run_probe_and_import_stages",
)


def _select_and_scope_seed_sources(
    config: _OrchestrationRunConfig,
    catalog: _ResolvedSeedCatalog,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], Any]:
    selection_mod = monolith_override("source_selection", source_selection)
    source_rows = monolith_attr("_dedupe_source_rows")(
        [monolith_attr("_source_row_from_seed")(seed_record) for seed_record in catalog.seed_rows]
    )
    if catalog.directory_adapter is not None:
        source_rows = [catalog.directory_adapter.source_row(monolith_attr("_now")())]
    elif config.census_request is None:
        source_rows = [
            source_record
            for source_record in source_rows
            if source_record.get("source_id") not in selection_mod.DIRECTORY_SOURCE_IDS
        ]
    catalog_source_rows = source_rows
    source_rows = monolith_override("_scope_source_rows", _scope_source_rows)(source_rows, config.requested_source_ids)
    if config.limit and (config.task.get("retest_results_path") or config.task.get("retest_results_url")):
        source_rows = source_rows[: config.limit]
    monolith_override("require_source_selection", require_source_selection)(source_rows)
    census_contract = (
        monolith_override("bind_current_version_census_contract", bind_current_version_census_contract)(
            config.census_request, source_rows
        )
        if config.census_request is not None
        else None
    )
    validate_transport = monolith_attr("_validate_current_version_census_source_transport")
    for source_record in source_rows:
        validate_transport(source_record)
    return source_rows, catalog_source_rows, census_contract


async def _prepare_and_seed_run_sources(
    ctx: dict[str, Any],
    config: _OrchestrationRunConfig,
    catalog: _ResolvedSeedCatalog,
    proxy_run: Any,
) -> tuple[list[dict[str, Any]], Any, dict[str, Any]]:
    """Dedupe, scope, qualify, upsert, and clean up the source catalog for one run."""
    source_rows, catalog_source_rows, census_contract = _select_and_scope_seed_sources(config, catalog)
    await proxy_run.prepare(source_rows, endpoint_scope=config.provider_directory_endpoint_scope)
    if proxy_run.bindings:
        proxy_run.attach_audit(ctx["context"].setdefault("audit", {}))
    ctx_lib = monolith_override("contextlib", contextlib)
    session_scope = (
        monolith_attr("_source_http_session_scope")(force=True) if proxy_run.bindings else ctx_lib.nullcontext()
    )
    async with session_scope:
        source_rows = await monolith_override("source_selection", source_selection).qualify_stale_isolated_source(
            monolith_module(), source_rows, config.task, timeout=config.timeout, run_id=config.run_id
        )
    monolith_override("require_source_selection", require_source_selection)(source_rows)
    endpoint_rows_seeded = await monolith_attr("_upsert_provider_directory_source_rows")(
        source_rows,
        require_reviewed_subset_generation=bool(
            census_contract is not None and census_contract.is_server_issued_subset_v3
        ),
    )
    await monolith_attr("_assert_persisted_reviewed_partition_generations")(source_rows)
    cleanup_info = await _cleanup_stale_source_catalog(config, catalog, source_rows, catalog_source_rows)
    metrics_by_key = _build_seeded_run_metrics(
        config, catalog, source_rows, endpoint_rows_seeded, census_contract, cleanup_info
    )
    proxy_run.attach_audit(metrics_by_key)
    ctx["context"]["audit"] = metrics_by_key
    await monolith_attr("_mark_provider_directory_progress")(
        config.run_id,
        phase="provider-directory sources seeded",
        details=monolith_attr("_provider_directory_progress_details")(
            stage_ordinal=monolith_attr("PROVIDER_DIRECTORY_PROGRESS_STAGE_SOURCES")
        ),
        done=1,
        total=1,
        message=f"seeded {len(source_rows)} Provider Directory source(s)",
        metrics=metrics_by_key,
    )
    return source_rows, census_contract, metrics_by_key


async def _cleanup_stale_source_catalog(
    config: _OrchestrationRunConfig,
    catalog: _ResolvedSeedCatalog,
    source_rows: list[dict[str, Any]],
    catalog_source_rows: list[dict[str, Any]],
) -> tuple[dict[str, Any], list[str], list[str]]:
    if not monolith_attr("_is_source_catalog_stale_cleanup_enabled")(
        stale_cleanup=config.should_cleanup_stale_rows,
        full_refresh=config.full_refresh,
        source_query=config.source_query,
        limit=config.limit,
        requested_source_ids=config.requested_source_ids,
        retest_results_configured=catalog.retest_path is not None,
    ):
        return {}, [], []
    protected_source_ids = monolith_attr("_configured_catalog_protected_source_ids")(config.task, catalog_source_rows)
    cleanup_outcome = await monolith_attr("_delete_stale_provider_directory_source_catalog")(
        [source_record["source_id"] for source_record in source_rows],
        protected_source_ids=protected_source_ids,
    )
    return cleanup_outcome["deleted"], protected_source_ids, cleanup_outcome["protected_source_ids_missing"]


def _build_seeded_run_metrics(
    config: _OrchestrationRunConfig,
    catalog: _ResolvedSeedCatalog,
    source_rows: list[dict[str, Any]],
    endpoint_rows_seeded: int,
    census_contract: Any,
    cleanup_info: tuple[dict[str, Any], list[str], list[str]],
) -> dict[str, Any]:
    stale_deleted, protected_source_ids, missing_protected_ids = cleanup_info
    return {
        "sources_seeded": len(source_rows),
        "api_endpoints_seeded": endpoint_rows_seeded,
        "source_ids": config.requested_source_ids,
        "supplemental_retest_sources_considered": len(catalog.supplemental_retest_seed_rows),
        "supplemental_catalog_sources_considered": len(catalog.supplemental_catalog_seed_rows),
        "supplemental_catalogs": catalog.supplemental_catalog_metric_by_name,
        "stale_source_rows_deleted": stale_deleted,
        "protected_source_ids": protected_source_ids,
        "protected_source_ids_missing": missing_protected_ids,
        "sources_probed": 0,
        "valid_capability_sources": 0,
        "resource_rows": {},
        "full_refresh": config.full_refresh,
        "resource_limit": config.resource_limit,
        "linked_resource_limit": config.linked_resource_limit,
        "linked_resource_deadline_seconds": config.linked_resource_deadline_seconds,
        "resource_deadline_seconds": config.resource_deadline_seconds,
        "page_limit": config.page_limit,
        "page_count": config.page_count,
        "stream_batch_size": config.stream_batch_size,
        "bulk_export": config.use_bulk_export,
        "bulk_export_max_pending_seconds": config.bulk_export_max_pending_seconds,
        "bulk_export_mode": monolith_attr("_bulk_export_mode_metrics")(config.use_bulk_export, {}),
        "source_concurrency": config.source_concurrency,
        "resource_scan_concurrency": config.resource_scan_concurrency,
        "rest_http_keepalive": monolith_attr("_is_source_http_keepalive_enabled")(),
        "rest_page_prefetch_requested": config.rest_page_prefetch,
        "stale_cleanup": config.should_cleanup_stale_rows,
        "publish_artifacts": config.should_publish_artifacts,
        "publish_after_acquisition": config.publish_after_acquisition,
        "publish_corroboration": config.should_publish_corroboration,
        "pagination_checkpoints_enabled": config.is_pagination_checkpointing_enabled,
        "publish_source_dataset_only": config.task.get("publish_source_dataset_only", False),
        "defer_typed_materialization": config.should_defer_typed_materialization,
        "retry_of_run_id": config.retry_of_run_id,
        "provider_directory_pagination_root_run_id": config.pagination_root_run_id,
        "restart_expired_current_census_slice": config.restart_expired_current_census_slice,
        "allow_retained_pagination_reset": config.allow_retained_pagination_reset,
        "provider_directory_endpoint_scope": config.provider_directory_endpoint_scope,
        "credential_config_file_configured": bool(config.credential_config_file),
        "current_version_census_identity": (census_contract.identity() if census_contract is not None else None),
    }


def _build_resource_progress_callback(
    run_id: str | None,
    metrics_by_key: dict[str, Any],
    completed_source_ids_by_resource: dict[str, set[str]],
) -> Any:
    async def resource_progress(
        done: int,
        total: int,
        counts: dict[str, int],
        details: dict[str, Any] | None = None,
    ) -> None:
        metrics_by_key["resource_rows"] = counts
        metrics_by_key["resource_fetch_completed_source_ids"] = {
            resource_type: sorted(source_ids)
            for resource_type, source_ids in sorted(completed_source_ids_by_resource.items())
        }
        active_source_groups = details.get("active_source_groups", []) if isinstance(details, dict) else []
        metrics_by_key["active_source_groups"] = active_source_groups
        active_preview = ", ".join(
            (
                f"{group.get('sample_org_name') or group.get('sample_source_id')}:"
                f"{group.get('current_resource') or 'starting'}"
            )
            for group in active_source_groups[:3]
        )
        active_suffix = f"; active={active_preview}" if active_preview else ""
        await monolith_attr("_mark_provider_directory_progress")(
            run_id,
            phase="provider-directory importing resources",
            done=done,
            total=total,
            message=(
                f"imported resources for {done}/{total} source group(s); "
                f"rows_written={sum(counts.values())}"
                f"{active_suffix}"
            ),
            details=monolith_attr("_provider_directory_progress_details")(
                {"active_source_groups": active_source_groups},
                stage_ordinal=monolith_attr("PROVIDER_DIRECTORY_PROGRESS_STAGE_IMPORT"),
                counters=monolith_override("stage2_progress", stage2_progress).merged_progress_counters(
                    counts, done, total, details
                ),
            ),
            metrics=metrics_by_key,
        )

    return resource_progress


def _resolve_publishable_artifact_sources(
    config: _OrchestrationRunConfig,
    importable: list[dict[str, Any]],
    metrics_by_key: dict[str, Any],
    completed_source_ids_by_resource: dict[str, set[str]],
) -> tuple[list[str], list[str], list[str]]:
    clean_text = monolith_attr("_clean_text")
    artifact_source_ids = config.requested_source_ids or [
        importable_source["source_id"]
        for importable_source in importable
        if clean_text(importable_source.get("source_id")) is not None
    ]
    required_publish_resources = [
        resource_type
        for resource_type in ("PractitionerRole", "Practitioner", "Location")
        if resource_type in config.resources
    ]
    completion_tracking_available = bool(completed_source_ids_by_resource) or bool(
        metrics_by_key.get("resource_fetch_stats") or {}
    )
    if required_publish_resources and completion_tracking_available:
        publishable_source_ids = [
            source_id
            for source_id in artifact_source_ids
            if all(
                source_id in completed_source_ids_by_resource.get(resource_type, set())
                for resource_type in required_publish_resources
            )
        ]
    else:
        publishable_source_ids = list(artifact_source_ids)
    metrics_by_key["publishable_artifact_source_ids"] = publishable_source_ids
    skipped_source_ids = sorted(set(artifact_source_ids) - set(publishable_source_ids))
    if skipped_source_ids:
        metrics_by_key["artifact_publish_skipped_source_ids"] = skipped_source_ids
        metrics_by_key["artifact_publish_required_resources"] = required_publish_resources
    return artifact_source_ids, required_publish_resources, publishable_source_ids


async def _publish_or_skip_import_artifacts(
    config: _OrchestrationRunConfig,
    importable: list[dict[str, Any]],
    metrics_by_key: dict[str, Any],
    completed_source_ids_by_resource: dict[str, set[str]],
    seen_stage_table_for_publish: str | None,
) -> dict[str, Any]:
    if not (config.should_publish_artifacts or config.publish_after_acquisition):
        disabled = {"skipped": True, "reason": "publish_artifacts_disabled"}
        metrics_by_key["location_contacts_backfilled"] = dict(disabled)
        metrics_by_key["location_coordinates_backfilled"] = dict(disabled)
        metrics_by_key["location_address_keys_stamped"] = 0
        metrics_by_key["location_archive"] = dict(disabled)
        metrics_by_key["ptg_corroboration_view_published"] = False
        return metrics_by_key
    artifact_source_ids, required_publish_resources, publishable_source_ids = _resolve_publishable_artifact_sources(
        config, importable, metrics_by_key, completed_source_ids_by_resource
    )
    if required_publish_resources and not publishable_source_ids:
        skip_payload_by_metric = {
            "skipped": True,
            "reason": "critical_resource_fetch_incomplete",
            "required_resources": required_publish_resources,
            "source_ids": artifact_source_ids,
        }
        for metric_key in (
            "location_contacts_backfilled",
            "location_coordinates_backfilled",
            "location_address_keys_stamped",
            "location_archive",
            "address_overlay",
            "network_catalog",
            "ptg_corroboration_view_skipped",
        ):
            metrics_by_key[metric_key] = skip_payload_by_metric
        metrics_by_key["ptg_corroboration_view_published"] = False
        return metrics_by_key
    return await monolith_attr("_publish_selected_provider_directory_artifacts")(
        run_id=config.run_id,
        metrics=metrics_by_key,
        source_ids=publishable_source_ids,
        seen_table=seen_stage_table_for_publish,
        publish_after_acquisition=config.publish_after_acquisition,
        publish_corroboration=config.should_publish_corroboration,
        publish_artifacts_targets=config.publish_artifacts_targets,
    )


async def _run_post_import_followups(
    ctx: dict[str, Any],
    config: _OrchestrationRunConfig,
    importable: list[dict[str, Any]],
    metrics_by_key: dict[str, Any],
) -> None:
    clean_text = monolith_attr("_clean_text")
    source_local_ids = list(config.requested_source_ids)
    if not source_local_ids and len(importable) == 1:
        source_id = clean_text(importable[0].get("source_id"))
        source_local_ids = [source_id] if source_id is not None else []
    importable_ids = sorted(
        {clean_text(src_rec.get("source_id")) for src_rec in importable if clean_text(src_rec.get("source_id"))}
    )
    baseline_mod = monolith_override("incremental_baseline", incremental_baseline)
    baseline_mod.apply_run_update_check_metrics(
        metrics_by_key, ctx, source_ids=importable_ids or source_local_ids, force_reimport=config.is_force_reimport
    )
    checked_id_set = set((ctx.get("context") or {}).get("audit", {}).get("unchanged_checked_source_ids") or ())
    unstamped_ids = [sid for sid in importable_ids if sid not in checked_id_set]
    if unstamped_ids:
        await baseline_mod.record_source_update_check_timestamp(
            monolith_override("db", db), monolith_attr("_schema")(), unstamped_ids, run_id=config.run_id
        )
    # Detached candidates resolve followups only after protected publication.
    if is_isolated_source_acquisition():
        return
    if not metrics_by_key.get("source_candidate_handoffs"):
        profile_followup = await monolith_attr("_source_local_profile_followup_if_current")(
            source_ids=source_local_ids,
            expected_acquisition_root_run_id=(config.pagination_root_run_id or config.run_id),
        )
        if profile_followup is not None:
            metrics_by_key["profile_followup"] = profile_followup
    if monolith_attr("_has_dataset_publication_followup_trigger")(metrics_by_key, source_local_ids, importable):
        dataset_followup = await monolith_attr("_source_local_dataset_followup_if_current")(
            source_ids=source_local_ids,
            expected_acquisition_root_run_id=(config.pagination_root_run_id or config.run_id),
        )
        from process.provider_directory_generic_source_artifacts import record_dataset_followup

        record_dataset_followup(config.task, metrics_by_key, dataset_followup)


def _build_resource_import_kwargs(
    ctx: dict[str, Any],
    config: _OrchestrationRunConfig,
    metrics_by_key: dict[str, Any],
    *,
    completed_source_ids_by_resource: dict[str, set[str]],
    retry_not_before_by_resource: dict[str, str],
    pagination_resume_required_entries: set[str],
    seen_stage_table_for_publish: str | None,
) -> dict[str, Any]:
    resource_progress = _build_resource_progress_callback(
        config.run_id, metrics_by_key, completed_source_ids_by_resource
    )
    return {
        "rest_page_prefetch": config.rest_page_prefetch,
        "publish_source_dataset_only": config.task.get("publish_source_dataset_only", False),
        "resources": config.resources,
        "per_resource_limit": config.resource_limit,
        "page_limit": config.page_limit,
        "page_count": config.page_count,
        "timeout": config.timeout,
        "run_id": config.run_id,
        "linked_resource_limit": config.linked_resource_limit,
        "linked_resource_concurrency": config.concurrency,
        "linked_resource_deadline_seconds": config.linked_resource_deadline_seconds,
        "resource_deadline_seconds": config.resource_deadline_seconds,
        "linked_counts": metrics_by_key.setdefault("linked_resource_rows", {}),
        "resource_fetch_stats": metrics_by_key.setdefault("resource_fetch_stats", {}),
        "source_candidate_handoffs": metrics_by_key.setdefault("source_candidate_handoffs", {}),
        "resource_completion": completed_source_ids_by_resource,
        "resource_retry_not_before": retry_not_before_by_resource,
        "stale_counts": metrics_by_key.setdefault("stale_resource_rows_deleted", {}),
        "stale_cleanup": config.should_cleanup_stale_rows,
        "stream_batch_size": config.stream_batch_size,
        "source_concurrency": config.source_concurrency,
        "resource_scan_concurrency": config.resource_scan_concurrency,
        "bulk_export": config.use_bulk_export,
        "bulk_export_max_pending_seconds": config.bulk_export_max_pending_seconds,
        "cancel_ctx": ctx,
        "cancel_task": {**config.task, "run_id": config.run_id},
        "progress_callback": resource_progress,
        "preserve_seen_stage": bool(seen_stage_table_for_publish),
        "is_pagination_checkpointing_enabled": config.is_pagination_checkpointing_enabled,
        "defer_typed_materialization": config.should_defer_typed_materialization,
        "retry_of_run_id": config.retry_of_run_id,
        "pagination_root_run_id": config.pagination_root_run_id,
        "pagination_resume_required": pagination_resume_required_entries,
        "provider_directory_endpoint_scope": config.provider_directory_endpoint_scope,
        "require_complete_resources": (config.full_refresh and config.resource_limit <= 0 and config.page_limit <= 0),
        "restart_expired_current_census_slice": config.restart_expired_current_census_slice,
        "allow_retained_pagination_reset": config.allow_retained_pagination_reset,
        "import_completion": config.task.get("import_completion"),
    }


async def _execute_selected_resource_import(
    ctx: dict[str, Any],
    config: _OrchestrationRunConfig,
    importable: list[dict[str, Any]],
    metrics_by_key: dict[str, Any],
    seen_stage_table_for_publish: str | None,
) -> dict[str, Any]:
    completed_source_ids_by_resource: dict[str, set[str]] = {}
    retry_not_before_by_resource: dict[str, str] = {}
    pagination_resume_required_entries: set[str] = set()
    metrics_by_key["resource_rows"] = {}
    if importable:
        import_session_fn = monolith_override(
            "_import_resources_with_source_http_session", _import_resources_with_source_http_session
        )
        import_kwargs = _build_resource_import_kwargs(
            ctx,
            config,
            metrics_by_key,
            completed_source_ids_by_resource=completed_source_ids_by_resource,
            retry_not_before_by_resource=retry_not_before_by_resource,
            pagination_resume_required_entries=pagination_resume_required_entries,
            seen_stage_table_for_publish=seen_stage_table_for_publish,
        )
        metrics_by_key["resource_rows"] = await import_session_fn(importable, **import_kwargs)
    if retry_not_before_by_resource:
        metrics_by_key["provider_directory_retry_not_before_by_resource"] = dict(
            sorted(retry_not_before_by_resource.items())
        )
        metrics_by_key[monolith_attr("SOURCE_RETRY_NOT_BEFORE_METRIC")] = max(retry_not_before_by_resource.values())
    fetch_stats = metrics_by_key.get("resource_fetch_stats") or {}
    metrics_by_key["bulk_export_mode"] = monolith_attr("_bulk_export_mode_metrics")(config.use_bulk_export, fetch_stats)
    metric_total_fn = monolith_attr("_resource_fetch_metric_total")
    metrics_by_key["plan_graph_complete_resource_fetches"] = metric_total_fn(fetch_stats, "plan_graph_complete_sources")
    metrics_by_key["collection_complete_resource_fetches"] = metric_total_fn(fetch_stats, "collection_complete_sources")
    metrics_by_key["resource_fetch_completed_source_ids"] = {
        resource_type: sorted(source_ids)
        for resource_type, source_ids in sorted(completed_source_ids_by_resource.items())
    }
    if pagination_resume_required_entries:
        required_entries = sorted(pagination_resume_required_entries)
        metrics_by_key["pagination_resume_required"] = required_entries
        ctx["context"]["audit"] = metrics_by_key
        raise RuntimeError(f"{monolith_attr('PAGINATION_RESUME_REQUIRED_ERROR')}:" + ",".join(required_entries))
    metrics_by_key["sources_import_attempted"] = len(importable)
    metrics_by_key = await _publish_or_skip_import_artifacts(
        config, importable, metrics_by_key, completed_source_ids_by_resource, seen_stage_table_for_publish
    )
    await _run_post_import_followups(ctx, config, importable, metrics_by_key)
    return metrics_by_key


def _select_and_validate_importable_sources(
    ctx: dict[str, Any],
    config: _OrchestrationRunConfig,
    source_rows: list[dict[str, Any]],
    valid_source_ids: set[str] | None,
    metrics_by_key: dict[str, Any],
) -> tuple[list[dict[str, Any]], list[Any]]:
    checkpoint_retry_ids = (
        set(config.requested_source_ids)
        if config.is_pagination_checkpointing_enabled and config.retry_of_run_id and config.pagination_root_run_id
        else set()
    )
    importable, selection_metrics = monolith_attr("_select_resource_import_sources")(
        source_rows,
        valid_source_ids=valid_source_ids,
        open_only=config.open_only,
        include_auth_required=config.include_auth_required,
        checkpoint_retry_source_ids=checkpoint_retry_ids,
        requested_resource_types=config.resources,
    )
    metrics_by_key.update(selection_metrics)
    if config.requested_source_ids and not importable:
        selection_error = monolith_attr("_requested_source_import_empty_error")(
            config.requested_source_ids, selection_metrics
        )
        metrics_by_key["requested_source_import_error"] = selection_error
        ctx["context"]["audit"] = metrics_by_key
        raise RuntimeError(selection_error)
    try:
        resolved_scope = monolith_attr("_validate_provider_directory_endpoint_scope")(
            importable, config.provider_directory_endpoint_scope
        )
    except RuntimeError as endpoint_scope_error:
        metrics_by_key["provider_directory_endpoint_scope_error"] = str(endpoint_scope_error)
        ctx["context"]["audit"] = metrics_by_key
        raise
    metrics_by_key["provider_directory_endpoint_scope_resolved"] = resolved_scope
    source_import_groups = monolith_attr("_group_resource_import_sources")(
        importable, linked_resource_limit=config.linked_resource_limit
    )
    metrics_by_key["source_import_groups_attempted"] = len(source_import_groups)
    metrics_by_key["source_import_duplicate_sources_collapsed"] = len(importable) - len(source_import_groups)
    return importable, source_import_groups


async def _run_probe_and_import_stages(
    ctx: dict[str, Any],
    config: _OrchestrationRunConfig,
    source_rows: list[dict[str, Any]],
    census_contract: Any,
    proxy_run: Any,
    metrics_by_key: dict[str, Any],
    seen_stage_table_for_publish: str | None,
) -> dict[str, Any]:
    """Run source probing, resource selection, resource import, and post-import followups."""
    valid_source_ids: set[str] | None = None
    probe_source_rows = monolith_attr("_source_rows_allowed_for_probe")(source_rows)
    metrics_by_key["manual_only_sources_skipped_before_probe"] = len(source_rows) - len(probe_source_rows)
    if not config.seed_only and config.probe and probe_source_rows:
        probed, valid, valid_source_ids = await monolith_override(
            "source_selection", source_selection
        ).probe_sources_with_session(
            monolith_module(),
            probe_source_rows,
            census_contract=census_contract,
            proxy_run=proxy_run,
            timeout=config.timeout,
            concurrency=config.concurrency,
            run_id=config.run_id,
        )
        metrics_by_key["sources_probed"] = probed
        metrics_by_key["valid_capability_sources"] = valid
    if config.seed_only or not config.import_resources or not source_rows:
        return metrics_by_key
    importable, source_import_groups = _select_and_validate_importable_sources(
        ctx, config, source_rows, valid_source_ids, metrics_by_key
    )
    await monolith_attr("_mark_provider_directory_progress")(
        config.run_id,
        phase="provider-directory importing resources",
        done=0,
        total=max(len(source_import_groups), 1),
        message=f"importing resources from {len(source_import_groups)} source group(s)",
        details=monolith_attr("_provider_directory_progress_details")(
            stage_ordinal=monolith_attr("PROVIDER_DIRECTORY_PROGRESS_STAGE_IMPORT"),
            counters={
                "resource_rows_written": 0,
                "source_groups_completed": 0,
                "source_groups_total": len(source_import_groups),
            },
        ),
        metrics=metrics_by_key,
    )
    return await _execute_selected_resource_import(
        ctx, config, importable, metrics_by_key, seen_stage_table_for_publish
    )

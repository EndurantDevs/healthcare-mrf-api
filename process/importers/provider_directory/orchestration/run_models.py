# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Run-configuration parsing and validation for provider-directory FHIR orchestration."""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Any

from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.pagination import DEFAULT_BULK_EXPORT_MAX_PENDING_SECONDS
from process.provider_directory_fhir_census_contract import (
    CurrentVersionCensusRuntime,
    validate_current_version_census_runtime,
)
from process.provider_directory_fhir_manual_catalog import reviewed_manual_census_seed_rows
from process.provider_directory_fhir_root_policy import ReviewedRootPolicy, reviewed_root_policy_from_document
from process.provider_directory_profile_selection import validated_profile_execution

__all__ = (
    "_OrchestrationRunConfig",
    "_parse_orchestration_run_config",
    "_validate_census_run_config",
)


@dataclass
class _OrchestrationRunConfig:
    """Validated runtime configuration derived from one ARQ context and task dict."""

    task: dict[str, Any]
    registry_source_invocation: Any
    validated_publication_candidate: Any
    census_request: Any
    reviewed_census_seed_rows: list[dict[str, Any]]
    test_mode: bool
    control_run_id: str | None
    run_id: str | None
    retry_of_run_id: str | None
    pagination_root_run_id: str | None
    restart_expired_current_census_slice: Any
    allow_retained_pagination_reset: Any
    provider_directory_endpoint_scope: str | None
    requested_source_ids: list[str]
    has_explicit_source_scope: bool
    overlay_followup: dict[str, Any] | None
    dataset_followup_only: bool
    dataset_rehydrate_only: bool
    limit: int | None
    source_query: str | None
    timeout: int
    concurrency: int
    seed_only: bool
    probe: bool
    import_resources: bool
    canonical_backfill_only: bool
    contact_backfill_only: bool
    publish_artifacts_only: bool
    full_address_artifact_rebuild: bool
    should_publish_corroboration: bool
    publish_artifacts_targets: set[str] | None
    profile_execution: Any
    open_only: bool
    include_auth_required: bool
    include_supplemental_catalogs: bool
    seed_db_path: str | None
    retest_results_path: str | None
    remote_catalog_input_fields: tuple[str, ...]
    local_alternate_catalog_input_fields: tuple[str, ...]
    credential_config_file: str | None
    has_credential_configuration: bool
    is_force_reimport: bool
    full_refresh: bool
    resource_limit: int
    page_limit: int
    page_count: int
    linked_resource_limit: int
    linked_resource_deadline_seconds: int
    resource_deadline_seconds: int
    stream_batch_size: int
    use_bulk_export: bool
    bulk_export_max_pending_seconds: int
    source_concurrency: int
    resource_scan_concurrency: int
    should_cleanup_stale_rows: bool
    resources: list[str]
    should_publish_artifacts: bool
    publish_after_acquisition: bool
    is_pagination_checkpointing_enabled: bool
    should_defer_typed_materialization: bool
    rest_page_prefetch: bool | None


def _validate_full_address_rebuild(
    task: dict[str, Any],
    *,
    publish_artifacts_only: bool,
    requested_source_ids: list[str],
    publish_artifacts_targets: set[str] | None,
    incompatible_flags: tuple[bool, ...],
) -> None:
    aliases = monolith_attr("PROVIDER_DIRECTORY_PUBLISH_ARTIFACT_TARGET_ALIASES")
    required_address_targets = set(aliases["addresses"])
    if not publish_artifacts_only:
        raise ValueError("provider_directory_full_address_rebuild_requires_publish_artifacts_only")
    if requested_source_ids:
        raise ValueError("provider_directory_full_address_rebuild_requires_global_scope")
    if publish_artifacts_targets is not None and not required_address_targets.issubset(publish_artifacts_targets):
        raise ValueError("provider_directory_full_address_rebuild_targets_incomplete")
    if task.get("publish_corroboration") is False:
        raise ValueError("provider_directory_full_address_rebuild_requires_corroboration")
    if any(incompatible_flags):
        raise ValueError("provider_directory_full_address_rebuild_incompatible_mode")


def _parse_early_task_controls(
    task: dict[str, Any],
    *,
    clean_text: Any,
) -> dict[str, Any]:
    dataset_followup_only = bool(task.get("dataset_followup_only", False))
    dataset_rehydrate_only = bool(task.get("dataset_rehydrate_only"))
    if dataset_followup_only and dataset_rehydrate_only:
        raise ValueError("provider_directory_dataset_followup_replay_scope_invalid")
    return {
        "dataset_followup_only": dataset_followup_only,
        "dataset_rehydrate_only": dataset_rehydrate_only,
        "limit": int(task.get("limit") or 0) or None,
        "source_query": clean_text(task.get("source_query")),
        "timeout": int(task.get("timeout") or monolith_attr("DEFAULT_PROVIDER_DIRECTORY_TIMEOUT_SECONDS")),
        "concurrency": int(task.get("concurrency") or monolith_attr("DEFAULT_PROVIDER_DIRECTORY_CONCURRENCY")),
        "seed_only": bool(task.get("seed_only", False)),
        "probe": bool(task.get("probe", True)),
        "import_resources": bool(task.get("import_resources", False)),
    }


def _parse_publication_mode_flags(
    task: dict[str, Any],
    *,
    requested_source_ids: list[str],
    dataset_rehydrate_only: bool,
    dataset_followup_only: bool,
) -> dict[str, Any]:
    canonical_backfill_only = bool(task.get("canonical_backfill_only", False))
    contact_backfill_only = bool(task.get("contact_backfill_only", False))
    publish_artifacts_only = bool(task.get("publish_artifacts_only", False))
    full_address_artifact_rebuild = bool(task.get("full_address_artifact_rebuild", False))
    should_publish_corroboration = monolith_attr("_is_publish_corroboration_enabled")(task.get("publish_corroboration"))
    publish_artifacts_targets = monolith_attr("_provider_directory_publish_artifact_targets")(
        task.get("publish_artifacts_targets") or task.get("publish_artifact_targets") or task.get("publish_targets")
    )
    profile_execution_fields = (
        "provider_directory_profile_contract_id",
        "provider_directory_profile_generation",
        "provider_directory_profile_selection_attestation",
    )
    has_profile_execution_fields = any(field_name in task for field_name in profile_execution_fields)
    if full_address_artifact_rebuild:
        _validate_full_address_rebuild(
            task,
            publish_artifacts_only=publish_artifacts_only,
            requested_source_ids=requested_source_ids,
            publish_artifacts_targets=publish_artifacts_targets,
            incompatible_flags=(
                dataset_rehydrate_only,
                dataset_followup_only,
                canonical_backfill_only,
                contact_backfill_only,
                has_profile_execution_fields,
            ),
        )
        should_publish_corroboration = True
    profile_execution = (
        monolith_override("validated_profile_execution", validated_profile_execution)(task)
        if has_profile_execution_fields
        else None
    )
    return {
        "canonical_backfill_only": canonical_backfill_only,
        "contact_backfill_only": contact_backfill_only,
        "publish_artifacts_only": publish_artifacts_only,
        "full_address_artifact_rebuild": full_address_artifact_rebuild,
        "should_publish_corroboration": should_publish_corroboration,
        "publish_artifacts_targets": publish_artifacts_targets,
        "profile_execution": profile_execution,
    }


def _extract_catalog_and_credential_inputs(
    task: dict[str, Any],
) -> dict[str, Any]:
    clean_text = monolith_attr("_clean_text")
    os_mod = monolith_override("os", os)
    open_only = bool(task.get("open_only", True))
    include_auth_required = bool(task.get("include_auth_required", False))
    include_supplemental_catalogs = monolith_attr("_is_bool_or_default")(
        task.get("include_supplemental_catalogs"), False
    )
    seed_db_path = clean_text(task.get("seed_db_path"))
    retest_results_path = clean_text(task.get("retest_results_path"))
    remote_fields = tuple(
        field_name
        for field_name in (
            "seed_db_url",
            "retest_results_url",
            "amerihealth_caritas_catalog_url",
            "contra_costa_catalog_url",
            "cms_sma_endpoint_directory_url",
        )
        if clean_text(task.get(field_name))
    )
    local_fields = tuple(
        field_name
        for field_name in (
            "seed_db_path",
            "amerihealth_caritas_catalog_path",
            "contra_costa_catalog_path",
            "cms_sma_endpoint_directory_path",
        )
        if clean_text(task.get(field_name))
    )
    if retest_results_path is None and os_mod.getenv("HLTHPRT_PROVIDER_DIRECTORY_RETEST_RESULTS_URL"):
        remote_fields += ("retest_results_environment_url",)
    credential_config_file = clean_text(task.get("credential_config_file"))
    monolith_attr("_PROVIDER_DIRECTORY_CREDENTIALS_FILE_OVERRIDE").set(credential_config_file)
    has_credential_config = bool(
        credential_config_file
        or clean_text(os_mod.getenv(monolith_attr("PROVIDER_DIRECTORY_CREDENTIALS_FILE_ENV")))
        or clean_text(os_mod.getenv(monolith_attr("PROVIDER_DIRECTORY_CREDENTIALS_JSON_ENV")))
    )
    return {
        "open_only": open_only,
        "include_auth_required": include_auth_required,
        "include_supplemental_catalogs": include_supplemental_catalogs,
        "seed_db_path": seed_db_path,
        "retest_results_path": retest_results_path,
        "remote_catalog_input_fields": remote_fields,
        "local_alternate_catalog_input_fields": local_fields,
        "credential_config_file": credential_config_file,
        "has_credential_configuration": has_credential_config,
    }


def _parse_execution_limits(
    task: dict[str, Any],
    *,
    test_mode: bool,
    full_refresh: bool,
) -> dict[str, Any]:
    int_or_default = monolith_attr("_int_or_default")
    default_resource_limit = 1 if test_mode else (0 if full_refresh else 25)
    default_page_limit = 1 if test_mode else (0 if full_refresh else 3)
    default_page_count = 25 if test_mode else (100 if full_refresh else 25)
    resource_limit = int_or_default(task.get("resource_limit"), default_resource_limit)
    page_limit = int_or_default(task.get("page_limit"), default_page_limit)
    page_count = int_or_default(task.get("page_count"), default_page_count)
    linked_resource_limit = int_or_default(task.get("linked_resource_limit"), resource_limit)
    linked_resource_deadline_seconds = int_or_default(
        task.get("linked_resource_deadline_seconds"),
        monolith_attr("DEFAULT_LINKED_RESOURCE_DEADLINE_SECONDS"),
    )
    resource_deadline_seconds = int_or_default(
        task.get("resource_deadline_seconds"),
        monolith_attr("DEFAULT_RESOURCE_DEADLINE_SECONDS"),
    )
    stream_batch_size = int_or_default(
        task.get("stream_batch_size"), 0 if test_mode else monolith_attr("DEFAULT_STREAM_BATCH_SIZE")
    )
    use_bulk_export = monolith_attr("_is_bulk_export_enabled")(task.get("bulk_export"))
    bulk_max_default = monolith_override(
        "DEFAULT_BULK_EXPORT_MAX_PENDING_SECONDS", DEFAULT_BULK_EXPORT_MAX_PENDING_SECONDS
    )
    bulk_export_max_pending_seconds = max(
        1, int_or_default(task.get("bulk_export_max_pending_seconds"), bulk_max_default)
    )
    source_concurrency = int_or_default(
        task.get("source_concurrency"), 1 if test_mode else monolith_attr("DEFAULT_SOURCE_CONCURRENCY")
    )
    scan_concurrency_raw = task.get("resource_scan_concurrency")
    scan_concurrency_value = (
        scan_concurrency_raw
        if scan_concurrency_raw not in (None, "")
        else monolith_attr("_env_int")(monolith_attr("SOURCE_RESOURCE_SCAN_CONCURRENCY_ENV"), 1)
    )
    resource_scan_concurrency = monolith_attr("_validated_resource_scan_concurrency")(scan_concurrency_value)
    return {
        "resource_limit": resource_limit,
        "page_limit": page_limit,
        "page_count": page_count,
        "linked_resource_limit": linked_resource_limit,
        "linked_resource_deadline_seconds": linked_resource_deadline_seconds,
        "resource_deadline_seconds": resource_deadline_seconds,
        "stream_batch_size": stream_batch_size,
        "use_bulk_export": use_bulk_export,
        "bulk_export_max_pending_seconds": bulk_export_max_pending_seconds,
        "source_concurrency": source_concurrency,
        "resource_scan_concurrency": resource_scan_concurrency,
    }


def _parse_resource_and_checkpoint_flags(
    task: dict[str, Any],
    *,
    run_id: str | None,
    census_request: Any,
    full_refresh: bool,
    import_resources: bool,
    limits: dict[str, Any],
) -> dict[str, Any]:
    should_cleanup_stale_rows = monolith_attr("_is_bool_or_default")(task.get("stale_cleanup"), False)
    resources = (
        list(census_request.resources)
        if census_request is not None
        else monolith_attr("_selected_resources")(task.get("resources"))
    )
    should_publish_artifacts = monolith_attr("_is_bool_or_default")(
        task.get("publish_artifacts"),
        import_resources and set(resources) == set(monolith_attr("DEFAULT_RESOURCES")),
    )
    publish_after_acquisition = bool(task.get("publish_after_acquisition", False))
    is_checkpointing = monolith_attr("_is_pagination_checkpoint_mode_enabled")(
        run_id=run_id,
        full_refresh=full_refresh,
        resource_limit=limits["resource_limit"],
        page_limit=limits["page_limit"],
        stream_batch_size=limits["stream_batch_size"],
        stale_cleanup=should_cleanup_stale_rows,
        publish_artifacts=should_publish_artifacts,
    )
    should_defer = monolith_attr("_is_bool_or_default")(task.get("defer_typed_materialization"), False)
    rest_page_prefetch = task.get("rest_page_prefetch")
    if rest_page_prefetch is not None and not isinstance(rest_page_prefetch, bool):
        raise ValueError("provider_directory_rest_page_prefetch_invalid")
    if should_defer and not import_resources:
        raise ValueError("provider_directory_deferred_typed_materialization_import_required")
    if should_defer and publish_after_acquisition:
        raise ValueError("provider_directory_deferred_typed_materialization_incompatible_mode")
    return {
        "should_cleanup_stale_rows": should_cleanup_stale_rows,
        "resources": resources,
        "should_publish_artifacts": should_publish_artifacts,
        "publish_after_acquisition": publish_after_acquisition,
        "is_pagination_checkpointing_enabled": is_checkpointing,
        "should_defer_typed_materialization": should_defer,
        "rest_page_prefetch": rest_page_prefetch,
    }


def _build_census_runtime(config: _OrchestrationRunConfig) -> Any:
    runtime_cls = monolith_override("CurrentVersionCensusRuntime", CurrentVersionCensusRuntime)
    return runtime_cls(
        checkpointing_enabled=config.is_pagination_checkpointing_enabled,
        full_refresh=config.full_refresh,
        resource_limit=config.resource_limit,
        page_limit=config.page_limit,
        stream_batch_size=config.stream_batch_size,
        source_concurrency=config.source_concurrency,
        resource_scan_concurrency=config.resource_scan_concurrency,
        linked_resource_limit=config.linked_resource_limit,
        linked_resource_deadline_seconds=config.linked_resource_deadline_seconds,
        resource_deadline_seconds=config.resource_deadline_seconds,
        probe=config.probe,
        seed_only=config.seed_only,
        test_mode=config.test_mode,
        dataset_rehydrate_only=config.dataset_rehydrate_only,
        dataset_followup_only=config.dataset_followup_only,
        canonical_backfill_only=config.canonical_backfill_only,
        contact_backfill_only=config.contact_backfill_only,
        publish_artifacts_only=config.publish_artifacts_only,
        local_seed_catalog=True,
        local_retest_catalog=config.retest_results_path is not None,
        supplemental_catalogs=config.include_supplemental_catalogs,
        local_supplemental_catalog_inputs=config.local_alternate_catalog_input_fields,
        remote_catalog_inputs=config.remote_catalog_input_fields,
        bulk_export=config.use_bulk_export,
        stale_cleanup=config.should_cleanup_stale_rows,
        publication_requested=bool(
            config.should_publish_artifacts or config.publish_after_acquisition or config.should_publish_corroboration
        ),
        defer_typed_materialization=config.should_defer_typed_materialization,
        bounded_source_selection=bool(config.limit or config.source_query),
        endpoint_scope_configured=config.provider_directory_endpoint_scope is not None,
        credential_configured=config.has_credential_configuration,
        open_only=config.open_only,
        include_auth_required=config.include_auth_required,
    )


def _validate_census_run_config(config: _OrchestrationRunConfig) -> None:
    if config.census_request is None:
        if config.task.get("provider_directory_reviewed_root_policy") is not None:
            raise ValueError("provider_directory_reviewed_root_policy_scope_invalid")
        return
    monolith_override("validate_current_version_census_runtime", validate_current_version_census_runtime)(
        config.census_request, _build_census_runtime(config)
    )
    monolith_attr("_validate_current_version_census_lineage")(
        config.run_id, config.retry_of_run_id, config.pagination_root_run_id
    )
    root_policy_document = config.task.get("provider_directory_reviewed_root_policy")
    policy_from_doc = monolith_override("reviewed_root_policy_from_document", reviewed_root_policy_from_document)
    policy_cls = monolith_override("ReviewedRootPolicy", ReviewedRootPolicy)
    reviewed_root_policy = policy_from_doc(root_policy_document) if root_policy_document is not None else policy_cls(1)
    if reviewed_root_policy.is_twin_root_required:
        raise ValueError("provider_directory_reviewed_root_policy_single_root_required")
    config.reviewed_census_seed_rows = monolith_override(
        "reviewed_manual_census_seed_rows", reviewed_manual_census_seed_rows
    )(config.census_request.source_id)


def _parse_run_scope_and_lineage(
    task: dict[str, Any],
    *,
    clean_text: Any,
    census_request: Any,
    run_id: str | None,
    test_mode: bool,
) -> dict[str, Any]:
    retry_of_run_id = clean_text(task.get("retry_of_run_id"))
    pagination_root_run_id = clean_text(task.get("provider_directory_pagination_root_run_id"))
    endpoint_scope_input = clean_text(task.get("provider_directory_endpoint_scope"))
    requested_source_ids, has_explicit_source_scope = monolith_attr(
        "_provider_directory_artifact_publication_source_scope"
    )(task, census_request)
    from process.provider_directory_cms_npd import validate_source_scope as validate_cms_source_scope
    from process.provider_directory_generic_source_artifacts import ordinary_overlay_followup, validate_source_only_task

    validate_source_only_task(monolith_module(), task, requested_source_ids, census_request)
    overlay_followup = ordinary_overlay_followup(monolith_module(), task)
    validate_cms_source_scope(task, run_id, requested_source_ids, test_mode)
    return {
        "retry_of_run_id": retry_of_run_id,
        "pagination_root_run_id": pagination_root_run_id,
        "restart_expired_current_census_slice": task.get("restart_expired_current_census_slice", True),
        "allow_retained_pagination_reset": task.get("allow_retained_pagination_reset", True),
        "provider_directory_endpoint_scope": endpoint_scope_input.rstrip("/") if endpoint_scope_input else None,
        "requested_source_ids": requested_source_ids,
        "has_explicit_source_scope": has_explicit_source_scope,
        "overlay_followup": overlay_followup,
    }


def _parse_orchestration_run_config(
    task: dict[str, Any],
    *,
    registry_source_invocation: Any,
    validated_publication_candidate: Any,
    census_request: Any,
    test_mode: bool,
    control_run_id: str | None,
    run_id: str | None,
) -> _OrchestrationRunConfig:
    """Parse and validate all runtime flags, scope settings, and limits for an orchestration run."""
    clean_text = monolith_attr("_clean_text")
    scope_fields = _parse_run_scope_and_lineage(
        task, clean_text=clean_text, census_request=census_request, run_id=run_id, test_mode=test_mode
    )
    early_controls = _parse_early_task_controls(task, clean_text=clean_text)
    publication_flags = _parse_publication_mode_flags(
        task,
        requested_source_ids=scope_fields["requested_source_ids"],
        dataset_rehydrate_only=early_controls["dataset_rehydrate_only"],
        dataset_followup_only=early_controls["dataset_followup_only"],
    )
    catalog_inputs = _extract_catalog_and_credential_inputs(task)
    if "force_reimport" in task and type(task["force_reimport"]) is not bool:
        raise ValueError("provider_directory_force_reimport_invalid")
    full_refresh = bool(task.get("full_refresh", False))
    limits = _parse_execution_limits(task, test_mode=test_mode, full_refresh=full_refresh)
    resource_flags = _parse_resource_and_checkpoint_flags(
        task,
        run_id=run_id,
        census_request=census_request,
        full_refresh=full_refresh,
        import_resources=early_controls["import_resources"],
        limits=limits,
    )
    config = _OrchestrationRunConfig(
        task=task,
        registry_source_invocation=registry_source_invocation,
        validated_publication_candidate=validated_publication_candidate,
        census_request=census_request,
        reviewed_census_seed_rows=[],
        test_mode=test_mode,
        control_run_id=control_run_id,
        run_id=run_id,
        is_force_reimport=bool(task.get("force_reimport", False)),
        full_refresh=full_refresh,
        **scope_fields,
        **early_controls,
        **publication_flags,
        **catalog_inputs,
        **limits,
        **resource_flags,
    )
    _validate_census_run_config(config)
    return config

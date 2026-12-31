# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Typed CLI/command options, source-scope parsing, and scan configuration models."""

from __future__ import annotations

import inspect
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any

from process.importers.provider_directory.compat import monolith_override
from process.importers.provider_directory.pagination.models import EndpointDatasetWriteScope
from process.provider_directory_fetch_types import PaginationCheckpointContext

__all__ = (
    "AlohrAppendCallback",
    "AlohrGraphQLImportOptions",
    "AlohrGraphQLImportState",
    "AlohrGraphQLStreamSpec",
    "AlohrGraphQLStreamState",
    "LinkedResourceRuntimeOptions",
    "ProviderDirectoryFhirCommandOptions",
    "ProviderDirectoryResourceWriteOptions",
    "ResourceGroupScanOptions",
    "ResourceImportControlPlaneFailure",
    "ResourceImportGroupFailure",
    "ResourceImportProgressFailure",
    "ResourceImportSourceDecision",
    "_PROVIDER_DIRECTORY_SOURCE_SCOPE_FIELDS",
    "_ProviderDirectoryFhirCommandOptions",
    "_clean_source_id_list",
    "_provider_directory_artifact_publication_source_scope",
    "bind_command_signature",
)

AlohrAppendCallback = Callable[
    [dict[type, list[dict[str, Any]]], str, dict[str, Any]],
    None,
]
_PROVIDER_DIRECTORY_SOURCE_SCOPE_FIELDS = (
    "source_ids",
    "source_id",
    "provider_directory_source_ids",
    "provider_directory_source_id",
)


def _default_clean_text(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def bind_command_signature(
    command_fn: Callable[..., Awaitable[dict[str, Any]]],
    options_cls: type[Any],
) -> Callable[..., Awaitable[dict[str, Any]]]:
    """Mirror typed dataclass option annotations and signature onto an async command wrapper."""
    command_fn.__annotations__ = {
        **options_cls.__annotations__,
        "return": "dict[str, Any]",
    }
    setattr(
        command_fn,
        "__signature__",
        inspect.signature(options_cls).replace(return_annotation="dict[str, Any]"),
    )
    return command_fn


@dataclass(frozen=True, kw_only=True)
class ProviderDirectoryFhirCommandOptions:
    test_mode: bool = False
    seed_db_path: str | None = None
    seed_db_url: str | None = None
    retest_results_path: str | None = None
    retest_results_url: str | None = None
    run_id: str | None = None
    retry_of_run_id: str | None = None
    provider_directory_pagination_root_run_id: str | None = None
    restart_expired_current_census_slice: bool = True
    allow_retained_pagination_reset: bool = True
    provider_directory_acquisition_strategy: str | None = None
    provider_directory_census_cutoff: str | None = None
    source_ids: list[str] | tuple[str, ...] | str | None = None
    limit: int | None = None
    source_query: str | None = None
    refresh_preset: str | None = None
    include_supplemental_catalogs: bool | None = None
    cms_sma_endpoint_directory_path: str | None = None
    cms_sma_endpoint_directory_url: str | None = None
    seed_only: bool = False
    probe: bool = True
    import_resources: bool = False
    uhc_catalog_set_sha256: str | None = None
    cms_npd_rollback_vector_sha256: str | None = None
    cms_npd_rollback_root_run_id: str | None = None
    cms_npd_retained_operation: str | None = None
    cms_npd_retained_vector_sha256: str | None = None
    cms_npd_retained_receipt_sha256: str | None = None
    dataset_rehydrate_only: bool = False
    rehydrate_dataset_id: str | None = None
    rehydrate_acquisition_root_run_id: str | None = None
    rehydrate_resources: list[str] | tuple[str, ...] | str | None = None
    rehydrate_batch_size: int | None = None
    canonical_backfill_only: bool = False
    contact_backfill_only: bool = False
    dataset_followup_only: bool = False
    publish_artifacts_only: bool = False
    full_address_artifact_rebuild: bool = False
    publish_artifacts_targets: list[str] | tuple[str, ...] | str | None = None
    publish_corroboration: bool | None = None
    full_refresh: bool = False
    force_reimport: bool = False
    stale_cleanup: bool | None = None
    publish_artifacts: bool | None = None
    publish_after_acquisition: bool = False
    defer_typed_materialization: bool = False
    publish_source_dataset_only: bool = False
    rest_page_prefetch: bool | None = None
    open_only: bool = True
    include_auth_required: bool = False
    credential_config_file: str | None = None
    resources: str | None = None
    resource_limit: int | None = None
    resource_deadline_seconds: int | None = None
    linked_resource_limit: int | None = None
    linked_resource_deadline_seconds: int | None = None
    page_limit: int | None = None
    page_count: int | None = None
    stream_batch_size: int | None = None
    bulk_export: bool | None = None
    bulk_export_max_pending_seconds: int | None = None
    source_concurrency: int | None = None
    resource_scan_concurrency: int | None = None
    concurrency: int | None = None
    timeout: int | None = None


_ProviderDirectoryFhirCommandOptions = ProviderDirectoryFhirCommandOptions


def _clean_source_id_list(raw_source_ids: Any) -> list[str]:
    if raw_source_ids in (None, ""):
        return []
    if isinstance(raw_source_ids, str):
        source_id_values = raw_source_ids.split(",")
    elif isinstance(raw_source_ids, (bytes, bytearray, dict)) or not hasattr(raw_source_ids, "__iter__"):
        source_id_values = (raw_source_ids,)
    else:
        source_id_values = raw_source_ids
    clean_text = monolith_override("_clean_text", _default_clean_text)
    cleaned_source_ids: list[str] = []
    seen_source_ids: set[str] = set()
    for source_id_candidate in source_id_values:
        source_id_text = clean_text(source_id_candidate)
        if not source_id_text or source_id_text in seen_source_ids:
            continue
        seen_source_ids.add(source_id_text)
        cleaned_source_ids.append(source_id_text)
    return cleaned_source_ids


def _provider_directory_artifact_publication_source_scope(
    task: dict[str, Any],
    census_request: Any,
) -> tuple[list[str], bool]:
    """Resolve artifact source scope and reject empty explicit selectors."""

    clean_source_ids = monolith_override("_clean_source_id_list", _clean_source_id_list)
    scope_fields = monolith_override(
        "_PROVIDER_DIRECTORY_SOURCE_SCOPE_FIELDS",
        _PROVIDER_DIRECTORY_SOURCE_SCOPE_FIELDS,
    )
    requested_source_ids = (
        [census_request.source_id]
        if census_request is not None
        else clean_source_ids(
            task.get("source_ids")
            or task.get("source_id")
            or task.get("provider_directory_source_ids")
            or task.get("provider_directory_source_id")
        )
    )
    has_explicit_source_scope = census_request is not None or any(
        task.get(field_name) is not None for field_name in scope_fields
    )
    is_exact_global_profile_scope = (
        task.get("require_complete_global_profile_fence") is True
        and task.get("source_ids") == []
        and all(task.get(field_name) is None for field_name in scope_fields[1:])
    )
    if (
        task.get("publish_artifacts_only") is True
        and has_explicit_source_scope
        and not requested_source_ids
        and not is_exact_global_profile_scope
    ):
        raise RuntimeError("provider_directory_artifact_source_ids_empty")
    return requested_source_ids, has_explicit_source_scope


@dataclass(frozen=True)
class ResourceImportSourceDecision:
    skip_metric: str | None
    blocked_reason: str | None
    validation: str
    is_live_probe_valid: bool
    is_checkpoint_retry: bool


@dataclass(frozen=True)
class ProviderDirectoryResourceWriteOptions:
    """Bind one resource write to its run, provenance, and hash identity."""

    run_id: str | None
    track_seen: bool
    seen_table: str | None = None
    canonical_api_base: str | None = None
    source_ids: list[str] | None = None
    dataset_scope: EndpointDatasetWriteScope | None = None
    resource_hash_contract: str | None = None
    semantic_projection_as_of: str | None = None
    derive_location_contacts: bool = True


@dataclass(frozen=True)
class LinkedResourceRuntimeOptions:
    """Optional persistence, progress, and deadline controls for linked rows."""

    source_ids: tuple[str, ...] = ()
    track_seen: bool = False
    seen_table: str | None = None
    progress_callback: Callable[[str, int], Awaitable[None]] | None = None
    deadline_seconds: int = 0
    flush_rows: int | None = None
    dataset_id: str | None = None


@dataclass(frozen=True)
class ResourceImportGroupFailure:
    """Describe one settled source-group failure without retaining its payload."""

    source_ids: tuple[str, ...]
    error_type: str


class ResourceImportProgressFailure(RuntimeError):
    """Keep shared progress failures batch-fatal across source isolation."""


class ResourceImportControlPlaneFailure(RuntimeError):
    """Keep cancellation-authority failures batch-fatal across source isolation."""


@dataclass(frozen=True)
class ResourceGroupScanOptions:
    per_resource_limit: int
    page_limit: int
    page_count: int
    timeout: int
    run_id: str | None
    stream_batch_size: int
    cancel_ctx: dict[str, Any] | None
    cancel_task: dict[str, Any] | None
    bulk_export: bool
    bulk_export_max_pending_seconds: int
    resource_deadline_seconds: int
    linked_resource_limit: int
    stale_cleanup: bool
    seen_stage_table: str | None
    scan_role_reverse_lookup_planned: bool
    source_concurrency: int
    requested_resource_concurrency: int
    checkpointing_enabled: bool
    deferred_materialization: bool


@dataclass(frozen=True)
class AlohrGraphQLImportOptions:
    per_resource_limit: int
    page_limit: int
    timeout: int
    run_id: str | None
    stale_cleanup: bool
    seen_table: str | None
    checkpoint_context: PaginationCheckpointContext | None
    resume_required_entries: set[str] | None
    dataset_id: str | None = None
    resource_hash_contract: str | None = None
    semantic_projection_as_of: str | None = None


@dataclass
class AlohrGraphQLImportState:
    source_ids: list[str]
    compatibility_source_id: str
    selected_resource_types: set[str]
    canonical_api_base: str
    options: AlohrGraphQLImportOptions
    source_counts_by_resource: dict[str, int]
    diagnostics_by_resource: dict[str, dict[str, Any]] = field(default_factory=dict)
    checkpoint_diagnostics_by_resource: dict[str, dict[str, Any]] = field(default_factory=dict)
    stats_by_resource: dict[str, dict[str, Any]] = field(default_factory=dict)
    stale_counts_by_resource: dict[str, int] = field(default_factory=dict)
    stale_ready_source_ids_by_resource: dict[str, list[str]] = field(default_factory=dict)


@dataclass(frozen=True)
class AlohrGraphQLStreamSpec:
    query: str
    root_key: str
    item_key: str
    append_item: AlohrAppendCallback
    resource_types: tuple[str, ...]
    checkpoint_resource_type: str


@dataclass
class AlohrGraphQLStreamState:
    current_locator: str | None
    pages_fetched: int
    rows_fetched: int
    recent_locator_hashes: list[str]
    visited_locator_hashes: set[str]
    written_counts_by_resource: dict[str, int] = field(default_factory=dict)
    error: str | None = None
    is_row_limit_reached: bool = False
    is_page_limit_reached: bool = False

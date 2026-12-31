# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Protected catalog stale cleanup, resource selection, fetch ordering, and concurrency helpers."""

from __future__ import annotations

import json
import os
from collections.abc import Iterable, Mapping
from typing import Any

from db.models import (
    ProviderDirectoryCapability,
    ProviderDirectoryEndpoint,
    ProviderDirectoryHealthcareService,
    ProviderDirectoryInsurancePlan,
    ProviderDirectoryLocation,
    ProviderDirectoryOrganization,
    ProviderDirectoryOrganizationAffiliation,
    ProviderDirectoryPractitioner,
    ProviderDirectoryPractitionerRole,
    ProviderDirectorySource,
    ProviderDirectorySourceResource,
    db,
)
from process import provider_directory_anthem as anthem
from process import provider_directory_bulk_parallel as bulk_parallel
from process import provider_directory_source_selection as source_selection
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.options import _clean_source_id_list
from process.importers.provider_directory.pagination import DEFAULT_RESOURCES
from process.provider_directory_fetch_types import (
    MAX_RESOURCE_SCAN_CONCURRENCY,
    PaginationCheckpointContext,
    ResourceScanConcurrencyOptions,
)
from process.provider_directory_fetch_types import (
    validated_resource_scan_concurrency as _validated_resource_scan_concurrency,
)
from process.provider_directory_time_partition import partition_window_concurrency

__all__ = (
    "SOURCE_CATALOG_STALE_TABLE_MODELS",
    "_configured_catalog_protected_source_ids",
    "_delete_source_catalog_rows_except",
    "_delete_stale_provider_directory_source_catalog",
    "_effective_resource_scan_concurrency",
    "_env_int",
    "_has_bound_resource_scan_checkpoint",
    "_has_parallel_resource_transport",
    "_int_or_default",
    "_is_bool_or_default",
    "_is_publish_corroboration_enabled",
    "_is_source_catalog_stale_cleanup_enabled",
    "_linked_resource_flush_rows",
    "_partition_fetch_concurrency",
    "_partition_window_concurrency",
    "_provider_directory_publish_artifact_targets",
    "_provider_directory_publish_target_skipped",
    "_resolve_protected_catalog_source_ids",
    "_selected_resources",
    "_source_resource_fetch_order",
    "_source_resource_scan_concurrency",
    "is_provider_directory_publish_target_enabled",
)


SOURCE_CATALOG_STALE_TABLE_MODELS = (
    ProviderDirectoryInsurancePlan,
    ProviderDirectoryPractitioner,
    ProviderDirectoryOrganization,
    ProviderDirectoryLocation,
    ProviderDirectoryPractitionerRole,
    ProviderDirectoryHealthcareService,
    ProviderDirectoryOrganizationAffiliation,
    ProviderDirectoryEndpoint,
    ProviderDirectoryCapability,
    ProviderDirectorySourceResource,
)


def _is_source_catalog_stale_cleanup_enabled(
    *,
    stale_cleanup: bool,
    full_refresh: bool,
    source_query: str | None,
    limit: int | None,
    requested_source_ids: list[str] | tuple[str, ...] | None = None,
    retest_results_configured: bool = True,
) -> bool:
    return bool(
        stale_cleanup
        and full_refresh
        and not source_query
        and not limit
        and not requested_source_ids
        and retest_results_configured
    )


def _configured_catalog_protected_source_ids(
    task: dict[str, Any], catalog_source_rows: Iterable[Mapping[str, Any]] = ()
) -> list[str]:
    """Return explicit and manifest-pinned acquisition source IDs to retain."""
    configured_source_ids = monolith_override("_clean_source_id_list", _clean_source_id_list)(
        task.get("protected_source_ids") or task.get("provider_directory_protected_source_ids")
    )
    try:
        manifest = monolith_override("json", json).loads(
            monolith_attr("PROVIDER_DIRECTORY_ENDPOINT_ACQUISITION_MANIFEST_PATH").read_text(encoding="utf-8")
        )
    except (OSError, monolith_override("json", json).JSONDecodeError) as exc:
        raise RuntimeError("provider_directory_acquisition_manifest_unavailable") from exc
    entries = manifest.get("entries") if isinstance(manifest, dict) else None
    if not isinstance(entries, list):
        raise RuntimeError("provider_directory_acquisition_manifest_invalid")
    for entry in entries:
        if not isinstance(entry, dict):
            raise RuntimeError("provider_directory_acquisition_manifest_invalid")
        if entry.get("classification") in monolith_attr("PROVIDER_DIRECTORY_CATALOG_RETENTION_CLASSIFICATIONS"):
            configured_source_ids.extend(
                monolith_override("_clean_source_id_list", _clean_source_id_list)(entry.get("source_ids"))
            )
    configured_source_ids.extend(
        source_id
        for row in catalog_source_rows
        if monolith_attr("_canonical_base")(row.get("canonical_api_base") or row.get("api_base"))
        == monolith_override("anthem", anthem).API_BASE
        and (source_id := monolith_attr("_clean_text")(row.get("source_id")))
    )
    return sorted(set(configured_source_ids))


async def _delete_stale_provider_directory_source_catalog(
    current_source_ids: list[str],
    *,
    protected_source_ids: list[str] | tuple[str, ...] | None = None,
) -> dict[str, Any]:
    """Delete stale catalog rows only after every protected alias is verified."""
    retained_source_ids = sorted(
        {
            cleaned_source_id
            for source_id in current_source_ids
            if (cleaned_source_id := monolith_attr("_clean_text")(source_id))
        }
    )
    protected_ids = sorted(
        {
            monolith_attr("_clean_text")(source_id)
            for source_id in protected_source_ids or ()
            if monolith_attr("_clean_text")(source_id)
        }
    )
    existing_protected_ids, missing_protected_ids = await monolith_override(
        "_resolve_protected_catalog_source_ids", _resolve_protected_catalog_source_ids
    )(protected_ids)
    if missing_protected_ids:
        return {"deleted": {}, "protected_source_ids_missing": missing_protected_ids}
    retained_source_ids = sorted(set(retained_source_ids).union(existing_protected_ids))
    if not retained_source_ids:
        return {"deleted": {}, "protected_source_ids_missing": []}
    deleted_rows = await monolith_override("_delete_source_catalog_rows_except", _delete_source_catalog_rows_except)(
        retained_source_ids
    )
    return {"deleted": deleted_rows, "protected_source_ids_missing": []}


async def _resolve_protected_catalog_source_ids(
    protected_source_ids: list[str],
) -> tuple[set[str], list[str]]:
    """Resolve every protected alias or report the exact missing IDs."""
    if not protected_source_ids:
        return set(), []
    protected_source_records = await monolith_override("db", db).all(
        f"""
        SELECT source_id
          FROM {monolith_attr("_qt")(monolith_attr("_schema")(), monolith_override("ProviderDirectorySource", ProviderDirectorySource).__tablename__)}
         WHERE source_id = ANY(CAST(:source_ids AS varchar[]));
        """,
        source_ids=protected_source_ids,
    )
    existing_source_ids = {
        source_id
        for source_record in protected_source_records
        if (source_id := monolith_attr("_clean_text")(source_record.get("source_id")))
    }
    missing_source_ids = sorted(set(protected_source_ids) - existing_source_ids)
    return existing_source_ids, missing_source_ids


async def _delete_source_catalog_rows_except(
    retained_source_ids: list[str],
) -> dict[str, int]:
    """Delete source-catalog rows not owned by the retained aliases."""
    query_params_by_name = {
        "source_ids": sorted(
            monolith_override("source_selection", source_selection).RETAINED_SOURCE_IDS.union(retained_source_ids)
        )
    }
    deleted_row_counts_by_table: dict[str, int] = {}
    predicate = "NOT (source_id = ANY(CAST(:source_ids AS varchar[])))"
    for model in monolith_override("SOURCE_CATALOG_STALE_TABLE_MODELS", SOURCE_CATALOG_STALE_TABLE_MODELS):
        count = int(
            await monolith_override("db", db).status(
                f"""
                DELETE FROM {monolith_attr("_qt")(monolith_attr("_schema")(), model.__tablename__)}
                 WHERE {predicate};
                """,
                **query_params_by_name,
            )
            or 0
        )
        if count:
            deleted_row_counts_by_table[model.__tablename__] = count
    source_count = int(
        await monolith_override("db", db).status(
            f"""
            DELETE FROM {monolith_attr("_qt")(monolith_attr("_schema")(), monolith_override("ProviderDirectorySource", ProviderDirectorySource).__tablename__)}
             WHERE {predicate};
            """,
            **query_params_by_name,
        )
        or 0
    )
    if source_count:
        deleted_row_counts_by_table[
            monolith_override("ProviderDirectorySource", ProviderDirectorySource).__tablename__
        ] = source_count
    return deleted_row_counts_by_table


def _selected_resources(resources_input: Any) -> list[str]:
    if resources_input is None:
        return list(monolith_override("DEFAULT_RESOURCES", DEFAULT_RESOURCES))
    if isinstance(resources_input, str):
        resources_input = resources_input.strip()
        if not resources_input:
            return list(monolith_override("DEFAULT_RESOURCES", DEFAULT_RESOURCES))
        if resources_input.startswith(("[", "{")):
            try:
                resources_input = monolith_override("json", json).loads(resources_input)
            except monolith_override("json", json).JSONDecodeError as exc:
                raise ValueError(
                    "Provider Directory FHIR resources must be a valid JSON array or comma-separated string"
                ) from exc
            if not isinstance(resources_input, list):
                raise ValueError("Provider Directory FHIR resources JSON value must be an array")
    selected_resources = []
    if isinstance(resources_input, (list, tuple)):
        for index, resource_name in enumerate(resources_input):
            if not isinstance(resource_name, str):
                raise ValueError(
                    "Provider Directory FHIR resource at index "
                    f"{index} must be a string, got {type(resource_name).__name__}"
                )
            resource_name = resource_name.strip()
            if not resource_name:
                raise ValueError(f"Provider Directory FHIR resource at index {index} must not be empty")
            selected_resources.append(resource_name)
    elif isinstance(resources_input, str):
        for resource_name in resources_input.split(","):
            resource_name = resource_name.strip()
            if resource_name:
                selected_resources.append(resource_name)
    else:
        raise ValueError(
            "Provider Directory FHIR resources must be a list, tuple, JSON array, "
            f"or comma-separated string, got {type(resources_input).__name__}"
        )
    allowed_resource_names = set(monolith_override("DEFAULT_RESOURCES", DEFAULT_RESOURCES))
    unknown = sorted(set(selected_resources) - allowed_resource_names)
    if unknown:
        raise ValueError(f"Unsupported Provider Directory FHIR resources: {', '.join(unknown)}")
    return selected_resources


def _source_resource_fetch_order(
    source: dict[str, Any],
    requested_resources: list[str],
) -> list[str]:
    """Return the requested resources in the order appropriate for one source."""
    priority = monolith_attr("_source_metadata")(source).get("provider_directory_resource_fetch_order")
    if priority is not None:
        if (
            not isinstance(priority, list)
            or any(
                not isinstance(item, str) or item not in monolith_override("DEFAULT_RESOURCES", DEFAULT_RESOURCES)
                for item in priority
            )
            or len(set(priority)) != len(priority)
        ):
            raise ValueError("provider_directory_resource_fetch_order_invalid")
        return [item for item in priority if item in requested_resources] + [
            item for item in requested_resources if item not in priority
        ]
    api_base = monolith_attr("_canonical_base")(source.get("canonical_api_base") or source.get("api_base"))
    if api_base != monolith_attr("CIGNA_PROVIDER_DIRECTORY_BASE"):
        return list(requested_resources)
    foundational_resources = [
        resource_type for resource_type in requested_resources if resource_type != "PractitionerRole"
    ]
    practitioner_role_resources = [
        resource_type for resource_type in requested_resources if resource_type == "PractitionerRole"
    ]
    return foundational_resources + practitioner_role_resources


def _has_parallel_resource_transport(
    source_record: dict[str, Any],
    resource_types: tuple[str, ...],
    page_count: int,
    *,
    minimum_resources: int = 2,
) -> bool:
    return monolith_override("bulk_parallel", bulk_parallel).has_parallel_rest_transport(
        monolith_module(), source_record, resource_types, page_count, minimum_resources=minimum_resources
    )


def _has_bound_resource_scan_checkpoint(
    source_record: dict[str, Any],
    checkpoint_context: Any,
) -> bool:
    """Require one candidate-bound checkpoint identity for the source group."""
    if not isinstance(
        checkpoint_context, monolith_override("PaginationCheckpointContext", PaginationCheckpointContext)
    ):
        return False
    scoped_source_ids = source_record.get("_partition_checkpoint_source_ids")
    if isinstance(scoped_source_ids, str):
        scoped_source_ids = (scoped_source_ids,)
    if not scoped_source_ids:
        scoped_source_ids = (source_record.get("source_id"),)
    normalized_source_ids = tuple(
        sorted(
            {
                source_id
                for raw_source_id in scoped_source_ids
                if (source_id := monolith_attr("_clean_text")(raw_source_id))
            }
        )
    )
    return bool(
        normalized_source_ids
        and checkpoint_context.source_ids == normalized_source_ids
        and checkpoint_context.source_scope_hash
        and checkpoint_context.owner_run_id
        and checkpoint_context.acquisition_root_run_id
        and checkpoint_context.endpoint_id
        and checkpoint_context.dataset_id
        and checkpoint_context.lineage_verified
        and monolith_attr("_clean_text")(source_record.get("_endpoint_id")) == checkpoint_context.endpoint_id
        and monolith_attr("_clean_text")(source_record.get("_endpoint_dataset_id")) == checkpoint_context.dataset_id
    )


def _effective_resource_scan_concurrency(
    source_record: dict[str, Any],
    options: ResourceScanConcurrencyOptions,
) -> int:
    return monolith_override("bulk_parallel", bulk_parallel).effective_resource_concurrency(
        monolith_module(), source_record, options
    )


def _source_resource_scan_concurrency(source_record: dict[str, Any]) -> int:
    """Apply an optional lower source cap to the explicit request concurrency."""
    configured = monolith_attr("_source_metadata")(source_record).get("provider_directory_resource_scan_concurrency")
    return (
        monolith_override("MAX_RESOURCE_SCAN_CONCURRENCY", MAX_RESOURCE_SCAN_CONCURRENCY)
        if configured is None
        else monolith_override("_validated_resource_scan_concurrency", _validated_resource_scan_concurrency)(configured)
    )


def _partition_window_concurrency(source_record: dict[str, Any], request_url: str) -> int:
    return monolith_override("partition_window_concurrency", partition_window_concurrency)(
        monolith_module(), source_record, request_url
    )


def _is_bool_or_default(value: Any, default: bool) -> bool:
    if value is None or value == "":
        return default
    if isinstance(value, bool):
        return value
    text = str(value).strip().lower()
    if text in {"1", "true", "yes", "y", "on"}:
        return True
    if text in {"0", "false", "no", "n", "off"}:
        return False
    return bool(value)


def _is_publish_corroboration_enabled(value: Any) -> bool:
    return monolith_override("_is_bool_or_default", _is_bool_or_default)(
        value, monolith_attr("DEFAULT_PUBLISH_CORROBORATION_ENABLED")
    )


def _provider_directory_publish_artifact_targets(raw_targets: Any) -> set[str] | None:
    if raw_targets in (None, ""):
        return None
    if isinstance(raw_targets, str):
        target_values = raw_targets.split(",")
    elif isinstance(raw_targets, (bytes, bytearray, dict)) or not hasattr(raw_targets, "__iter__"):
        target_values = (raw_targets,)
    else:
        target_values = raw_targets

    selected_targets: set[str] = set()
    for target_candidate in target_values:
        target_text = monolith_attr("_clean_text")(target_candidate)
        if not target_text:
            continue
        normalized = target_text.strip().lower().replace("-", "_").replace(" ", "_")
        expanded = monolith_attr("PROVIDER_DIRECTORY_PUBLISH_ARTIFACT_TARGET_ALIASES").get(normalized)
        if expanded is not None:
            selected_targets.update(expanded)
            continue
        if normalized not in monolith_attr("PROVIDER_DIRECTORY_PUBLISH_ARTIFACT_TARGETS"):
            raise ValueError(
                "Unsupported Provider Directory publish_artifacts_targets value "
                f"{target_text!r}; expected one of "
                f"{', '.join(monolith_attr('PROVIDER_DIRECTORY_PUBLISH_ARTIFACT_TARGETS'))}"
            )
        selected_targets.add(normalized)
    return selected_targets or None


def is_provider_directory_publish_target_enabled(targets: set[str] | None, target: str) -> bool:
    """Return whether a publish artifact target should be emitted for this task."""
    return targets is None or target in targets


def _provider_directory_publish_target_skipped() -> dict[str, Any]:
    return {"skipped": True, "reason": "target_not_requested"}


def _int_or_default(value: Any, default: int) -> int:
    if value is None or value == "":
        return default
    return int(value)


def _env_int(name: str, default: int) -> int:
    value = monolith_override("os", os).getenv(name)
    if value is None or value == "":
        return default
    return int(value)


def _linked_resource_flush_rows() -> int:
    return monolith_attr("DEFAULT_LINKED_RESOURCE_FLUSH_ROWS")


def _partition_fetch_concurrency() -> int:
    return max(1, monolith_override("_env_int", _env_int)("HLTHPRT_PROVIDER_DIRECTORY_PARTITION_CONCURRENCY", 16))

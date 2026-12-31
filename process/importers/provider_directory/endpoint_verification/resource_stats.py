# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Resource fetch accounting, completion diagnostics, and source import metadata helpers."""

from __future__ import annotations

import json
from typing import Any

from db.models import db
from process import provider_directory_capped_partition as capped_partition
from process import provider_directory_fhir_response as fhir_response
from process import provider_directory_timestamp_recovery as timestamp_recovery
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.pagination import _sanitized_resource_diagnostics
from process.provider_directory_fetch_types import ResourceFetchResult
from process.provider_directory_fhir_census_execution import (
    CURRENT_VERSION_CENSUS_FETCH_MODE,
    SERVER_ISSUED_SUBSET_FETCH_MODE,
)

__all__ = (
    "_bulk_export_mode_metrics",
    "_empty_resource_stats",
    "_empty_subset_resource_stats",
    "_is_resource_fetch_complete_for_publish",
    "_record_bulk_export_fetch_stats",
    "_record_caresource_opaque_cursor_stats",
    "_record_current_version_census_stats",
    "_record_last_updated_partition_stats",
    "_record_page_prefetch_stats",
    "_record_pagination_cooldown_stats",
    "_record_resource_completion",
    "_record_resource_fetch_stats",
    "_resource_fetch_completeness_diagnostics",
    "_resource_fetch_diagnostic",
    "_resource_fetch_metric_total",
    "_resource_fetch_timing_diagnostic",
    "_safe_source_fetch_diagnostic",
    "_sanitized_server_issued_subset_execution_proof",
    "_server_issued_subset_coverage",
    "_server_issued_subset_internal_replay_evidence",
    "_update_source_resource_import_metadata",
)


def _empty_resource_stats() -> dict[str, Any]:
    """Return zeroed resource accounting for a source with no acquired rows."""

    return {
        "sources_attempted": 0,
        "sources_completed": 0,
        "sources_bounded": 0,
        "sources_failed": 0,
        "sources_empty": 0,
        "bulk_export_requested_sources": 0,
        "bulk_export_eligible_sources": 0,
        "bulk_export_ineligible_sources": 0,
        "bulk_export_checkpoint_blocked_sources": 0,
        "bulk_export_rest_fallback_sources": 0,
        "bulk_export_sources": 0,
        "plan_graph_complete_sources": 0,
        "collection_complete_sources": 0,
        "pages_fetched": 0,
        "rows_fetched": 0,
        "source_fetch_elapsed_ms": 0,
        "stream_write_elapsed_seconds": 0.0,
        "checkpoint_persist_elapsed_seconds": 0.0,
        "page_prefetch_eligible_sources": 0,
        "page_prefetch_started": 0,
        "page_prefetch_consumed": 0,
        "page_prefetch_discarded": 0,
        "page_prefetch_wait_seconds": 0.0,
        "pagination_cooldown_retries": 0,
        "pagination_cooldown_wait_seconds": 0.0,
        "pagination_cooldown_recovered_sources": 0,
        "pagination_cooldown_exhausted_sources": 0,
        "pagination_cooldown_deadline_blocked_sources": 0,
        "last_updated_partition_sources": 0,
        "last_updated_completeness_verified_sources": 0,
        "last_updated_unfiltered_pre": 0,
        "last_updated_ranged_root_pre": 0,
        "last_updated_exact_leaf_count_sum": 0,
        "last_updated_pass1_unique": 0,
        "last_updated_pass2_unique": 0,
        "last_updated_staged_candidate_count": 0,
        "last_updated_ranged_root_post": 0,
        "last_updated_unfiltered_post": 0,
        "caresource_opaque_cursor_sources": 0,
        "timestamp_recovery_traversal_completed_sources": 0,
        "caresource_opaque_cursor_verified_sources": 0,
        "caresource_opaque_cursor_pre_count": 0,
        "caresource_opaque_cursor_processed_rows": 0,
        "caresource_opaque_cursor_unique_candidate_rows": 0,
        "caresource_opaque_cursor_post_count": 0,
        "current_version_census_sources": 0,
        "current_version_census_verified_sources": 0,
        "current_version_census_pre_count": 0,
        "current_version_census_processed_rows": 0,
        "current_version_census_unique_candidate_rows": 0,
        "current_version_census_post_count": 0,
        **monolith_override("_empty_subset_resource_stats", _empty_subset_resource_stats)(),
    }


def _empty_subset_resource_stats() -> dict[str, int]:
    """Return explicit subset accounting without exact-census aliases."""

    return {
        "server_issued_subset_sources": 0,
        "server_issued_subset_verified_sources": 0,
        "server_issued_subset_traversal_completed_sources": 0,
        "server_issued_subset_advertised_pre": 0,
        "server_issued_subset_advertised_post": 0,
        "server_issued_subset_returned_unique": 0,
        "server_issued_subset_deficit": 0,
    }


def _bulk_export_mode_metrics(
    requested: bool,
    resource_fetch_stats: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    effective_resource_fetches = monolith_override("_resource_fetch_metric_total", _resource_fetch_metric_total)(
        resource_fetch_stats,
        "bulk_export_sources",
    )
    return {
        "requested": requested,
        "effective": effective_resource_fetches > 0,
        "requested_resource_fetches": monolith_override("_resource_fetch_metric_total", _resource_fetch_metric_total)(
            resource_fetch_stats,
            "bulk_export_requested_sources",
        ),
        "effective_resource_fetches": effective_resource_fetches,
        "ineligible_resource_fetches": monolith_override("_resource_fetch_metric_total", _resource_fetch_metric_total)(
            resource_fetch_stats,
            "bulk_export_ineligible_sources",
        ),
        "checkpoint_blocked_resource_fetches": monolith_override(
            "_resource_fetch_metric_total", _resource_fetch_metric_total
        )(resource_fetch_stats, "bulk_export_checkpoint_blocked_sources"),
        "rest_fallback_resource_fetches": monolith_override(
            "_resource_fetch_metric_total", _resource_fetch_metric_total
        )(resource_fetch_stats, "bulk_export_rest_fallback_sources"),
    }


def _resource_fetch_metric_total(
    resource_fetch_stats: dict[str, dict[str, Any]],
    metric_name: str,
) -> int:
    """Sum one numeric fetch metric across resource types."""
    return sum(int(fetch_stats.get(metric_name) or 0) for fetch_stats in resource_fetch_stats.values())


def _record_pagination_cooldown_stats(
    resource_stats: dict[str, Any],
    fetch_result: ResourceFetchResult,
) -> None:
    """Accumulate the bounded REST cooldown outcome for one fetch."""
    resource_stats["pagination_cooldown_retries"] += fetch_result.pagination_cooldown_retries
    resource_stats["pagination_cooldown_wait_seconds"] += fetch_result.pagination_cooldown_wait_seconds
    if fetch_result.is_pagination_cooldown_recovered:
        resource_stats["pagination_cooldown_recovered_sources"] += 1
    if fetch_result.is_pagination_cooldown_exhausted:
        resource_stats["pagination_cooldown_exhausted_sources"] += 1
    if fetch_result.is_pagination_cooldown_deadline_blocked:
        resource_stats["pagination_cooldown_deadline_blocked_sources"] += 1


def _record_last_updated_partition_stats(resource_stats: dict[str, Any], fetch_result: ResourceFetchResult) -> None:
    monolith_override("capped_partition", capped_partition).record_stats(
        monolith_module(), resource_stats, fetch_result
    )


def _record_caresource_opaque_cursor_stats(
    resource_stats: dict[str, Any],
    fetch_result: ResourceFetchResult,
) -> None:
    if fetch_result.fetch_mode != monolith_attr("CARESOURCE_OPAQUE_CURSOR_FETCH_MODE"):
        return
    resource_stats["caresource_opaque_cursor_sources"] += 1
    proof = fetch_result.fetch_diagnostic
    if not isinstance(proof, dict) or proof.get("verified") is not True:
        return
    resource_stats["caresource_opaque_cursor_verified_sources"] += 1
    for proof_field in (
        "pre_count",
        "processed_rows",
        "unique_candidate_rows",
        "post_count",
    ):
        proof_value = proof.get(proof_field)
        if isinstance(proof_value, int) and not isinstance(proof_value, bool):
            resource_stats[f"caresource_opaque_cursor_{proof_field}"] += proof_value


def _record_current_version_census_stats(
    resource_stats: dict[str, Any],
    fetch_result: ResourceFetchResult,
) -> None:
    if fetch_result.fetch_mode == monolith_override("SERVER_ISSUED_SUBSET_FETCH_MODE", SERVER_ISSUED_SUBSET_FETCH_MODE):
        resource_stats["server_issued_subset_sources"] += 1
        proof_by_field = fetch_result.fetch_diagnostic
        if not isinstance(proof_by_field, dict) or proof_by_field.get("verified") is not True:
            return
        resource_stats["server_issued_subset_verified_sources"] += 1
        for proof_field in (
            "advertised_pre",
            "advertised_post",
            "returned_unique",
            "deficit",
        ):
            proof_value = proof_by_field.get(proof_field)
            if type(proof_value) is int:
                resource_stats[f"server_issued_subset_{proof_field}"] += proof_value
        return
    if fetch_result.fetch_mode != monolith_override(
        "CURRENT_VERSION_CENSUS_FETCH_MODE", CURRENT_VERSION_CENSUS_FETCH_MODE
    ):
        return
    resource_stats["current_version_census_sources"] += 1
    proof_by_field = fetch_result.fetch_diagnostic
    if not isinstance(proof_by_field, dict) or proof_by_field.get("verified") is not True:
        return
    resource_stats["current_version_census_verified_sources"] += 1
    for proof_field in (
        "pre_count",
        "processed_rows",
        "unique_candidate_rows",
        "post_count",
    ):
        proof_value = proof_by_field.get(proof_field)
        if isinstance(proof_value, int) and not isinstance(proof_value, bool):
            resource_stats[f"current_version_census_{proof_field}"] += proof_value


def _record_page_prefetch_stats(
    resource_stats: dict[str, Any],
    fetch_result: ResourceFetchResult,
) -> None:
    """Accumulate nonsecret speculative-page lifecycle metrics."""
    if fetch_result.page_prefetch_eligible:
        resource_stats["page_prefetch_eligible_sources"] += 1
    resource_stats["page_prefetch_started"] += fetch_result.page_prefetch_started
    resource_stats["page_prefetch_consumed"] += fetch_result.page_prefetch_consumed
    resource_stats["page_prefetch_discarded"] += fetch_result.page_prefetch_discarded
    resource_stats["page_prefetch_wait_seconds"] += fetch_result.page_prefetch_wait_seconds


def _record_bulk_export_fetch_stats(
    resource_stats: dict[str, Any],
    fetch_result: ResourceFetchResult,
    bulk_export_selection: str | None,
) -> None:
    """Accumulate Bulk selection and REST fallback metrics."""

    if fetch_result.fetch_mode in {"bulk_export", "checkpointed_bulk_export"}:
        resource_stats["bulk_export_sources"] += 1
    requested_selections = {
        monolith_attr("BULK_EXPORT_SELECTION_SOURCE_INELIGIBLE"),
        monolith_attr("BULK_EXPORT_SELECTION_CHECKPOINT_REQUIRED"),
        monolith_attr("BULK_EXPORT_SELECTION_EFFECTIVE"),
    }
    if bulk_export_selection in requested_selections:
        resource_stats["bulk_export_requested_sources"] += 1
    if bulk_export_selection == monolith_attr("BULK_EXPORT_SELECTION_SOURCE_INELIGIBLE"):
        resource_stats["bulk_export_ineligible_sources"] += 1
    elif bulk_export_selection == monolith_attr("BULK_EXPORT_SELECTION_CHECKPOINT_REQUIRED"):
        resource_stats["bulk_export_checkpoint_blocked_sources"] += 1
    elif bulk_export_selection == monolith_attr("BULK_EXPORT_SELECTION_EFFECTIVE"):
        resource_stats["bulk_export_eligible_sources"] += 1
    if bulk_export_selection in requested_selections and fetch_result.fetch_mode in {
        "paged",
        "partitioned_paged",
        "checkpoint_complete",
    }:
        resource_stats["bulk_export_rest_fallback_sources"] += 1


def _record_resource_fetch_stats(
    resource_stats_by_type: dict[str, dict[str, Any]],
    resource_type: str,
    fetch_result: ResourceFetchResult,
    *,
    bulk_export_selection: str | None = None,
) -> None:
    """Accumulate one resource fetch's nonsecret operational metrics."""
    resource_stats = resource_stats_by_type.setdefault(
        resource_type,
        monolith_override("_empty_resource_stats", _empty_resource_stats)(),
    )
    resource_stats["sources_attempted"] += 1
    resource_stats["pages_fetched"] += fetch_result.pages_fetched
    resource_stats["rows_fetched"] += fetch_result.rows_fetched
    resource_stats["source_fetch_elapsed_ms"] += fetch_result.source_fetch_elapsed_ms
    resource_stats["stream_write_elapsed_seconds"] += fetch_result.stream_write_elapsed_seconds
    resource_stats["checkpoint_persist_elapsed_seconds"] += fetch_result.checkpoint_persist_elapsed_seconds
    monolith_override("_record_page_prefetch_stats", _record_page_prefetch_stats)(resource_stats, fetch_result)
    monolith_override("_record_pagination_cooldown_stats", _record_pagination_cooldown_stats)(
        resource_stats, fetch_result
    )
    if fetch_result.complete:
        resource_stats["sources_completed"] += 1
        if fetch_result.fetch_mode == monolith_override("timestamp_recovery", timestamp_recovery).FETCH_MODE:
            resource_stats["timestamp_recovery_traversal_completed_sources"] += 1
        elif fetch_result.fetch_mode == monolith_override(
            "SERVER_ISSUED_SUBSET_FETCH_MODE", SERVER_ISSUED_SUBSET_FETCH_MODE
        ):
            resource_stats["server_issued_subset_traversal_completed_sources"] += 1
        else:
            resource_stats["collection_complete_sources"] += 1
    if fetch_result.is_bounded:
        resource_stats["sources_bounded"] += 1
    if fetch_result.error:
        resource_stats["sources_failed"] += 1
    if fetch_result.complete and fetch_result.rows_fetched == 0:
        resource_stats["sources_empty"] += 1
    monolith_override("_record_last_updated_partition_stats", _record_last_updated_partition_stats)(
        resource_stats, fetch_result
    )
    monolith_override("_record_caresource_opaque_cursor_stats", _record_caresource_opaque_cursor_stats)(
        resource_stats, fetch_result
    )
    monolith_override("_record_current_version_census_stats", _record_current_version_census_stats)(
        resource_stats, fetch_result
    )
    monolith_override("_record_bulk_export_fetch_stats", _record_bulk_export_fetch_stats)(
        resource_stats,
        fetch_result,
        bulk_export_selection,
    )


def _is_resource_fetch_complete_for_publish(result: ResourceFetchResult) -> bool:
    """Delegate completion accounting to the shared response checks."""
    return monolith_override("fhir_response", fhir_response).is_resource_fetch_complete_for_publish(
        monolith_module(), result
    )


def _record_resource_completion(
    completion: dict[str, set[str]] | None, resource_type: str, source_ids: list[str], result: ResourceFetchResult
) -> None:
    """Delegate completion accounting to the shared response checks."""
    return monolith_override("fhir_response", fhir_response).record_resource_completion(
        monolith_module(), completion, resource_type, source_ids, result
    )


def _resource_fetch_timing_diagnostic(fetch_result: ResourceFetchResult) -> dict[str, Any]:
    """Return transport, persistence, and prefetch timings and counts."""
    return monolith_override("fhir_response", fhir_response).resource_fetch_timing_diagnostic(
        monolith_module(), fetch_result
    )


def _resource_fetch_completeness_diagnostics(fetch_result: ResourceFetchResult) -> dict[str, Any]:
    """Return mode-specific completeness proof fields."""
    return monolith_override("fhir_response", fhir_response).resource_fetch_completeness_diagnostics(
        monolith_module(), fetch_result
    )


def _sanitized_server_issued_subset_execution_proof(proof_by_field: Any) -> dict[str, Any] | None:
    """Exclude root-specific opaque-hop hashes from status diagnostics."""
    return monolith_override("fhir_response", fhir_response).sanitized_server_issued_subset_execution_proof(
        monolith_module(), proof_by_field
    )


def _server_issued_subset_internal_replay_evidence(proof_by_field: Any) -> dict[str, Any] | None:
    """Retain token-inclusive replay hashes only for sealed dataset evidence."""
    return monolith_override("fhir_response", fhir_response).server_issued_subset_internal_replay_evidence(
        monolith_module(), proof_by_field
    )


def _server_issued_subset_coverage(proof_by_field: Any) -> dict[str, Any] | None:
    """Return safe resource-level coverage without implying absent targets."""
    return monolith_override("fhir_response", fhir_response).server_issued_subset_coverage(
        monolith_module(), proof_by_field
    )


def _resource_fetch_diagnostic(fetch_result: ResourceFetchResult, *, rows_written: int) -> dict[str, Any]:
    """Return one resource fetch's nonsecret operational diagnostics."""
    return monolith_override("fhir_response", fhir_response).resource_fetch_diagnostic(
        monolith_module(), fetch_result, rows_written=rows_written
    )


def _safe_source_fetch_diagnostic(fetch_result: ResourceFetchResult) -> dict[str, Any] | None:
    """Hide source transport detail for reviewed cursor proof modes."""
    return monolith_override("fhir_response", fhir_response).safe_source_fetch_diagnostic(
        monolith_module(), fetch_result
    )


async def _update_source_resource_import_metadata(
    source_ids: list[str],
    *,
    run_id: str | None,
    diagnostics: dict[str, dict[str, Any]],
) -> None:
    if not run_id or not source_ids or not diagnostics:
        return
    payload = {
        "run_id": run_id,
        "observed_at": monolith_attr("_now")().isoformat(timespec="seconds") + "Z",
        "resources": monolith_override("_sanitized_resource_diagnostics", _sanitized_resource_diagnostics)(diagnostics),
    }
    payload_json = monolith_override("json", json).dumps(payload, sort_keys=True, default=str)
    for source_id in source_ids:
        await monolith_override("db", db).status(
            f"""
            UPDATE {monolith_attr("_qt")(monolith_attr("_schema")(), "provider_directory_source")}
               SET metadata_json = COALESCE(metadata_json::jsonb, '{{}}'::jsonb)
                                   || jsonb_build_object('last_resource_import', CAST(:payload AS jsonb)),
                   updated_at = now()
             WHERE source_id = :source_id;
            """,
            payload=payload_json,
            source_id=source_id,
        )

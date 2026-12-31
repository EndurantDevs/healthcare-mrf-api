# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Resource-import source-group preparation, cancellation, replay, and terminal abandonment."""

from __future__ import annotations

import asyncio
import contextlib
import re
from collections.abc import Mapping
from typing import Any

from process import provider_directory_import_completion as import_completion_policy
from process import provider_directory_uhc_scan as uhc_scan
from process.control_cancel import ImportCancelledError, raise_if_cancelled
from process.importers.provider_directory.compat import (
    monolith_attr,
    monolith_logger,
    monolith_module,
    monolith_override,
)
from process.importers.provider_directory.ingestion.dataset_candidates import _endpoint_dataset_selected_resources
from process.importers.provider_directory.ingestion.dataset_preparation import (
    _finalized_endpoint_dataset_metadata,
    _prepare_endpoint_dataset_candidate,
)
from process.importers.provider_directory.ingestion.dataset_proof import _mark_endpoint_dataset_candidate
from process.importers.provider_directory.ingestion.dataset_validation import (
    _clear_finalized_endpoint_dataset_pagination_checkpoints,
    _finalize_endpoint_dataset_candidate,
)
from process.importers.provider_directory.options import (
    ResourceImportControlPlaneFailure as ResourceImportControlPlaneFailure,
)
from process.importers.provider_directory.options import ResourceImportGroupFailure as ResourceImportGroupFailure
from process.importers.provider_directory.pagination import (
    _SERVER_ISSUED_SUBSET_INTERNAL_REPLAY_KEY as _SERVER_ISSUED_SUBSET_INTERNAL_REPLAY_KEY,
)
from process.importers.provider_directory.pagination import EndpointDatasetCandidate as EndpointDatasetCandidate
from process.importers.provider_directory.pagination import (
    ProviderDirectoryPaginationTerminalFailure as ProviderDirectoryPaginationTerminalFailure,
)
from process.importers.provider_directory.pagination import (
    _PaginationCheckpointGuardLease as _PaginationCheckpointGuardLease,
)
from process.provider_directory_fetch_types import PaginationCheckpointContext
from process.provider_directory_fhir_census_binding import (
    CurrentVersionCensusContract,
    current_version_census_contract,
    validated_current_version_census_count_map,
)
from process.provider_directory_fhir_census_execution import (
    CURRENT_VERSION_CENSUS_FETCH_MODE,
    SERVER_ISSUED_SUBSET_FETCH_MODE,
    validated_current_version_census_completed_proof,
)

__all__ = (
    "ResourceImportGroupResult",
    "_abandon_terminal_reviewed_subset_without_masking",
    "_diagnostic_validation_proof",
    "_diagnostics_with_persisted_subset_replay",
    "_finalize_candidate_and_clear_checkpoints",
    "_finalized_endpoint_dataset_import_summary",
    "_has_expired_cursor_abandonment_evidence",
    "_is_finalized_endpoint_dataset_candidate",
    "_mark_failed_endpoint_dataset_without_masking",
    "_prepare_resource_import_source_group",
    "_provider_directory_progress_counts_snapshot",
    "_published_endpoint_dataset_import_summary",
    "_raise_if_resource_import_cancelled",
    "_replay_finalized_candidate_after_cancellation",
    "_replay_finalized_candidate_and_clear_checkpoints",
    "_resource_group_pagination_checkpoint_context",
    "_resource_import_failure_source_id",
    "_resource_import_group_failure",
    "_retain_and_abandon_terminal_failure",
    "_retain_terminal_import_failure",
    "_validate_and_finalize_import_candidate",
    "_validate_current_version_census_diagnostics",
    "_validated_census_diagnostic_count",
)


async def _prepare_resource_import_source_group(
    source_records: list[dict[str, Any]],
    resources: list[str],
    *,
    run_id: str | None,
    retry_of_run_id: str | None,
    pagination_root_run_id: str | None,
    is_checkpointing_enabled: bool,
    restart_expired_current_census_slice: bool = True,
    allow_retained_pagination_reset: bool = True,
) -> tuple[list[dict[str, Any]], EndpointDatasetCandidate | None]:
    checkpoint_context = monolith_override(
        "_resource_group_pagination_checkpoint_context", _resource_group_pagination_checkpoint_context
    )(
        source_records,
        run_id=run_id,
        retry_of_run_id=retry_of_run_id,
        pagination_root_run_id=pagination_root_run_id,
        is_checkpointing_enabled=is_checkpointing_enabled,
        restart_expired_current_census_slice=restart_expired_current_census_slice,
        allow_retained_pagination_reset=allow_retained_pagination_reset,
    )
    dataset_resources = monolith_override("_endpoint_dataset_selected_resources", _endpoint_dataset_selected_resources)(
        source_records, resources
    )
    checkpoint_context = await monolith_override("uhc_scan", uhc_scan).resolve_retained_checkpoint_context(
        monolith_module(), source_records, dataset_resources, checkpoint_context
    )
    candidate = await monolith_override("_prepare_endpoint_dataset_candidate", _prepare_endpoint_dataset_candidate)(
        source_records,
        dataset_resources,
        run_id=run_id,
        retry_of_run_id=retry_of_run_id,
        pagination_root_run_id=pagination_root_run_id,
        checkpoint_context=checkpoint_context,
    )
    prepared_source_records = [dict(source_record) for source_record in source_records]
    checkpoint_owner_run_id = pagination_root_run_id or retry_of_run_id or run_id
    if candidate is not None:
        checkpoint_context = candidate.checkpoint_context
    for source_record in prepared_source_records:
        if candidate is not None:
            source_record["_endpoint_id"] = candidate.endpoint_id
            source_record["_endpoint_dataset_id"] = candidate.dataset_id
            source_record["_resource_hash_contract"] = candidate.resource_hash_contract
            if (proof_resource_scope := monolith_attr("_candidate_proof_resource_scope")(candidate)) is not None:
                source_record["_proof_resource_scope"] = list(proof_resource_scope)
            if candidate.semantic_projection_as_of is not None:
                source_record["_semantic_projection_as_of"] = candidate.semantic_projection_as_of
        if checkpoint_context is not None:
            source_record["_pagination_checkpoint_context"] = checkpoint_context
        if checkpoint_owner_run_id:
            source_record["_partition_checkpoint_owner_run_id"] = checkpoint_owner_run_id
    return prepared_source_records, candidate


def _resource_group_pagination_checkpoint_context(
    source_records: list[dict[str, Any]],
    *,
    run_id: str | None,
    retry_of_run_id: str | None,
    pagination_root_run_id: str | None,
    is_checkpointing_enabled: bool,
    restart_expired_current_census_slice: bool = True,
    allow_retained_pagination_reset: bool = True,
) -> PaginationCheckpointContext | None:
    if not is_checkpointing_enabled:
        return None
    source_id_values = sorted(source_record["source_id"] for source_record in source_records)
    return monolith_attr("_pagination_checkpoint_context")(
        monolith_attr("_scoped_partition_source_record")(source_records, source_id_values),
        source_id_values,
        run_id=run_id,
        retry_of_run_id=retry_of_run_id,
        pagination_root_run_id=pagination_root_run_id,
        restart_expired_current_census_slice=restart_expired_current_census_slice,
        allow_retained_pagination_reset=allow_retained_pagination_reset,
    )


ResourceImportGroupResult = tuple[
    list[str],
    dict[str, dict[str, Any]],
    dict[str, int],
    dict[str, int],
    dict[str, dict[str, Any]],
    dict[str, int],
    dict[str, list[str]],
]


async def _raise_if_resource_import_cancelled(
    cancel_ctx: dict[str, Any] | None,
    cancel_task: dict[str, Any] | None,
) -> None:
    """Preserve cancellation while classifying its backend outage as global."""
    if cancel_ctx is None:
        return
    asyncio_mod = monolith_override("asyncio", asyncio)
    import_cancelled_cls = monolith_override("ImportCancelledError", ImportCancelledError)
    try:
        await monolith_override("raise_if_cancelled", raise_if_cancelled)(cancel_ctx, cancel_task)
    except asyncio_mod.CancelledError, import_cancelled_cls:
        raise
    except Exception as failure:
        raise monolith_override("ResourceImportControlPlaneFailure", ResourceImportControlPlaneFailure)(
            "provider_directory_cancellation_probe_failed"
        ) from failure


def _resource_import_failure_source_id(raw_source_id: Any) -> str:
    """Return a bounded, log-safe source identity for aggregate errors."""
    source_id = monolith_attr("_clean_text")(raw_source_id) or "unknown-source"
    return re.sub(r"[^A-Za-z0-9_.-]", "_", source_id)[:128]


def _resource_import_group_failure(
    source_records: list[dict[str, Any]],
    failure: Exception,
) -> ResourceImportGroupFailure:
    """Convert a source-local exception into a deterministic safe result."""
    source_ids = tuple(
        sorted(
            {
                monolith_override("_resource_import_failure_source_id", _resource_import_failure_source_id)(
                    source.get("source_id")
                )
                for source in source_records
            }
        )
    )
    error_type = type(failure).__name__
    monolith_logger().warning(
        "Provider Directory source group failed: source_ids=%s error_type=%s",
        ",".join(source_ids),
        error_type,
    )
    return monolith_override("ResourceImportGroupFailure", ResourceImportGroupFailure)(
        source_ids=source_ids,
        error_type=error_type,
    )


def _finalized_endpoint_dataset_import_summary(
    candidate: EndpointDatasetCandidate,
    resource_completion: dict[str, set[str]] | None = None,
) -> ResourceImportGroupResult:
    return monolith_override("import_completion_policy", import_completion_policy).finalized_import_summary(
        monolith_module(), candidate, resource_completion
    )


def _is_finalized_endpoint_dataset_candidate(
    candidate: EndpointDatasetCandidate | None,
) -> bool:
    return bool(
        candidate is not None
        and (
            candidate.already_validated
            or candidate.already_published
            or candidate.verification_terminal_status
            in {
                monolith_attr("ENDPOINT_DATASET_VERIFICATION_BASELINE"),
                monolith_attr("ENDPOINT_DATASET_VERIFICATION_MISMATCH"),
            }
        )
    )


async def _replay_finalized_candidate_and_clear_checkpoints(
    candidate: EndpointDatasetCandidate,
    resource_completion: dict[str, set[str]] | None,
    source_records: list[dict[str, Any]] | None = None,
) -> ResourceImportGroupResult:
    """Return replay proof and retire its completed acquisition checkpoints."""
    is_verification_mismatch = candidate.verification_terminal_status == (
        monolith_attr("ENDPOINT_DATASET_VERIFICATION_MISMATCH")
    )
    import_summary = monolith_override(
        "_finalized_endpoint_dataset_import_summary", _finalized_endpoint_dataset_import_summary
    )(
        candidate,
        None if is_verification_mismatch else resource_completion,
    )
    if source_records is not None:
        finalized_metadata, _state_name = monolith_override(
            "_finalized_endpoint_dataset_metadata", _finalized_endpoint_dataset_metadata
        )(candidate)
        monolith_override("_validate_current_version_census_diagnostics", _validate_current_version_census_diagnostics)(
            source_records,
            monolith_override("_diagnostics_with_persisted_subset_replay", _diagnostics_with_persisted_subset_replay)(
                import_summary[1],
                finalized_metadata,
            ),
        )
    from process.provider_directory_generic_source_artifacts import publish_source_candidate

    if not is_verification_mismatch:
        await publish_source_candidate(monolith_module(), candidate)
    await monolith_override(
        "_clear_finalized_endpoint_dataset_pagination_checkpoints",
        _clear_finalized_endpoint_dataset_pagination_checkpoints,
    )(
        candidate,
        None,
    )
    if is_verification_mismatch:
        raise RuntimeError("provider_directory_endpoint_dataset_verification_mismatch")
    return import_summary


async def _replay_finalized_candidate_after_cancellation(
    candidate: EndpointDatasetCandidate,
    resource_completion: dict[str, set[str]] | None,
    source_records: list[dict[str, Any]],
    cancellation: Any,
) -> ResourceImportGroupResult:
    """Fence replay cleanup behind the shared cancellation authority."""
    await cancellation.check()
    if not any(
        monolith_override("current_version_census_contract", current_version_census_contract)(source_record) is not None
        for source_record in source_records
    ):
        return await monolith_override(
            "_replay_finalized_candidate_and_clear_checkpoints", _replay_finalized_candidate_and_clear_checkpoints
        )(
            candidate,
            resource_completion,
        )
    return await monolith_override(
        "_replay_finalized_candidate_and_clear_checkpoints", _replay_finalized_candidate_and_clear_checkpoints
    )(
        candidate,
        resource_completion,
        source_records,
    )


async def _finalize_candidate_and_clear_checkpoints(
    candidate: EndpointDatasetCandidate | None,
    diagnostics_by_resource: dict[str, dict[str, Any]],
) -> None:
    """Validate a candidate before retiring its acquisition checkpoints."""
    finalization = await monolith_override(
        "_finalize_endpoint_dataset_candidate", _finalize_endpoint_dataset_candidate
    )(
        candidate,
        diagnostics_by_resource,
    )
    await monolith_override(
        "_clear_finalized_endpoint_dataset_pagination_checkpoints",
        _clear_finalized_endpoint_dataset_pagination_checkpoints,
    )(
        candidate,
        finalization,
    )
    if finalization and finalization.get("status") == (monolith_attr("ENDPOINT_DATASET_VERIFICATION_MISMATCH")):
        raise RuntimeError("provider_directory_endpoint_dataset_verification_mismatch")


def _diagnostic_validation_proof(
    contract: CurrentVersionCensusContract,
    diagnostic_by_field: Mapping[str, Any],
    proof_by_field: dict[str, Any],
) -> dict[str, Any]:
    """Rejoin token-specific replay only for internal v3 validation."""

    if not contract.is_server_issued_subset_v3:
        return proof_by_field
    replay_evidence = diagnostic_by_field.get(
        monolith_override("_SERVER_ISSUED_SUBSET_INTERNAL_REPLAY_KEY", _SERVER_ISSUED_SUBSET_INTERNAL_REPLAY_KEY)
    )
    if not isinstance(replay_evidence, Mapping):
        return proof_by_field
    return {
        **proof_by_field,
        "continuation_hop_sha256": replay_evidence.get("continuation_hop_sha256"),
    }


def _validated_census_diagnostic_count(
    contract: CurrentVersionCensusContract,
    resource_type: str,
    diagnostic_by_field: Mapping[str, Any],
) -> int:
    """Validate one terminal diagnostic and return its stable pre-count."""

    expected_fetch_mode = (
        monolith_override("SERVER_ISSUED_SUBSET_FETCH_MODE", SERVER_ISSUED_SUBSET_FETCH_MODE)
        if contract.is_server_issued_subset_v3
        else monolith_override("CURRENT_VERSION_CENSUS_FETCH_MODE", CURRENT_VERSION_CENSUS_FETCH_MODE)
    )
    diagnostic_key = (
        "server_issued_subset_completeness"
        if contract.is_server_issued_subset_v3
        else "current_version_census_completeness"
    )
    proof_by_field = diagnostic_by_field.get(diagnostic_key)
    if diagnostic_by_field.get("fetch_mode") != expected_fetch_mode or not isinstance(proof_by_field, dict):
        raise RuntimeError("provider_directory_current_version_census_proof_incomplete")
    try:
        validated_proof_by_field = monolith_override(
            "validated_current_version_census_completed_proof", validated_current_version_census_completed_proof
        )(
            monolith_override("_diagnostic_validation_proof", _diagnostic_validation_proof)(
                contract,
                diagnostic_by_field,
                proof_by_field,
            ),
            contract,
            resource_type,
            rows_processed=diagnostic_by_field.get("rows_fetched"),
            pages_processed=diagnostic_by_field.get("pages_fetched"),
        )
    except ValueError as exc:
        raise RuntimeError("provider_directory_current_version_census_proof_incomplete") from exc
    return validated_proof_by_field["pre_count"]


def _validate_current_version_census_diagnostics(
    source_records: list[dict[str, Any]],
    diagnostics_by_resource: dict[str, dict[str, Any]],
) -> None:
    """Require a terminal identity-bound proof for every selected family."""

    bound_sources = [
        source_record
        for source_record in source_records
        if monolith_override("current_version_census_contract", current_version_census_contract)(source_record)
        is not None
    ]
    if not bound_sources:
        return
    if len(bound_sources) != 1 or len(source_records) != 1:
        raise RuntimeError("provider_directory_current_version_census_source_group_invalid")
    contract = monolith_override("current_version_census_contract", current_version_census_contract)(bound_sources[0])
    assert contract is not None
    if set(diagnostics_by_resource) != set(contract.resources):
        raise RuntimeError("provider_directory_current_version_census_diagnostics_incomplete")
    count_by_resource = {
        resource_type: monolith_override("_validated_census_diagnostic_count", _validated_census_diagnostic_count)(
            contract,
            resource_type,
            diagnostics_by_resource[resource_type],
        )
        for resource_type in contract.resources
    }
    monolith_override("validated_current_version_census_count_map", validated_current_version_census_count_map)(
        contract, count_by_resource
    )


def _diagnostics_with_persisted_subset_replay(
    diagnostics_by_resource: Mapping[str, Any],
    metadata: Any,
) -> dict[str, dict[str, Any]]:
    """Reattach sealed per-root hashes only for internal replay validation."""

    diagnostics_by_resource = {
        resource_type: dict(diagnostic)
        for resource_type, diagnostic in diagnostics_by_resource.items()
        if isinstance(diagnostic, Mapping)
    }
    if not isinstance(metadata, Mapping):
        return diagnostics_by_resource
    replay_evidence = metadata.get(monolith_attr("SERVER_ISSUED_SUBSET_REPLAY_EVIDENCE_KEY"))
    replay_resources = replay_evidence.get("resources") if isinstance(replay_evidence, Mapping) else None
    if not isinstance(replay_resources, Mapping):
        return diagnostics_by_resource
    for resource_type, diagnostic in diagnostics_by_resource.items():
        replay_resource = replay_resources.get(resource_type)
        if isinstance(replay_resource, Mapping):
            diagnostic[
                monolith_override(
                    "_SERVER_ISSUED_SUBSET_INTERNAL_REPLAY_KEY", _SERVER_ISSUED_SUBSET_INTERNAL_REPLAY_KEY
                )
            ] = {"continuation_hop_sha256": replay_resource.get("continuation_hop_sha256")}
    return diagnostics_by_resource


async def _validate_and_finalize_import_candidate(
    candidate: EndpointDatasetCandidate | None,
    source_records: list[dict[str, Any]],
    diagnostics_by_resource: dict[str, dict[str, Any]],
    cancellation: Any,
) -> None:
    """Validate a reviewed traversal before finalizing its retained candidate."""

    await cancellation.check()
    monolith_override("_validate_current_version_census_diagnostics", _validate_current_version_census_diagnostics)(
        source_records,
        diagnostics_by_resource,
    )
    await cancellation.check()
    await monolith_override("_finalize_candidate_and_clear_checkpoints", _finalize_candidate_and_clear_checkpoints)(
        candidate,
        diagnostics_by_resource,
    )


def _published_endpoint_dataset_import_summary(
    candidate: EndpointDatasetCandidate,
) -> ResourceImportGroupResult:
    """Retain the published-only helper name for focused callers."""
    return monolith_override("_finalized_endpoint_dataset_import_summary", _finalized_endpoint_dataset_import_summary)(
        candidate
    )


async def _mark_failed_endpoint_dataset_without_masking(
    candidate: EndpointDatasetCandidate | None,
    diagnostics_by_resource: dict[str, dict[str, Any]],
    failure: BaseException,
) -> None:
    if candidate is None:
        return
    try:
        await monolith_override("_mark_endpoint_dataset_candidate", _mark_endpoint_dataset_candidate)(
            candidate,
            monolith_attr("ENDPOINT_DATASET_FAILED"),
            diagnostics_by_resource,
            error=monolith_attr("_short_error")(failure),
        )
    except Exception:
        monolith_logger().exception(
            "Failed to mark Provider Directory endpoint dataset %s failed",
            candidate.dataset_id,
        )


async def _retain_terminal_import_failure(
    candidate: EndpointDatasetCandidate | None,
    source_records: list[dict[str, Any]],
    run_id: str | None,
    failure: ProviderDirectoryPaginationTerminalFailure,
) -> None:
    """Retain terminal diagnostics and fail the candidate without masking."""

    source_ids = sorted(
        {
            source_id
            for source_record in source_records
            if (source_id := monolith_attr("_clean_text")(source_record.get("source_id")))
        }
    )
    try:
        await monolith_attr("_update_source_resource_import_metadata")(
            source_ids,
            run_id=run_id,
            diagnostics=failure.diagnostics_by_resource,
        )
    except Exception:
        monolith_logger().exception("Failed to retain terminal Provider Directory source diagnostics")
    await monolith_override(
        "_mark_failed_endpoint_dataset_without_masking", _mark_failed_endpoint_dataset_without_masking
    )(
        candidate,
        failure.diagnostics_by_resource,
        failure,
    )


def _has_expired_cursor_abandonment_evidence(
    diagnostics_by_resource: Mapping[str, Any],
    resource_types: tuple[str, ...],
) -> bool:
    """Return whether every resource satisfies the closed HTTP-410 contract."""

    from process.provider_directory_fhir_subset_abandonment_contract import (
        ReviewedSubsetAbandonmentError,
        validated_terminal_diagnostics,
    )

    try:
        validated_terminal_diagnostics(
            diagnostics_by_resource,
            resource_types,
        )
    except ReviewedSubsetAbandonmentError:
        return False
    return True


async def _abandon_terminal_reviewed_subset_without_masking(
    source_records: list[dict[str, Any]],
    failure: ProviderDirectoryPaginationTerminalFailure,
    guard_lease: _PaginationCheckpointGuardLease | None,
) -> None:
    """Seal only the checked-in reviewed v3 root under its worker lock."""

    if len(source_records) != 1:
        return
    source_record = source_records[0]
    census_contract = monolith_override("current_version_census_contract", current_version_census_contract)(
        source_record
    )
    canonical_api_base = monolith_attr("_canonical_base")(
        source_record.get("canonical_api_base") or source_record.get("api_base")
    )
    if (
        census_contract is None
        or not census_contract.is_server_issued_subset_v3
        or set(failure.diagnostics_by_resource) != set(census_contract.resources)
        or not monolith_override("_has_expired_cursor_abandonment_evidence", _has_expired_cursor_abandonment_evidence)(
            failure.diagnostics_by_resource,
            tuple(sorted(census_contract.resources)),
        )
        or guard_lease is None
        or not guard_lease.is_held
        or guard_lease.context.canonical_api_base != canonical_api_base
    ):
        return
    try:
        from process.provider_directory_fhir_manual_catalog import (
            reviewed_manual_census_source_id,
        )
        from process.provider_directory_fhir_subset_abandonment_store import (
            sync_reviewed_subset_abandonment_transaction,
        )

        expected_source_id = reviewed_manual_census_source_id()
        if monolith_attr("_clean_text")(source_record.get("source_id")) != expected_source_id:
            return
        async with (
            guard_lease.transaction()
            if guard_lease.transaction is not None
            else monolith_override("contextlib", contextlib).nullcontext(guard_lease.database) as database
        ):
            await sync_reviewed_subset_abandonment_transaction(
                database,
                expected_source_id,
                tuple(sorted(census_contract.resources)),
                held_pagination_guard_key=guard_lease.lock_key,
            )
    except (
        monolith_override("asyncio", asyncio).CancelledError,
        monolith_override("ImportCancelledError", ImportCancelledError),
    ):
        raise
    except Exception:
        monolith_logger().exception("Failed to seal terminal reviewed Provider Directory subset evidence")


async def _retain_and_abandon_terminal_failure(
    candidate: EndpointDatasetCandidate | None,
    source_records: list[dict[str, Any]],
    run_id: str | None,
    failure: ProviderDirectoryPaginationTerminalFailure,
    guard_lease: _PaginationCheckpointGuardLease | None,
) -> None:
    """Persist terminal diagnostics and seal before releasing the guard."""

    await monolith_override("_retain_terminal_import_failure", _retain_terminal_import_failure)(
        candidate,
        source_records,
        run_id,
        failure,
    )
    await monolith_override(
        "_abandon_terminal_reviewed_subset_without_masking", _abandon_terminal_reviewed_subset_without_masking
    )(
        source_records,
        failure,
        guard_lease,
    )


def _provider_directory_progress_counts_snapshot(
    completed_count_by_resource: Mapping[str, int],
    active_count_by_group: Mapping[int, Mapping[str, int]],
    high_water_by_resource: dict[str, int],
) -> dict[str, int]:
    """Preserve row-count movement across partial-to-complete handoffs."""
    current_count_by_resource = dict(completed_count_by_resource)
    for partial_count_by_resource in active_count_by_group.values():
        for resource_type, row_count in partial_count_by_resource.items():
            current_count_by_resource[resource_type] = current_count_by_resource.get(resource_type, 0) + row_count
    for resource_type, row_count in current_count_by_resource.items():
        high_water_by_resource[resource_type] = max(
            row_count,
            high_water_by_resource.get(resource_type, 0),
        )
    return dict(high_water_by_resource)

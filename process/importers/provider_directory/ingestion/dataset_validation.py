# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Endpoint dataset validation metadata, persistence, finalization, and checkpoint cleanup."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import replace
from typing import Any

from db.models import ProviderDirectoryEndpointDataset, db
from process import provider_directory_import_completion as import_completion_policy
from process import provider_directory_incremental_baseline as incremental_baseline
from process import provider_directory_stage2_progress as stage2_progress
from process import provider_directory_subset_coverage as subset_coverage
from process.importers.provider_directory.compat import (
    monolith_attr,
    monolith_logger,
    monolith_module,
    monolith_override,
)
from process.importers.provider_directory.ingestion.checkpoints import _pagination_checkpoint_table_ref
from process.importers.provider_directory.ingestion.dataset_proof import (
    _acquiring_uhc_metadata,
    _candidate_endpoint_dataset_content_proof,
    _endpoint_dataset_publication_metadata,
    _endpoint_dataset_source_summary,
    _outcome_resource_count_proof,
)
from process.importers.provider_directory.ingestion.dataset_storage import (
    _build_endpoint_dataset_serving_relations,
    _lock_endpoint_dataset_for_validation,
    _locked_twin_root_verification_decision,
    _retire_matched_twin_root_baseline_payload,
    _store_endpoint_dataset_verification_result,
    _subset_admission_seal_metadata,
    _subset_admission_summary_projection,
    _validated_endpoint_bulk_transaction_times,
)
from process.importers.provider_directory.pagination import (
    _SERVER_ISSUED_SUBSET_INTERNAL_REPLAY_KEY as _SERVER_ISSUED_SUBSET_INTERNAL_REPLAY_KEY,
)
from process.importers.provider_directory.pagination import EndpointDatasetCandidate as EndpointDatasetCandidate
from process.importers.provider_directory.pagination import EndpointDatasetContentProof as EndpointDatasetContentProof
from process.importers.provider_directory.publication import ENDPOINT_DATASET_PUBLISHED as ENDPOINT_DATASET_PUBLISHED
from process.importers.provider_directory.publication import _coerce_rowcount as _coerce_rowcount
from process.provider_directory_admission_seal import (
    ProviderDirectoryAdmissionSeal,
    admission_seal_from_validated_metadata,
)
from process.provider_directory_fhir_subset_completion import (
    SERVER_ISSUED_SUBSET_REQUIRED_VERSION,
    build_subset_completion_proof,
    build_subset_replay_evidence,
)
from process.provider_directory_proof_store import (
    PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY,
    ProviderDirectoryStoredProofOptions,
    delete_dataset_proof_shards,
    validate_stored_dataset_proof_metadata,
)
from process.provider_directory_source_checkpoint_control import source_checkpoint_transaction
from process.provider_directory_source_summary import (
    SOURCE_SUMMARY_FHIR_SEMANTIC_CONTRACT_ID,
    SOURCE_SUMMARY_METADATA_KEY,
    SOURCE_SUMMARY_UHC_SEMANTIC_CONTRACT_ID,
    validate_fhir_source_summary,
)
from process.uhc_canonical_proof import (
    UHC_CANONICAL_CONTENT_PROOF_METADATA_KEY,
    UhcCanonicalProofError,
    validate_uhc_canonical_content_proof,
)
from process.uhc_final_publication_contract import PROVIDER_DIRECTORY_OUTCOME_RESOURCE_COUNTS_METADATA_KEY
from process.uhc_retained_summary_contract import (
    UHC_RETAINED_PUBLICATION_METADATA_KEY,
    UHC_RETAINED_SUMMARY_INPUT_METADATA_KEY,
    UhcRetainedDatasetError,
    validate_uhc_summary_input,
)

__all__ = (
    "_clear_finalized_dataset_checkpoints",
    "_clear_finalized_endpoint_dataset_pagination_checkpoints",
    "_content_proof_with_subset_completion",
    "_dataset_validation_metadata",
    "_endpoint_dataset_source_summary_metadata",
    "_endpoint_dataset_validation_proofs",
    "_finalize_endpoint_dataset_candidate",
    "_persist_endpoint_dataset_validation",
    "_store_dataset_validation_state",
    "_subset_dataset_coverage_metadata",
    "_subset_replay_metadata",
    "_subset_resource_coverage_map",
    "_subset_unresolved_relation_counts",
    "_validate_artifact_selection_receipt_summary",
    "_validated_stored_content_proof_metadata",
    "_validated_uhc_source_summary_metadata",
    "_with_subset_admission_summary",
)


async def _endpoint_dataset_validation_proofs(
    connection: Any,
    candidate: EndpointDatasetCandidate,
    diagnostics: dict[str, dict[str, Any]] | None = None,
) -> tuple[
    EndpointDatasetContentProof,
    dict[str, dict[str, Any]],
    str,
    dict[str, Any],
    list[str],
]:
    content_proof = await monolith_override(
        "_candidate_endpoint_dataset_content_proof", _candidate_endpoint_dataset_content_proof
    )(
        connection,
        candidate,
    )
    content_proof = monolith_override("_content_proof_with_subset_completion", _content_proof_with_subset_completion)(
        candidate,
        diagnostics or {},
        content_proof,
    )
    final_status, verification_metadata, mismatch_fields = await monolith_override(
        "_locked_twin_root_verification_decision", _locked_twin_root_verification_decision
    )(connection, candidate, content_proof)
    relation_proof_by_name = {}
    if final_status == monolith_attr("ENDPOINT_DATASET_VALIDATED"):
        async with monolith_override("stage2_progress", stage2_progress).track_stage2_step(
            "serving_relations", candidate.dataset_id, monolith_logger()
        ):
            relation_proof_by_name = await monolith_override(
                "_build_endpoint_dataset_serving_relations", _build_endpoint_dataset_serving_relations
            )(connection, candidate)
    return (
        content_proof,
        relation_proof_by_name,
        final_status,
        verification_metadata,
        mismatch_fields,
    )


def _content_proof_with_subset_completion(
    candidate: EndpointDatasetCandidate,
    diagnostics: dict[str, dict[str, Any]],
    content_proof: EndpointDatasetContentProof,
) -> EndpointDatasetContentProof:
    """Attach the canonical v3 proof only for a marker-bound full resource set."""

    if candidate.completion_proof_required_version is None:
        return content_proof
    if (
        candidate.completion_proof_required_version
        != monolith_override("SERVER_ISSUED_SUBSET_REQUIRED_VERSION", SERVER_ISSUED_SUBSET_REQUIRED_VERSION)
        or candidate.subset_contract is None
        or content_proof.acquired_resource_hashes is None
    ):
        raise RuntimeError("provider_directory_subset_completion_proof_identity_invalid")
    resource_proof_by_type: dict[str, dict[str, Any]] = {}
    for resource_type in candidate.subset_contract.resources:
        diagnostic = diagnostics.get(resource_type)
        proof = diagnostic.get("server_issued_subset_completeness") if isinstance(diagnostic, dict) else None
        if not isinstance(proof, dict):
            raise RuntimeError("provider_directory_subset_completion_proof_incomplete")
        resource_proof_by_type[resource_type] = proof
    try:
        completion_proof, completion_sha256 = monolith_override(
            "build_subset_completion_proof", build_subset_completion_proof
        )(
            contract=candidate.subset_contract,
            resource_proof_by_type=resource_proof_by_type,
            dataset_hash=content_proof.dataset_hash,
            resource_count=content_proof.resource_count,
            resource_hash_by_type=content_proof.resource_hashes,
            acquired_resource_hash_by_type=(content_proof.acquired_resource_hashes),
            resource_count_by_type=content_proof.resource_counts,
        )
    except ValueError as exc:
        raise RuntimeError("provider_directory_subset_completion_proof_invalid") from exc
    return replace(
        content_proof,
        completion_proof=completion_proof,
        completion_proof_sha256=completion_sha256,
    )


def _subset_replay_metadata(
    candidate: EndpointDatasetCandidate,
    diagnostics: Mapping[str, Any],
    content_proof: EndpointDatasetContentProof,
) -> dict[str, Any]:
    """Build the per-root opaque-hop evidence kept outside twin equality."""

    if candidate.completion_proof_required_version is None:
        return {}
    if (
        candidate.completion_proof_required_version
        != monolith_override("SERVER_ISSUED_SUBSET_REQUIRED_VERSION", SERVER_ISSUED_SUBSET_REQUIRED_VERSION)
        or candidate.subset_contract is None
        or content_proof.completion_proof is None
        or content_proof.completion_proof_sha256 is None
    ):
        raise RuntimeError("provider_directory_subset_replay_evidence_invalid")
    execution_proof_by_type: dict[str, dict[str, Any]] = {}
    for resource_type in candidate.subset_contract.resources:
        diagnostic = diagnostics.get(resource_type)
        safe_proof = diagnostic.get("server_issued_subset_completeness") if isinstance(diagnostic, Mapping) else None
        internal_evidence = (
            diagnostic.get(
                monolith_override(
                    "_SERVER_ISSUED_SUBSET_INTERNAL_REPLAY_KEY", _SERVER_ISSUED_SUBSET_INTERNAL_REPLAY_KEY
                )
            )
            if isinstance(diagnostic, Mapping)
            else None
        )
        if not isinstance(safe_proof, Mapping) or not isinstance(internal_evidence, Mapping):
            raise RuntimeError("provider_directory_subset_replay_evidence_invalid")
        execution_proof_by_type[resource_type] = {
            **dict(safe_proof),
            "continuation_hop_sha256": internal_evidence.get("continuation_hop_sha256"),
        }
    try:
        replay_evidence, replay_sha256 = monolith_override(
            "build_subset_replay_evidence", build_subset_replay_evidence
        )(
            resource_proof_by_type=execution_proof_by_type,
            completion_proof=content_proof.completion_proof,
            completion_sha256=content_proof.completion_proof_sha256,
        )
    except ValueError as exc:
        raise RuntimeError("provider_directory_subset_replay_evidence_invalid") from exc
    return {
        monolith_attr("SERVER_ISSUED_SUBSET_REPLAY_EVIDENCE_KEY"): replay_evidence,
        monolith_attr("SERVER_ISSUED_SUBSET_REPLAY_EVIDENCE_SHA256_KEY"): replay_sha256,
    }


def _with_subset_admission_summary(
    metadata: dict[str, Any],
    candidate: EndpointDatasetCandidate,
    content_proof: EndpointDatasetContentProof,
) -> dict[str, Any]:
    """Attach the compact authority only for reviewed single-root subsets."""

    if (
        candidate.completion_proof_required_version
        != monolith_override("SERVER_ISSUED_SUBSET_REQUIRED_VERSION", SERVER_ISSUED_SUBSET_REQUIRED_VERSION)
        or candidate.reviewed_root_policy is None
        or candidate.reviewed_root_policy.is_twin_root_required
    ):
        return metadata
    completion_proof = content_proof.completion_proof
    completion_sha256 = content_proof.completion_proof_sha256
    if not isinstance(completion_proof, Mapping) or not completion_sha256:
        raise RuntimeError("provider_directory_subset_admission_summary_invalid")
    metadata[monolith_attr("PROVIDER_DIRECTORY_SUBSET_ADMISSION_SUMMARY_KEY")] = monolith_override(
        "_subset_admission_summary_projection", _subset_admission_summary_projection
    )(
        metadata,
        completion_proof,
        completion_sha256,
    )
    return metadata


async def _endpoint_dataset_source_summary_metadata(
    connection: Any,
    candidate: EndpointDatasetCandidate,
    content_proof: EndpointDatasetContentProof,
    relation_proof_by_name: dict[str, dict[str, Any]],
    final_status: str,
) -> dict[str, Any]:
    if final_status != monolith_attr("ENDPOINT_DATASET_VALIDATED"):
        return {}
    source_summary = await monolith_override("_endpoint_dataset_source_summary", _endpoint_dataset_source_summary)(
        connection,
        candidate,
        content_proof,
        relation_proof_by_name,
    )
    if source_summary is None:
        return {}
    metadata = {monolith_override("SOURCE_SUMMARY_METADATA_KEY", SOURCE_SUMMARY_METADATA_KEY): source_summary}
    if source_summary.get("semantic_contract_id") != monolith_override(
        "SOURCE_SUMMARY_UHC_SEMANTIC_CONTRACT_ID", SOURCE_SUMMARY_UHC_SEMANTIC_CONTRACT_ID
    ):
        return metadata
    return await monolith_override("_validated_uhc_source_summary_metadata", _validated_uhc_source_summary_metadata)(
        connection,
        candidate,
        content_proof,
        source_summary,
    )


async def _validated_uhc_source_summary_metadata(
    connection: Any,
    candidate: EndpointDatasetCandidate,
    content_proof: EndpointDatasetContentProof,
    source_summary: dict[str, Any],
) -> dict[str, Any]:
    retained_metadata = await monolith_override("_acquiring_uhc_metadata", _acquiring_uhc_metadata)(
        connection, candidate
    )
    try:
        summary_input = monolith_override("validate_uhc_summary_input", validate_uhc_summary_input)(
            retained_metadata.get(
                monolith_override("UHC_RETAINED_SUMMARY_INPUT_METADATA_KEY", UHC_RETAINED_SUMMARY_INPUT_METADATA_KEY)
            )
        )
        canonical_proof = monolith_override(
            "validate_uhc_canonical_content_proof", validate_uhc_canonical_content_proof
        )(
            retained_metadata.get(
                monolith_override("UHC_CANONICAL_CONTENT_PROOF_METADATA_KEY", UHC_CANONICAL_CONTENT_PROOF_METADATA_KEY)
            ),
            dataset_id=candidate.dataset_id,
            endpoint_id=candidate.endpoint_id,
            acquisition_root_run_id=(candidate.acquisition_root_run_id or ""),
        )
    except monolith_override("UhcRetainedDatasetError", UhcRetainedDatasetError) as error:
        raise RuntimeError("provider_directory_uhc_validation_lineage_invalid") from error
    except monolith_override("UhcCanonicalProofError", UhcCanonicalProofError) as error:
        raise RuntimeError("provider_directory_uhc_validation_content_proof_invalid") from error
    expected_publication_identity = monolith_attr("_expected_uhc_publication_identity")(
        summary_input,
        dataset_id=candidate.dataset_id,
        acquisition_root_run_id=candidate.acquisition_root_run_id,
    )
    if (
        retained_metadata.get(
            monolith_override("UHC_RETAINED_PUBLICATION_METADATA_KEY", UHC_RETAINED_PUBLICATION_METADATA_KEY)
        )
        != expected_publication_identity
        or canonical_proof["dataset_hash"] != content_proof.dataset_hash
        or canonical_proof["resource_count"] != content_proof.resource_count
        or canonical_proof["resource_hashes"] != content_proof.resource_hashes
        or canonical_proof["resource_counts"] != content_proof.resource_counts
    ):
        raise RuntimeError("provider_directory_uhc_validation_lineage_changed")
    return {
        monolith_override("SOURCE_SUMMARY_METADATA_KEY", SOURCE_SUMMARY_METADATA_KEY): source_summary,
        monolith_override(
            "UHC_RETAINED_SUMMARY_INPUT_METADATA_KEY", UHC_RETAINED_SUMMARY_INPUT_METADATA_KEY
        ): summary_input,
        monolith_override("UHC_RETAINED_PUBLICATION_METADATA_KEY", UHC_RETAINED_PUBLICATION_METADATA_KEY): (
            expected_publication_identity
        ),
        monolith_override(
            "UHC_CANONICAL_CONTENT_PROOF_METADATA_KEY", UHC_CANONICAL_CONTENT_PROOF_METADATA_KEY
        ): canonical_proof,
    }


def _validated_stored_content_proof_metadata(
    candidate: EndpointDatasetCandidate,
    content_proof: EndpointDatasetContentProof,
) -> dict[str, Any]:
    """Validate optional proof shards and return their sealed projection."""

    if content_proof.proof_metadata is None:
        return {}
    acquisition_root_run_id = monolith_attr("_clean_text")(candidate.acquisition_root_run_id)
    if acquisition_root_run_id is None:
        raise RuntimeError("provider_directory_content_proof_acquisition_root_required")
    validated_proof = monolith_override(
        "validate_stored_dataset_proof_metadata", validate_stored_dataset_proof_metadata
    )(
        content_proof.proof_metadata,
        dataset_id=candidate.dataset_id,
        endpoint_id=candidate.endpoint_id,
        acquisition_root_run_id=acquisition_root_run_id,
        source_ids=candidate.source_ids,
        selected_resources=candidate.selected_resources,
        options=monolith_override("ProviderDirectoryStoredProofOptions", ProviderDirectoryStoredProofOptions)(
            proof_resource_scope=monolith_attr("_candidate_proof_resource_scope")(candidate),
            expected_resource_hash_contract=candidate.resource_hash_contract,
            expected_semantic_projection_as_of=(candidate.semantic_projection_as_of),
        ),
    )
    expected_values = (
        content_proof.dataset_hash,
        content_proof.resource_count,
        content_proof.resource_hashes,
        content_proof.resource_counts,
        content_proof.source_metrics,
    )
    proof_values = tuple(
        validated_proof[field_name]
        for field_name in (
            "dataset_hash",
            "resource_count",
            "resource_hashes",
            "resource_counts",
            "source_metrics",
        )
    )
    if proof_values != expected_values:
        raise RuntimeError("provider_directory_content_proof_metadata_changed")
    return {
        monolith_override(
            "PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY", PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY
        ): validated_proof
    }


def _validate_artifact_selection_receipt_summary(
    candidate: EndpointDatasetCandidate,
    content_proof: EndpointDatasetContentProof,
    source_summary_metadata: dict[str, Any],
) -> None:
    """Bind one FHIR selection receipt to the fully validated proof."""
    raw_source_summary = source_summary_metadata.get(
        monolith_override("SOURCE_SUMMARY_METADATA_KEY", SOURCE_SUMMARY_METADATA_KEY)
    )
    if not isinstance(raw_source_summary, Mapping) or (
        raw_source_summary.get("semantic_contract_id")
        != monolith_override("SOURCE_SUMMARY_FHIR_SEMANTIC_CONTRACT_ID", SOURCE_SUMMARY_FHIR_SEMANTIC_CONTRACT_ID)
    ):
        return
    monolith_override("validate_fhir_source_summary", validate_fhir_source_summary)(
        raw_source_summary,
        expected_by_field={
            "dataset_id": candidate.dataset_id,
            "endpoint_id": candidate.endpoint_id,
            "acquisition_root_run_id": candidate.acquisition_root_run_id,
            "dataset_hash": content_proof.dataset_hash,
            "source_ids": list(candidate.source_ids),
            "selected_resources": list(candidate.selected_resources),
            "total_resources": content_proof.resource_count,
            "resource_hashes": content_proof.resource_hashes,
            "resource_counts": content_proof.resource_counts,
        },
    )


def _dataset_validation_metadata(
    candidate: EndpointDatasetCandidate,
    diagnostics: dict[str, dict[str, Any]],
    content_proof: EndpointDatasetContentProof,
    bulk_transaction_times: dict[str, str],
    relation_proof_by_name: dict[str, dict[str, Any]],
    verification_metadata: dict[str, Any],
    source_summary_metadata: dict[str, Any],
) -> dict[str, Any]:
    """Build sealed validation metadata, replay evidence, and coverage."""
    monolith_override("_validate_artifact_selection_receipt_summary", _validate_artifact_selection_receipt_summary)(
        candidate, content_proof, source_summary_metadata
    )
    content_proof_metadata_by_key = monolith_override(
        "_validated_stored_content_proof_metadata", _validated_stored_content_proof_metadata
    )(candidate, content_proof)
    replay_metadata = monolith_override("_subset_replay_metadata", _subset_replay_metadata)(
        candidate, diagnostics, content_proof
    )
    coverage_metadata = monolith_override("_subset_dataset_coverage_metadata", _subset_dataset_coverage_metadata)(
        candidate, diagnostics, content_proof, relation_proof_by_name, verification_metadata
    )
    completion_meta = monolith_override("import_completion_policy", import_completion_policy).metadata(
        candidate, content_proof
    )
    outcome_key = monolith_override(
        "PROVIDER_DIRECTORY_OUTCOME_RESOURCE_COUNTS_METADATA_KEY",
        PROVIDER_DIRECTORY_OUTCOME_RESOURCE_COUNTS_METADATA_KEY,
    )
    outcome_counts = monolith_override("_outcome_resource_count_proof", _outcome_resource_count_proof)(
        candidate, content_proof
    )
    baseline_meta = monolith_override("incremental_baseline", incremental_baseline).candidate_metadata(
        candidate, diagnostics, content_proof
    )
    metadata = monolith_override("_endpoint_dataset_publication_metadata", _endpoint_dataset_publication_metadata)(
        candidate,
        diagnostics,
        dataset_hash=content_proof.dataset_hash,
        resource_count=content_proof.resource_count,
        **completion_meta,
        bulk_transaction_times=bulk_transaction_times,
        **{outcome_key: outcome_counts},
        **relation_proof_by_name,
        **verification_metadata,
        **source_summary_metadata,
        **content_proof_metadata_by_key,
        **replay_metadata,
        **coverage_metadata,
        **baseline_meta,
    )
    return monolith_override("_with_subset_admission_summary", _with_subset_admission_summary)(
        metadata, candidate, content_proof
    )


def _subset_resource_coverage_map(
    diagnostics: Mapping[str, Any],
    *,
    twin_state: str = "pending_matching_reviewed_root",
) -> dict[str, Any]:
    """Return sanitized terminal coverage for every reviewed family."""
    return monolith_override("subset_coverage", subset_coverage).subset_resource_coverage_map(
        monolith_module(),
        diagnostics,
        twin_state=twin_state,
    )


def _subset_unresolved_relation_counts(
    relation_proof_by_name: Mapping[str, Any],
) -> dict[str, int]:
    """Return exact missing-target counts only after relation validation."""
    return monolith_override("subset_coverage", subset_coverage).subset_unresolved_relation_counts(
        monolith_module(),
        relation_proof_by_name,
    )


def _subset_dataset_coverage_metadata(
    candidate: EndpointDatasetCandidate,
    diagnostics: Mapping[str, Any],
    content_proof: EndpointDatasetContentProof,
    relation_proof_by_name: Mapping[str, Any],
    verification_metadata: Mapping[str, Any],
) -> dict[str, Any]:
    """Summarize honest subset coverage without asserting absent resources."""
    return monolith_override("subset_coverage", subset_coverage).subset_dataset_coverage_metadata(
        monolith_module(),
        candidate,
        diagnostics,
        content_proof,
        relation_proof_by_name,
        verification_metadata,
    )


async def _store_dataset_validation_state(
    connection: Any,
    candidate: EndpointDatasetCandidate,
    previous_dataset_id: str | None,
    content_proof: EndpointDatasetContentProof,
    relation_proof_by_name: dict[str, Any],
    final_status: str,
    mismatch_fields: list[str],
    metadata: dict[str, Any],
) -> tuple[
    str | None,
    EndpointDatasetContentProof,
    dict[str, Any],
    str,
    list[str],
    int,
    ProviderDirectoryAdmissionSeal | None,
]:
    from process.provider_directory_generic_source_policy import current_source_storage_binding

    admission_seal = await monolith_override(
        "_store_endpoint_dataset_verification_result", _store_endpoint_dataset_verification_result
    )(
        connection,
        candidate,
        previous_dataset_id,
        content_proof,
        metadata,
        final_status,
    )
    retired_row_count = await monolith_override(
        "_retire_matched_twin_root_baseline_payload", _retire_matched_twin_root_baseline_payload
    )(connection, candidate, metadata, final_status)
    if retired_row_count:
        admission_seal = monolith_override(
            "admission_seal_from_validated_metadata", admission_seal_from_validated_metadata
        )(monolith_override("_subset_admission_seal_metadata", _subset_admission_seal_metadata)(metadata))
    # Isolated handoff must retain the shards for independent frozen validation.
    if content_proof.proof_metadata is not None and current_source_storage_binding() is None:
        await monolith_override("delete_dataset_proof_shards", delete_dataset_proof_shards)(
            connection,
            monolith_attr("_schema")(),
            candidate.dataset_id,
        )
    return (
        previous_dataset_id,
        content_proof,
        relation_proof_by_name,
        final_status,
        mismatch_fields,
        retired_row_count,
        admission_seal,
    )


async def _persist_endpoint_dataset_validation(
    connection: Any,
    candidate: EndpointDatasetCandidate,
    diagnostics: dict[str, dict[str, Any]],
) -> tuple[
    str | None,
    EndpointDatasetContentProof,
    dict[str, Any],
    str,
    list[str],
    int,
    ProviderDirectoryAdmissionSeal | None,
]:
    """Validate and store one candidate inside its repeatable-read transaction."""
    from process.provider_directory_generic_source_adapters import require_source_transaction

    require_source_transaction(repeatable_read=True)
    lock_fn = monolith_override("_lock_endpoint_dataset_for_validation", _lock_endpoint_dataset_for_validation)
    previous_dataset_id = await lock_fn(connection, candidate)
    bulk_times_fn = monolith_override(
        "_validated_endpoint_bulk_transaction_times", _validated_endpoint_bulk_transaction_times
    )
    candidate_transaction_times = await bulk_times_fn(connection, candidate, previous_dataset_id, diagnostics)
    proofs_fn = monolith_override("_endpoint_dataset_validation_proofs", _endpoint_dataset_validation_proofs)
    content_proof, relation_proof_by_name, final_status, verification_metadata, mismatch_fields = await proofs_fn(
        connection, candidate, diagnostics
    )
    await monolith_override("stage2_progress", stage2_progress).emit_stage2_progress("source_summary", is_forced=True)
    summary_fn = monolith_override(
        "_endpoint_dataset_source_summary_metadata", _endpoint_dataset_source_summary_metadata
    )
    source_summary_metadata = await summary_fn(
        connection, candidate, content_proof, relation_proof_by_name, final_status
    )
    metadata = monolith_override("_dataset_validation_metadata", _dataset_validation_metadata)(
        candidate,
        diagnostics,
        content_proof,
        candidate_transaction_times,
        relation_proof_by_name,
        verification_metadata,
        source_summary_metadata,
    )
    store_fn = monolith_override("_store_dataset_validation_state", _store_dataset_validation_state)
    return await store_fn(
        connection,
        candidate,
        previous_dataset_id,
        content_proof,
        relation_proof_by_name,
        final_status,
        mismatch_fields,
        metadata,
    )


async def _finalize_endpoint_dataset_candidate(
    candidate: EndpointDatasetCandidate | None,
    diagnostics: dict[str, dict[str, Any]],
) -> dict[str, Any] | None:
    from process.provider_directory_generic_source_artifacts import finalize_candidate

    return await finalize_candidate(monolith_module(), candidate, diagnostics)


async def _clear_finalized_endpoint_dataset_pagination_checkpoints(
    candidate: EndpointDatasetCandidate | None,
    finalization: dict[str, Any] | None,
) -> None:
    """Drop acquisition checkpoints only after immutable dataset validation."""
    if candidate is None or candidate.checkpoint_context is None:
        return
    is_finalized = bool(
        candidate.already_validated
        or candidate.already_published
        or candidate.verification_terminal_status
        in {
            monolith_attr("ENDPOINT_DATASET_VERIFICATION_BASELINE"),
            monolith_attr("ENDPOINT_DATASET_VERIFICATION_MISMATCH"),
        }
        or (
            finalization
            and (
                finalization.get("validated") is True
                or finalization.get("published") is True
                or finalization.get("status")
                in {
                    monolith_attr("ENDPOINT_DATASET_VALIDATED"),
                    monolith_override("ENDPOINT_DATASET_PUBLISHED", ENDPOINT_DATASET_PUBLISHED),
                    monolith_attr("ENDPOINT_DATASET_VERIFICATION_BASELINE"),
                    monolith_attr("ENDPOINT_DATASET_VERIFICATION_MISMATCH"),
                }
            )
        )
    )
    if not is_finalized:
        return
    await monolith_override("_clear_finalized_dataset_checkpoints", _clear_finalized_dataset_checkpoints)(candidate)


async def _clear_finalized_dataset_checkpoints(
    candidate: EndpointDatasetCandidate,
) -> int:
    """Retire every checkpoint attached to an immutable finalized dataset."""
    async with monolith_override("source_checkpoint_transaction", source_checkpoint_transaction)(
        monolith_override("db", db),
        schema=monolith_attr("_schema")(),
        dataset_ids=(candidate.dataset_id,),
        root_run_ids=(candidate.acquisition_root_run_id,),
    ):
        async with monolith_override("db", db).acquire() as connection:
            deleted_status = await connection.status(
                f"""
                DELETE FROM {monolith_override("_pagination_checkpoint_table_ref", _pagination_checkpoint_table_ref)()} AS checkpoint
                 USING {monolith_attr("_qt")(monolith_attr("_schema")(), monolith_override("ProviderDirectoryEndpointDataset", ProviderDirectoryEndpointDataset).__tablename__)} AS dataset
                 WHERE checkpoint.dataset_id = :dataset_id
                   AND checkpoint.acquisition_root_run_id = :acquisition_root_run_id
                   AND dataset.dataset_id = checkpoint.dataset_id
                   AND dataset.endpoint_id = :endpoint_id
                   AND dataset.acquisition_root_run_id IS NOT DISTINCT FROM
                       :acquisition_root_run_id
                   AND dataset.status = ANY(
                       CAST(:finalized_statuses AS varchar[])
                   );
                """,
                dataset_id=candidate.dataset_id,
                endpoint_id=candidate.endpoint_id,
                acquisition_root_run_id=candidate.acquisition_root_run_id,
                finalized_statuses=[
                    monolith_attr("ENDPOINT_DATASET_VALIDATED"),
                    monolith_override("ENDPOINT_DATASET_PUBLISHED", ENDPOINT_DATASET_PUBLISHED),
                    monolith_attr("ENDPOINT_DATASET_VERIFICATION_BASELINE"),
                    monolith_attr("ENDPOINT_DATASET_VERIFICATION_MISMATCH"),
                ],
            )
            remaining_count = int(
                await connection.scalar(
                    f"""
                    SELECT count(*)
                      FROM {monolith_override("_pagination_checkpoint_table_ref", _pagination_checkpoint_table_ref)()}
                     WHERE dataset_id = :dataset_id
                       AND acquisition_root_run_id = :acquisition_root_run_id;
                    """,
                    dataset_id=candidate.dataset_id,
                    acquisition_root_run_id=candidate.acquisition_root_run_id,
                )
                or 0
            )
            if remaining_count:
                raise RuntimeError("provider_directory_finalized_dataset_checkpoint_cleanup_incomplete")
        return monolith_override("_coerce_rowcount", _coerce_rowcount)(deleted_status)

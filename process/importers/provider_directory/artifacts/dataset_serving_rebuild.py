# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Current dataset serving-relation rebuilds, proof recording, and source summary refresh."""

from __future__ import annotations

import json
from collections.abc import Mapping
from typing import Any

from db.models import ProviderDirectoryEndpointDataset, db
from db.plan_release_storage import storage_relation
from process import provider_directory_named_edition as named_source_editions
from process.importers.provider_directory.artifact_sql import (
    _artifact_publication_identity_sql,
    _artifact_publication_parameters,
    _artifact_selection_receipt,
    _artifact_selection_receipt_update_sql,
    _artifact_source_summary_candidate_sql,
    _legacy_publication_proof_sql,
    _sealed_publication_proof_sql,
)
from process.importers.provider_directory.artifacts.dataset_contracts import _unique_artifact_datasets
from process.importers.provider_directory.artifacts.fence_verification import _lock_and_verify_artifact_dataset_fence
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.ingestion import (
    _build_provider_directory_dataset_affiliation_organization,
    _build_provider_directory_dataset_network_plan,
    _endpoint_dataset_content_proof,
    _endpoint_dataset_source_summary,
    _outcome_resource_count_proof,
    _source_summary_relation_edge_count,
)
from process.importers.provider_directory.pagination import EndpointDatasetCandidate, EndpointDatasetContentProof
from process.importers.provider_directory.publication import (
    ProviderDirectoryArtifactBuildStale,
    ProviderDirectoryArtifactDataset,
    ProviderDirectoryArtifactDatasetFence,
    _coerce_rowcount,
    _json_default,
)
from process.provider_directory_admission_seal import ADMISSION_KIND_GENERIC
from process.provider_directory_proof_store import (
    PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY,
    ProviderDirectoryProofStoreError,
    ProviderDirectoryStoredProofOptions,
    validate_stored_dataset_proof_metadata,
)
from process.provider_directory_source_summary import (
    SOURCE_SUMMARY_FHIR_SEMANTIC_CONTRACT_ID,
    SOURCE_SUMMARY_METADATA_KEY,
    SOURCE_SUMMARY_UHC_SEMANTIC_CONTRACT_ID,
    ProviderDirectorySourceSummaryError,
    validate_semantic_source_summary,
)
from process.uhc_canonical_proof import (
    UHC_CANONICAL_CONTENT_PROOF_METADATA_KEY,
    UhcCanonicalProofError,
    validate_uhc_canonical_content_proof,
)
from process.uhc_final_publication_contract import PROVIDER_DIRECTORY_OUTCOME_RESOURCE_COUNTS_METADATA_KEY
from process.uhc_retained_summary_contract import UHC_RETAINED_SOURCE_ID

__all__ = (
    "_aggregate_dataset_serving_relation_proofs",
    "_artifact_content_proof",
    "_artifact_dataset_source_summary_source_ids",
    "_artifact_fence_for_dataset",
    "_assert_artifact_dataset_content_proof",
    "_attach_aggregate_source_summary_proof",
    "_current_artifact_dataset_source_summary_candidate",
    "_dataset_affiliation_organization_aggregate_proof",
    "_dataset_network_plan_aggregate_proof",
    "_existing_artifact_dataset_source_summary",
    "_generic_artifact_content_proof",
    "_is_dataset_relation_only_artifact_target",
    "_is_existing_source_summary_outcome_proof",
    "_is_summary_relation_proof_exact",
    "_lock_dataset_serving_relation_build",
    "_publish_current_dataset_relation_artifacts",
    "_rebuild_current_dataset_serving_relations",
    "_rebuild_one_current_dataset_artifacts",
    "_rebuild_one_current_dataset_relation_set",
    "_record_current_dataset_publication_proof",
    "_record_current_dataset_selection_receipt",
    "_record_current_dataset_serving_relation_proof",
    "_refresh_current_artifact_dataset_source_summary",
    "_source_summary_candidate_from_metadata_record",
    "_uhc_artifact_content_proof",
    "_validated_existing_artifact_dataset_source_summary",
)


def _override(default: Any) -> Any:
    return monolith_override(default.__name__, default)


def _artifact_fence_for_dataset(
    fence: ProviderDirectoryArtifactDatasetFence,
    dataset_id: str,
) -> ProviderDirectoryArtifactDatasetFence:
    return _override(ProviderDirectoryArtifactDatasetFence)(
        datasets=tuple(dataset for dataset in fence.datasets if dataset.dataset_id == dataset_id),
        should_select_validated_candidates=(fence.should_select_validated_candidates),
        promotion_aliases=tuple(alias for alias in fence.promotion_aliases if alias.dataset_id == dataset_id),
        validated_publication_candidate=(
            fence.validated_publication_candidate
            if fence.validated_publication_candidate is not None
            and fence.validated_publication_candidate.dataset_id == dataset_id
            else None
        ),
    )


async def _lock_dataset_serving_relation_build(
    executor: Any,
    dataset_id: str,
) -> None:
    await executor.scalar(
        "SELECT pg_advisory_xact_lock(hashtextextended(:lock_key, 0));",
        lock_key=f"provider-directory-dataset-serving-relations:{dataset_id}",
    )


async def _record_current_dataset_serving_relation_proof(
    dataset: ProviderDirectoryArtifactDataset,
    metadata_key: str,
    proof: dict[str, Any],
) -> None:
    await _override(_record_current_dataset_publication_proof)(
        dataset,
        metadata_key,
        proof,
    )


async def _record_current_dataset_publication_proof(
    dataset: ProviderDirectoryArtifactDataset,
    metadata_key: str,
    proof: dict[str, Any],
) -> None:
    """Write one additive proof while the exact dataset row is locked."""
    if metadata_key not in monolith_attr("PROVIDER_DIRECTORY_ADMISSION_MUTABLE_METADATA_KEYS"):
        raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_endpoint_dataset_metadata_key_invalid")
    dataset_ref = monolith_attr("_qt")(
        monolith_attr("_schema")(),
        _override(ProviderDirectoryEndpointDataset).__tablename__,
    )
    metadata_digest = _override(storage_relation)(
        monolith_attr("_schema")(),
        "provider_directory_endpoint_dataset_admission_metadata_sha256",
    )
    identity = _override(_artifact_publication_identity_sql)()
    query_parameters_by_name = _override(_artifact_publication_parameters)(dataset, proof)
    updated = await monolith_override("db", db).status(
        _override(_sealed_publication_proof_sql)(dataset_ref, metadata_digest, metadata_key, identity),
        **query_parameters_by_name,
    )
    if _override(_coerce_rowcount)(updated) == 1:
        return
    updated = await monolith_override("db", db).status(
        _override(_legacy_publication_proof_sql)(dataset_ref, metadata_key, identity),
        **query_parameters_by_name,
    )
    if _override(_coerce_rowcount)(updated) != 1:
        raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_endpoint_dataset_metadata_changed")


async def _record_current_dataset_selection_receipt(
    dataset: ProviderDirectoryArtifactDataset,
    publication_metadata: Mapping[str, Any],
) -> None:
    """Store a compact receipt for a current row or sealed candidate."""

    if not dataset.is_current and not dataset.generic_admission_sealed:
        return

    sealed_proof_sha256 = dataset.content_proof_admission_sha256 if dataset.generic_admission_sealed else None
    if dataset.generic_admission_sealed and sealed_proof_sha256 is None:
        raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_artifact_selection_receipt_invalid")
    receipt = _override(_artifact_selection_receipt)(
        publication_metadata,
        sealed_proof_sha256=sealed_proof_sha256,
    )
    if receipt is None:
        if sealed_proof_sha256 is not None:
            raise _override(ProviderDirectoryArtifactBuildStale)(
                "provider_directory_artifact_selection_receipt_invalid"
            )
        return
    dataset_ref = monolith_attr("_qt")(
        monolith_attr("_schema")(),
        _override(ProviderDirectoryEndpointDataset).__tablename__,
    )
    updated = await monolith_override("db", db).status(
        _override(_artifact_selection_receipt_update_sql)(dataset_ref),
        receipt_json=monolith_override("json", json).dumps(receipt, sort_keys=True, default=_override(_json_default)),
        dataset_id=dataset.dataset_id,
        endpoint_id=dataset.endpoint_id,
        evidence_run_id=dataset.evidence_run_id,
        previous_dataset_id=dataset.previous_dataset_id,
        dataset_hash=dataset.dataset_hash,
        is_current=dataset.is_current,
        expected_status=dataset.status,
        sealed_proof_sha256=sealed_proof_sha256,
        generic_admission_kind=monolith_override("ADMISSION_KIND_GENERIC", ADMISSION_KIND_GENERIC),
    )
    if _override(_coerce_rowcount)(updated) != 1:
        raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_endpoint_dataset_metadata_changed")


def _artifact_dataset_source_summary_source_ids(
    publication_metadata: dict[str, Any],
    dataset: ProviderDirectoryArtifactDataset,
    required_source_ids: tuple[str, ...],
) -> tuple[str, ...]:
    raw_source_ids = publication_metadata.get("source_ids")
    normalized_source_ids = (
        tuple(sorted(raw_source_ids))
        if isinstance(raw_source_ids, list)
        and all(
            isinstance(source_id, str) and bool(source_id) and source_id == source_id.strip()
            for source_id in raw_source_ids
        )
        else ()
    )
    if (
        not normalized_source_ids
        or len(normalized_source_ids) != len(set(normalized_source_ids))
        or not set(required_source_ids).issubset(normalized_source_ids)
    ):
        raise _override(ProviderDirectoryArtifactBuildStale)(
            "provider_directory_source_summary_source_ids_invalid:" + dataset.dataset_id
        )
    return normalized_source_ids


async def _current_artifact_dataset_source_summary_candidate(
    executor: Any,
    dataset: ProviderDirectoryArtifactDataset,
    required_source_ids: tuple[str, ...],
) -> tuple[EndpointDatasetCandidate, dict[str, Any]]:
    """Load one exact locked dataset binding for retained summary work."""
    metadata_record = await executor.first(
        _override(_artifact_source_summary_candidate_sql)(dataset),
        dataset_id=dataset.dataset_id,
        endpoint_id=dataset.endpoint_id,
        evidence_run_id=dataset.evidence_run_id,
        previous_dataset_id=dataset.previous_dataset_id,
        dataset_hash=dataset.dataset_hash,
        is_current=dataset.is_current,
        expected_status=dataset.status,
    )
    return _override(_source_summary_candidate_from_metadata_record)(
        metadata_record,
        dataset,
        required_source_ids,
    )


def _source_summary_candidate_from_metadata_record(
    metadata_record: Any,
    dataset: ProviderDirectoryArtifactDataset,
    required_source_ids: tuple[str, ...],
) -> tuple[EndpointDatasetCandidate, dict[str, Any]]:
    """Validate lineage and preserve the dataset's complete source scope."""
    metadata_record_map = monolith_attr("_pagination_checkpoint_row_mapping")(metadata_record)
    publication_metadata = monolith_attr("_json_object")(metadata_record_map.get("publication_metadata_json"))
    acquisition_root_run_id = monolith_attr("_clean_text")(metadata_record_map.get("acquisition_root_run_id"))
    if acquisition_root_run_id != dataset.evidence_run_id:
        raise _override(ProviderDirectoryArtifactBuildStale)(
            "provider_directory_source_summary_lineage_missing:" + dataset.dataset_id
        )
    source_ids = _override(_artifact_dataset_source_summary_source_ids)(
        publication_metadata,
        dataset,
        required_source_ids,
    )
    try:
        resource_hash_contract = monolith_attr("_dataset_resource_hash_contract")(
            {"publication_metadata_json": publication_metadata}
        )
        semantic_projection_as_of = monolith_attr("_dataset_semantic_projection_as_of")(
            {"publication_metadata_json": publication_metadata},
            resource_hash_contract,
        )
        proof_resource_scope = monolith_attr("_dataset_proof_resource_scope")(
            {"publication_metadata_json": publication_metadata},
            dataset.selected_resources,
            resource_hash_contract,
        )
    except RuntimeError as error:
        raise _override(ProviderDirectoryArtifactBuildStale)(
            "provider_directory_source_summary_hash_identity_invalid:" + dataset.dataset_id
        ) from error
    return (
        _override(EndpointDatasetCandidate)(
            endpoint_id=dataset.endpoint_id,
            dataset_id=dataset.dataset_id,
            acquisition_root_run_id=acquisition_root_run_id,
            source_ids=source_ids,
            selected_resources=dataset.selected_resources,
            import_run_id=dataset.evidence_run_id,
            previous_dataset_id=dataset.previous_dataset_id,
            resource_hash_contract=resource_hash_contract,
            semantic_projection_as_of=semantic_projection_as_of,
            proof_resource_scope=proof_resource_scope,
            expected_resources=dataset.expected_resources,
        ),
        publication_metadata,
    )


def _assert_artifact_dataset_content_proof(
    dataset: ProviderDirectoryArtifactDataset,
    content_proof: EndpointDatasetContentProof,
) -> None:
    if (
        dataset.dataset_hash is None
        or dataset.resource_count is None
        or content_proof.dataset_hash != dataset.dataset_hash
        or content_proof.resource_count != dataset.resource_count
    ):
        raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_endpoint_dataset_content_changed")


def _validated_existing_artifact_dataset_source_summary(
    publication_metadata: dict[str, Any],
    dataset: ProviderDirectoryArtifactDataset,
    candidate: EndpointDatasetCandidate,
) -> dict[str, Any] | None:
    """Validate a retained summary without changing its semantic type."""
    raw_source_summary = publication_metadata.get(
        monolith_override("SOURCE_SUMMARY_METADATA_KEY", SOURCE_SUMMARY_METADATA_KEY)
    )
    if raw_source_summary is None:
        return None
    try:
        source_summary = _override(validate_semantic_source_summary)(
            raw_source_summary,
            expected_by_field={
                "dataset_id": dataset.dataset_id,
                "endpoint_id": dataset.endpoint_id,
                "acquisition_root_run_id": dataset.evidence_run_id,
                "dataset_hash": dataset.dataset_hash,
                "source_ids": list(candidate.source_ids),
                "selected_resources": list(candidate.selected_resources),
                "total_resources": dataset.resource_count,
            },
        )
    except _override(ProviderDirectorySourceSummaryError) as error:
        raise _override(ProviderDirectoryArtifactBuildStale)(
            "provider_directory_source_summary_invalid:" + dataset.dataset_id
        ) from error
    return source_summary


def _is_summary_relation_proof_exact(
    source_summary: dict[str, Any],
    relation_proof_by_name: dict[str, dict[str, Any]],
) -> bool:
    expected_relation_count_by_field = {
        "network_plan_links": _override(_source_summary_relation_edge_count)(
            relation_proof_by_name,
            monolith_attr("PROVIDER_DIRECTORY_DATASET_NETWORK_PLAN_METADATA_KEY"),
        ),
        "organization_affiliation_links": (
            _override(_source_summary_relation_edge_count)(
                relation_proof_by_name,
                monolith_attr("PROVIDER_DIRECTORY_DATASET_AFFILIATION_ORGANIZATION_METADATA_KEY"),
            )
        ),
    }
    return all(
        source_summary.get(field_name) == expected_count
        for field_name, expected_count in expected_relation_count_by_field.items()
    )


def _existing_artifact_dataset_source_summary(
    publication_metadata: dict[str, Any],
    dataset: ProviderDirectoryArtifactDataset,
    candidate: EndpointDatasetCandidate,
    relation_proof_by_name: dict[str, dict[str, Any]],
) -> dict[str, Any] | None:
    """Reuse one exact FHIR or UHC summary without semantic retyping."""
    source_summary = _override(_validated_existing_artifact_dataset_source_summary)(
        publication_metadata,
        dataset,
        candidate,
    )
    if source_summary is None:
        return None
    outcome_proof = publication_metadata.get(
        monolith_override(
            "PROVIDER_DIRECTORY_OUTCOME_RESOURCE_COUNTS_METADATA_KEY",
            PROVIDER_DIRECTORY_OUTCOME_RESOURCE_COUNTS_METADATA_KEY,
        )
    )
    if not _override(_is_existing_source_summary_outcome_proof)(
        outcome_proof,
        dataset,
        candidate,
        source_summary,
    ):
        if source_summary["semantic_contract_id"] == monolith_override(
            "SOURCE_SUMMARY_UHC_SEMANTIC_CONTRACT_ID", SOURCE_SUMMARY_UHC_SEMANTIC_CONTRACT_ID
        ):
            raise _override(ProviderDirectoryArtifactBuildStale)(
                "provider_directory_uhc_source_summary_outcome_invalid:" + dataset.dataset_id
            )
        return None
    if source_summary["semantic_contract_id"] != monolith_override(
        "SOURCE_SUMMARY_FHIR_SEMANTIC_CONTRACT_ID", SOURCE_SUMMARY_FHIR_SEMANTIC_CONTRACT_ID
    ):
        return source_summary
    return (
        source_summary
        if _override(_is_summary_relation_proof_exact)(
            source_summary,
            relation_proof_by_name,
        )
        else None
    )


def _is_existing_source_summary_outcome_proof(
    raw_proof: Any,
    dataset: ProviderDirectoryArtifactDataset,
    candidate: EndpointDatasetCandidate,
    source_summary: dict[str, Any],
) -> bool:
    return bool(
        isinstance(raw_proof, dict)
        and raw_proof.get("complete") is True
        and type(raw_proof.get("version")) is int
        and raw_proof.get("version") == 1
        and raw_proof.get("dataset_id") == dataset.dataset_id
        and raw_proof.get("endpoint_id") == dataset.endpoint_id
        and raw_proof.get("acquisition_root_run_id") == dataset.evidence_run_id
        and raw_proof.get("dataset_hash") == dataset.dataset_hash
        and raw_proof.get("source_ids") == list(candidate.source_ids)
        and raw_proof.get("selected_resources") == list(candidate.selected_resources)
        and raw_proof.get("resource_count") == dataset.resource_count
        and raw_proof.get("resource_counts") == source_summary.get("resource_counts")
    )


def _dataset_network_plan_aggregate_proof(
    dataset_proofs: list[dict[str, Any]],
    *,
    build_run_id: str | None,
) -> dict[str, Any]:
    count_fields = (
        "insurance_plan_resource_count",
        "insurance_plan_with_network_refs_count",
        "zero_network_reference_plan_count",
        "malformed_network_refs_payload_count",
        "network_reference_value_count",
        "valid_network_reference_count",
        "invalid_network_reference_count",
        "expected_edge_count",
        "edge_count",
        "duplicate_network_reference_count",
        "replaced_edge_count",
        "plan_projection_count",
        "replaced_plan_projection_count",
        "inserted_plan_projection_count",
    )
    return {
        "complete": True,
        "version": monolith_attr("PROVIDER_DIRECTORY_DATASET_NETWORK_PLAN_VERSION"),
        "build_run_id": build_run_id,
        "dataset_count": len(dataset_proofs),
        "dataset_ids": [proof["dataset_id"] for proof in dataset_proofs],
        **{field_name: sum(int(proof[field_name]) for proof in dataset_proofs) for field_name in count_fields},
        "datasets": dataset_proofs,
    }


def _dataset_affiliation_organization_aggregate_proof(
    dataset_proofs: list[dict[str, Any]],
    *,
    build_run_id: str | None,
) -> dict[str, Any]:
    count_fields = (
        "affiliation_resource_count",
        "affiliation_with_participating_organization_count",
        "empty_participating_organization_reference_count",
        "malformed_reference_payload_count",
        "valid_reference_count",
        "invalid_reference_count",
        "expected_edge_count",
        "edge_count",
        "replaced_edge_count",
    )
    return {
        "complete": True,
        "version": (monolith_attr("PROVIDER_DIRECTORY_DATASET_AFFILIATION_ORGANIZATION_VERSION")),
        "build_run_id": build_run_id,
        "dataset_count": len(dataset_proofs),
        "dataset_ids": [proof["dataset_id"] for proof in dataset_proofs],
        **{field_name: sum(int(proof[field_name]) for proof in dataset_proofs) for field_name in count_fields},
        "datasets": dataset_proofs,
    }


async def _rebuild_one_current_dataset_relation_set(
    dataset: ProviderDirectoryArtifactDataset,
    *,
    build_run_id: str | None,
    should_rebuild_network_plan: bool,
    should_rebuild_affiliation_organization: bool,
) -> dict[str, dict[str, Any]]:
    proof_by_relation: dict[str, dict[str, Any]] = {}
    if should_rebuild_network_plan:
        network_proof = await _override(_build_provider_directory_dataset_network_plan)(
            monolith_override("db", db),
            dataset.dataset_id,
            build_run_id=build_run_id,
            expected_acquisition_root_run_id=dataset.evidence_run_id,
        )
        proof_by_relation[monolith_attr("PROVIDER_DIRECTORY_DATASET_NETWORK_PLAN_METADATA_KEY")] = network_proof
    if should_rebuild_affiliation_organization:
        affiliation_proof = await _override(_build_provider_directory_dataset_affiliation_organization)(
            monolith_override("db", db),
            dataset.dataset_id,
            build_run_id=build_run_id,
            expected_acquisition_root_run_id=dataset.evidence_run_id,
        )
        proof_by_relation[monolith_attr("PROVIDER_DIRECTORY_DATASET_AFFILIATION_ORGANIZATION_METADATA_KEY")] = (
            affiliation_proof
        )
    for metadata_key, relation_proof in proof_by_relation.items():
        await _override(_record_current_dataset_serving_relation_proof)(
            dataset,
            metadata_key,
            relation_proof,
        )
    return proof_by_relation


def _aggregate_dataset_serving_relation_proofs(
    proof_list_by_relation: dict[str, list[dict[str, Any]]],
    *,
    build_run_id: str | None,
) -> dict[str, dict[str, Any]]:
    aggregate_by_relation: dict[str, dict[str, Any]] = {}
    network_key = monolith_attr("PROVIDER_DIRECTORY_DATASET_NETWORK_PLAN_METADATA_KEY")
    affiliation_key = monolith_attr("PROVIDER_DIRECTORY_DATASET_AFFILIATION_ORGANIZATION_METADATA_KEY")
    if network_key in proof_list_by_relation:
        aggregate_by_relation[network_key] = _override(_dataset_network_plan_aggregate_proof)(
            proof_list_by_relation[network_key],
            build_run_id=build_run_id,
        )
    if affiliation_key in proof_list_by_relation:
        aggregate_by_relation[affiliation_key] = _override(_dataset_affiliation_organization_aggregate_proof)(
            proof_list_by_relation[affiliation_key],
            build_run_id=build_run_id,
        )
    return aggregate_by_relation


def _uhc_artifact_content_proof(
    dataset: ProviderDirectoryArtifactDataset,
    publication_metadata: dict[str, Any],
) -> EndpointDatasetContentProof:
    try:
        uhc_proof = _override(validate_uhc_canonical_content_proof)(
            publication_metadata.get(
                monolith_override("UHC_CANONICAL_CONTENT_PROOF_METADATA_KEY", UHC_CANONICAL_CONTENT_PROOF_METADATA_KEY)
            ),
            dataset_id=dataset.dataset_id,
            endpoint_id=dataset.endpoint_id,
            acquisition_root_run_id=dataset.evidence_run_id,
        )
    except _override(UhcCanonicalProofError) as error:
        raise _override(ProviderDirectoryArtifactBuildStale)(
            "provider_directory_uhc_canonical_proof_invalid"
        ) from error
    return _override(EndpointDatasetContentProof)(
        dataset_hash=uhc_proof["dataset_hash"],
        resource_count=uhc_proof["resource_count"],
        resource_hashes=dict(uhc_proof["resource_hashes"]),
        resource_counts=dict(uhc_proof["resource_counts"]),
    )


async def _generic_artifact_content_proof(
    dataset: ProviderDirectoryArtifactDataset,
    candidate: EndpointDatasetCandidate,
    publication_metadata: dict[str, Any],
) -> EndpointDatasetContentProof:
    proof_resource_scope = monolith_attr("_candidate_proof_resource_scope")(candidate)
    content_resource_scope = proof_resource_scope or dataset.selected_resources
    raw_content_proof = publication_metadata.get(
        monolith_override(
            "PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY", PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY
        )
    )
    if raw_content_proof is None:
        return await _override(_endpoint_dataset_content_proof)(
            monolith_override("db", db),
            dataset.dataset_id,
            content_resource_scope,
            verify_payload_hashes=True,
            resource_hash_contract=candidate.resource_hash_contract,
        )
    try:
        stored_proof = _override(validate_stored_dataset_proof_metadata)(
            raw_content_proof,
            dataset_id=dataset.dataset_id,
            endpoint_id=dataset.endpoint_id,
            acquisition_root_run_id=dataset.evidence_run_id,
            source_ids=candidate.source_ids,
            selected_resources=dataset.selected_resources,
            options=_override(ProviderDirectoryStoredProofOptions)(
                proof_resource_scope=proof_resource_scope,
                expected_resource_hash_contract=(candidate.resource_hash_contract),
                expected_semantic_projection_as_of=(candidate.semantic_projection_as_of),
            ),
        )
    except _override(ProviderDirectoryProofStoreError) as error:
        raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_content_proof_invalid") from error
    return _override(EndpointDatasetContentProof)(
        dataset_hash=stored_proof["dataset_hash"],
        resource_count=stored_proof["resource_count"],
        resource_hashes=dict(stored_proof["resource_hashes"]),
        resource_counts=dict(stored_proof["resource_counts"]),
        source_metrics=dict(stored_proof["source_metrics"]),
        proof_metadata=stored_proof,
    )


async def _artifact_content_proof(
    dataset: ProviderDirectoryArtifactDataset,
    candidate: EndpointDatasetCandidate,
    publication_metadata: dict[str, Any],
) -> EndpointDatasetContentProof:
    if dataset.source_id == monolith_override("UHC_RETAINED_SOURCE_ID", UHC_RETAINED_SOURCE_ID):
        return _override(_uhc_artifact_content_proof)(dataset, publication_metadata)
    return await _override(_generic_artifact_content_proof)(
        dataset,
        candidate,
        publication_metadata,
    )


async def _refresh_current_artifact_dataset_source_summary(
    dataset: ProviderDirectoryArtifactDataset,
    candidate: EndpointDatasetCandidate,
    publication_metadata: dict[str, Any],
    relation_proof_by_name: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    """Reuse a sealed summary or rebuild it from verified retained rows."""
    source_summary = _override(_existing_artifact_dataset_source_summary)(
        publication_metadata,
        dataset,
        candidate,
        relation_proof_by_name,
    )
    if source_summary is not None:
        await _override(_record_current_dataset_selection_receipt)(
            dataset,
            publication_metadata,
        )
        return source_summary
    content_proof = await _override(_artifact_content_proof)(
        dataset,
        candidate,
        publication_metadata,
    )
    _override(_assert_artifact_dataset_content_proof)(dataset, content_proof)
    outcome_proof = _override(_outcome_resource_count_proof)(candidate, content_proof)
    await _override(_record_current_dataset_publication_proof)(
        dataset,
        monolith_override(
            "PROVIDER_DIRECTORY_OUTCOME_RESOURCE_COUNTS_METADATA_KEY",
            PROVIDER_DIRECTORY_OUTCOME_RESOURCE_COUNTS_METADATA_KEY,
        ),
        outcome_proof,
    )
    publication_metadata[
        monolith_override(
            "PROVIDER_DIRECTORY_OUTCOME_RESOURCE_COUNTS_METADATA_KEY",
            PROVIDER_DIRECTORY_OUTCOME_RESOURCE_COUNTS_METADATA_KEY,
        )
    ] = outcome_proof
    source_summary = await _override(_endpoint_dataset_source_summary)(
        monolith_override("db", db),
        candidate,
        content_proof,
        relation_proof_by_name,
    )
    if source_summary is None:
        raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_source_summary_lineage_missing")
    await _override(_record_current_dataset_publication_proof)(
        dataset,
        monolith_override("SOURCE_SUMMARY_METADATA_KEY", SOURCE_SUMMARY_METADATA_KEY),
        source_summary,
    )
    publication_metadata[monolith_override("SOURCE_SUMMARY_METADATA_KEY", SOURCE_SUMMARY_METADATA_KEY)] = source_summary
    await _override(_record_current_dataset_selection_receipt)(
        dataset,
        publication_metadata,
    )
    return source_summary


async def _rebuild_one_current_dataset_artifacts(
    dataset: ProviderDirectoryArtifactDataset,
    dataset_fence: ProviderDirectoryArtifactDatasetFence,
    *,
    build_run_id: str | None,
    should_rebuild_network_plan: bool,
    should_rebuild_affiliation_organization: bool,
    should_rebuild_source_summary: bool,
) -> tuple[dict[str, dict[str, Any]], dict[str, Any] | None]:
    """Rebuild one dataset's proofs in a single stable transaction."""
    if dataset.storage_schema is not None:
        return await monolith_override("named_source_editions", named_source_editions).reuse_artifact_relations(
            monolith_module(),
            dataset,
            dataset_fence,
            network_plan=should_rebuild_network_plan,
            affiliation_organization=should_rebuild_affiliation_organization,
            source_summary=should_rebuild_source_summary,
        )
    async with monolith_override("db", db).transaction():
        if should_rebuild_source_summary:
            await monolith_override("db", db).status("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ;")
        await _override(_lock_and_verify_artifact_dataset_fence)(dataset_fence, monolith_override("db", db))
        await _override(_lock_dataset_serving_relation_build)(monolith_override("db", db), dataset.dataset_id)
        summary_context = None
        if should_rebuild_source_summary:
            required_source_ids = tuple(sorted(alias.source_id for alias in dataset_fence.datasets))
            summary_context = await _override(_current_artifact_dataset_source_summary_candidate)(
                monolith_override("db", db),
                dataset,
                required_source_ids,
            )
        relation_proof_by_name = await _override(_rebuild_one_current_dataset_relation_set)(
            dataset,
            build_run_id=build_run_id,
            should_rebuild_network_plan=should_rebuild_network_plan,
            should_rebuild_affiliation_organization=(should_rebuild_affiliation_organization),
        )
        source_summary = (
            await _override(_refresh_current_artifact_dataset_source_summary)(
                dataset,
                summary_context[0],
                summary_context[1],
                relation_proof_by_name,
            )
            if summary_context is not None
            else None
        )
        return relation_proof_by_name, source_summary


def _attach_aggregate_source_summary_proof(
    aggregate_proof_by_name: dict[str, dict[str, Any]],
    source_summaries: list[dict[str, Any]],
) -> None:
    """Attach the aggregate identity of rebuilt dataset source summaries."""
    if not source_summaries:
        return
    aggregate_proof_by_name[monolith_override("SOURCE_SUMMARY_METADATA_KEY", SOURCE_SUMMARY_METADATA_KEY)] = {
        "complete": True,
        "version": 1,
        "dataset_count": len(source_summaries),
        "dataset_ids": [summary["dataset_id"] for summary in source_summaries],
        "summary_sha256_by_dataset": {summary["dataset_id"]: summary["summary_sha256"] for summary in source_summaries},
    }


async def _rebuild_current_dataset_serving_relations(
    fence: ProviderDirectoryArtifactDatasetFence,
    *,
    build_run_id: str | None,
    should_rebuild_network_plan: bool,
    should_rebuild_affiliation_organization: bool,
    should_rebuild_source_summary: bool = False,
) -> dict[str, dict[str, Any]]:
    """Refresh selected dataset relations without global-table cutover."""
    selected_datasets = _override(_unique_artifact_datasets)(fence)
    proof_list_by_relation: dict[str, list[dict[str, Any]]] = {}
    source_summaries: list[dict[str, Any]] = []
    for dataset in selected_datasets:
        dataset_fence = _override(_artifact_fence_for_dataset)(fence, dataset.dataset_id)
        relation_proof_by_name, source_summary = await _override(_rebuild_one_current_dataset_artifacts)(
            dataset,
            dataset_fence,
            build_run_id=build_run_id,
            should_rebuild_network_plan=should_rebuild_network_plan,
            should_rebuild_affiliation_organization=(should_rebuild_affiliation_organization),
            should_rebuild_source_summary=should_rebuild_source_summary,
        )
        if source_summary is not None:
            source_summaries.append(source_summary)
        for relation_name, relation_proof in relation_proof_by_name.items():
            proof_list_by_relation.setdefault(
                relation_name,
                [],
            ).append(relation_proof)
    for relation_name, should_rebuild in (
        (
            monolith_attr("PROVIDER_DIRECTORY_DATASET_NETWORK_PLAN_METADATA_KEY"),
            should_rebuild_network_plan,
        ),
        (
            monolith_attr("PROVIDER_DIRECTORY_DATASET_AFFILIATION_ORGANIZATION_METADATA_KEY"),
            should_rebuild_affiliation_organization,
        ),
    ):
        if should_rebuild:
            proof_list_by_relation.setdefault(relation_name, [])
    aggregate_proof_by_name = _override(_aggregate_dataset_serving_relation_proofs)(
        proof_list_by_relation,
        build_run_id=build_run_id,
    )
    _override(_attach_aggregate_source_summary_proof)(
        aggregate_proof_by_name,
        source_summaries,
    )
    return aggregate_proof_by_name


async def _publish_current_dataset_relation_artifacts(
    fence: ProviderDirectoryArtifactDatasetFence,
    *,
    run_id: str | None,
    metrics: dict[str, Any],
    publish_artifacts_targets: set[str] | None,
) -> None:
    should_rebuild_network_plan = monolith_attr("is_provider_directory_publish_target_enabled")(
        publish_artifacts_targets,
        "dataset_network_plan",
    )
    should_rebuild_affiliation_organization = monolith_attr("is_provider_directory_publish_target_enabled")(
        publish_artifacts_targets,
        "dataset_affiliation_organization",
    )
    relation_proof_by_name: dict[str, dict[str, Any]] = {}
    if should_rebuild_network_plan or should_rebuild_affiliation_organization:
        relation_proof_by_name = await _override(_rebuild_current_dataset_serving_relations)(
            fence,
            build_run_id=run_id,
            should_rebuild_network_plan=should_rebuild_network_plan,
            should_rebuild_affiliation_organization=(should_rebuild_affiliation_organization),
            should_rebuild_source_summary=(should_rebuild_network_plan and should_rebuild_affiliation_organization),
        )
    metrics.update(relation_proof_by_name)
    if not should_rebuild_network_plan:
        metrics[monolith_attr("PROVIDER_DIRECTORY_DATASET_NETWORK_PLAN_METADATA_KEY")] = monolith_attr(
            "_provider_directory_publish_target_skipped"
        )()
    if not should_rebuild_affiliation_organization:
        metrics[monolith_attr("PROVIDER_DIRECTORY_DATASET_AFFILIATION_ORGANIZATION_METADATA_KEY")] = monolith_attr(
            "_provider_directory_publish_target_skipped"
        )()


def _is_dataset_relation_only_artifact_target(
    publish_artifacts_targets: set[str] | None,
) -> bool:
    dataset_relation_targets = {
        "dataset_network_plan",
        "dataset_affiliation_organization",
    }
    return publish_artifacts_targets is not None and publish_artifacts_targets.issubset(dataset_relation_targets)

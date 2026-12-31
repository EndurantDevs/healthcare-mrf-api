# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Normalization and validation helpers for artifact content proofs and selection receipts."""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from typing import Any

from process.importers.provider_directory.compat import monolith_attr, monolith_override
from process.importers.provider_directory.ingestion import _outcome_resource_count_proof
from process.importers.provider_directory.pagination import (
    DEFAULT_RESOURCES,
    EndpointDatasetCandidate,
    EndpointDatasetContentProof,
)
from process.importers.provider_directory.publication import (
    ProviderDirectoryArtifactBuildStale,
    _ArtifactContentProofIdentity,
)
from process.provider_directory_profile_uhc_flex import (
    is_uhc_flex_profile_source,
    is_uhc_flex_publication_metadata_valid,
    uhc_flex_profile_expected_resources,
)
from process.provider_directory_proof_store import (
    PROVIDER_DIRECTORY_CONTENT_PROOF_CONTRACT_ID,
    PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY,
    PROVIDER_DIRECTORY_SEMANTIC_CONTENT_PROOF_CONTRACT_ID,
    PROVIDER_DIRECTORY_SEMANTIC_CONTENT_V4_PROOF_CONTRACT_ID,
    ProviderDirectoryProofStoreError,
    ProviderDirectoryStoredProofOptions,
    validate_stored_dataset_proof_metadata,
)
from process.provider_directory_resource_hash import (
    SEMANTIC_CONTENT_RESOURCE_HASH_CONTRACT,
    SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT,
    is_semantic_resource_hash_contract,
)
from process.provider_directory_source_summary import (
    SOURCE_SUMMARY_METADATA_KEY,
    ProviderDirectorySourceSummaryError,
    validate_fhir_source_summary,
)
from process.uhc_final_publication_contract import PROVIDER_DIRECTORY_OUTCOME_RESOURCE_COUNTS_METADATA_KEY
from process.uhc_retained_summary_contract import UHC_RETAINED_SOURCE_ID

__all__ = (
    "_artifact_content_proof_identity",
    "_artifact_content_proof_resources",
    "_artifact_content_proof_source_ids",
    "_artifact_dataset_resource_profile",
    "_artifact_dataset_retained_resources",
    "_artifact_dataset_row_identity",
    "_artifact_flex_retained_resources",
    "_artifact_normalized_receipt_proof_identity",
    "_artifact_normalized_receipt_resources",
    "_artifact_normalized_receipt_summary",
    "_artifact_projected_content_proof_resources",
    "_artifact_projected_retained_resources",
    "_artifact_standard_retained_resources",
)


def _artifact_dataset_resource_profile(
    raw_profile: Any,
    *,
    dataset_id: str,
    field_name: str,
) -> tuple[str, ...]:
    decoded_profile = raw_profile
    if isinstance(decoded_profile, str):
        try:
            decoded_profile = monolith_override("json", json).loads(decoded_profile)
        except monolith_override("json", json).JSONDecodeError as exc:
            raise RuntimeError(
                f"provider_directory_artifact_dataset_profile_invalid:{dataset_id}:{field_name}"
            ) from exc
    if not isinstance(decoded_profile, list):
        raise RuntimeError(f"provider_directory_artifact_dataset_profile_invalid:{dataset_id}:{field_name}")
    resource_types = [monolith_attr("_clean_text")(entry) for entry in decoded_profile]
    if any(
        resource_type not in monolith_override("DEFAULT_RESOURCES", DEFAULT_RESOURCES)
        for resource_type in resource_types
    ) or len(set(resource_types)) != len(resource_types):
        raise RuntimeError(f"provider_directory_artifact_dataset_profile_invalid:{dataset_id}:{field_name}")
    return tuple(sorted(resource_types))


def _artifact_dataset_row_identity(
    dataset_row_map: Mapping[str, Any],
) -> tuple[dict[str, str | None], str] | None:
    """Return required artifact identifiers and its serving endpoint."""

    value_by_name = {
        key: monolith_attr("_clean_text")(dataset_row_map.get(key))
        for key in ("source_id", "endpoint_id", "dataset_id", "evidence_run_id")
    }
    if not all(value_by_name.values()):
        return None
    serving_endpoint_id = (
        monolith_attr("_clean_text")(dataset_row_map.get("serving_endpoint_id")) or value_by_name["endpoint_id"] or ""
    )
    return value_by_name, serving_endpoint_id


def _artifact_content_proof_identity(
    publication_metadata: dict[str, Any],
    selected_resources: tuple[str, ...],
    dataset_id: str,
) -> _ArtifactContentProofIdentity:
    """Recover one artifact's persisted hash, date, and resource scope."""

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
            selected_resources,
            resource_hash_contract,
        )
    except RuntimeError as error:
        raise monolith_override("ProviderDirectoryArtifactBuildStale", ProviderDirectoryArtifactBuildStale)(
            "provider_directory_artifact_content_proof_invalid:" + dataset_id
        ) from error
    return monolith_override("_ArtifactContentProofIdentity", _ArtifactContentProofIdentity)(
        resource_hash_contract=resource_hash_contract,
        semantic_projection_as_of=semantic_projection_as_of,
        proof_resource_scope=proof_resource_scope,
    )


def _artifact_content_proof_source_ids(
    publication_metadata: dict[str, Any],
    source_id: str,
    dataset_id: str,
) -> tuple[str, ...]:
    """Return the canonical nonempty source scope committed by a proof."""

    raw_source_ids = publication_metadata.get("source_ids")
    source_ids = (
        tuple(sorted(raw_source_ids))
        if isinstance(raw_source_ids, list)
        and all(
            isinstance(source_id_value, str) and bool(source_id_value) and source_id_value == source_id_value.strip()
            for source_id_value in raw_source_ids
        )
        else ()
    )
    if not source_ids or len(source_ids) != len(set(source_ids)) or source_id not in source_ids:
        raise monolith_override("ProviderDirectoryArtifactBuildStale", ProviderDirectoryArtifactBuildStale)(
            "provider_directory_artifact_content_proof_invalid:" + dataset_id
        )
    return source_ids


def _artifact_content_proof_resources(
    raw_content_proof: Any,
    *,
    dataset_id: str,
    endpoint_id: str,
    evidence_run_id: str,
    source_ids: tuple[str, ...],
    selected_resources: tuple[str, ...],
    proof_identity: _ArtifactContentProofIdentity,
) -> tuple[str, ...]:
    """Validate a sealed content proof and return every proven family."""

    try:
        stored_proof = monolith_override(
            "validate_stored_dataset_proof_metadata", validate_stored_dataset_proof_metadata
        )(
            raw_content_proof,
            dataset_id=dataset_id,
            endpoint_id=endpoint_id,
            acquisition_root_run_id=evidence_run_id,
            source_ids=source_ids,
            selected_resources=selected_resources,
            options=monolith_override("ProviderDirectoryStoredProofOptions", ProviderDirectoryStoredProofOptions)(
                proof_resource_scope=proof_identity.proof_resource_scope,
                expected_resource_hash_contract=(proof_identity.resource_hash_contract),
                expected_semantic_projection_as_of=(proof_identity.semantic_projection_as_of),
            ),
        )
    except monolith_override("ProviderDirectoryProofStoreError", ProviderDirectoryProofStoreError) as error:
        raise monolith_override("ProviderDirectoryArtifactBuildStale", ProviderDirectoryArtifactBuildStale)(
            "provider_directory_artifact_content_proof_invalid:" + dataset_id
        ) from error
    return tuple(sorted(stored_proof["resource_counts"]))


def _artifact_flex_retained_resources(
    *,
    endpoint_id: str,
    dataset_id: str,
    evidence_run_id: str,
    selected_resources: tuple[str, ...],
    publication_metadata: Mapping[str, Any],
    dataset_scoped_ready: bool,
) -> tuple[str, ...]:
    """Return exact variant resources only under dedicated readiness metadata."""

    expected_resources = monolith_override("uhc_flex_profile_expected_resources", uhc_flex_profile_expected_resources)(
        dataset_id
    )
    if not (
        dataset_scoped_ready
        and expected_resources is not None
        and selected_resources == tuple(sorted(expected_resources))
        and monolith_override("is_uhc_flex_publication_metadata_valid", is_uhc_flex_publication_metadata_valid)(
            publication_metadata,
            dataset_id=dataset_id,
            endpoint_id=endpoint_id,
            evidence_run_id=evidence_run_id,
        )
    ):
        raise monolith_override("ProviderDirectoryArtifactBuildStale", ProviderDirectoryArtifactBuildStale)(
            "provider_directory_artifact_dataset_scoped_proof_invalid:" + dataset_id
        )
    return selected_resources


def _artifact_dataset_retained_resources(
    *,
    source_id: str,
    endpoint_id: str,
    dataset_id: str,
    evidence_run_id: str,
    selected_resources: tuple[str, ...],
    publication_metadata: dict[str, Any],
    dataset_scoped_ready: bool = False,
) -> tuple[str, ...]:
    """Return the exact proof-bearing families available to artifacts."""

    if monolith_override("is_uhc_flex_profile_source", is_uhc_flex_profile_source)(source_id):
        return monolith_override("_artifact_flex_retained_resources", _artifact_flex_retained_resources)(
            endpoint_id=endpoint_id,
            dataset_id=dataset_id,
            evidence_run_id=evidence_run_id,
            selected_resources=selected_resources,
            publication_metadata=publication_metadata,
            dataset_scoped_ready=dataset_scoped_ready,
        )
    return monolith_override("_artifact_standard_retained_resources", _artifact_standard_retained_resources)(
        source_id=source_id,
        endpoint_id=endpoint_id,
        dataset_id=dataset_id,
        evidence_run_id=evidence_run_id,
        selected_resources=selected_resources,
        publication_metadata=publication_metadata,
    )


def _artifact_standard_retained_resources(
    *,
    source_id: str,
    endpoint_id: str,
    dataset_id: str,
    evidence_run_id: str,
    selected_resources: tuple[str, ...],
    publication_metadata: dict[str, Any],
) -> tuple[str, ...]:
    """Return proof-bearing resources for ordinary or retained-file datasets."""

    proof_identity = monolith_override("_artifact_content_proof_identity", _artifact_content_proof_identity)(
        publication_metadata,
        selected_resources,
        dataset_id,
    )
    if source_id == monolith_override("UHC_RETAINED_SOURCE_ID", UHC_RETAINED_SOURCE_ID):
        if (
            monolith_override("is_semantic_resource_hash_contract", is_semantic_resource_hash_contract)(
                proof_identity.resource_hash_contract
            )
            or proof_identity.proof_resource_scope is not None
        ):
            raise monolith_override("ProviderDirectoryArtifactBuildStale", ProviderDirectoryArtifactBuildStale)(
                "provider_directory_artifact_content_proof_invalid:" + dataset_id
            )
        return selected_resources
    raw_content_proof = publication_metadata.get(
        monolith_override(
            "PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY", PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY
        )
    )
    if raw_content_proof is None:
        if monolith_override("is_semantic_resource_hash_contract", is_semantic_resource_hash_contract)(
            proof_identity.resource_hash_contract
        ):
            raise monolith_override("ProviderDirectoryArtifactBuildStale", ProviderDirectoryArtifactBuildStale)(
                "provider_directory_artifact_content_proof_invalid:" + dataset_id
            )
        return selected_resources
    source_ids = monolith_override("_artifact_content_proof_source_ids", _artifact_content_proof_source_ids)(
        publication_metadata,
        source_id,
        dataset_id,
    )
    return monolith_override("_artifact_content_proof_resources", _artifact_content_proof_resources)(
        raw_content_proof,
        dataset_id=dataset_id,
        endpoint_id=endpoint_id,
        evidence_run_id=evidence_run_id,
        source_ids=source_ids,
        selected_resources=selected_resources,
        proof_identity=proof_identity,
    )


def _artifact_projected_retained_resources(
    dataset_row_map: Mapping[str, Any],
    *,
    source_id: str,
    endpoint_id: str,
    dataset_id: str,
    evidence_run_id: str,
    selected_resources: tuple[str, ...],
    publication_metadata: dict[str, Any],
    dataset_scoped_ready: bool,
) -> tuple[str, ...]:
    """Validate the bounded resource summary of a DB-admitted proof."""

    content_proof_present = dataset_row_map.get("content_proof_present")
    if (
        content_proof_present is False
        or monolith_override("is_uhc_flex_profile_source", is_uhc_flex_profile_source)(source_id)
        or source_id == monolith_override("UHC_RETAINED_SOURCE_ID", UHC_RETAINED_SOURCE_ID)
    ):
        return monolith_override("_artifact_dataset_retained_resources", _artifact_dataset_retained_resources)(
            source_id=source_id,
            endpoint_id=endpoint_id,
            dataset_id=dataset_id,
            evidence_run_id=evidence_run_id,
            selected_resources=selected_resources,
            publication_metadata=publication_metadata,
            dataset_scoped_ready=dataset_scoped_ready,
        )
    if content_proof_present is not True:
        raise monolith_override("ProviderDirectoryArtifactBuildStale", ProviderDirectoryArtifactBuildStale)(
            "provider_directory_artifact_content_proof_invalid:" + dataset_id
        )
    proof_identity = monolith_override("_artifact_content_proof_identity", _artifact_content_proof_identity)(
        publication_metadata,
        selected_resources,
        dataset_id,
    )
    monolith_override("_artifact_content_proof_source_ids", _artifact_content_proof_source_ids)(
        publication_metadata,
        source_id,
        dataset_id,
    )
    return monolith_override(
        "_artifact_projected_content_proof_resources", _artifact_projected_content_proof_resources
    )(
        dataset_row_map,
        dataset_id=dataset_id,
        selected_resources=selected_resources,
        proof_resource_scope=proof_identity.proof_resource_scope,
    )


def _artifact_projected_content_proof_resources(
    dataset_row_map: Mapping[str, Any],
    *,
    dataset_id: str,
    selected_resources: tuple[str, ...],
    proof_resource_scope: tuple[str, ...] | None,
) -> tuple[str, ...]:
    """Validate the bounded resource keyset projected by PostgreSQL."""

    try:
        retained_resources = monolith_override(
            "_artifact_dataset_resource_profile", _artifact_dataset_resource_profile
        )(
            dataset_row_map.get("content_proof_resources"),
            dataset_id=dataset_id,
            field_name="content_proof_resources",
        )
    except RuntimeError as error:
        raise monolith_override("ProviderDirectoryArtifactBuildStale", ProviderDirectoryArtifactBuildStale)(
            "provider_directory_artifact_content_proof_invalid:" + dataset_id
        ) from error
    if not set(selected_resources).issubset(retained_resources) or (
        proof_resource_scope is not None and not set(retained_resources).issubset(proof_resource_scope)
    ):
        raise monolith_override("ProviderDirectoryArtifactBuildStale", ProviderDirectoryArtifactBuildStale)(
            "provider_directory_artifact_content_proof_invalid:" + dataset_id
        )
    return retained_resources


def _artifact_normalized_receipt_summary(
    dataset_row_map: Mapping[str, Any],
    *,
    source_id: str,
    endpoint_id: str,
    dataset_id: str,
    evidence_run_id: str,
    selected_resources: tuple[str, ...],
    publication_metadata: dict[str, Any],
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Validate the source summary and rebuild its exact outcome receipt."""

    source_ids = monolith_override("_artifact_content_proof_source_ids", _artifact_content_proof_source_ids)(
        publication_metadata,
        source_id,
        dataset_id,
    )
    source_summary = monolith_override("validate_fhir_source_summary", validate_fhir_source_summary)(
        publication_metadata.get(monolith_override("SOURCE_SUMMARY_METADATA_KEY", SOURCE_SUMMARY_METADATA_KEY)),
        expected_by_field={
            "dataset_id": dataset_id,
            "endpoint_id": endpoint_id,
            "acquisition_root_run_id": evidence_run_id,
            "dataset_hash": dataset_row_map.get("dataset_hash"),
            "source_ids": list(source_ids),
            "selected_resources": list(selected_resources),
            "total_resources": dataset_row_map.get("resource_count"),
        },
    )
    content_proof = monolith_override("EndpointDatasetContentProof", EndpointDatasetContentProof)(
        dataset_hash=source_summary["dataset_hash"],
        resource_count=source_summary["total_resources"],
        resource_hashes=dict(source_summary["resource_hashes"]),
        resource_counts=dict(source_summary["resource_counts"]),
    )
    candidate = monolith_override("EndpointDatasetCandidate", EndpointDatasetCandidate)(
        endpoint_id=endpoint_id,
        dataset_id=dataset_id,
        acquisition_root_run_id=evidence_run_id,
        source_ids=source_ids,
        selected_resources=selected_resources,
        import_run_id=None,
        previous_dataset_id=None,
    )
    return source_summary, monolith_override("_outcome_resource_count_proof", _outcome_resource_count_proof)(
        candidate,
        content_proof,
    )


def _artifact_normalized_receipt_proof_identity(
    dataset_row_map: Mapping[str, Any],
    publication_metadata: dict[str, Any],
    selected_resources: tuple[str, ...],
    dataset_id: str,
    expected_outcome: dict[str, Any],
) -> _ArtifactContentProofIdentity:
    """Bind one exact outcome receipt to its stored proof seal."""

    proof_identity = monolith_override("_artifact_content_proof_identity", _artifact_content_proof_identity)(
        publication_metadata,
        selected_resources,
        dataset_id,
    )
    expected_contract_id = {
        monolith_override("SEMANTIC_CONTENT_RESOURCE_HASH_CONTRACT", SEMANTIC_CONTENT_RESOURCE_HASH_CONTRACT): (
            monolith_override(
                "PROVIDER_DIRECTORY_SEMANTIC_CONTENT_PROOF_CONTRACT_ID",
                PROVIDER_DIRECTORY_SEMANTIC_CONTENT_PROOF_CONTRACT_ID,
            )
        ),
        monolith_override("SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT", SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT): (
            monolith_override(
                "PROVIDER_DIRECTORY_SEMANTIC_CONTENT_V4_PROOF_CONTRACT_ID",
                PROVIDER_DIRECTORY_SEMANTIC_CONTENT_V4_PROOF_CONTRACT_ID,
            )
        ),
    }.get(
        proof_identity.resource_hash_contract,
        monolith_override("PROVIDER_DIRECTORY_CONTENT_PROOF_CONTRACT_ID", PROVIDER_DIRECTORY_CONTENT_PROOF_CONTRACT_ID),
    )
    raw_contract_id = dataset_row_map.get("content_proof_contract_id")
    raw_proof_sha256 = dataset_row_map.get("content_proof_sha256")
    if (
        publication_metadata.get(
            monolith_override(
                "PROVIDER_DIRECTORY_OUTCOME_RESOURCE_COUNTS_METADATA_KEY",
                PROVIDER_DIRECTORY_OUTCOME_RESOURCE_COUNTS_METADATA_KEY,
            )
        )
        != expected_outcome
        or type(raw_contract_id) is not str
        or raw_contract_id != expected_contract_id
        or type(raw_proof_sha256) is not str
        or monolith_override("re", re).fullmatch(r"[0-9a-f]{64}", raw_proof_sha256) is None
    ):
        raise monolith_override("ProviderDirectoryArtifactBuildStale", ProviderDirectoryArtifactBuildStale)(
            "provider_directory_artifact_normalized_receipt_invalid:" + dataset_id
        )
    return proof_identity


def _artifact_normalized_receipt_resources(
    dataset_row_map: Mapping[str, Any],
    *,
    source_id: str,
    endpoint_id: str,
    dataset_id: str,
    evidence_run_id: str,
    selected_resources: tuple[str, ...],
    publication_metadata: dict[str, Any],
) -> tuple[str, ...]:
    """Validate one small, self-hashed FHIR receipt without its shard array."""

    try:
        source_summary, expected_outcome = monolith_override(
            "_artifact_normalized_receipt_summary", _artifact_normalized_receipt_summary
        )(
            dataset_row_map,
            source_id=source_id,
            endpoint_id=endpoint_id,
            dataset_id=dataset_id,
            evidence_run_id=evidence_run_id,
            selected_resources=selected_resources,
            publication_metadata=publication_metadata,
        )
    except (
        monolith_override("ProviderDirectorySourceSummaryError", ProviderDirectorySourceSummaryError),
        RuntimeError,
    ) as error:
        raise monolith_override("ProviderDirectoryArtifactBuildStale", ProviderDirectoryArtifactBuildStale)(
            "provider_directory_artifact_normalized_receipt_invalid:" + dataset_id
        ) from error
    proof_identity = monolith_override(
        "_artifact_normalized_receipt_proof_identity", _artifact_normalized_receipt_proof_identity
    )(
        dataset_row_map,
        publication_metadata,
        selected_resources,
        dataset_id,
        expected_outcome,
    )
    return monolith_override(
        "_artifact_projected_content_proof_resources", _artifact_projected_content_proof_resources
    )(
        {"content_proof_resources": list(source_summary["resource_counts"])},
        dataset_id=dataset_id,
        selected_resources=selected_resources,
        proof_resource_scope=proof_identity.proof_resource_scope,
    )

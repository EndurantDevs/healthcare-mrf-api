# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Twin-root dataset proof state, lineage/hash checks, and baseline compatibility assertions."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from process.importers.provider_directory.compat import monolith_attr, monolith_override
from process.importers.provider_directory.endpoint_verification.dataset_orphan import (
    _dataset_proof_resource_scope,
    _dataset_resource_hash_contract,
    _dataset_semantic_projection_as_of,
)
from process.importers.provider_directory.endpoint_verification.subset_proofs import (
    _is_embedded_twin_hash_contract_exact,
    _validate_finalized_content_proof,
    _validated_persisted_subset_completion_pair,
)
from process.importers.provider_directory.ingestion import _embedded_twin_hash_contract_fields
from process.importers.provider_directory.pagination import EndpointDatasetCandidate
from process.provider_directory_proof_store import PROVIDER_DIRECTORY_PROOF_RESOURCE_SCOPE_METADATA_KEY

__all__ = (
    "_TwinRootDatasetProofState",
    "_assert_compatible_twin_root_baseline",
    "_assert_matched_twin_root_dataset_proof",
    "_is_twin_root_proof_hash_exact",
    "_is_twin_root_proof_lineage_exact",
    "_twin_root_baseline_proof",
    "_twin_root_dataset_proof",
    "_twin_root_dataset_proof_state",
)


@dataclass(frozen=True)
class _TwinRootDatasetProofState:
    metadata: Any
    verification: Any
    proof: Any
    semantic_projection_as_of: str | None
    stored_proof_resource_scope: list[str] | None
    proof_resource_count: int
    dataset_resource_count: int


def _twin_root_dataset_proof_state(
    dataset_map: dict[str, Any],
) -> _TwinRootDatasetProofState:
    """Recover the normalized fields used by twin-root identity checks."""

    metadata = dataset_map.get("publication_metadata_json")
    verification = (
        metadata.get(monolith_attr("TWIN_ROOT_VERIFICATION_METADATA_KEY")) if isinstance(metadata, dict) else None
    )
    proof = verification.get("proof") if isinstance(verification, dict) else None
    resource_hash_contract = monolith_override("_dataset_resource_hash_contract", _dataset_resource_hash_contract)(
        dataset_map
    )
    projection_as_of = monolith_override("_dataset_semantic_projection_as_of", _dataset_semantic_projection_as_of)(
        dataset_map,
        resource_hash_contract,
    )
    selected_resources = metadata.get("selected_resources") if isinstance(metadata, dict) else ()
    proof_resource_scope = monolith_override("_dataset_proof_resource_scope", _dataset_proof_resource_scope)(
        dataset_map,
        selected_resources,
        resource_hash_contract,
    )
    try:
        if proof is None:
            raise AttributeError("proof_missing")
        proof_resource_count = int(proof.get("resource_count") or 0)
        dataset_resource_count = int(dataset_map.get("resource_count") or 0)
    except AttributeError, TypeError, ValueError:
        proof_resource_count = -1
        dataset_resource_count = -2
    return monolith_override("_TwinRootDatasetProofState", _TwinRootDatasetProofState)(
        metadata=metadata,
        verification=verification,
        proof=proof,
        semantic_projection_as_of=projection_as_of,
        stored_proof_resource_scope=(list(proof_resource_scope) if proof_resource_scope is not None else None),
        proof_resource_count=proof_resource_count,
        dataset_resource_count=dataset_resource_count,
    )


def _is_twin_root_proof_lineage_exact(
    dataset_map: dict[str, Any],
    proof_state: _TwinRootDatasetProofState,
    verification_role: str,
    admission_role: str,
) -> bool:
    """Return whether roles and immutable dataset lineage match."""

    metadata = proof_state.metadata
    verification = proof_state.verification
    proof = proof_state.proof
    if not all(isinstance(document, dict) for document in (metadata, verification, proof)):
        return False
    return bool(
        verification.get("role") == verification_role
        and verification.get("admission_role") == admission_role
        and metadata.get(monolith_attr("TWIN_ROOT_VERIFICATION_ROLE_KEY")) == admission_role
        and monolith_attr("_clean_text")(metadata.get(monolith_attr("TWIN_ROOT_VERIFICATION_CAMPAIGN_KEY")))
        and monolith_attr("_clean_text")(metadata.get(monolith_attr("TWIN_ROOT_VERIFICATION_SOURCE_SCOPE_KEY")))
        and proof.get(monolith_attr("TWIN_ROOT_VERIFICATION_CAMPAIGN_KEY"))
        == metadata.get(monolith_attr("TWIN_ROOT_VERIFICATION_CAMPAIGN_KEY"))
        and proof.get(monolith_attr("TWIN_ROOT_VERIFICATION_SOURCE_SCOPE_KEY"))
        == metadata.get(monolith_attr("TWIN_ROOT_VERIFICATION_SOURCE_SCOPE_KEY"))
        and monolith_attr("_clean_text")(proof.get("endpoint_id"))
        == monolith_attr("_clean_text")(dataset_map.get("endpoint_id"))
        and monolith_attr("_clean_text")(proof.get("acquisition_root_run_id"))
        == monolith_attr("_clean_text")(dataset_map.get("acquisition_root_run_id"))
        and proof.get("source_ids") == metadata.get("source_ids")
        and proof.get("selected_resources") == metadata.get("selected_resources")
        and proof.get("expected_resources") == metadata.get("expected_resources")
    )


def _is_twin_root_proof_hash_exact(
    dataset_map: dict[str, Any],
    proof_state: _TwinRootDatasetProofState,
) -> bool:
    """Return whether proof scope, date, hashes, and count all match."""

    metadata = proof_state.metadata
    proof = proof_state.proof
    if not isinstance(metadata, dict) or not isinstance(proof, dict):
        return False
    resource_hash_contract = monolith_override("_dataset_resource_hash_contract", _dataset_resource_hash_contract)(
        dataset_map
    )
    return bool(
        monolith_override("_is_embedded_twin_hash_contract_exact", _is_embedded_twin_hash_contract_exact)(
            proof,
            resource_hash_contract,
        )
        and metadata.get(
            monolith_override(
                "PROVIDER_DIRECTORY_PROOF_RESOURCE_SCOPE_METADATA_KEY",
                PROVIDER_DIRECTORY_PROOF_RESOURCE_SCOPE_METADATA_KEY,
            )
        )
        == proof_state.stored_proof_resource_scope
        and proof.get(
            monolith_override(
                "PROVIDER_DIRECTORY_PROOF_RESOURCE_SCOPE_METADATA_KEY",
                PROVIDER_DIRECTORY_PROOF_RESOURCE_SCOPE_METADATA_KEY,
            )
        )
        == proof_state.stored_proof_resource_scope
        and metadata.get(monolith_attr("SEMANTIC_PROJECTION_AS_OF_METADATA_KEY"))
        == proof_state.semantic_projection_as_of
        and proof.get(monolith_attr("SEMANTIC_PROJECTION_AS_OF_METADATA_KEY")) == proof_state.semantic_projection_as_of
        and isinstance(proof.get("resource_hashes"), dict)
        and isinstance(proof.get("resource_counts"), dict)
        and monolith_attr("_clean_text")(proof.get("dataset_hash"))
        == monolith_attr("_clean_text")(dataset_map.get("dataset_hash"))
        and proof_state.proof_resource_count == proof_state.dataset_resource_count
    )


def _twin_root_dataset_proof(
    dataset_map: dict[str, Any],
    *,
    verification_role: str,
    admission_role: str,
) -> dict[str, Any]:
    """Validate and return one persisted twin-root proof identity."""

    proof_state = monolith_override("_twin_root_dataset_proof_state", _twin_root_dataset_proof_state)(dataset_map)
    if not monolith_override("_is_twin_root_proof_lineage_exact", _is_twin_root_proof_lineage_exact)(
        dataset_map,
        proof_state,
        verification_role,
        admission_role,
    ) or not monolith_override("_is_twin_root_proof_hash_exact", _is_twin_root_proof_hash_exact)(
        dataset_map, proof_state
    ):
        raise RuntimeError("provider_directory_endpoint_dataset_verification_proof_invalid")
    monolith_override("_validate_finalized_content_proof", _validate_finalized_content_proof)(
        dataset_map,
        proof_state.metadata,
    )
    monolith_override("_validated_persisted_subset_completion_pair", _validated_persisted_subset_completion_pair)(
        dataset_map,
        proof_state.proof,
        proof_state.metadata,
    )
    return proof_state.proof


def _twin_root_baseline_proof(
    dataset_map: dict[str, Any],
) -> dict[str, Any]:
    try:
        proof = monolith_override("_twin_root_dataset_proof", _twin_root_dataset_proof)(
            dataset_map,
            verification_role="baseline",
            admission_role=monolith_attr("TWIN_ROOT_BASELINE_CANDIDATE_ROLE"),
        )
    except RuntimeError as exc:
        raise RuntimeError("provider_directory_endpoint_dataset_verification_baseline_invalid") from exc
    metadata = dataset_map["publication_metadata_json"]
    verification = metadata[monolith_attr("TWIN_ROOT_VERIFICATION_METADATA_KEY")]
    if (
        metadata.get(monolith_attr("TWIN_ROOT_VERIFICATION_BASELINE_DATASET_KEY")) is not None
        or verification.get("result") != "baseline_recorded"
    ):
        raise RuntimeError("provider_directory_endpoint_dataset_verification_baseline_invalid")
    return proof


def _assert_matched_twin_root_dataset_proof(
    dataset_map: dict[str, Any],
) -> None:
    monolith_override("_twin_root_dataset_proof", _twin_root_dataset_proof)(
        dataset_map,
        verification_role=monolith_attr("TWIN_ROOT_VERIFICATION_CANDIDATE_ROLE"),
        admission_role=monolith_attr("TWIN_ROOT_VERIFICATION_CANDIDATE_ROLE"),
    )
    metadata = dataset_map["publication_metadata_json"]
    verification = metadata[monolith_attr("TWIN_ROOT_VERIFICATION_METADATA_KEY")]
    if (
        verification.get("result") != "matched"
        or verification.get("mismatch_fields") != []
        or monolith_attr("_clean_text")(verification.get("baseline_dataset_id"))
        != monolith_attr("_clean_text")(metadata.get(monolith_attr("TWIN_ROOT_VERIFICATION_BASELINE_DATASET_KEY")))
    ):
        raise RuntimeError("provider_directory_endpoint_dataset_verification_match_invalid")


def _assert_compatible_twin_root_baseline(
    candidate: EndpointDatasetCandidate,
    dataset_map: dict[str, Any],
) -> None:
    """Require one baseline to match every persisted twin-root identity."""
    proof = monolith_override("_twin_root_baseline_proof", _twin_root_baseline_proof)(dataset_map)
    if dataset_map.get("completion_proof_required_version") != (candidate.completion_proof_required_version):
        raise RuntimeError("provider_directory_endpoint_dataset_verification_baseline_incompatible")
    baseline_hash_contract = monolith_override("_dataset_resource_hash_contract", _dataset_resource_hash_contract)(
        dataset_map
    )
    baseline_proof_resource_scope = monolith_override("_dataset_proof_resource_scope", _dataset_proof_resource_scope)(
        dataset_map,
        candidate.selected_resources,
        baseline_hash_contract,
    )
    expected_identity_by_field = {
        "endpoint_id": candidate.endpoint_id,
        "source_ids": list(candidate.source_ids),
        "selected_resources": list(candidate.selected_resources),
        **monolith_override("_embedded_twin_hash_contract_fields", _embedded_twin_hash_contract_fields)(
            baseline_hash_contract
        ),
        **(
            {
                monolith_override(
                    "PROVIDER_DIRECTORY_PROOF_RESOURCE_SCOPE_METADATA_KEY",
                    PROVIDER_DIRECTORY_PROOF_RESOURCE_SCOPE_METADATA_KEY,
                ): list(baseline_proof_resource_scope)
            }
            if baseline_proof_resource_scope is not None
            else {}
        ),
        "expected_resources": list(candidate.expected_resources),
        monolith_attr("TWIN_ROOT_VERIFICATION_CAMPAIGN_KEY"): (candidate.verification_campaign_id),
        monolith_attr("TWIN_ROOT_VERIFICATION_SOURCE_SCOPE_KEY"): (candidate.verification_source_scope_hash),
        monolith_attr("SEMANTIC_PROJECTION_AS_OF_METADATA_KEY"): (
            monolith_override("_dataset_semantic_projection_as_of", _dataset_semantic_projection_as_of)(
                dataset_map,
                baseline_hash_contract,
            )
        ),
    }
    if any(
        proof.get(field_name) != expected_value for field_name, expected_value in expected_identity_by_field.items()
    ):
        raise RuntimeError("provider_directory_endpoint_dataset_verification_baseline_incompatible")

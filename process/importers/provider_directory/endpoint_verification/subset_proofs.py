# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Server-issued subset coverage validation and finalized stored/semantic content proof checks."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from process.importers.provider_directory.compat import monolith_attr, monolith_override
from process.importers.provider_directory.endpoint_verification.dataset_orphan import (
    _dataset_proof_resource_scope,
    _dataset_resource_hash_contract,
    _dataset_semantic_projection_as_of,
)
from process.provider_directory_fhir_census_contract import SERVER_ISSUED_SUBSET_RESOURCE_TYPES
from process.provider_directory_fhir_subset_completion import (
    SERVER_ISSUED_SUBSET_REQUIRED_VERSION,
    validate_subset_completion_proof_pair,
    validate_subset_replay_evidence_pair,
)
from process.provider_directory_fhir_subset_completion import canonical_sha256 as subset_canonical_sha256
from process.provider_directory_proof_store import (
    PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY,
    ProviderDirectoryProofStoreError,
    ProviderDirectoryStoredProofOptions,
    validate_stored_dataset_proof_metadata,
)
from process.provider_directory_resource_hash import (
    RESOURCE_HASH_CONTRACT_METADATA_KEY,
    SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT,
    is_semantic_resource_hash_contract,
)
from process.uhc_final_publication_contract import PROVIDER_DIRECTORY_OUTCOME_RESOURCE_COUNTS_METADATA_KEY

__all__ = (
    "_is_embedded_twin_hash_contract_exact",
    "_is_finalized_semantic_outcome_exact",
    "_is_finalized_semantic_twin_proof_exact",
    "_is_finalized_subset_content_exact",
    "_is_nonnegative_resource_count",
    "_is_nonnegative_resource_count_map",
    "_validate_finalized_content_proof",
    "_validate_finalized_subset_completion_pair",
    "_validate_subset_coverage_totals",
    "_validate_subset_dataset_coverage",
    "_validate_subset_resource_continuation",
    "_validate_subset_resource_coverage",
    "_validate_subset_resource_geometry",
    "_validate_subset_unresolved_coverage",
    "_validated_finalized_stored_proof",
    "_validated_parent_subset_completion_pair",
    "_validated_persisted_subset_completion_pair",
    "_validated_subset_coverage_root",
)


def _validated_subset_coverage_root(
    metadata: Mapping[str, Any],
    completion_proof: Mapping[str, Any],
    completion_sha256: str,
) -> tuple[Mapping[str, Any], Mapping[str, Any]]:
    """Validate fixed coverage identity and return both resource maps."""

    coverage = metadata.get(monolith_attr("SERVER_ISSUED_SUBSET_COVERAGE_KEY"))
    expected_fields = {
        "cutoff",
        "scope",
        "advertised_pre",
        "advertised_post",
        "returned_unique",
        "deficit",
        "resources",
        "traversal_complete",
        "twin_state",
        "proof_sha256",
        "unresolved_reference_count",
        "unresolved_reference_counts",
        "missing_target_semantics",
        "absence_semantics",
        "publication_state_at_completion",
    }
    resources = coverage.get("resources") if isinstance(coverage, monolith_override("Mapping", Mapping)) else None
    twin_verification = metadata.get(monolith_attr("TWIN_ROOT_VERIFICATION_METADATA_KEY"))
    expected_twin_state = (
        twin_verification.get("result")
        if isinstance(twin_verification, monolith_override("Mapping", Mapping))
        else "not_required"
    )
    if (
        not isinstance(coverage, monolith_override("Mapping", Mapping))
        or set(coverage) != expected_fields
        or coverage.get("cutoff") != completion_proof["cutoff"]
        or coverage.get("scope") != "server_issued_traversal_subset"
        or coverage.get("traversal_complete") is not True
        or coverage.get("twin_state") != expected_twin_state
        or coverage.get("proof_sha256") != completion_sha256
        or coverage.get("missing_target_semantics") != "preserved_not_synthesized"
        or coverage.get("absence_semantics") != "unknown_under_subset"
        or coverage.get("publication_state_at_completion") != "not_published"
        or not isinstance(resources, monolith_override("Mapping", Mapping))
        or set(resources)
        != set(monolith_override("SERVER_ISSUED_SUBSET_RESOURCE_TYPES", SERVER_ISSUED_SUBSET_RESOURCE_TYPES))
    ):
        raise ValueError("provider_directory_subset_coverage_invalid")
    return coverage, resources


def _validate_subset_coverage_totals(
    coverage: Mapping[str, Any],
    completion_resources: Mapping[str, Any],
) -> None:
    """Require aggregate counters to equal their per-resource totals."""

    for count_name in (
        "advertised_pre",
        "advertised_post",
        "returned_unique",
        "deficit",
    ):
        if coverage.get(count_name) != sum(resource[count_name] for resource in completion_resources.values()):
            raise ValueError("provider_directory_subset_coverage_invalid")


def _validate_subset_resource_geometry(
    geometry: Any,
    resource_proof: Mapping[str, Any],
) -> None:
    """Bind sanitized page geometry to one canonical resource proof."""

    expected_fields = {
        "pages",
        "logical_terminal_offset",
        "sparse_pages",
        "empty_pages",
        "page_entry_counts_sha256",
        "geometry_sha256",
    }
    if (
        not isinstance(geometry, monolith_override("Mapping", Mapping))
        or set(geometry) != expected_fields
        or geometry.get("pages") != resource_proof["pages"]
        or geometry.get("logical_terminal_offset") != resource_proof["logical_terminal_offset"]
        or geometry.get("sparse_pages") != resource_proof["sparse_pages"]
        or geometry.get("empty_pages") != resource_proof["empty_pages"]
        or geometry.get("page_entry_counts_sha256")
        != monolith_override("subset_canonical_sha256", subset_canonical_sha256)(resource_proof["page_entry_counts"])
        or geometry.get("geometry_sha256") != resource_proof["geometry_sha256"]
    ):
        raise ValueError("provider_directory_subset_coverage_invalid")


def _validate_subset_resource_continuation(
    continuation: Any,
    resource_proof: Mapping[str, Any],
) -> None:
    """Bind sanitized continuation geometry to one canonical proof."""

    if (
        not isinstance(continuation, monolith_override("Mapping", Mapping))
        or set(continuation) != {"validated_hops", "chain_sha256"}
        or continuation.get("validated_hops") != resource_proof["pages"] - 1
        or continuation.get("chain_sha256") != resource_proof["continuation_shape_chain_sha256"]
    ):
        raise ValueError("provider_directory_subset_coverage_invalid")


def _validate_subset_resource_coverage(
    resource_coverage: Any,
    resource_proof: Mapping[str, Any],
    cutoff: str,
    *,
    expected_twin_state: str = "pending_matching_reviewed_root",
) -> None:
    """Validate one resource's safe coverage projection."""

    expected_fields = {
        "cutoff",
        "scope",
        "advertised_pre",
        "advertised_post",
        "returned_unique",
        "deficit",
        "geometry",
        "continuation",
        "twin_state",
        "proof_state",
        "unresolved_reference_count",
        "absence_semantics",
    }
    if (
        not isinstance(resource_coverage, monolith_override("Mapping", Mapping))
        or set(resource_coverage) != expected_fields
        or resource_coverage.get("cutoff") != cutoff
        or resource_coverage.get("scope") != "server_issued_traversal_subset"
        or any(
            resource_coverage.get(count_name) != resource_proof[count_name]
            for count_name in ("advertised_pre", "advertised_post", "returned_unique", "deficit")
        )
        or resource_coverage.get("absence_semantics") != "unknown_under_subset"
        or resource_coverage.get("twin_state") != expected_twin_state
        or resource_coverage.get("proof_state") != "resource_terminal_verified"
        or resource_coverage.get("unresolved_reference_count") is not None
    ):
        raise ValueError("provider_directory_subset_coverage_invalid")
    monolith_override("_validate_subset_resource_geometry", _validate_subset_resource_geometry)(
        resource_coverage.get("geometry"), resource_proof
    )
    monolith_override("_validate_subset_resource_continuation", _validate_subset_resource_continuation)(
        resource_coverage.get("continuation"), resource_proof
    )


def _validate_subset_unresolved_coverage(
    coverage: Mapping[str, Any],
) -> None:
    """Validate the optional exact unresolved-reference accounting."""

    unresolved_count = coverage.get("unresolved_reference_count")
    unresolved_counts = coverage.get("unresolved_reference_counts")
    if (unresolved_count is None) != (unresolved_counts is None):
        raise ValueError("provider_directory_subset_coverage_invalid")
    if unresolved_counts is not None and (
        not isinstance(unresolved_counts, monolith_override("Mapping", Mapping))
        or set(unresolved_counts)
        != {
            monolith_attr("PROVIDER_DIRECTORY_DATASET_NETWORK_PLAN_METADATA_KEY"),
            monolith_attr("PROVIDER_DIRECTORY_DATASET_AFFILIATION_ORGANIZATION_METADATA_KEY"),
        }
        or any(type(count) is not int or count < 0 for count in unresolved_counts.values())
        or unresolved_count != sum(unresolved_counts.values())
    ):
        raise ValueError("provider_directory_subset_coverage_invalid")


def _validate_subset_dataset_coverage(
    metadata: Mapping[str, Any],
    completion_proof: Mapping[str, Any],
    completion_sha256: str,
) -> None:
    """Bind sanitized status coverage to the canonical completion proof."""

    coverage, resources = monolith_override("_validated_subset_coverage_root", _validated_subset_coverage_root)(
        metadata, completion_proof, completion_sha256
    )
    completion_resources = completion_proof["resources"]
    monolith_override("_validate_subset_coverage_totals", _validate_subset_coverage_totals)(
        coverage, completion_resources
    )
    for resource_type, resource_proof in completion_resources.items():
        monolith_override("_validate_subset_resource_coverage", _validate_subset_resource_coverage)(
            resources.get(resource_type),
            resource_proof,
            completion_proof["cutoff"],
            expected_twin_state=(
                "not_required" if coverage.get("twin_state") == "not_required" else "pending_matching_reviewed_root"
            ),
        )
    monolith_override("_validate_subset_unresolved_coverage", _validate_subset_unresolved_coverage)(coverage)


def _validated_parent_subset_completion_pair(
    dataset_map: Mapping[str, Any],
) -> tuple[dict[str, Any], str] | None:
    """Validate the direct parent marker and atomic canonical proof pair."""

    marker = dataset_map.get("completion_proof_required_version")
    proof_json = dataset_map.get("completion_proof_json")
    proof_sha256 = dataset_map.get("completion_proof_sha256")
    if marker is None:
        if proof_json is not None or proof_sha256 is not None:
            raise RuntimeError("provider_directory_endpoint_dataset_verification_proof_invalid")
        return None
    if marker != monolith_override("SERVER_ISSUED_SUBSET_REQUIRED_VERSION", SERVER_ISSUED_SUBSET_REQUIRED_VERSION):
        raise RuntimeError("provider_directory_endpoint_dataset_verification_proof_invalid")
    try:
        completion_proof, completion_sha256 = monolith_override(
            "validate_subset_completion_proof_pair", validate_subset_completion_proof_pair
        )(proof_json, proof_sha256)
        metadata = monolith_attr("_json_object")(dataset_map.get("publication_metadata_json"))
        monolith_override("validate_subset_replay_evidence_pair", validate_subset_replay_evidence_pair)(
            metadata.get(monolith_attr("SERVER_ISSUED_SUBSET_REPLAY_EVIDENCE_KEY")),
            metadata.get(monolith_attr("SERVER_ISSUED_SUBSET_REPLAY_EVIDENCE_SHA256_KEY")),
            completion_proof,
            completion_sha256,
        )
        monolith_override("_validate_subset_dataset_coverage", _validate_subset_dataset_coverage)(
            metadata,
            completion_proof,
            completion_sha256,
        )
    except ValueError as exc:
        raise RuntimeError("provider_directory_endpoint_dataset_verification_proof_invalid") from exc
    return completion_proof, completion_sha256


def _validated_persisted_subset_completion_pair(
    dataset_map: Mapping[str, Any],
    embedded_proof: Mapping[str, Any],
    metadata: Mapping[str, Any],
) -> tuple[dict[str, Any], str] | None:
    completion_pair = monolith_override(
        "_validated_parent_subset_completion_pair", _validated_parent_subset_completion_pair
    )(dataset_map)
    if completion_pair is None:
        if (
            embedded_proof.get("completion_proof") is not None
            or embedded_proof.get("completion_proof_sha256") is not None
        ):
            raise RuntimeError("provider_directory_endpoint_dataset_verification_proof_invalid")
        return None
    completion_proof, completion_sha256 = completion_pair
    dataset_proof = completion_proof["dataset"]
    if (
        embedded_proof.get("completion_proof") != completion_proof
        or embedded_proof.get("completion_proof_sha256") != completion_sha256
        or completion_proof["campaign_id"] != metadata.get(monolith_attr("TWIN_ROOT_VERIFICATION_CAMPAIGN_KEY"))
        or dataset_proof["hash"] != dataset_map.get("dataset_hash")
        or dataset_proof["count"] != dataset_map.get("resource_count")
        or dataset_proof["resource_hashes"] != embedded_proof.get("resource_hashes")
        or dataset_proof["resource_counts"] != embedded_proof.get("resource_counts")
    ):
        raise RuntimeError("provider_directory_endpoint_dataset_verification_proof_invalid")
    return completion_proof, completion_sha256


def _validated_finalized_stored_proof(
    dataset_map: Mapping[str, Any],
    metadata: Mapping[str, Any],
) -> dict[str, Any]:
    """Validate the sealed shard proof bound to one finalized dataset."""

    dataset_id = monolith_attr("_clean_text")(dataset_map.get("dataset_id"))
    endpoint_id = monolith_attr("_clean_text")(dataset_map.get("endpoint_id"))
    acquisition_root_run_id = monolith_attr("_clean_text")(dataset_map.get("acquisition_root_run_id"))
    source_ids = metadata.get("source_ids")
    selected_resources = metadata.get("selected_resources")
    if (
        dataset_id is None
        or endpoint_id is None
        or acquisition_root_run_id is None
        or type(source_ids) is not list
        or type(selected_resources) is not list
    ):
        raise RuntimeError("provider_directory_endpoint_dataset_verification_proof_invalid")
    resource_hash_contract = monolith_override("_dataset_resource_hash_contract", _dataset_resource_hash_contract)(
        dataset_map
    )
    try:
        return monolith_override("validate_stored_dataset_proof_metadata", validate_stored_dataset_proof_metadata)(
            metadata.get(
                monolith_override(
                    "PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY", PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY
                )
            ),
            dataset_id=dataset_id,
            endpoint_id=endpoint_id,
            acquisition_root_run_id=acquisition_root_run_id,
            source_ids=source_ids,
            selected_resources=selected_resources,
            options=monolith_override("ProviderDirectoryStoredProofOptions", ProviderDirectoryStoredProofOptions)(
                proof_resource_scope=monolith_override("_dataset_proof_resource_scope", _dataset_proof_resource_scope)(
                    dataset_map,
                    selected_resources,
                    resource_hash_contract,
                ),
                expected_resource_hash_contract=resource_hash_contract,
                expected_semantic_projection_as_of=(
                    monolith_override("_dataset_semantic_projection_as_of", _dataset_semantic_projection_as_of)(
                        dataset_map,
                        resource_hash_contract,
                    )
                ),
            ),
        )
    except monolith_override("ProviderDirectoryProofStoreError", ProviderDirectoryProofStoreError) as exc:
        raise RuntimeError("provider_directory_endpoint_dataset_verification_proof_invalid") from exc


def _is_finalized_subset_content_exact(
    dataset_map: Mapping[str, Any],
    metadata: Mapping[str, Any],
    completion_proof: Mapping[str, Any],
    stored_proof: Mapping[str, Any],
) -> bool:
    """Return whether direct, shard, and parent commitments are identical."""

    completion_dataset = completion_proof["dataset"]
    return bool(
        completion_proof["campaign_id"] == metadata.get(monolith_attr("TWIN_ROOT_VERIFICATION_CAMPAIGN_KEY"))
        and completion_dataset["hash"] == dataset_map.get("dataset_hash")
        and completion_dataset["count"] == dataset_map.get("resource_count")
        and completion_dataset["hash"] == stored_proof.get("dataset_hash")
        and completion_dataset["count"] == stored_proof.get("resource_count")
        and completion_dataset["resource_hashes"] == stored_proof.get("resource_hashes")
        and completion_dataset["resource_counts"] == stored_proof.get("resource_counts")
    )


def _validate_finalized_subset_completion_pair(
    dataset_map: Mapping[str, Any],
    metadata: Mapping[str, Any],
) -> None:
    """Require a valid direct v3 pair on every finalized replay path."""

    completion_pair = monolith_override(
        "_validated_parent_subset_completion_pair", _validated_parent_subset_completion_pair
    )(dataset_map)
    if completion_pair is None:
        return
    completion_proof, _completion_sha256 = completion_pair
    stored_proof = monolith_override("_validated_finalized_stored_proof", _validated_finalized_stored_proof)(
        dataset_map,
        metadata,
    )
    if not monolith_override("_is_finalized_subset_content_exact", _is_finalized_subset_content_exact)(
        dataset_map,
        metadata,
        completion_proof,
        stored_proof,
    ):
        raise RuntimeError("provider_directory_endpoint_dataset_verification_proof_invalid")


def _is_finalized_semantic_outcome_exact(
    dataset_map: Mapping[str, Any],
    metadata: Mapping[str, Any],
    stored_proof: Mapping[str, Any],
) -> bool:
    """Return whether the finalized row and outcome bind the sealed proof."""

    outcome_proof = metadata.get(
        monolith_override(
            "PROVIDER_DIRECTORY_OUTCOME_RESOURCE_COUNTS_METADATA_KEY",
            PROVIDER_DIRECTORY_OUTCOME_RESOURCE_COUNTS_METADATA_KEY,
        )
    )
    return bool(
        isinstance(outcome_proof, monolith_override("Mapping", Mapping))
        and outcome_proof.get("complete") is True
        and type(outcome_proof.get("version")) is int
        and outcome_proof.get("version") == 1
        and monolith_override("_is_nonnegative_resource_count", _is_nonnegative_resource_count)(
            outcome_proof.get("resource_count")
        )
        and monolith_override("_is_nonnegative_resource_count", _is_nonnegative_resource_count)(
            dataset_map.get("resource_count")
        )
        and monolith_override("_is_nonnegative_resource_count", _is_nonnegative_resource_count)(
            stored_proof.get("resource_count")
        )
        and monolith_override("_is_nonnegative_resource_count_map", _is_nonnegative_resource_count_map)(
            outcome_proof.get("resource_counts")
        )
        and monolith_override("_is_nonnegative_resource_count_map", _is_nonnegative_resource_count_map)(
            stored_proof.get("resource_counts")
        )
        and outcome_proof.get("dataset_id") == dataset_map.get("dataset_id")
        and outcome_proof.get("endpoint_id") == dataset_map.get("endpoint_id")
        and outcome_proof.get("acquisition_root_run_id") == dataset_map.get("acquisition_root_run_id")
        and outcome_proof.get("source_ids") == metadata.get("source_ids")
        and outcome_proof.get("selected_resources") == metadata.get("selected_resources")
        and outcome_proof.get("dataset_hash") == dataset_map.get("dataset_hash") == stored_proof.get("dataset_hash")
        and outcome_proof.get("resource_count")
        == dataset_map.get("resource_count")
        == stored_proof.get("resource_count")
        and outcome_proof.get("resource_counts") == stored_proof.get("resource_counts")
    )


def _is_finalized_semantic_twin_proof_exact(
    metadata: Mapping[str, Any],
    stored_proof: Mapping[str, Any],
) -> bool:
    """Return whether an optional embedded twin proof matches the seal."""

    verification = metadata.get(monolith_attr("TWIN_ROOT_VERIFICATION_METADATA_KEY"))
    if verification is None:
        return True
    if not isinstance(verification, monolith_override("Mapping", Mapping)):
        return False
    embedded_proof = verification.get("proof")
    return bool(
        isinstance(embedded_proof, monolith_override("Mapping", Mapping))
        and monolith_override("_is_embedded_twin_hash_contract_exact", _is_embedded_twin_hash_contract_exact)(
            embedded_proof,
            stored_proof.get(
                monolith_override("RESOURCE_HASH_CONTRACT_METADATA_KEY", RESOURCE_HASH_CONTRACT_METADATA_KEY)
            ),
        )
        and monolith_override("_is_nonnegative_resource_count", _is_nonnegative_resource_count)(
            embedded_proof.get("resource_count")
        )
        and monolith_override("_is_nonnegative_resource_count", _is_nonnegative_resource_count)(
            stored_proof.get("resource_count")
        )
        and monolith_override("_is_nonnegative_resource_count_map", _is_nonnegative_resource_count_map)(
            embedded_proof.get("resource_counts")
        )
        and monolith_override("_is_nonnegative_resource_count_map", _is_nonnegative_resource_count_map)(
            stored_proof.get("resource_counts")
        )
        and embedded_proof.get("dataset_hash") == stored_proof.get("dataset_hash")
        and embedded_proof.get("resource_count") == stored_proof.get("resource_count")
        and embedded_proof.get("resource_hashes") == stored_proof.get("resource_hashes")
        and embedded_proof.get("resource_counts") == stored_proof.get("resource_counts")
    )


def _is_embedded_twin_hash_contract_exact(
    embedded_proof: Mapping[str, Any],
    resource_hash_contract: Any,
) -> bool:
    """Bind v4 twin proofs while preserving frozen v1-v3 proof shapes."""

    if resource_hash_contract == monolith_override(
        "SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT", SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT
    ):
        return embedded_proof.get(
            monolith_override("RESOURCE_HASH_CONTRACT_METADATA_KEY", RESOURCE_HASH_CONTRACT_METADATA_KEY)
        ) == (
            monolith_override("SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT", SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT)
        )
    return (
        monolith_override("RESOURCE_HASH_CONTRACT_METADATA_KEY", RESOURCE_HASH_CONTRACT_METADATA_KEY)
        not in embedded_proof
    )


def _is_nonnegative_resource_count(value: Any) -> bool:
    """Return whether a proof count is a strict nonnegative JSON integer."""

    return type(value) is int and value >= 0


def _is_nonnegative_resource_count_map(value: Any) -> bool:
    """Return whether every per-family proof count is a strict integer."""

    return bool(
        isinstance(value, monolith_override("Mapping", Mapping))
        and all(
            isinstance(resource_type, str)
            and monolith_override("_is_nonnegative_resource_count", _is_nonnegative_resource_count)(resource_count)
            for resource_type, resource_count in value.items()
        )
    )


def _validate_finalized_content_proof(
    dataset_map: Mapping[str, Any],
    metadata: Mapping[str, Any],
) -> None:
    """Bind finalized subset or semantic proof to every replay path."""

    monolith_override("_validate_finalized_subset_completion_pair", _validate_finalized_subset_completion_pair)(
        dataset_map, metadata
    )
    if not monolith_override("is_semantic_resource_hash_contract", is_semantic_resource_hash_contract)(
        monolith_override("_dataset_resource_hash_contract", _dataset_resource_hash_contract)(dataset_map)
    ):
        return
    stored_proof = monolith_override("_validated_finalized_stored_proof", _validated_finalized_stored_proof)(
        dataset_map, metadata
    )
    if not monolith_override("_is_finalized_semantic_outcome_exact", _is_finalized_semantic_outcome_exact)(
        dataset_map,
        metadata,
        stored_proof,
    ) or not monolith_override("_is_finalized_semantic_twin_proof_exact", _is_finalized_semantic_twin_proof_exact)(
        metadata,
        stored_proof,
    ):
        raise RuntimeError("provider_directory_endpoint_dataset_verification_proof_invalid")

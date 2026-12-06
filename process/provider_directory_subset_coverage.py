# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Reviewed server-issued traversal subset coverage summaries for endpoint datasets."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any


def subset_resource_coverage_map(
    directory: Any,
    diagnostics_by_resource: Mapping[str, Any],
    *,
    twin_state: str = "pending_matching_reviewed_root",
) -> dict[str, Any]:
    """Return sanitized terminal coverage for every reviewed family."""
    coverage_by_resource: dict[str, Any] = {}
    for resource_type in directory.SERVER_ISSUED_SUBSET_RESOURCE_TYPES:
        diagnostic_by_field = diagnostics_by_resource.get(resource_type)
        proof_by_field = (
            diagnostic_by_field.get("server_issued_subset_completeness")
            if isinstance(diagnostic_by_field, Mapping)
            else None
        )
        coverage_by_field = directory._server_issued_subset_coverage(proof_by_field)
        if coverage_by_field is None:
            raise RuntimeError("provider_directory_subset_coverage_invalid")
        coverage_by_field["twin_state"] = twin_state
        coverage_by_resource[resource_type] = coverage_by_field
    return coverage_by_resource


def subset_unresolved_relation_counts(
    directory: Any,
    relation_proof_by_name: Mapping[str, Any],
) -> dict[str, int]:
    """Return exact missing-target counts only after relation validation."""
    unresolved_by_relation: dict[str, int] = {}
    for relation_name in (
        directory.PROVIDER_DIRECTORY_DATASET_NETWORK_PLAN_METADATA_KEY,
        directory.PROVIDER_DIRECTORY_DATASET_AFFILIATION_ORGANIZATION_METADATA_KEY,
    ):
        relation_proof = relation_proof_by_name.get(relation_name)
        if not isinstance(relation_proof, Mapping):
            unresolved_by_relation = {}
            break
        unresolved_count = relation_proof.get("unresolved_reference_count")
        if type(unresolved_count) is not int or unresolved_count < 0:
            raise RuntimeError("provider_directory_subset_coverage_invalid")
        unresolved_by_relation[relation_name] = unresolved_count
    return unresolved_by_relation


def _subset_aggregate_coverage_counts(
    resources_by_type: Mapping[str, Mapping[str, Any]],
) -> dict[str, int]:
    return {
        count_name: sum(resource_entry[count_name] for resource_entry in resources_by_type.values())
        for count_name in (
            "advertised_pre",
            "advertised_post",
            "returned_unique",
            "deficit",
        )
    }


def _subset_dataset_coverage(
    directory: Any,
    candidate: Any,
    diagnostics_by_resource: Mapping[str, Any],
    completion_proof: Mapping[str, Any],
    completion_sha256: str,
    relation_proof_by_name: Mapping[str, Any],
    verification_metadata: Mapping[str, Any],
) -> dict[str, Any]:
    """Build the sealed safe coverage object from validated proof inputs."""
    is_single_root = bool(
        candidate.reviewed_root_policy is not None and not candidate.reviewed_root_policy.is_twin_root_required
    )
    coverage_by_resource = subset_resource_coverage_map(
        directory,
        diagnostics_by_resource,
        twin_state=("not_required" if is_single_root else "pending_matching_reviewed_root"),
    )
    unresolved_by_relation = subset_unresolved_relation_counts(directory, relation_proof_by_name)
    twin_verification = verification_metadata.get(directory.TWIN_ROOT_VERIFICATION_METADATA_KEY)
    twin_state = twin_verification.get("result") if isinstance(twin_verification, Mapping) else "not_required"
    resources_by_type = completion_proof["resources"]
    return {
        "cutoff": completion_proof["cutoff"],
        "scope": "server_issued_traversal_subset",
        **_subset_aggregate_coverage_counts(resources_by_type),
        "resources": coverage_by_resource,
        "traversal_complete": True,
        "twin_state": twin_state,
        "proof_sha256": completion_sha256,
        "unresolved_reference_count": (sum(unresolved_by_relation.values()) if unresolved_by_relation else None),
        "unresolved_reference_counts": (
            dict(sorted(unresolved_by_relation.items())) if unresolved_by_relation else None
        ),
        "missing_target_semantics": "preserved_not_synthesized",
        "absence_semantics": "unknown_under_subset",
        "publication_state_at_completion": "not_published",
    }


def subset_dataset_coverage_metadata(
    directory: Any,
    candidate: Any,
    diagnostics_by_resource: Mapping[str, Any],
    content_proof: Any,
    relation_proof_by_name: Mapping[str, Any],
    verification_metadata: Mapping[str, Any],
) -> dict[str, Any]:
    """Summarize honest subset coverage without asserting absent resources."""
    if candidate.completion_proof_required_version is None:
        return {}
    completion_proof = content_proof.completion_proof
    completion_sha256 = content_proof.completion_proof_sha256
    if not isinstance(completion_proof, Mapping) or not completion_sha256:
        raise RuntimeError("provider_directory_subset_coverage_invalid")
    return {
        directory.SERVER_ISSUED_SUBSET_COVERAGE_KEY: _subset_dataset_coverage(
            directory,
            candidate,
            diagnostics_by_resource,
            completion_proof,
            completion_sha256,
            relation_proof_by_name,
            verification_metadata,
        )
    }

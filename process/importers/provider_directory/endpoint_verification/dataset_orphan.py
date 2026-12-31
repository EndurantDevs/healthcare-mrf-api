# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Endpoint dataset state inspection, hash-contract scoping, and empty-orphan assertions."""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping
from dataclasses import replace
from typing import Any

from db.models import ProviderDirectoryDatasetResource, ProviderDirectoryEndpointDataset, db
from process import provider_directory_profile_scope_copy as profile_scope_copy
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.endpoint_verification.checkpoint_scope import (
    _pagination_checkpoint_row_mapping,
)
from process.importers.provider_directory.endpoint_verification.dataset_writes import (
    _endpoint_dataset_parent_proof_resource_scope,
    _endpoint_dataset_parent_selected_resources,
)
from process.importers.provider_directory.ingestion import _pagination_checkpoint_table_ref
from process.importers.provider_directory.pagination import (
    DEFAULT_RESOURCES,
    EndpointDatasetCandidate,
    EndpointDatasetCandidateSelection,
    _validated_semantic_projection_as_of,
)
from process.provider_directory_fhir_root_policy import REVIEWED_ROOT_POLICY_METADATA_KEY
from process.provider_directory_proof_store import PROVIDER_DIRECTORY_PROOF_RESOURCE_SCOPE_METADATA_KEY
from process.provider_directory_resource_hash import (
    DEFAULT_RESOURCE_HASH_CONTRACT,
    is_semantic_resource_hash_contract,
    persisted_resource_hash_contract,
)

__all__ = (
    "_assert_empty_endpoint_dataset_orphan",
    "_assert_empty_orphan_candidate_identity",
    "_candidate_proof_resource_scope",
    "_current_endpoint_dataset_id",
    "_dataset_proof_resource_scope",
    "_dataset_resource_hash_contract",
    "_dataset_semantic_projection_as_of",
    "_empty_orphan_expected_metadata",
    "_endpoint_dataset_state",
    "_has_empty_locked_candidate",
    "_resource_hash_contract_proof_scope",
    "_selection_with_semantic_projection_as_of",
)


async def _endpoint_dataset_state(dataset_id: str) -> dict[str, Any]:
    async with monolith_override("profile_scope_copy", profile_scope_copy).source_read_transaction(monolith_module()):
        row = await monolith_override("db", db).first(
            f"""
            SELECT dataset_id, endpoint_id, import_run_id,
                   acquisition_root_run_id, status,
                   is_current, previous_dataset_id, dataset_hash, resource_count,
                   validated_at, published_at,
                   publication_metadata_json, completion_proof_required_version,
                   completion_proof_json, completion_proof_sha256
              FROM {monolith_attr("_qt")(monolith_attr("_schema")(), monolith_override("ProviderDirectoryEndpointDataset", ProviderDirectoryEndpointDataset).__tablename__)}
             WHERE dataset_id = :dataset_id;
            """,
            dataset_id=dataset_id,
        )
    return monolith_override("_pagination_checkpoint_row_mapping", _pagination_checkpoint_row_mapping)(row)


def _dataset_resource_hash_contract(
    dataset_map: Mapping[str, Any],
) -> str:
    """Select the immutable hash contract for one existing or fresh root."""

    if not dataset_map:
        return monolith_override("DEFAULT_RESOURCE_HASH_CONTRACT", DEFAULT_RESOURCE_HASH_CONTRACT)
    raw_metadata = dataset_map.get("publication_metadata_json")
    if raw_metadata is None:
        metadata = None
    elif isinstance(raw_metadata, monolith_override("Mapping", Mapping)):
        metadata = raw_metadata
    elif isinstance(raw_metadata, str):
        try:
            decoded_metadata = monolith_override("json", json).loads(raw_metadata)
        except monolith_override("json", json).JSONDecodeError as exc:
            raise RuntimeError("provider_directory_resource_hash_contract_invalid") from exc
        if not isinstance(decoded_metadata, dict):
            raise RuntimeError("provider_directory_resource_hash_contract_invalid")
        metadata = decoded_metadata
    else:
        raise RuntimeError("provider_directory_resource_hash_contract_invalid")
    try:
        return monolith_override("persisted_resource_hash_contract", persisted_resource_hash_contract)(metadata)
    except ValueError as exc:
        raise RuntimeError("provider_directory_resource_hash_contract_invalid") from exc


def _dataset_semantic_projection_as_of(
    dataset_map: Mapping[str, Any],
    resource_hash_contract: str,
) -> str | None:
    """Create or recover the immutable v3 derived-field date."""

    if not monolith_override("is_semantic_resource_hash_contract", is_semantic_resource_hash_contract)(
        resource_hash_contract
    ):
        return None
    if not dataset_map:
        return monolith_attr("_now")().date().isoformat()
    metadata = monolith_attr("_json_object")(dataset_map.get("publication_metadata_json"))
    return monolith_override("_validated_semantic_projection_as_of", _validated_semantic_projection_as_of)(
        metadata.get(monolith_attr("SEMANTIC_PROJECTION_AS_OF_METADATA_KEY"))
    )


def _resource_hash_contract_proof_scope(
    selected_resources: Iterable[str],
    resource_hash_contract: str,
) -> tuple[str, ...] | None:
    """Derive the proof-bearing resource closure only for semantic v3."""

    if not monolith_override("is_semantic_resource_hash_contract", is_semantic_resource_hash_contract)(
        resource_hash_contract
    ):
        return None
    return monolith_attr("_provider_directory_proof_resource_scope")(selected_resources)


def _candidate_proof_resource_scope(
    candidate: EndpointDatasetCandidate,
) -> tuple[str, ...] | None:
    if not monolith_override("is_semantic_resource_hash_contract", is_semantic_resource_hash_contract)(
        candidate.resource_hash_contract
    ):
        if candidate.proof_resource_scope is not None:
            raise RuntimeError("provider_directory_endpoint_dataset_resource_scope_invalid")
        return None
    proof_resource_scope = (
        candidate.proof_resource_scope
        if candidate.proof_resource_scope is not None
        else monolith_attr("_provider_directory_proof_resource_scope")(candidate.selected_resources)
    )
    if (
        proof_resource_scope != tuple(sorted(set(proof_resource_scope)))
        or not set(candidate.selected_resources).issubset(proof_resource_scope)
        or not set(proof_resource_scope).issubset(monolith_override("DEFAULT_RESOURCES", DEFAULT_RESOURCES))
    ):
        raise RuntimeError("provider_directory_endpoint_dataset_resource_scope_invalid")
    return proof_resource_scope


def _dataset_proof_resource_scope(
    dataset_map: Mapping[str, Any],
    selected_resources: Iterable[str],
    resource_hash_contract: str,
) -> tuple[str, ...] | None:
    """Validate a persisted proof closure against its deterministic roots."""

    persisted_scope = monolith_override(
        "_endpoint_dataset_parent_proof_resource_scope", _endpoint_dataset_parent_proof_resource_scope
    )(
        dataset_map,
        resource_hash_contract,
    )
    if monolith_override("is_semantic_resource_hash_contract", is_semantic_resource_hash_contract)(
        resource_hash_contract
    ) and (
        monolith_override("_endpoint_dataset_parent_selected_resources", _endpoint_dataset_parent_selected_resources)(
            dataset_map
        )
        != tuple(sorted(set(selected_resources)))
    ):
        raise RuntimeError("provider_directory_endpoint_dataset_resource_scope_invalid")
    return persisted_scope


def _selection_with_semantic_projection_as_of(
    selection: EndpointDatasetCandidateSelection,
    dataset_map: Mapping[str, Any],
    selected_resources: Iterable[str],
) -> EndpointDatasetCandidateSelection:
    """Bind one selection to its persisted or fresh v3 projection date."""

    return monolith_override("replace", replace)(
        selection,
        semantic_projection_as_of=monolith_override(
            "_dataset_semantic_projection_as_of", _dataset_semantic_projection_as_of
        )(
            dataset_map,
            selection.resource_hash_contract,
        ),
        proof_resource_scope=(
            monolith_override("_dataset_proof_resource_scope", _dataset_proof_resource_scope)(
                dataset_map,
                selected_resources,
                selection.resource_hash_contract,
            )
            if dataset_map
            else monolith_override("_resource_hash_contract_proof_scope", _resource_hash_contract_proof_scope)(
                selected_resources,
                selection.resource_hash_contract,
            )
        ),
    )


async def _current_endpoint_dataset_id(
    endpoint_id: str,
    *,
    exclude_dataset_id: str,
) -> str | None:
    """Read the serving predecessor through the ordinary catalog credentials."""
    from process.provider_directory_generic_source_adapters import current_endpoint_dataset_record

    predecessor = await current_endpoint_dataset_record(
        monolith_module(), endpoint_id, exclude_dataset_id=exclude_dataset_id
    )
    return monolith_attr("_clean_text")(predecessor.get("dataset_id"))


async def _has_empty_locked_candidate(
    connection: Any,
    candidate: EndpointDatasetCandidate,
) -> bool:
    """Lock a candidate and reject stale or unproven orphan reuse."""
    existing_candidate = await connection.first(
        f"""
        SELECT dataset_id, endpoint_id, acquisition_root_run_id, status,
               is_current, publication_metadata_json,
               completion_proof_required_version, import_run_id, resource_count,
               published_at, validated_at, dataset_hash, completion_proof_json,
               completion_proof_sha256, candidate_storage_json
          FROM {monolith_attr("_qt")(monolith_attr("_schema")(), monolith_override("ProviderDirectoryEndpointDataset", ProviderDirectoryEndpointDataset).__tablename__)}
         WHERE dataset_id = :dataset_id
         FOR UPDATE;
        """,
        dataset_id=candidate.dataset_id,
    )
    if existing_candidate is not None and not candidate.reused_from_checkpoint and not candidate.repair_empty_orphan:
        raise RuntimeError("provider_directory_endpoint_dataset_active_conflict")
    existing_candidate_map = monolith_override(
        "_pagination_checkpoint_row_mapping", _pagination_checkpoint_row_mapping
    )(existing_candidate)
    if existing_candidate_map and (
        existing_candidate_map.get("is_current") is True
        or monolith_attr("_clean_text")(existing_candidate_map.get("status"))
        in monolith_attr("IMMUTABLE_ENDPOINT_DATASET_STATUSES")
        or monolith_attr("_clean_text")(existing_candidate_map.get("acquisition_root_run_id"))
        != candidate.acquisition_root_run_id
        or existing_candidate_map.get("completion_proof_required_version")
        != candidate.completion_proof_required_version
        or monolith_override("_dataset_resource_hash_contract", _dataset_resource_hash_contract)(existing_candidate_map)
        != candidate.resource_hash_contract
        or monolith_override("_dataset_semantic_projection_as_of", _dataset_semantic_projection_as_of)(
            existing_candidate_map,
            candidate.resource_hash_contract,
        )
        != candidate.semantic_projection_as_of
        or monolith_override("_dataset_proof_resource_scope", _dataset_proof_resource_scope)(
            existing_candidate_map,
            candidate.selected_resources,
            candidate.resource_hash_contract,
        )
        != monolith_override("_candidate_proof_resource_scope", _candidate_proof_resource_scope)(candidate)
    ):
        raise RuntimeError("provider_directory_endpoint_dataset_candidate_stale")
    from process.provider_directory_source_failure_control import has_verified_empty_orphan

    return await has_verified_empty_orphan(monolith_module(), existing_candidate_map, candidate)


def _assert_empty_orphan_candidate_identity(
    existing_candidate_map: dict[str, Any],
    candidate: EndpointDatasetCandidate,
    *,
    expected_status: str = "acquiring",
) -> None:
    """Require an empty orphan row to retain its exact acquisition identity."""
    from process.provider_directory_source_failure_control import assert_empty_orphan_candidate_identity

    assert_empty_orphan_candidate_identity(monolith_module(), existing_candidate_map, candidate, expected_status)


def _empty_orphan_expected_metadata(
    candidate: EndpointDatasetCandidate,
) -> dict[str, Any]:
    expected_metadata_by_field = {
        "acquisition_root_run_id": candidate.acquisition_root_run_id,
        "selected_resources": list(candidate.selected_resources),
        "source_ids": list(candidate.source_ids),
        "requires_twin_root_verification": (candidate.requires_twin_root_verification),
        monolith_attr("TWIN_ROOT_VERIFICATION_CAMPAIGN_KEY"): candidate.verification_campaign_id,
        monolith_attr("TWIN_ROOT_VERIFICATION_SOURCE_SCOPE_KEY"): (candidate.verification_source_scope_hash),
        monolith_attr("TWIN_ROOT_VERIFICATION_ROLE_KEY"): candidate.verification_role,
        monolith_attr("TWIN_ROOT_VERIFICATION_BASELINE_DATASET_KEY"): (candidate.verification_baseline_dataset_id),
        "completion_proof_required_version": (candidate.completion_proof_required_version),
        monolith_attr("SEMANTIC_PROJECTION_AS_OF_METADATA_KEY"): (candidate.semantic_projection_as_of),
        monolith_override(
            "PROVIDER_DIRECTORY_PROOF_RESOURCE_SCOPE_METADATA_KEY", PROVIDER_DIRECTORY_PROOF_RESOURCE_SCOPE_METADATA_KEY
        ): (
            list(proof_resource_scope)
            if (
                proof_resource_scope := monolith_override(
                    "_candidate_proof_resource_scope", _candidate_proof_resource_scope
                )(candidate)
            )
            is not None
            else None
        ),
    }
    if candidate.reviewed_root_policy is not None:
        expected_metadata_by_field[
            monolith_override("REVIEWED_ROOT_POLICY_METADATA_KEY", REVIEWED_ROOT_POLICY_METADATA_KEY)
        ] = candidate.reviewed_root_policy.document()
        if not candidate.reviewed_root_policy.is_twin_root_required:
            expected_metadata_by_field.pop(
                monolith_attr("TWIN_ROOT_VERIFICATION_ROLE_KEY"),
                None,
            )
            expected_metadata_by_field.pop(
                monolith_attr("TWIN_ROOT_VERIFICATION_BASELINE_DATASET_KEY"),
                None,
            )
    return expected_metadata_by_field


async def _assert_empty_endpoint_dataset_orphan(
    connection: Any,
    candidate: EndpointDatasetCandidate,
) -> None:
    if not candidate.repair_empty_orphan:
        return
    orphan_counts = await connection.first(
        f"""
        SELECT
          (SELECT count(*)
             FROM {monolith_attr("_qt")(monolith_attr("_schema")(), monolith_override("ProviderDirectoryDatasetResource", ProviderDirectoryDatasetResource).__tablename__)}
            WHERE dataset_id = :dataset_id) AS resource_count,
          (SELECT count(*)
             FROM {monolith_override("_pagination_checkpoint_table_ref", _pagination_checkpoint_table_ref)()}
            WHERE dataset_id = :dataset_id
              AND acquisition_root_run_id = :acquisition_root_run_id)
            AS pagination_checkpoint_count,
          (SELECT count(*)
             FROM {monolith_attr("_bulk_acquisition_checkpoint_table_ref")()}
            WHERE dataset_id = :dataset_id
              AND acquisition_root_run_id = :acquisition_root_run_id)
            AS bulk_checkpoint_count;
        """,
        dataset_id=candidate.dataset_id,
        acquisition_root_run_id=candidate.acquisition_root_run_id,
    )
    orphan_count_map = monolith_override("_pagination_checkpoint_row_mapping", _pagination_checkpoint_row_mapping)(
        orphan_counts
    )
    if any(
        int(orphan_count_map.get(count_name) or 0)
        for count_name in (
            "resource_count",
            "pagination_checkpoint_count",
            "bulk_checkpoint_count",
        )
    ):
        raise RuntimeError("provider_directory_endpoint_dataset_orphan_not_empty")

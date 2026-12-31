# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Endpoint dataset resumable selection, policy verification, and candidate preparation."""

from __future__ import annotations

import time
from collections.abc import Mapping
from dataclasses import replace
from typing import Any

from process.importers.provider_directory.acquisition.last_updated_plan import _last_updated_partition_initialization
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.ingestion.dataset_candidates import (
    _endpoint_dataset_acquisition_root,
    _endpoint_dataset_expected_resources,
    _endpoint_dataset_verification_profile,
    _endpoint_id_for_source_records,
    _persisted_endpoint_dataset_verification_fields,
    _previous_endpoint_dataset_id,
    _published_endpoint_dataset_selection,
    _should_repair_empty_endpoint_dataset_orphan,
    _validated_endpoint_dataset_selection,
    _verification_terminal_endpoint_dataset_selection,
)
from process.importers.provider_directory.pagination import EndpointDatasetCandidate as EndpointDatasetCandidate
from process.importers.provider_directory.pagination import (
    EndpointDatasetCandidateSelection as EndpointDatasetCandidateSelection,
)
from process.importers.provider_directory.pagination import (
    EndpointDatasetVerificationProfile as EndpointDatasetVerificationProfile,
)
from process.importers.provider_directory.pagination import (
    LastUpdatedPartitionInitialization as LastUpdatedPartitionInitialization,
)
from process.importers.provider_directory.pagination import (
    _validated_semantic_projection_as_of as _validated_semantic_projection_as_of,
)
from process.provider_directory_compact_source_migration import initialize_source_candidate
from process.provider_directory_fetch_types import PaginationCheckpointContext
from process.provider_directory_fhir_census_binding import CurrentVersionCensusContract, current_version_census_contract
from process.provider_directory_fhir_root_policy import (
    REVIEWED_ROOT_POLICY_METADATA_KEY,
    ReviewedRootPolicy,
    reviewed_root_policy_from_document,
)
from process.provider_directory_fhir_subset_completion import SERVER_ISSUED_SUBSET_REQUIRED_VERSION
from process.provider_directory_proof_store import PROVIDER_DIRECTORY_PROOF_RESOURCE_SCOPE_METADATA_KEY
from process.provider_directory_registry_network_metadata import (
    candidate_registry_network_metadata,
    configured_fhir_network_metadata,
)
from process.provider_directory_resource_hash import (
    TRANSPORT_NEUTRAL_RESOURCE_HASH_CONTRACT,
    is_semantic_resource_hash_contract,
)
from process.uhc_retained_summary_contract import UHC_RETAINED_SOURCE_ID

__all__ = (
    "_assert_candidate_hash_contract_supported",
    "_assert_candidate_reviewed_root_policy",
    "_assert_finalized_endpoint_dataset_replay",
    "_assert_persisted_reviewed_root_policy",
    "_assert_persisted_reviewed_root_policy_fields",
    "_assert_published_endpoint_dataset_replay",
    "_base_finalized_replay_identity",
    "_build_endpoint_dataset_candidate",
    "_candidate_bound_checkpoint_context",
    "_candidate_hash_fields",
    "_candidate_partition_initializations",
    "_candidate_resource_hash_contract",
    "_candidate_resource_scope",
    "_candidate_source_ids",
    "_candidate_subset_contract",
    "_candidate_verification_fields",
    "_existing_endpoint_dataset_finalized_selection",
    "_finalized_endpoint_dataset_metadata",
    "_finalized_replay_identity",
    "_initialize_endpoint_dataset_candidate",
    "_policy_finalized_replay_identity",
    "_prepare_endpoint_dataset_candidate",
    "_resumable_candidate_verification_fields",
    "_select_endpoint_dataset_candidate",
    "_select_resumable_endpoint_dataset_candidate",
    "_twin_finalized_replay_identity",
)


async def _select_endpoint_dataset_candidate(
    endpoint_id: str,
    selected_resources: tuple[str, ...],
    *,
    verification_profile: EndpointDatasetVerificationProfile,
    run_id: str | None,
    retry_of_run_id: str | None,
    pagination_root_run_id: str | None,
    checkpoint_context: PaginationCheckpointContext | None,
) -> EndpointDatasetCandidateSelection:
    """Select a root-bound candidate only when persisted lineage proves reuse."""
    acquisition_root_run_id = monolith_override(
        "_endpoint_dataset_acquisition_root", _endpoint_dataset_acquisition_root
    )(
        run_id,
        pagination_root_run_id,
        checkpoint_context,
    )
    owner_key = acquisition_root_run_id or f"adhoc:{monolith_override('time', time).time_ns()}"
    dataset_id = monolith_attr("_endpoint_dataset_candidate_id")(
        endpoint_id,
        selected_resources,
        owner_key,
    )
    existing_dataset_map = await monolith_attr("_endpoint_dataset_state")(dataset_id)
    finalized_selection = monolith_override(
        "_existing_endpoint_dataset_finalized_selection", _existing_endpoint_dataset_finalized_selection
    )(
        existing_dataset_map,
        dataset_id,
        endpoint_id,
        acquisition_root_run_id,
        verification_profile,
    )
    if finalized_selection is not None:
        return monolith_attr("_selection_with_semantic_projection_as_of")(
            finalized_selection,
            existing_dataset_map,
            selected_resources,
        )
    if verification_profile.is_deprecated_multi_root_profile:
        raise RuntimeError("provider_directory_reviewed_root_policy_single_root_required")
    resumable_selection = await monolith_override(
        "_select_resumable_endpoint_dataset_candidate", _select_resumable_endpoint_dataset_candidate
    )(
        existing_dataset_map,
        dataset_id,
        endpoint_id,
        selected_resources,
        acquisition_root_run_id,
        retry_of_run_id,
        checkpoint_context,
        verification_profile,
    )
    return monolith_attr("_selection_with_semantic_projection_as_of")(
        resumable_selection,
        existing_dataset_map,
        selected_resources,
    )


def _existing_endpoint_dataset_finalized_selection(
    existing_dataset_map: dict[str, Any],
    dataset_id: str,
    endpoint_id: str,
    acquisition_root_run_id: str | None,
    verification_profile: EndpointDatasetVerificationProfile,
) -> EndpointDatasetCandidateSelection | None:
    """Return the first immutable replay state recognized for this root."""
    if existing_dataset_map.get("completion_proof_required_version") == monolith_override(
        "SERVER_ISSUED_SUBSET_REQUIRED_VERSION", SERVER_ISSUED_SUBSET_REQUIRED_VERSION
    ) and monolith_override("is_semantic_resource_hash_contract", is_semantic_resource_hash_contract)(
        monolith_attr("_dataset_resource_hash_contract")(existing_dataset_map)
    ):
        raise RuntimeError("provider_directory_subset_resource_hash_contract_invalid")
    selector_options_by_name = {
        "requires_twin_root_verification": (verification_profile.is_twin_root_required),
        "verification_campaign_id": verification_profile.campaign_id,
        "verification_source_scope_hash": verification_profile.source_scope_hash,
    }
    selectors = (
        monolith_override(
            "_verification_terminal_endpoint_dataset_selection", _verification_terminal_endpoint_dataset_selection
        ),
        monolith_override("_validated_endpoint_dataset_selection", _validated_endpoint_dataset_selection),
        monolith_override("_published_endpoint_dataset_selection", _published_endpoint_dataset_selection),
    )
    for finalized_selector in selectors:
        selection = finalized_selector(
            existing_dataset_map,
            dataset_id,
            endpoint_id,
            acquisition_root_run_id,
            **selector_options_by_name,
        )
        if selection is not None:
            return selection
    return None


async def _select_resumable_endpoint_dataset_candidate(
    existing_dataset_map: dict[str, Any],
    dataset_id: str,
    endpoint_id: str,
    selected_resources: tuple[str, ...],
    acquisition_root_run_id: str | None,
    retry_of_run_id: str | None,
    checkpoint_context: PaginationCheckpointContext | None,
    verification_profile: EndpointDatasetVerificationProfile,
) -> EndpointDatasetCandidateSelection:
    """Return a lineage-proven active candidate or create a fresh selection."""
    from process.provider_directory_source_failure_control import (
        capture_retry_flags,
        reconcile_stopped_locator_candidate,
    )

    checkpoint_dataset_id = await monolith_attr("_checkpoint_candidate_dataset_id")(
        checkpoint_context, endpoint_id, selected_resources
    )
    if checkpoint_dataset_id and checkpoint_dataset_id != dataset_id:
        raise RuntimeError("provider_directory_endpoint_dataset_lineage_mismatch")
    existing_dataset_map = await reconcile_stopped_locator_candidate(
        monolith_module(), existing_dataset_map, dataset_id, endpoint_id, checkpoint_context
    )
    should_repair_empty_orphan = monolith_override(
        "_should_repair_empty_endpoint_dataset_orphan", _should_repair_empty_endpoint_dataset_orphan
    )(
        existing_dataset_map,
        endpoint_id,
        acquisition_root_run_id,
        checkpoint_dataset_id,
        retry_of_run_id,
        checkpoint_context,
    )
    if retry_of_run_id and checkpoint_context and not checkpoint_dataset_id and not should_repair_empty_orphan:
        raise RuntimeError("provider_directory_endpoint_dataset_retry_unverified")
    previous_dataset_id = await monolith_override("_previous_endpoint_dataset_id", _previous_endpoint_dataset_id)(
        existing_dataset_map, endpoint_id, dataset_id
    )
    verification_fields_by_name = monolith_override(
        "_resumable_candidate_verification_fields", _resumable_candidate_verification_fields
    )(existing_dataset_map, verification_profile)
    return monolith_override("EndpointDatasetCandidateSelection", EndpointDatasetCandidateSelection)(
        dataset_id=dataset_id,
        acquisition_root_run_id=acquisition_root_run_id,
        previous_dataset_id=previous_dataset_id,
        reused_from_checkpoint=checkpoint_dataset_id is not None,
        repair_empty_orphan=should_repair_empty_orphan,
        resource_hash_contract=monolith_attr("_dataset_resource_hash_contract")(existing_dataset_map),
        **capture_retry_flags(existing_dataset_map, checkpoint_context, should_repair_empty_orphan),
        **verification_fields_by_name,
    )


def _resumable_candidate_verification_fields(
    existing_dataset_map: dict[str, Any],
    verification_profile: EndpointDatasetVerificationProfile,
) -> dict[str, Any]:
    """Prefer immutable verification identity persisted on a resumed row."""
    verification_fields_by_name = {
        "requires_twin_root_verification": (verification_profile.is_twin_root_required),
        "verification_campaign_id": verification_profile.campaign_id,
        "verification_source_scope_hash": verification_profile.source_scope_hash,
    }
    existing_metadata = existing_dataset_map.get("publication_metadata_json")
    if existing_dataset_map and isinstance(existing_metadata, dict):
        monolith_override("_assert_persisted_reviewed_root_policy", _assert_persisted_reviewed_root_policy)(
            existing_metadata,
            verification_profile.reviewed_root_policy,
        )
        monolith_override(
            "_assert_persisted_reviewed_root_policy_fields", _assert_persisted_reviewed_root_policy_fields
        )(
            existing_metadata,
            verification_profile,
        )
        return monolith_override(
            "_persisted_endpoint_dataset_verification_fields", _persisted_endpoint_dataset_verification_fields
        )(
            existing_metadata,
            requires_twin_root_verification=(verification_profile.is_twin_root_required),
            verification_campaign_id=verification_profile.campaign_id,
            verification_source_scope_hash=verification_profile.source_scope_hash,
        )
    return verification_fields_by_name


def _assert_persisted_reviewed_root_policy(
    metadata: Mapping[str, Any],
    expected_policy: ReviewedRootPolicy | None,
) -> None:
    """Reject retries or replays under a different root requirement."""

    if expected_policy is None:
        if monolith_override("REVIEWED_ROOT_POLICY_METADATA_KEY", REVIEWED_ROOT_POLICY_METADATA_KEY) in metadata:
            raise RuntimeError("provider_directory_reviewed_root_policy_profile_mismatch")
        return
    raw_policy = metadata.get(monolith_override("REVIEWED_ROOT_POLICY_METADATA_KEY", REVIEWED_ROOT_POLICY_METADATA_KEY))
    try:
        persisted_policy = monolith_override("reviewed_root_policy_from_document", reviewed_root_policy_from_document)(
            raw_policy
        )
    except ValueError as exc:
        raise RuntimeError(str(exc)) from exc
    if persisted_policy != expected_policy:
        raise RuntimeError("provider_directory_reviewed_root_policy_profile_mismatch")


def _assert_persisted_reviewed_root_policy_fields(
    metadata: Mapping[str, Any],
    profile: EndpointDatasetVerificationProfile,
) -> None:
    """Bind policy-bearing retries to the same generation and role shape."""

    policy = profile.reviewed_root_policy
    if policy is None:
        return
    if (
        metadata.get("requires_twin_root_verification") is not policy.is_twin_root_required
        or metadata.get(monolith_attr("TWIN_ROOT_VERIFICATION_CAMPAIGN_KEY")) != profile.campaign_id
        or metadata.get(monolith_attr("TWIN_ROOT_VERIFICATION_SOURCE_SCOPE_KEY")) != profile.source_scope_hash
    ):
        raise RuntimeError("provider_directory_reviewed_root_policy_profile_mismatch")
    if not policy.is_twin_root_required and any(
        field_name in metadata
        for field_name in (
            monolith_attr("TWIN_ROOT_VERIFICATION_ROLE_KEY"),
            monolith_attr("TWIN_ROOT_VERIFICATION_BASELINE_DATASET_KEY"),
            monolith_attr("TWIN_ROOT_VERIFICATION_METADATA_KEY"),
        )
    ):
        raise RuntimeError("provider_directory_reviewed_root_policy_single_root_invalid")


def _finalized_endpoint_dataset_metadata(
    candidate: EndpointDatasetCandidate,
) -> tuple[dict[str, Any] | None, str]:
    if candidate.verification_terminal_status is not None:
        return (
            candidate.verification_terminal_metadata,
            candidate.verification_terminal_status,
        )
    if candidate.already_validated:
        return candidate.validated_metadata, "validated"
    return candidate.published_metadata, "published"


def _assert_finalized_endpoint_dataset_replay(
    candidate: EndpointDatasetCandidate,
) -> None:
    """Require a terminal replay to retain its exact candidate identity."""

    metadata, state_name = monolith_override(
        "_finalized_endpoint_dataset_metadata", _finalized_endpoint_dataset_metadata
    )(candidate)
    if not isinstance(metadata, dict):
        raise RuntimeError(f"provider_directory_endpoint_dataset_{state_name}_metadata_invalid")
    if (
        monolith_attr("_dataset_resource_hash_contract")({"publication_metadata_json": metadata})
        != candidate.resource_hash_contract
    ):
        raise RuntimeError(f"provider_directory_endpoint_dataset_{state_name}_identity_mismatch")
    monolith_override("_assert_persisted_reviewed_root_policy", _assert_persisted_reviewed_root_policy)(
        metadata,
        candidate.reviewed_root_policy,
    )
    expected_identity_by_field = monolith_override("_finalized_replay_identity", _finalized_replay_identity)(
        candidate,
        metadata,
        state_name,
    )
    if any(
        metadata.get(key) != expected_field_value for key, expected_field_value in expected_identity_by_field.items()
    ):
        raise RuntimeError(f"provider_directory_endpoint_dataset_{state_name}_identity_mismatch")
    if not isinstance(metadata.get("resource_diagnostics"), dict):
        raise RuntimeError(f"provider_directory_endpoint_dataset_{state_name}_diagnostics_invalid")


def _finalized_replay_identity(
    candidate: EndpointDatasetCandidate,
    metadata: Mapping[str, Any],
    state_name: str,
) -> dict[str, Any]:
    """Return the exact immutable field map required for terminal replay."""

    expected_identity_by_field = monolith_override("_base_finalized_replay_identity", _base_finalized_replay_identity)(
        candidate
    )
    if candidate.reviewed_root_policy is not None:
        expected_identity_by_field.update(
            monolith_override("_policy_finalized_replay_identity", _policy_finalized_replay_identity)(
                candidate, metadata, state_name
            )
        )
    elif candidate.requires_twin_root_verification:
        expected_identity_by_field.update(
            monolith_override("_twin_finalized_replay_identity", _twin_finalized_replay_identity)(candidate)
        )
    return expected_identity_by_field


def _base_finalized_replay_identity(
    candidate: EndpointDatasetCandidate,
) -> dict[str, Any]:
    proof_resource_scope = monolith_attr("_candidate_proof_resource_scope")(candidate)
    return {
        "acquisition_root_run_id": candidate.acquisition_root_run_id,
        "selected_resources": list(candidate.selected_resources),
        "expected_resources": list(candidate.expected_resources),
        "source_ids": list(candidate.source_ids),
        "network_bindings": monolith_override(
            "candidate_registry_network_metadata", candidate_registry_network_metadata
        )(candidate, monolith_attr("_schema")()).get("network_bindings"),
        monolith_attr("SEMANTIC_PROJECTION_AS_OF_METADATA_KEY"): (candidate.semantic_projection_as_of),
        monolith_override(
            "PROVIDER_DIRECTORY_PROOF_RESOURCE_SCOPE_METADATA_KEY", PROVIDER_DIRECTORY_PROOF_RESOURCE_SCOPE_METADATA_KEY
        ): (list(proof_resource_scope) if proof_resource_scope is not None else None),
    }


def _twin_finalized_replay_identity(
    candidate: EndpointDatasetCandidate,
) -> dict[str, Any]:
    return {
        "requires_twin_root_verification": True,
        monolith_attr("TWIN_ROOT_VERIFICATION_CAMPAIGN_KEY"): candidate.verification_campaign_id,
        monolith_attr("TWIN_ROOT_VERIFICATION_SOURCE_SCOPE_KEY"): (candidate.verification_source_scope_hash),
        monolith_attr("TWIN_ROOT_VERIFICATION_ROLE_KEY"): candidate.verification_role,
        monolith_attr("TWIN_ROOT_VERIFICATION_BASELINE_DATASET_KEY"): (candidate.verification_baseline_dataset_id),
    }


def _policy_finalized_replay_identity(
    candidate: EndpointDatasetCandidate,
    metadata: Mapping[str, Any],
    state_name: str,
) -> dict[str, Any]:
    policy = candidate.reviewed_root_policy
    if policy is None:
        return {}
    if not policy.is_twin_root_required and any(
        field_name in metadata
        for field_name in (
            monolith_attr("TWIN_ROOT_VERIFICATION_ROLE_KEY"),
            monolith_attr("TWIN_ROOT_VERIFICATION_BASELINE_DATASET_KEY"),
            monolith_attr("TWIN_ROOT_VERIFICATION_METADATA_KEY"),
        )
    ):
        raise RuntimeError(f"provider_directory_endpoint_dataset_{state_name}_identity_mismatch")
    identity_by_field = {
        "requires_twin_root_verification": policy.is_twin_root_required,
        monolith_attr("TWIN_ROOT_VERIFICATION_CAMPAIGN_KEY"): candidate.verification_campaign_id,
        monolith_attr("TWIN_ROOT_VERIFICATION_SOURCE_SCOPE_KEY"): (candidate.verification_source_scope_hash),
    }
    if policy.is_twin_root_required:
        identity_by_field.update(
            monolith_override("_twin_finalized_replay_identity", _twin_finalized_replay_identity)(candidate)
        )
    return identity_by_field


def _assert_published_endpoint_dataset_replay(
    candidate: EndpointDatasetCandidate,
) -> None:
    """Retain the published-replay helper used by focused callers."""
    monolith_override("_assert_finalized_endpoint_dataset_replay", _assert_finalized_endpoint_dataset_replay)(candidate)


def _candidate_partition_initializations(
    source_records: list[dict[str, Any]],
    candidate: EndpointDatasetCandidate,
) -> tuple[LastUpdatedPartitionInitialization, ...]:
    if candidate.reused_from_checkpoint:
        return ()
    partition_source = monolith_attr("_compatibility_storage_source")(source_records)
    canonical_api_base = monolith_attr("_canonical_base")(
        partition_source.get("canonical_api_base") or partition_source.get("api_base")
    )
    initializations: list[LastUpdatedPartitionInitialization] = []
    for resource_type in candidate.selected_resources:
        config, config_error = monolith_attr("_last_updated_partition_config")(
            partition_source,
            resource_type,
        )
        if config is None:
            if config_error == "resource_not_opted_in":
                continue
            raise RuntimeError(f"provider_directory_last_updated_partition_{config_error}")
        initializations.append(
            monolith_override("_last_updated_partition_initialization", _last_updated_partition_initialization)(
                resource_type, config, canonical_api_base
            )
        )
    if initializations and not isinstance(
        candidate.checkpoint_context,
        monolith_override("PaginationCheckpointContext", PaginationCheckpointContext),
    ):
        raise RuntimeError("provider_directory_last_updated_partition_checkpoint_context_missing")
    return tuple(initializations)


def _candidate_subset_contract(
    source_records: list[dict[str, Any]],
) -> tuple[CurrentVersionCensusContract | None, int | None]:
    """Return the sole bound v3 contract and its persisted marker."""

    subset_contracts = [
        contract
        for source_record in source_records
        if (
            contract := monolith_override("current_version_census_contract", current_version_census_contract)(
                source_record
            )
        )
        is not None
        and contract.is_server_issued_subset_v3
    ]
    if len(subset_contracts) == 1 and len(source_records) == 1:
        return subset_contracts[0], monolith_override(
            "SERVER_ISSUED_SUBSET_REQUIRED_VERSION", SERVER_ISSUED_SUBSET_REQUIRED_VERSION
        )
    return (subset_contracts[0] if subset_contracts else None), None


def _candidate_resource_hash_contract(
    selected_contract: str,
    completion_proof_required_version: int | None,
) -> str:
    """Keep reviewed subset roots on their established strict hash path."""

    if completion_proof_required_version == monolith_override(
        "SERVER_ISSUED_SUBSET_REQUIRED_VERSION", SERVER_ISSUED_SUBSET_REQUIRED_VERSION
    ) and monolith_override("is_semantic_resource_hash_contract", is_semantic_resource_hash_contract)(
        selected_contract
    ):
        return monolith_override("TRANSPORT_NEUTRAL_RESOURCE_HASH_CONTRACT", TRANSPORT_NEUTRAL_RESOURCE_HASH_CONTRACT)
    return selected_contract


def _assert_candidate_hash_contract_supported(
    candidate: EndpointDatasetCandidate,
) -> None:
    """Reject custom-proof roots falsely marked as semantic-union v3."""

    if not monolith_override("is_semantic_resource_hash_contract", is_semantic_resource_hash_contract)(
        candidate.resource_hash_contract
    ):
        return
    if candidate.completion_proof_required_version == (
        monolith_override("SERVER_ISSUED_SUBSET_REQUIRED_VERSION", SERVER_ISSUED_SUBSET_REQUIRED_VERSION)
    ):
        raise RuntimeError("provider_directory_subset_resource_hash_contract_invalid")
    if candidate.source_ids == (monolith_override("UHC_RETAINED_SOURCE_ID", UHC_RETAINED_SOURCE_ID),):
        raise RuntimeError("provider_directory_retained_resource_hash_contract_invalid")
    monolith_override("_validated_semantic_projection_as_of", _validated_semantic_projection_as_of)(
        candidate.semantic_projection_as_of
    )


def _candidate_bound_checkpoint_context(
    checkpoint_context: PaginationCheckpointContext | None,
    endpoint_id: str,
    selection: EndpointDatasetCandidateSelection,
) -> PaginationCheckpointContext | None:
    """Bind a checkpoint context to the selected dataset lineage."""

    if checkpoint_context is None:
        return None
    return replace(
        checkpoint_context,
        endpoint_id=endpoint_id,
        dataset_id=selection.dataset_id,
        lineage_verified=True,
        require_retained_vsp_capture=selection.require_retained_vsp_capture,
        allow_initial_nomi_capture=selection.allow_initial_nomi_capture,
    )


def _candidate_source_ids(
    source_records: list[dict[str, Any]],
) -> tuple[str, ...]:
    """Return the sorted nonempty source identity set."""

    return tuple(
        sorted(
            source_id
            for source_record in source_records
            if (source_id := monolith_attr("_clean_text")(source_record.get("source_id")))
        )
    )


def _candidate_hash_fields(
    selection: EndpointDatasetCandidateSelection,
    resource_hash_contract: str,
) -> dict[str, Any]:
    """Bind only v3 candidates to the selected date and proof closure."""

    if not monolith_override("is_semantic_resource_hash_contract", is_semantic_resource_hash_contract)(
        resource_hash_contract
    ):
        return {
            "semantic_projection_as_of": None,
            "proof_resource_scope": None,
        }
    return {
        "semantic_projection_as_of": selection.semantic_projection_as_of,
        "proof_resource_scope": selection.proof_resource_scope,
    }


def _candidate_verification_fields(
    selection: EndpointDatasetCandidateSelection,
    verification_profile: EndpointDatasetVerificationProfile,
) -> dict[str, Any]:
    """Carry the selected reviewed-root and replay state into a candidate."""

    return {
        "requires_twin_root_verification": (
            selection.requires_twin_root_verification
            if selection.requires_twin_root_verification is not None
            else verification_profile.is_twin_root_required
        ),
        "reviewed_root_policy": (
            selection.reviewed_root_policy
            if selection.reviewed_root_policy is not None
            else verification_profile.reviewed_root_policy
        ),
        "verification_campaign_id": selection.verification_campaign_id,
        "verification_source_scope_hash": (selection.verification_source_scope_hash),
        "verification_role": selection.verification_role,
        "verification_baseline_dataset_id": (selection.verification_baseline_dataset_id),
        "verification_terminal_status": (selection.verification_terminal_status),
        "verification_terminal_metadata": (selection.verification_terminal_metadata),
        "already_validated": selection.already_validated,
        "validated_metadata": selection.validated_metadata,
        "already_published": selection.already_published,
        "published_metadata": selection.published_metadata,
    }


def _build_endpoint_dataset_candidate(
    source_records: list[dict[str, Any]],
    endpoint_id: str,
    selected_resources: tuple[str, ...],
    expected_resources: tuple[str, ...],
    selection: EndpointDatasetCandidateSelection,
    run_id: str | None,
    checkpoint_context: PaginationCheckpointContext | None,
    verification_profile: EndpointDatasetVerificationProfile,
) -> EndpointDatasetCandidate:
    """Bind one acquiring dataset row to its selected source contract."""

    bound_checkpoint_context = monolith_override(
        "_candidate_bound_checkpoint_context", _candidate_bound_checkpoint_context
    )(checkpoint_context, endpoint_id, selection)
    source_ids = monolith_override("_candidate_source_ids", _candidate_source_ids)(source_records)
    subset_contract, proof_required_version = monolith_override(
        "_candidate_subset_contract", _candidate_subset_contract
    )(source_records)
    resource_hash_contract = monolith_override("_candidate_resource_hash_contract", _candidate_resource_hash_contract)(
        selection.resource_hash_contract,
        proof_required_version,
    )
    candidate = monolith_override("EndpointDatasetCandidate", EndpointDatasetCandidate)(
        endpoint_id=endpoint_id,
        dataset_id=selection.dataset_id,
        acquisition_root_run_id=selection.acquisition_root_run_id,
        source_ids=source_ids,
        selected_resources=selected_resources,
        import_run_id=run_id,
        previous_dataset_id=selection.previous_dataset_id,
        resource_hash_contract=resource_hash_contract,
        **monolith_override("_candidate_hash_fields", _candidate_hash_fields)(selection, resource_hash_contract),
        expected_resources=expected_resources,
        checkpoint_context=bound_checkpoint_context,
        reused_from_checkpoint=selection.reused_from_checkpoint,
        repair_empty_orphan=selection.repair_empty_orphan,
        **monolith_override("_candidate_verification_fields", _candidate_verification_fields)(
            selection, verification_profile
        ),
        completion_proof_required_version=proof_required_version,
        subset_contract=subset_contract,
        registry_network_binding_metadata=monolith_override(
            "configured_fhir_network_metadata", configured_fhir_network_metadata
        )(
            source_records,
            source_ids,
            monolith_attr("_schema")(),
            selection.dataset_id,
            monolith_attr("_source_metadata"),
        ),
    )
    monolith_override("_assert_candidate_hash_contract_supported", _assert_candidate_hash_contract_supported)(candidate)
    return candidate


def _assert_candidate_reviewed_root_policy(
    candidate: EndpointDatasetCandidate,
) -> None:
    """Require one policy-bearing candidate to retain its closed contract."""

    policy = candidate.reviewed_root_policy
    if policy is None:
        return
    if (
        candidate.requires_twin_root_verification is not policy.is_twin_root_required
        or not candidate.acquisition_root_run_id
        or not candidate.verification_campaign_id
        or not candidate.verification_source_scope_hash
        or candidate.completion_proof_required_version
        != monolith_override("SERVER_ISSUED_SUBSET_REQUIRED_VERSION", SERVER_ISSUED_SUBSET_REQUIRED_VERSION)
        or candidate.subset_contract is None
    ):
        raise RuntimeError("provider_directory_reviewed_root_policy_candidate_invalid")
    if not policy.is_twin_root_required and (
        candidate.verification_role is not None or candidate.verification_baseline_dataset_id is not None
    ):
        raise RuntimeError("provider_directory_reviewed_root_policy_single_root_invalid")


async def _initialize_endpoint_dataset_candidate(
    candidate: EndpointDatasetCandidate,
    partition_initializations: tuple[LastUpdatedPartitionInitialization, ...],
) -> EndpointDatasetCandidate:
    return await monolith_override("initialize_source_candidate", initialize_source_candidate)(
        monolith_module(), candidate, partition_initializations
    )


def _candidate_resource_scope(
    source_records: list[dict[str, Any]],
    resources: list[str],
) -> tuple[str, tuple[str, ...], tuple[str, ...]] | None:
    endpoint_id = monolith_override("_endpoint_id_for_source_records", _endpoint_id_for_source_records)(source_records)
    selected_resources = tuple(sorted(set(resources)))
    if endpoint_id is None or not selected_resources:
        return None
    return (
        endpoint_id,
        selected_resources,
        monolith_override("_endpoint_dataset_expected_resources", _endpoint_dataset_expected_resources)(source_records),
    )


async def _prepare_endpoint_dataset_candidate(
    source_records: list[dict[str, Any]],
    resources: list[str],
    *,
    run_id: str | None,
    retry_of_run_id: str | None,
    pagination_root_run_id: str | None,
    checkpoint_context: PaginationCheckpointContext | None,
) -> EndpointDatasetCandidate | None:
    """Create a candidate only for the requested endpoint resource profile."""
    resource_scope = monolith_override("_candidate_resource_scope", _candidate_resource_scope)(
        source_records, resources
    )
    if resource_scope is None:
        return None
    endpoint_id, selected_resources, expected_resources = resource_scope
    verification_profile = monolith_override(
        "_endpoint_dataset_verification_profile", _endpoint_dataset_verification_profile
    )(
        source_records,
        checkpoint_context,
    )
    selection = await monolith_override("_select_endpoint_dataset_candidate", _select_endpoint_dataset_candidate)(
        endpoint_id,
        selected_resources,
        verification_profile=verification_profile,
        run_id=run_id,
        retry_of_run_id=retry_of_run_id,
        pagination_root_run_id=pagination_root_run_id,
        checkpoint_context=checkpoint_context,
    )
    candidate = monolith_override("_build_endpoint_dataset_candidate", _build_endpoint_dataset_candidate)(
        source_records,
        endpoint_id,
        selected_resources,
        expected_resources,
        selection,
        run_id,
        checkpoint_context,
        verification_profile,
    )
    monolith_override("_assert_candidate_reviewed_root_policy", _assert_candidate_reviewed_root_policy)(candidate)
    if (
        candidate.requires_twin_root_verification or candidate.reviewed_root_policy is not None
    ) and not candidate.acquisition_root_run_id:
        raise RuntimeError("provider_directory_endpoint_dataset_verification_root_required")
    if candidate.already_validated or candidate.already_published or candidate.verification_terminal_status is not None:
        monolith_override("_assert_finalized_endpoint_dataset_replay", _assert_finalized_endpoint_dataset_replay)(
            candidate
        )
        return candidate
    return await monolith_override("_initialize_endpoint_dataset_candidate", _initialize_endpoint_dataset_candidate)(
        candidate,
        monolith_override("_candidate_partition_initializations", _candidate_partition_initializations)(
            source_records, candidate
        ),
    )

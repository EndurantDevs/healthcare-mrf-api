# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Locked twin-root admission, conflicting candidate checks, and candidate preparation lifecycle."""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import replace
from typing import Any

from db.models import ProviderDirectoryEndpointDataset, db
from process import provider_directory_generic_source_adapters as source_adapters
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.endpoint_verification.dataset_orphan import (
    _assert_empty_endpoint_dataset_orphan,
    _candidate_proof_resource_scope,
    _dataset_proof_resource_scope,
    _dataset_resource_hash_contract,
    _dataset_semantic_projection_as_of,
    _has_empty_locked_candidate,
)
from process.importers.provider_directory.endpoint_verification.twin_root_proofs import (
    _assert_compatible_twin_root_baseline,
)
from process.importers.provider_directory.endpoint_verification.verification_sql import (
    _locked_endpoint_verification_state,
)
from process.importers.provider_directory.ingestion import (
    _assert_candidate_hash_contract_supported,
    _reset_pagination_checkpoint,
)
from process.importers.provider_directory.pagination import EndpointDatasetCandidate, LastUpdatedPartitionInitialization
from process.provider_directory_fetch_types import PaginationCheckpointContext
from process.provider_directory_fhir_root_policy import REVIEWED_ROOT_POLICY_METADATA_KEY
from process.provider_directory_proof_store import (
    PROVIDER_DIRECTORY_PROOF_RESOURCE_SCOPE_METADATA_KEY,
    delete_dataset_proof_shards,
)
from process.provider_directory_registry_network_metadata import (
    candidate_hash_metadata,
    candidate_registry_network_metadata,
)
from process.provider_directory_resource_hash import RESOURCE_HASH_CONTRACT_METADATA_KEY

__all__ = (
    "_assert_no_conflicting_endpoint_candidate",
    "_assert_twin_root_resource_hash_contract",
    "_candidate_hash_metadata",
    "_candidate_with_locked_twin_root_admission",
    "_compatible_twin_root_baseline",
    "_endpoint_dataset_candidate_metadata",
    "_endpoint_dataset_candidate_upsert_sql",
    "_ensure_endpoint_dataset_candidate",
    "_lock_endpoint_dataset_candidate_admission",
    "_reset_new_endpoint_candidate",
    "_upsert_endpoint_dataset_candidate",
)


def _compatible_twin_root_baseline(
    candidate: EndpointDatasetCandidate,
    state: dict[str, Any],
) -> dict[str, Any] | None:
    if not state:
        return None
    if (
        monolith_attr("_clean_text")(state.get("status")) != monolith_attr("ENDPOINT_DATASET_VERIFICATION_BASELINE")
        or int(state.get("verification_baseline_count") or 0) != 1
        or monolith_attr("_clean_text")(state.get("acquisition_root_run_id")) == candidate.acquisition_root_run_id
    ):
        raise RuntimeError("provider_directory_endpoint_dataset_active_conflict")
    monolith_override("_assert_compatible_twin_root_baseline", _assert_compatible_twin_root_baseline)(candidate, state)
    return state


def _candidate_with_locked_twin_root_admission(
    candidate: EndpointDatasetCandidate,
    state: dict[str, Any],
) -> EndpointDatasetCandidate:
    if not (candidate.verification_campaign_id and candidate.verification_source_scope_hash):
        raise RuntimeError("provider_directory_endpoint_dataset_verification_identity_required")
    if candidate.verification_role is None:
        baseline = monolith_override("_compatible_twin_root_baseline", _compatible_twin_root_baseline)(candidate, state)
        if baseline is None:
            return monolith_override("replace", replace)(
                candidate,
                verification_role=monolith_attr("TWIN_ROOT_BASELINE_CANDIDATE_ROLE"),
            )
        baseline_hash_contract = monolith_override("_dataset_resource_hash_contract", _dataset_resource_hash_contract)(
            baseline
        )
        return monolith_override("replace", replace)(
            candidate,
            verification_role=monolith_attr("TWIN_ROOT_VERIFICATION_CANDIDATE_ROLE"),
            verification_baseline_dataset_id=monolith_attr("_clean_text")(baseline.get("dataset_id")),
            resource_hash_contract=baseline_hash_contract,
            semantic_projection_as_of=monolith_override(
                "_dataset_semantic_projection_as_of", _dataset_semantic_projection_as_of
            )(
                baseline,
                baseline_hash_contract,
            ),
            proof_resource_scope=monolith_override("_dataset_proof_resource_scope", _dataset_proof_resource_scope)(
                baseline,
                candidate.selected_resources,
                baseline_hash_contract,
            ),
        )
    if candidate.verification_role == monolith_attr("TWIN_ROOT_BASELINE_CANDIDATE_ROLE"):
        if candidate.verification_baseline_dataset_id or state:
            raise RuntimeError("provider_directory_endpoint_dataset_verification_admission_mismatch")
        return candidate
    if candidate.verification_role != monolith_attr("TWIN_ROOT_VERIFICATION_CANDIDATE_ROLE"):
        raise RuntimeError("provider_directory_endpoint_dataset_verification_role_invalid")
    baseline = monolith_override("_compatible_twin_root_baseline", _compatible_twin_root_baseline)(candidate, state)
    if (
        baseline is None
        or monolith_attr("_clean_text")(baseline.get("dataset_id")) != candidate.verification_baseline_dataset_id
    ):
        raise RuntimeError("provider_directory_endpoint_dataset_verification_admission_mismatch")
    monolith_override("_assert_twin_root_resource_hash_contract", _assert_twin_root_resource_hash_contract)(
        candidate, baseline
    )
    return candidate


def _assert_twin_root_resource_hash_contract(
    candidate: EndpointDatasetCandidate,
    baseline: Mapping[str, Any],
) -> None:
    """Prevent one twin campaign from mixing content-hash contracts."""

    baseline_hash_contract = monolith_override("_dataset_resource_hash_contract", _dataset_resource_hash_contract)(
        baseline
    )
    if baseline_hash_contract != candidate.resource_hash_contract:
        raise RuntimeError("provider_directory_endpoint_dataset_verification_baseline_incompatible")
    if (
        monolith_override("_dataset_semantic_projection_as_of", _dataset_semantic_projection_as_of)(
            baseline,
            baseline_hash_contract,
        )
        != candidate.semantic_projection_as_of
    ):
        raise RuntimeError("provider_directory_endpoint_dataset_verification_baseline_incompatible")
    if monolith_override("_dataset_proof_resource_scope", _dataset_proof_resource_scope)(
        baseline,
        candidate.selected_resources,
        baseline_hash_contract,
    ) != monolith_override("_candidate_proof_resource_scope", _candidate_proof_resource_scope)(candidate):
        raise RuntimeError("provider_directory_endpoint_dataset_verification_baseline_incompatible")


async def _assert_no_conflicting_endpoint_candidate(
    connection: Any,
    candidate: EndpointDatasetCandidate,
) -> EndpointDatasetCandidate:
    state = await monolith_override("_locked_endpoint_verification_state", _locked_endpoint_verification_state)(
        connection, candidate
    )
    if candidate.requires_twin_root_verification:
        admitted_candidate = monolith_override(
            "_candidate_with_locked_twin_root_admission", _candidate_with_locked_twin_root_admission
        )(
            candidate,
            state,
        )
        monolith_override("_assert_candidate_hash_contract_supported", _assert_candidate_hash_contract_supported)(
            admitted_candidate
        )
        return admitted_candidate
    if state:
        raise RuntimeError("provider_directory_endpoint_dataset_active_conflict")
    monolith_override("_assert_candidate_hash_contract_supported", _assert_candidate_hash_contract_supported)(candidate)
    return candidate


def _endpoint_dataset_candidate_upsert_sql() -> str:
    return f"""
        INSERT INTO {monolith_attr("_qt")(monolith_attr("_schema")(), monolith_override("ProviderDirectoryEndpointDataset", ProviderDirectoryEndpointDataset).__tablename__)} AS candidate (
            dataset_id, endpoint_id, import_run_id, acquisition_root_run_id,
            previous_dataset_id, status, is_current, resource_count,
            created_at, publication_metadata_json,
            completion_proof_required_version
        ) VALUES (
            :dataset_id, :endpoint_id, :import_run_id,
            :acquisition_root_run_id, :previous_dataset_id, :status,
            false, 0, now() AT TIME ZONE 'UTC', CAST(:publication_metadata_json AS jsonb),
            :completion_proof_required_version
        )
        ON CONFLICT (dataset_id) DO UPDATE SET
            import_run_id = EXCLUDED.import_run_id,
            previous_dataset_id = COALESCE(
                candidate.previous_dataset_id,
                EXCLUDED.previous_dataset_id
            ),
            completion_proof_required_version =
                candidate.completion_proof_required_version,
            status = CASE
                WHEN candidate.is_current
                  OR candidate.status = ANY(
                      CAST(:immutable_statuses AS varchar[])
                  )
                THEN candidate.status
                ELSE EXCLUDED.status
            END,
            publication_metadata_json = CASE
                WHEN candidate.is_current
                  OR candidate.status = ANY(
                      CAST(:immutable_statuses AS varchar[])
                  )
                THEN candidate.publication_metadata_json
                ELSE EXCLUDED.publication_metadata_json
            END;
        """


async def _upsert_endpoint_dataset_candidate(
    connection: Any,
    candidate: EndpointDatasetCandidate,
    metadata: dict[str, Any],
) -> None:
    await connection.status(
        monolith_override("_endpoint_dataset_candidate_upsert_sql", _endpoint_dataset_candidate_upsert_sql)(),
        dataset_id=candidate.dataset_id,
        endpoint_id=candidate.endpoint_id,
        import_run_id=candidate.import_run_id,
        acquisition_root_run_id=candidate.acquisition_root_run_id,
        previous_dataset_id=candidate.previous_dataset_id,
        status=monolith_attr("ENDPOINT_DATASET_ACQUIRING"),
        immutable_statuses=list(monolith_attr("IMMUTABLE_ENDPOINT_DATASET_STATUSES")),
        publication_metadata_json=monolith_override("json", json).dumps(metadata, sort_keys=True),
        completion_proof_required_version=(candidate.completion_proof_required_version),
    )


def _candidate_hash_metadata(
    candidate: EndpointDatasetCandidate,
) -> dict[str, Any]:
    """Return optional v3 hash identity fields for candidate metadata."""
    return monolith_override("candidate_hash_metadata", candidate_hash_metadata)(
        monolith_override("_candidate_proof_resource_scope", _candidate_proof_resource_scope)(candidate),
        candidate.semantic_projection_as_of,
        monolith_override(
            "PROVIDER_DIRECTORY_PROOF_RESOURCE_SCOPE_METADATA_KEY", PROVIDER_DIRECTORY_PROOF_RESOURCE_SCOPE_METADATA_KEY
        ),
        monolith_attr("SEMANTIC_PROJECTION_AS_OF_METADATA_KEY"),
    )


def _endpoint_dataset_candidate_metadata(
    candidate: EndpointDatasetCandidate,
) -> dict[str, Any]:
    """Build the immutable acquisition identity stored on a candidate."""
    metadata = {
        "acquisition_root_run_id": candidate.acquisition_root_run_id,
        "selected_resources": list(candidate.selected_resources),
        "expected_resources": list(candidate.expected_resources),
        "source_ids": list(candidate.source_ids),
        "requires_twin_root_verification": (candidate.requires_twin_root_verification),
        monolith_attr("TWIN_ROOT_VERIFICATION_CAMPAIGN_KEY"): (candidate.verification_campaign_id),
        monolith_attr("TWIN_ROOT_VERIFICATION_SOURCE_SCOPE_KEY"): (candidate.verification_source_scope_hash),
        monolith_attr("TWIN_ROOT_VERIFICATION_ROLE_KEY"): candidate.verification_role,
        monolith_attr("TWIN_ROOT_VERIFICATION_BASELINE_DATASET_KEY"): (candidate.verification_baseline_dataset_id),
        "completion_proof_required_version": (candidate.completion_proof_required_version),
        monolith_override("RESOURCE_HASH_CONTRACT_METADATA_KEY", RESOURCE_HASH_CONTRACT_METADATA_KEY): (
            candidate.resource_hash_contract
        ),
        **monolith_override("_candidate_hash_metadata", _candidate_hash_metadata)(candidate),
        **monolith_override("candidate_registry_network_metadata", candidate_registry_network_metadata)(
            candidate, monolith_attr("_schema")()
        ),
        **({"source_release": candidate.source_release} if candidate.source_release is not None else {}),
        **({"delta_positive_observation_v1": candidate.delta_observation} if candidate.delta_observation else {}),
    }
    if candidate.reviewed_root_policy is not None:
        metadata[monolith_override("REVIEWED_ROOT_POLICY_METADATA_KEY", REVIEWED_ROOT_POLICY_METADATA_KEY)] = (
            candidate.reviewed_root_policy.document()
        )
        if not candidate.reviewed_root_policy.is_twin_root_required:
            metadata.pop(monolith_attr("TWIN_ROOT_VERIFICATION_ROLE_KEY"), None)
            metadata.pop(
                monolith_attr("TWIN_ROOT_VERIFICATION_BASELINE_DATASET_KEY"),
                None,
            )
    return metadata


async def _lock_endpoint_dataset_candidate_admission(
    connection: Any,
    endpoint_id: str,
) -> None:
    await monolith_override("source_adapters", source_adapters).lock_endpoint_dataset_candidate_admission(
        monolith_module(), connection, endpoint_id
    )


async def _reset_new_endpoint_candidate(
    connection: Any,
    candidate: EndpointDatasetCandidate,
    partition_initializations: tuple[LastUpdatedPartitionInitialization, ...],
) -> None:
    """Restart by advancing a control cutoff, preserving append-only input storage."""
    from process.provider_directory_generic_source_storage import reset_generic_source_family

    if candidate.reused_from_checkpoint:
        return
    await reset_generic_source_family(monolith_override("db", db), monolith_module(), candidate)
    await monolith_override("delete_dataset_proof_shards", delete_dataset_proof_shards)(
        connection, monolith_attr("_schema")(), candidate.dataset_id
    )
    context = candidate.checkpoint_context
    if partition_initializations and not isinstance(
        context, monolith_override("PaginationCheckpointContext", PaginationCheckpointContext)
    ):
        raise RuntimeError("provider_directory_last_updated_partition_checkpoint_context_missing")
    for initialization in partition_initializations:
        await monolith_override("_reset_pagination_checkpoint", _reset_pagination_checkpoint)(
            context,
            initialization.checkpoint_resource_type,
            initialization.checkpoint_payload,
            initialization.start_url_hash,
            database_connection=connection,
        )


async def _ensure_endpoint_dataset_candidate(
    candidate: EndpointDatasetCandidate,
    partition_initializations: tuple[LastUpdatedPartitionInitialization, ...] = (),
) -> EndpointDatasetCandidate:
    """Prepare one immutable acquisition and private input group as its publisher."""
    from process.provider_directory_generic_source_policy import source_transaction

    async with source_transaction(monolith_override("db", db)):
        from process.provider_directory_generic_source_adapters import require_source_transaction
        from process.provider_directory_generic_source_storage import prepare_generic_source_candidate
        from process.provider_directory_source_failure_control import should_prepare_candidate

        require_source_transaction()
        from process.provider_directory_generic_source_adapters import require_generic_source_layout

        await require_generic_source_layout(monolith_module())
        async with monolith_override("db", db).acquire() as connection:
            await monolith_override(
                "_lock_endpoint_dataset_candidate_admission", _lock_endpoint_dataset_candidate_admission
            )(connection, candidate.endpoint_id)
            has_empty_isolated_storage = await monolith_override(
                "_has_empty_locked_candidate", _has_empty_locked_candidate
            )(connection, candidate)
            if not has_empty_isolated_storage:
                await monolith_override("_assert_empty_endpoint_dataset_orphan", _assert_empty_endpoint_dataset_orphan)(
                    connection, candidate
                )
            candidate = await monolith_override(
                "_assert_no_conflicting_endpoint_candidate", _assert_no_conflicting_endpoint_candidate
            )(connection, candidate)
            metadata = monolith_override("_endpoint_dataset_candidate_metadata", _endpoint_dataset_candidate_metadata)(
                candidate
            )
            await monolith_override("_upsert_endpoint_dataset_candidate", _upsert_endpoint_dataset_candidate)(
                connection, candidate, metadata
            )
            if should_prepare_candidate(monolith_module(), candidate, has_empty_isolated_storage):
                await prepare_generic_source_candidate(monolith_override("db", db), monolith_module(), candidate)
                await monolith_override("_reset_new_endpoint_candidate", _reset_new_endpoint_candidate)(
                    connection, candidate, partition_initializations
                )
        return candidate

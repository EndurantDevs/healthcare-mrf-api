# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Endpoint dataset candidate selection, twin-root scope hashes, and orphan repair."""

from __future__ import annotations

from typing import Any

from db.models import db
from process import provider_directory_source_selection as source_selection
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.pagination import DEFAULT_RESOURCES as DEFAULT_RESOURCES
from process.importers.provider_directory.pagination import EndpointDatasetCandidate as EndpointDatasetCandidate
from process.importers.provider_directory.pagination import (
    EndpointDatasetCandidateSelection as EndpointDatasetCandidateSelection,
)
from process.importers.provider_directory.pagination import (
    EndpointDatasetVerificationProfile as EndpointDatasetVerificationProfile,
)
from process.importers.provider_directory.publication import ENDPOINT_DATASET_PUBLISHED as ENDPOINT_DATASET_PUBLISHED
from process.importers.provider_directory.publication import _identity_hash as _identity_hash
from process.importers.provider_directory.publication import _stable_identity_json as _stable_identity_json
from process.provider_directory_fetch_types import PaginationCheckpointContext
from process.provider_directory_fhir_census_binding import current_version_census_contract
from process.provider_directory_fhir_subset_completion import canonical_sha256 as subset_canonical_sha256
from process.provider_directory_fhir_subset_identity import server_issued_subset_source_scope_payload
from process.provider_directory_proof_store import delete_dataset_proof_shards

__all__ = (
    "_assert_endpoint_dataset_root_identity",
    "_assert_terminal_endpoint_dataset_proof",
    "_clear_uncheckpointed_endpoint_dataset_candidate",
    "_endpoint_dataset_acquisition_root",
    "_endpoint_dataset_expected_resources",
    "_endpoint_dataset_selected_resources",
    "_endpoint_dataset_verification_profile",
    "_endpoint_id_for_source_records",
    "_finalized_endpoint_dataset_verification_fields",
    "_persisted_endpoint_dataset_verification_fields",
    "_persisted_verification_admission_fields",
    "_persisted_verification_generation_fields",
    "_previous_endpoint_dataset_id",
    "_published_endpoint_dataset_selection",
    "_server_issued_subset_source_scope_hash",
    "_should_repair_empty_endpoint_dataset_orphan",
    "_twin_root_common_acquisition_contract",
    "_twin_root_scope_hash",
    "_twin_root_source_acquisition_contract",
    "_twin_root_verification_scope_hash",
    "_validated_endpoint_dataset_selection",
    "_verification_terminal_endpoint_dataset_selection",
)


async def _clear_uncheckpointed_endpoint_dataset_candidate(candidate: EndpointDatasetCandidate) -> None:
    """Retire exact mutable observations without mutating a serving/history table."""
    from process.provider_directory_generic_source_policy import source_transaction

    async with source_transaction(monolith_override("db", db)):
        from process.provider_directory_generic_source_storage import reset_generic_source_family

        if candidate.reused_from_checkpoint:
            return
        await reset_generic_source_family(monolith_override("db", db), monolith_module(), candidate)
        await monolith_override("delete_dataset_proof_shards", delete_dataset_proof_shards)(
            monolith_override("db", db), monolith_attr("_schema")(), candidate.dataset_id
        )


def _endpoint_id_for_source_records(
    source_records: list[dict[str, Any]],
) -> str | None:
    endpoint_ids = {
        endpoint_id
        for source_record in source_records
        if (endpoint_id := monolith_attr("_clean_text")(source_record.get("endpoint_id")))
    }
    if not endpoint_ids:
        return None
    if len(endpoint_ids) != 1:
        raise ValueError("resource import group contains multiple endpoint identities")
    return next(iter(endpoint_ids))


def _twin_root_source_acquisition_contract(
    source_record: dict[str, Any],
) -> tuple[Any, ...]:
    """Freeze the operational source contract used by one reviewed root."""
    source_metadata = monolith_attr("_source_metadata")(source_record)
    canonical_api_base = monolith_attr("_canonical_base")(
        source_record.get("canonical_api_base") or source_record.get("api_base")
    )
    effective_page_caps = tuple(
        (
            resource_type,
            monolith_attr("PROVIDER_DIRECTORY_RESOURCE_PAGE_COUNT_CAPS").get((canonical_api_base or "", resource_type)),
            monolith_attr("_metadata_resource_page_count_cap")(source_record, resource_type),
        )
        for resource_type in monolith_override("DEFAULT_RESOURCES", DEFAULT_RESOURCES)
    )
    return (
        "provider-directory-reviewed-source-acquisition-contract-v1",
        (
            "expected_resources",
            monolith_override("_endpoint_dataset_expected_resources", _endpoint_dataset_expected_resources)(
                [source_record]
            ),
        ),
        *(
            monolith_attr("_artifact_source_contract_json_value")(source_metadata, key)
            for key in monolith_attr("_source_contract_metadata_keys")(
                source_metadata,
                artifact=False,
            )
        ),
        ("effective_resource_page_count_caps", effective_page_caps),
        ("resource_and_credential_endpoints", monolith_attr("_resource_import_group_key")(source_record)),
    )


def _twin_root_common_acquisition_contract(
    source_records: list[dict[str, Any]],
) -> tuple[Any, ...]:
    """Require every alias to describe the same reviewed acquisition."""
    acquisition_contracts = [
        monolith_override("_twin_root_source_acquisition_contract", _twin_root_source_acquisition_contract)(
            source_record
        )
        for source_record in source_records
    ]
    if not acquisition_contracts:
        raise RuntimeError("provider_directory_endpoint_dataset_verification_scope_required")
    contract_identities = {
        monolith_override("_stable_identity_json", _stable_identity_json)(acquisition_contract)
        for acquisition_contract in acquisition_contracts
    }
    if len(contract_identities) != 1:
        raise RuntimeError("provider_directory_endpoint_dataset_verification_scope_ambiguous")
    return acquisition_contracts[0]


def _twin_root_verification_scope_hash(
    source_records: list[dict[str, Any]],
    source_ids: list[str],
    base_checkpoint_hash: str,
) -> str:
    """Bind reviewed roots to checkpoint identity plus acquisition config."""
    scope_payload_by_field = {
        "identity_version": monolith_attr("TWIN_ROOT_VERIFICATION_SCOPE_VERSION"),
        "base_checkpoint_source_scope_hash": base_checkpoint_hash,
        "source_ids": sorted(set(source_ids)),
        "acquisition_contract": monolith_override(
            "_twin_root_common_acquisition_contract", _twin_root_common_acquisition_contract
        )(source_records),
    }
    return monolith_override("_identity_hash", _identity_hash)(scope_payload_by_field)


def _server_issued_subset_source_scope_hash(
    source_records: list[dict[str, Any]],
    source_ids: list[str],
) -> str | None:
    """Return the DB-reproducible v3 source scope, when applicable."""

    if len(source_records) != 1:
        return None
    source_record = source_records[0]
    contract = monolith_override("current_version_census_contract", current_version_census_contract)(source_record)
    if contract is None or not contract.is_server_issued_subset_v3:
        return None
    canonical_api_base = monolith_attr("_canonical_base")(
        source_record.get("canonical_api_base") or source_record.get("api_base")
    )
    if canonical_api_base is None:
        raise RuntimeError("provider_directory_endpoint_dataset_verification_scope_required")
    try:
        scope_payload = monolith_override(
            "server_issued_subset_source_scope_payload", server_issued_subset_source_scope_payload
        )(
            source_record,
            tuple(source_ids),
            contract.cutoff,
            canonical_api_base,
        )
    except ValueError as exc:
        raise RuntimeError("provider_directory_endpoint_dataset_verification_scope_required") from exc
    return monolith_override("subset_canonical_sha256", subset_canonical_sha256)(scope_payload)


def _twin_root_scope_hash(
    source_records: list[dict[str, Any]],
    campaign_id: str | None,
    checkpoint_context: PaginationCheckpointContext | None,
) -> str | None:
    if campaign_id is None:
        return None
    source_ids = sorted(
        source_id
        for source_record in source_records
        if (source_id := monolith_attr("_clean_text")(source_record.get("source_id")))
    )
    scope_source = monolith_attr("_scoped_partition_source_record")(source_records, source_ids)
    scope_identity = monolith_attr("_pagination_checkpoint_scope_identity")(scope_source, source_ids)
    if scope_identity is None:
        raise RuntimeError("provider_directory_endpoint_dataset_verification_scope_required")
    _canonical_api_base, checkpoint_scope_hash = scope_identity
    if checkpoint_context is not None and checkpoint_context.source_scope_hash != checkpoint_scope_hash:
        raise RuntimeError("provider_directory_endpoint_dataset_verification_scope_mismatch")
    subset_scope_hash = monolith_override(
        "_server_issued_subset_source_scope_hash", _server_issued_subset_source_scope_hash
    )(
        source_records,
        source_ids,
    )
    if subset_scope_hash is not None:
        return subset_scope_hash
    return monolith_override("_twin_root_verification_scope_hash", _twin_root_verification_scope_hash)(
        source_records,
        source_ids,
        checkpoint_scope_hash,
    )


def _endpoint_dataset_acquisition_root(
    run_id: str | None,
    pagination_root_run_id: str | None,
    checkpoint_context: PaginationCheckpointContext | None,
) -> str | None:
    acquisition_root_run_id = checkpoint_context.acquisition_root_run_id if checkpoint_context is not None else run_id
    if (
        checkpoint_context is not None
        and pagination_root_run_id is not None
        and pagination_root_run_id != acquisition_root_run_id
    ):
        raise RuntimeError("provider_directory_endpoint_dataset_root_mismatch")
    return acquisition_root_run_id


def _should_repair_empty_endpoint_dataset_orphan(
    existing_dataset_map: dict[str, Any],
    endpoint_id: str,
    acquisition_root_run_id: str | None,
    checkpoint_dataset_id: str | None,
    retry_of_run_id: str | None,
    checkpoint_context: PaginationCheckpointContext | None,
) -> bool:
    from process.provider_directory_source_failure_control import should_repair_empty_orphan

    return should_repair_empty_orphan(
        monolith_module(),
        existing_dataset_map,
        endpoint_id,
        acquisition_root_run_id,
        checkpoint_dataset_id,
        retry_of_run_id,
        checkpoint_context,
    )


def _persisted_verification_generation_fields(
    metadata: dict[str, Any],
    campaign_id: str | None,
    source_scope_hash: str | None,
) -> dict[str, Any]:
    persisted_campaign_id = monolith_attr("_clean_text")(
        metadata.get(monolith_attr("TWIN_ROOT_VERIFICATION_CAMPAIGN_KEY"))
    )
    persisted_source_scope_hash = monolith_attr("_clean_text")(
        metadata.get(monolith_attr("TWIN_ROOT_VERIFICATION_SOURCE_SCOPE_KEY"))
    )
    if persisted_campaign_id != campaign_id or persisted_source_scope_hash != source_scope_hash:
        raise RuntimeError("provider_directory_endpoint_dataset_verification_generation_mismatch")
    return {
        "verification_campaign_id": persisted_campaign_id,
        "verification_source_scope_hash": persisted_source_scope_hash,
    }


def _persisted_verification_admission_fields(
    metadata: dict[str, Any],
) -> dict[str, Any]:
    verification_role = monolith_attr("_clean_text")(metadata.get(monolith_attr("TWIN_ROOT_VERIFICATION_ROLE_KEY")))
    baseline_dataset_id = monolith_attr("_clean_text")(
        metadata.get(monolith_attr("TWIN_ROOT_VERIFICATION_BASELINE_DATASET_KEY"))
    )
    is_baseline_role = verification_role == monolith_attr("TWIN_ROOT_BASELINE_CANDIDATE_ROLE")
    is_candidate_role = verification_role == monolith_attr("TWIN_ROOT_VERIFICATION_CANDIDATE_ROLE")
    if (is_baseline_role and baseline_dataset_id) or (is_candidate_role and not baseline_dataset_id):
        raise RuntimeError("provider_directory_endpoint_dataset_verification_admission_invalid")
    if not is_baseline_role and not is_candidate_role:
        raise RuntimeError("provider_directory_endpoint_dataset_verification_role_invalid")
    return {
        "verification_role": verification_role,
        "verification_baseline_dataset_id": baseline_dataset_id,
    }


def _persisted_endpoint_dataset_verification_fields(
    metadata: dict[str, Any],
    *,
    requires_twin_root_verification: bool,
    verification_campaign_id: str | None,
    verification_source_scope_hash: str | None,
    allow_promoted_twin_replay: bool = False,
) -> dict[str, Any]:
    persisted_requirement = metadata.get("requires_twin_root_verification")
    if persisted_requirement is None:
        if requires_twin_root_verification:
            raise RuntimeError("provider_directory_endpoint_dataset_verification_requirement_missing")
        return {"requires_twin_root_verification": False}
    if not isinstance(persisted_requirement, bool):
        raise RuntimeError("provider_directory_endpoint_dataset_verification_requirement_invalid")
    is_promoted_replay = bool(
        allow_promoted_twin_replay
        and persisted_requirement
        and not requires_twin_root_verification
        and verification_campaign_id
        and verification_source_scope_hash
    )
    if persisted_requirement != requires_twin_root_verification and not is_promoted_replay:
        raise RuntimeError("provider_directory_endpoint_dataset_verification_profile_mismatch")
    generation_fields = monolith_override(
        "_persisted_verification_generation_fields", _persisted_verification_generation_fields
    )(
        metadata,
        verification_campaign_id,
        verification_source_scope_hash,
    )
    if not persisted_requirement:
        return {"requires_twin_root_verification": False, **generation_fields}
    return {
        "requires_twin_root_verification": True,
        **generation_fields,
        **monolith_override("_persisted_verification_admission_fields", _persisted_verification_admission_fields)(
            metadata
        ),
    }


def _verification_terminal_endpoint_dataset_selection(
    existing_dataset_map: dict[str, Any],
    dataset_id: str,
    endpoint_id: str,
    acquisition_root_run_id: str | None,
    *,
    requires_twin_root_verification: bool,
    verification_campaign_id: str | None,
    verification_source_scope_hash: str | None,
) -> EndpointDatasetCandidateSelection | None:
    """Return an immutable twin-root terminal result without reacquisition."""
    status = monolith_attr("_clean_text")(existing_dataset_map.get("status"))
    if status not in {
        monolith_attr("ENDPOINT_DATASET_VERIFICATION_BASELINE"),
        monolith_attr("ENDPOINT_DATASET_VERIFICATION_MISMATCH"),
    }:
        return None
    if existing_dataset_map.get("is_current") is True:
        raise RuntimeError("provider_directory_endpoint_dataset_finalized_state_invalid")
    monolith_override("_assert_endpoint_dataset_root_identity", _assert_endpoint_dataset_root_identity)(
        existing_dataset_map, endpoint_id, acquisition_root_run_id
    )
    terminal_metadata = existing_dataset_map.get("publication_metadata_json")
    if not isinstance(terminal_metadata, dict):
        raise RuntimeError("provider_directory_endpoint_dataset_verification_metadata_invalid")
    verification_fields = monolith_override(
        "_persisted_endpoint_dataset_verification_fields", _persisted_endpoint_dataset_verification_fields
    )(
        terminal_metadata,
        requires_twin_root_verification=requires_twin_root_verification,
        verification_campaign_id=verification_campaign_id,
        verification_source_scope_hash=verification_source_scope_hash,
        allow_promoted_twin_replay=True,
    )
    monolith_override("_assert_terminal_endpoint_dataset_proof", _assert_terminal_endpoint_dataset_proof)(
        existing_dataset_map,
        status,
        terminal_metadata,
        verification_fields,
    )
    return monolith_override("EndpointDatasetCandidateSelection", EndpointDatasetCandidateSelection)(
        dataset_id=dataset_id,
        acquisition_root_run_id=acquisition_root_run_id,
        previous_dataset_id=monolith_attr("_clean_text")(existing_dataset_map.get("previous_dataset_id")),
        reused_from_checkpoint=False,
        resource_hash_contract=monolith_attr("_dataset_resource_hash_contract")(existing_dataset_map),
        verification_terminal_status=status,
        verification_terminal_metadata=terminal_metadata,
        **verification_fields,
    )


def _assert_endpoint_dataset_root_identity(
    existing_dataset_map: dict[str, Any],
    endpoint_id: str,
    acquisition_root_run_id: str | None,
) -> None:
    if (
        monolith_attr("_clean_text")(existing_dataset_map.get("endpoint_id")) != endpoint_id
        or monolith_attr("_clean_text")(existing_dataset_map.get("acquisition_root_run_id")) != acquisition_root_run_id
    ):
        raise RuntimeError("provider_directory_endpoint_dataset_root_mismatch")


def _assert_terminal_endpoint_dataset_proof(
    existing_dataset_map: dict[str, Any],
    status: str | None,
    terminal_metadata: dict[str, Any],
    verification_fields: dict[str, Any],
) -> None:
    if status == monolith_attr("ENDPOINT_DATASET_VERIFICATION_BASELINE"):
        monolith_attr("_twin_root_baseline_proof")(existing_dataset_map)
        return
    monolith_attr("_twin_root_dataset_proof")(
        existing_dataset_map,
        verification_role=monolith_attr("TWIN_ROOT_VERIFICATION_CANDIDATE_ROLE"),
        admission_role=monolith_attr("TWIN_ROOT_VERIFICATION_CANDIDATE_ROLE"),
    )
    verification = terminal_metadata[monolith_attr("TWIN_ROOT_VERIFICATION_METADATA_KEY")]
    if (
        verification.get("result") != "mismatch"
        or not isinstance(verification.get("mismatch_fields"), list)
        or not verification["mismatch_fields"]
        or monolith_attr("_clean_text")(verification.get("baseline_dataset_id"))
        != verification_fields.get("verification_baseline_dataset_id")
    ):
        raise RuntimeError("provider_directory_endpoint_dataset_verification_mismatch_invalid")


def _published_endpoint_dataset_selection(
    existing_dataset_map: dict[str, Any],
    dataset_id: str,
    endpoint_id: str,
    acquisition_root_run_id: str | None,
    *,
    requires_twin_root_verification: bool,
    verification_campaign_id: str | None,
    verification_source_scope_hash: str | None,
) -> EndpointDatasetCandidateSelection | None:
    """Return an exact current publication without reopening acquisition."""
    if not existing_dataset_map:
        return None
    existing_status = monolith_attr("_clean_text")(existing_dataset_map.get("status"))
    is_current = existing_dataset_map.get("is_current") is True
    if existing_status == monolith_attr("ENDPOINT_DATASET_SUPERSEDED"):
        raise RuntimeError("provider_directory_endpoint_dataset_root_already_finalized")
    if not (
        is_current or existing_status == monolith_override("ENDPOINT_DATASET_PUBLISHED", ENDPOINT_DATASET_PUBLISHED)
    ):
        return None
    if not is_current or existing_status != monolith_override("ENDPOINT_DATASET_PUBLISHED", ENDPOINT_DATASET_PUBLISHED):
        raise RuntimeError("provider_directory_endpoint_dataset_finalized_state_invalid")
    monolith_override("_assert_endpoint_dataset_root_identity", _assert_endpoint_dataset_root_identity)(
        existing_dataset_map, endpoint_id, acquisition_root_run_id
    )
    published_metadata = existing_dataset_map.get("publication_metadata_json")
    if not isinstance(published_metadata, dict):
        raise RuntimeError("provider_directory_endpoint_dataset_published_metadata_invalid")
    verification_fields = monolith_override(
        "_finalized_endpoint_dataset_verification_fields", _finalized_endpoint_dataset_verification_fields
    )(
        existing_dataset_map,
        published_metadata,
        requires_twin_root_verification=requires_twin_root_verification,
        verification_campaign_id=verification_campaign_id,
        verification_source_scope_hash=verification_source_scope_hash,
    )
    return monolith_override("EndpointDatasetCandidateSelection", EndpointDatasetCandidateSelection)(
        dataset_id=dataset_id,
        acquisition_root_run_id=acquisition_root_run_id,
        previous_dataset_id=monolith_attr("_clean_text")(existing_dataset_map.get("previous_dataset_id")),
        reused_from_checkpoint=False,
        resource_hash_contract=monolith_attr("_dataset_resource_hash_contract")(existing_dataset_map),
        already_published=True,
        published_metadata=published_metadata,
        **verification_fields,
    )


def _finalized_endpoint_dataset_verification_fields(
    existing_dataset_map: dict[str, Any],
    metadata: dict[str, Any],
    *,
    requires_twin_root_verification: bool,
    verification_campaign_id: str | None,
    verification_source_scope_hash: str | None,
) -> dict[str, Any]:
    monolith_attr("_validate_finalized_content_proof")(
        existing_dataset_map,
        metadata,
    )
    verification_fields = monolith_override(
        "_persisted_endpoint_dataset_verification_fields", _persisted_endpoint_dataset_verification_fields
    )(
        metadata,
        requires_twin_root_verification=requires_twin_root_verification,
        verification_campaign_id=verification_campaign_id,
        verification_source_scope_hash=verification_source_scope_hash,
        allow_promoted_twin_replay=True,
    )
    if (
        not requires_twin_root_verification
        and verification_fields.get("requires_twin_root_verification") is True
        and verification_fields.get("verification_role") != monolith_attr("TWIN_ROOT_VERIFICATION_CANDIDATE_ROLE")
    ):
        raise RuntimeError("provider_directory_endpoint_dataset_verification_promoted_replay_invalid")
    if verification_fields.get("requires_twin_root_verification") is True:
        monolith_attr("_assert_matched_twin_root_dataset_proof")(existing_dataset_map)
    return verification_fields


def _validated_endpoint_dataset_selection(
    existing_dataset_map: dict[str, Any],
    dataset_id: str,
    endpoint_id: str,
    acquisition_root_run_id: str | None,
    *,
    requires_twin_root_verification: bool,
    verification_campaign_id: str | None,
    verification_source_scope_hash: str | None,
) -> EndpointDatasetCandidateSelection | None:
    """Return a completed non-current root without reopening acquisition."""
    if not existing_dataset_map:
        return None
    existing_status = monolith_attr("_clean_text")(existing_dataset_map.get("status"))
    if existing_status != monolith_attr("ENDPOINT_DATASET_VALIDATED"):
        return None
    if existing_dataset_map.get("is_current") is True:
        raise RuntimeError("provider_directory_endpoint_dataset_finalized_state_invalid")
    monolith_override("_assert_endpoint_dataset_root_identity", _assert_endpoint_dataset_root_identity)(
        existing_dataset_map, endpoint_id, acquisition_root_run_id
    )
    validated_metadata = existing_dataset_map.get("publication_metadata_json")
    if not isinstance(validated_metadata, dict):
        raise RuntimeError("provider_directory_endpoint_dataset_validated_metadata_invalid")
    if (
        not monolith_attr("_clean_text")(existing_dataset_map.get("dataset_hash"))
        or existing_dataset_map.get("validated_at") is None
    ):
        raise RuntimeError("provider_directory_endpoint_dataset_validated_proof_invalid")
    verification_fields = monolith_override(
        "_finalized_endpoint_dataset_verification_fields", _finalized_endpoint_dataset_verification_fields
    )(
        existing_dataset_map,
        validated_metadata,
        requires_twin_root_verification=requires_twin_root_verification,
        verification_campaign_id=verification_campaign_id,
        verification_source_scope_hash=verification_source_scope_hash,
    )
    return monolith_override("EndpointDatasetCandidateSelection", EndpointDatasetCandidateSelection)(
        dataset_id=dataset_id,
        acquisition_root_run_id=acquisition_root_run_id,
        previous_dataset_id=monolith_attr("_clean_text")(existing_dataset_map.get("previous_dataset_id")),
        reused_from_checkpoint=False,
        resource_hash_contract=monolith_attr("_dataset_resource_hash_contract")(existing_dataset_map),
        already_validated=True,
        validated_metadata=validated_metadata,
        **verification_fields,
    )


async def _previous_endpoint_dataset_id(
    existing_dataset_map: dict[str, Any],
    endpoint_id: str,
    dataset_id: str,
) -> str | None:
    previous_dataset_id = monolith_attr("_clean_text")(existing_dataset_map.get("previous_dataset_id"))
    if previous_dataset_id:
        return previous_dataset_id
    return await monolith_attr("_current_endpoint_dataset_id")(
        endpoint_id,
        exclude_dataset_id=dataset_id,
    )


def _endpoint_dataset_verification_profile(
    source_records: list[dict[str, Any]],
    checkpoint_context: PaginationCheckpointContext | None,
) -> EndpointDatasetVerificationProfile:
    """Derive the immutable campaign and scope required by this source group."""
    source_profile = monolith_attr("_source_group_reviewed_root_policy_profile")(source_records)
    verification_campaign_id = source_profile.campaign_id
    verification_source_scope_hash = monolith_override("_twin_root_scope_hash", _twin_root_scope_hash)(
        source_records,
        verification_campaign_id,
        checkpoint_context,
    )
    return monolith_override("EndpointDatasetVerificationProfile", EndpointDatasetVerificationProfile)(
        is_twin_root_required=source_profile.is_twin_root_required,
        campaign_id=verification_campaign_id,
        source_scope_hash=verification_source_scope_hash,
        reviewed_root_policy=source_profile.reviewed_root_policy,
        is_deprecated_multi_root_profile=(source_profile.is_deprecated_multi_root_profile),
    )


def _endpoint_dataset_selected_resources(
    source_records: list[dict[str, Any]],
    requested_resources: list[str],
) -> list[str]:
    """Select the resource families eligible for this endpoint dataset."""
    return monolith_override("source_selection", source_selection).selected_dataset_resources(
        monolith_module(), source_records, requested_resources
    )


def _endpoint_dataset_expected_resources(
    source_records: list[dict[str, Any]],
) -> tuple[str, ...]:
    """Return the complete enumerable profile required for current publication."""
    expected_profiles = {
        tuple(
            sorted(
                set(
                    monolith_override("_endpoint_dataset_selected_resources", _endpoint_dataset_selected_resources)(
                        [source_record],
                        list(monolith_override("DEFAULT_RESOURCES", DEFAULT_RESOURCES)),
                    )
                )
            )
        )
        for source_record in source_records
    }
    if not expected_profiles:
        return ()
    if len(expected_profiles) != 1:
        raise RuntimeError("provider_directory_endpoint_dataset_alias_profiles_ambiguous")
    return next(iter(expected_profiles))

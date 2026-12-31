# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Artifact dataset verification field maps, source contracts, and row state decoding."""

from __future__ import annotations

import re
from collections.abc import Mapping
from typing import Any

from process import provider_directory_network_traversal as network_traversal
from process.importers.provider_directory.artifact_sql import _artifact_dataset_resource_profile
from process.importers.provider_directory.compat import monolith_attr, monolith_override
from process.importers.provider_directory.ingestion import (
    _endpoint_dataset_expected_resources,
    _server_issued_subset_source_scope_hash,
    _twin_root_verification_scope_hash,
)
from process.importers.provider_directory.publication import (
    ProviderDirectoryArtifactBuildStale,
    ProviderDirectoryArtifactDataset,
    ProviderDirectoryArtifactDatasetFence,
    _ArtifactPromotionEvidence,
    _identity_hash,
    _stable_identity_json,
)
from process.provider_directory_fhir_census_binding import CurrentVersionCensusContract
from process.provider_directory_fhir_census_contract import (
    CURRENT_VERSION_CENSUS_CANONICALIZATION_VERSION_FIELD,
    CURRENT_VERSION_CENSUS_COMPLETION_SCOPES_FIELD,
    CURRENT_VERSION_CENSUS_CONTINUATION_STRATEGY_FIELD,
    CURRENT_VERSION_CENSUS_CONTRACT_FIELD,
    CURRENT_VERSION_CENSUS_CONTRACT_VERSION_FIELD,
    CURRENT_VERSION_CENSUS_METADATA_STRATEGY_FIELD,
    CURRENT_VERSION_CENSUS_PAGE_COUNT_FIELD,
    CURRENT_VERSION_CENSUS_START_URLS_FIELD,
    CURRENT_VERSION_CENSUS_STRATEGY_VERSION_FIELD,
    CURRENT_VERSION_CENSUS_TRAVERSAL_VERSION_FIELD,
    SERVER_ISSUED_SUBSET_CANONICALIZATION_VERSION,
    SERVER_ISSUED_SUBSET_RESOURCE_TYPES,
    SERVER_ISSUED_SUBSET_SEMANTICS,
    SERVER_ISSUED_SUBSET_SMILE_CONTINUATION_STRATEGY,
    SERVER_ISSUED_SUBSET_TRAVERSAL_VERSION,
)
from process.provider_directory_fhir_root_policy import (
    POLICY_VERIFIED_STATUS as PROVIDER_DIRECTORY_ROOT_POLICY_VERIFIED,
)
from process.provider_directory_fhir_root_policy import (
    REVIEWED_ROOT_POLICY_METADATA_KEY,
    ReviewedRootPolicy,
    reviewed_root_policy_from_document,
)
from process.provider_directory_fhir_subset_completion import SERVER_ISSUED_SUBSET_REQUIRED_VERSION
from process.provider_directory_fhir_subset_completion import canonical_payload_sha256 as subset_payload_sha256
from process.provider_directory_fhir_subset_identity import is_reviewed_subset_profile
from process.provider_directory_generic_source_policy import is_source_storage_required

__all__ = (
    "_artifact_candidate_proof_fields",
    "_artifact_completion_state_from_row",
    "_artifact_current_source_scope_hashes",
    "_artifact_dataset_authority_state_from_row",
    "_artifact_dataset_profiles_from_row",
    "_artifact_dataset_root_policy",
    "_artifact_dataset_scoped_state_from_row",
    "_artifact_dataset_verification_fields",
    "_artifact_expected_verified_status",
    "_artifact_promotion_source_contract",
    "_artifact_publication_metadata_hash_from_row",
    "_artifact_reviewed_root_policy",
    "_artifact_scope_source",
    "_artifact_source_contract_json_value",
    "_artifact_source_contract_metadata_value",
    "_artifact_source_identity_fields",
    "_artifact_source_verification_contract",
    "_artifact_source_with_subset_contract",
    "_artifact_subset_contract_from_metadata",
    "_artifact_verification_field_map",
    "_artifact_verification_source_ids",
    "_has_validated_artifact_verification_profile",
    "_is_artifact_source_verification_profile_present",
    "_is_reviewed_subset_source_metadata",
    "_source_contract_metadata_keys",
    "_unique_artifact_datasets",
)


def _override(default: Any) -> Any:
    return monolith_override(default.__name__, default)


def _artifact_verification_field_map(
    source_record: dict[str, Any],
    should_repoint_source_alias: bool,
    verification_campaign_id: str | None,
    verification_source_scope_hash: str | None,
    verification_source_ids: tuple[str, ...],
    reviewed_root_policy: ReviewedRootPolicy | None,
    source_contract: tuple[Any, ...],
) -> dict[str, Any]:
    return {
        "verification_campaign_id": verification_campaign_id,
        "verification_source_scope_hash": verification_source_scope_hash,
        "verification_source_status": (
            monolith_attr("_clean_text")(
                monolith_attr("_source_metadata")(source_record).get("provider_directory_candidate_status")
            )
            if should_repoint_source_alias
            else None
        ),
        "verification_source_ids": verification_source_ids,
        "reviewed_root_policy": reviewed_root_policy,
        "source_verification_contract": source_contract,
        "source_verification_contract_hash": (_override(_identity_hash)(source_contract) if source_contract else None),
    }


def _artifact_dataset_verification_fields(
    source_record: dict[str, Any],
    publication_metadata: dict[str, Any],
    recorded_expected_resources: tuple[str, ...],
    dataset_id: str,
    *,
    should_repoint_source_alias: bool,
    completion_proof_required_version: int | None,
    completion_proof_cutoff: str | None,
) -> dict[str, Any]:
    """Freeze the reviewed source contract attached to alias cutover."""
    reviewed_root_policy = (
        _override(_artifact_reviewed_root_policy)(
            source_record,
            publication_metadata,
            dataset_id,
        )
        if should_repoint_source_alias
        else _override(_artifact_dataset_root_policy)(publication_metadata, dataset_id)
    )
    verification_campaign_id = monolith_attr("_clean_text")(
        publication_metadata.get(monolith_attr("TWIN_ROOT_VERIFICATION_CAMPAIGN_KEY"))
    )
    verification_source_scope_hash = monolith_attr("_clean_text")(
        publication_metadata.get(monolith_attr("TWIN_ROOT_VERIFICATION_SOURCE_SCOPE_KEY"))
    )
    verification_source_ids, source_contract = ((), ())
    if should_repoint_source_alias:
        verification_source_ids, source_contract = _override(_artifact_promotion_source_contract)(
            source_record,
            publication_metadata,
            recorded_expected_resources,
            _override(_ArtifactPromotionEvidence)(
                dataset_id=dataset_id,
                verification_campaign_id=verification_campaign_id,
                verification_source_scope_hash=(verification_source_scope_hash),
                completion_proof_required_version=(completion_proof_required_version),
                completion_proof_cutoff=completion_proof_cutoff,
                reviewed_root_policy=reviewed_root_policy,
            ),
        )
    return _override(_artifact_verification_field_map)(
        source_record,
        should_repoint_source_alias,
        verification_campaign_id,
        verification_source_scope_hash,
        verification_source_ids,
        reviewed_root_policy,
        source_contract,
    )


def _artifact_source_contract_metadata_value(
    metadata: dict[str, Any],
    key: str,
) -> tuple[str, bool, str | None]:
    """Preserve key presence as well as its normalized string value."""
    return key, key in metadata, monolith_attr("_clean_text")(metadata.get(key))


def _artifact_source_contract_json_value(
    metadata: dict[str, Any],
    key: str,
) -> tuple[str, bool, str | None]:
    """Preserve one source configuration value with stable JSON identity."""
    return (
        key,
        key in metadata,
        _override(_stable_identity_json)(metadata.get(key)) if key in metadata else None,
    )


def _artifact_verification_source_ids(
    publication_metadata: dict[str, Any],
    dataset_id: str,
    source_record: dict[str, Any],
    *,
    is_required: bool,
) -> tuple[str, ...]:
    raw_source_ids = publication_metadata.get("source_ids")
    source_ids = (
        tuple(sorted(monolith_attr("_clean_text")(value) or "" for value in raw_source_ids))
        if isinstance(raw_source_ids, list)
        else ()
    )
    is_valid = bool(source_ids and all(source_ids) and len(source_ids) == len(set(source_ids)))
    if is_valid:
        return source_ids
    if is_required:
        raise RuntimeError("provider_directory_artifact_candidate_source_ids_invalid:" + dataset_id)
    source_id = monolith_attr("_clean_text")(source_record.get("source_id"))
    return (source_id,) if source_id else ()


def _is_artifact_source_verification_profile_present(
    source_record: dict[str, Any],
) -> bool:
    source_metadata = monolith_attr("_source_metadata")(source_record)
    return bool(
        "provider_directory_candidate_status" in source_metadata
        or monolith_attr("PROVIDER_DIRECTORY_VERIFICATION_CAMPAIGN_METADATA_KEY") in source_metadata
    )


def _source_contract_metadata_keys(
    metadata: Mapping[str, Any],
    *,
    artifact: bool,
) -> tuple[str, ...]:
    """Preserve legacy tuples while binding explicit traversal controls."""

    base_keys = (
        monolith_attr("ARTIFACT_SOURCE_CONTRACT_METADATA_KEYS")
        if artifact
        else monolith_attr("TWIN_ROOT_ACQUISITION_METADATA_KEYS")
    )
    for key in (
        "provider_directory_pagination_same_collection",
        "provider_directory_opaque_cursor_census",
        monolith_override("network_traversal", network_traversal).METADATA_KEY,
    ):
        if key in metadata:
            base_keys += (key,)
    is_subset_shape = bool(
        metadata.get(
            monolith_override(
                "CURRENT_VERSION_CENSUS_CONTRACT_VERSION_FIELD", CURRENT_VERSION_CENSUS_CONTRACT_VERSION_FIELD
            )
        )
        == monolith_override("SERVER_ISSUED_SUBSET_REQUIRED_VERSION", SERVER_ISSUED_SUBSET_REQUIRED_VERSION)
        and metadata.get(
            monolith_override(
                "CURRENT_VERSION_CENSUS_METADATA_STRATEGY_FIELD", CURRENT_VERSION_CENSUS_METADATA_STRATEGY_FIELD
            )
        )
        == monolith_override("SERVER_ISSUED_SUBSET_SEMANTICS", SERVER_ISSUED_SUBSET_SEMANTICS)
    )
    if not is_subset_shape:
        return base_keys
    subset_keys = (
        monolith_attr("SERVER_ISSUED_SUBSET_ARTIFACT_METADATA_KEYS")
        if artifact
        else monolith_attr("SERVER_ISSUED_SUBSET_ACQUISITION_METADATA_KEYS")
    )
    if monolith_override("REVIEWED_ROOT_POLICY_METADATA_KEY", REVIEWED_ROOT_POLICY_METADATA_KEY) in metadata:
        subset_keys = subset_keys + (
            monolith_override("REVIEWED_ROOT_POLICY_METADATA_KEY", REVIEWED_ROOT_POLICY_METADATA_KEY),
        )
    return base_keys + subset_keys


def _census_field_override(name: str, default: Any) -> Any:
    return monolith_override(name, default)


def _is_reviewed_subset_census_fields_valid(metadata: Mapping[str, Any]) -> bool:
    const = _census_field_override
    completion_scopes = metadata.get(
        const("CURRENT_VERSION_CENSUS_COMPLETION_SCOPES_FIELD", CURRENT_VERSION_CENSUS_COMPLETION_SCOPES_FIELD)
    )
    page_count_field = const("CURRENT_VERSION_CENSUS_PAGE_COUNT_FIELD", CURRENT_VERSION_CENSUS_PAGE_COUNT_FIELD)
    page_count = metadata.get(page_count_field)
    return bool(
        metadata.get(
            const("CURRENT_VERSION_CENSUS_CONTRACT_VERSION_FIELD", CURRENT_VERSION_CENSUS_CONTRACT_VERSION_FIELD)
        )
        == const("SERVER_ISSUED_SUBSET_REQUIRED_VERSION", SERVER_ISSUED_SUBSET_REQUIRED_VERSION)
        and metadata.get(
            const("CURRENT_VERSION_CENSUS_METADATA_STRATEGY_FIELD", CURRENT_VERSION_CENSUS_METADATA_STRATEGY_FIELD)
        )
        == const("SERVER_ISSUED_SUBSET_SEMANTICS", SERVER_ISSUED_SUBSET_SEMANTICS)
        and _override(is_reviewed_subset_profile)(
            metadata.get(
                const("CURRENT_VERSION_CENSUS_STRATEGY_VERSION_FIELD", CURRENT_VERSION_CENSUS_STRATEGY_VERSION_FIELD)
            ),
            tuple(completion_scopes) if type(completion_scopes) is list else None,
        )
        and metadata.get(
            const("CURRENT_VERSION_CENSUS_TRAVERSAL_VERSION_FIELD", CURRENT_VERSION_CENSUS_TRAVERSAL_VERSION_FIELD)
        )
        == const("SERVER_ISSUED_SUBSET_TRAVERSAL_VERSION", SERVER_ISSUED_SUBSET_TRAVERSAL_VERSION)
        and metadata.get(
            const(
                "CURRENT_VERSION_CENSUS_CANONICALIZATION_VERSION_FIELD",
                CURRENT_VERSION_CENSUS_CANONICALIZATION_VERSION_FIELD,
            )
        )
        == const("SERVER_ISSUED_SUBSET_CANONICALIZATION_VERSION", SERVER_ISSUED_SUBSET_CANONICALIZATION_VERSION)
        and metadata.get(
            const(
                "CURRENT_VERSION_CENSUS_CONTINUATION_STRATEGY_FIELD", CURRENT_VERSION_CENSUS_CONTINUATION_STRATEGY_FIELD
            )
        )
        == const("SERVER_ISSUED_SUBSET_SMILE_CONTINUATION_STRATEGY", SERVER_ISSUED_SUBSET_SMILE_CONTINUATION_STRATEGY)
        and type(page_count) is int
        and 1 <= page_count <= 1000
    )


def _is_reviewed_subset_source_metadata(metadata: Mapping[str, Any]) -> bool:
    const = _census_field_override
    resources = metadata.get("provider_directory_server_issued_subset_resources")
    start_urls = metadata.get(const("CURRENT_VERSION_CENSUS_START_URLS_FIELD", CURRENT_VERSION_CENSUS_START_URLS_FIELD))
    expected_types = const("SERVER_ISSUED_SUBSET_RESOURCE_TYPES", SERVER_ISSUED_SUBSET_RESOURCE_TYPES)
    return bool(
        metadata.get("provider_directory_manual_only") is True
        and type(resources) is list
        and len(resources) == len(expected_types)
        and set(resources) == set(expected_types)
        and isinstance(start_urls, _override(Mapping))
        and set(start_urls) == set(expected_types)
        and _is_reviewed_subset_census_fields_valid(metadata)
        and bool(
            monolith_attr("_clean_text")(
                metadata.get(monolith_attr("PROVIDER_DIRECTORY_VERIFICATION_CAMPAIGN_METADATA_KEY"))
            )
        )
    )


def _artifact_expected_verified_status(
    source_metadata: dict[str, Any],
    dataset_id: str,
    completion_proof_required_version: int | None,
    reviewed_root_policy: ReviewedRootPolicy | None,
) -> tuple[ReviewedRootPolicy | None, str]:
    if (
        reviewed_root_policy is None
        and monolith_override("REVIEWED_ROOT_POLICY_METADATA_KEY", REVIEWED_ROOT_POLICY_METADATA_KEY) in source_metadata
    ):
        try:
            reviewed_root_policy = _override(reviewed_root_policy_from_document)(
                source_metadata.get(
                    monolith_override("REVIEWED_ROOT_POLICY_METADATA_KEY", REVIEWED_ROOT_POLICY_METADATA_KEY)
                )
            )
        except ValueError as exc:
            raise RuntimeError("provider_directory_artifact_reviewed_root_policy_invalid:" + dataset_id) from exc
    expected_status = (
        monolith_override("PROVIDER_DIRECTORY_ROOT_POLICY_VERIFIED", PROVIDER_DIRECTORY_ROOT_POLICY_VERIFIED)
        if reviewed_root_policy is not None
        else (
            monolith_attr("PROVIDER_DIRECTORY_SUBSET_TWIN_ROOT_VERIFIED")
            if completion_proof_required_version
            == monolith_override("SERVER_ISSUED_SUBSET_REQUIRED_VERSION", SERVER_ISSUED_SUBSET_REQUIRED_VERSION)
            else monolith_attr("PROVIDER_DIRECTORY_TWIN_ROOT_VERIFIED")
        )
    )
    return reviewed_root_policy, expected_status


def _has_validated_artifact_verification_profile(
    source_record: dict[str, Any],
    dataset_id: str,
    verification_campaign_id: str | None,
    completion_proof_required_version: int | None,
    reviewed_root_policy: ReviewedRootPolicy | None = None,
) -> bool:
    """Validate status and reviewed identity; return profile presence."""

    has_verification_profile = _override(_is_artifact_source_verification_profile_present)(source_record)
    source_metadata = monolith_attr("_source_metadata")(source_record)
    _, expected_verified_status = _override(_artifact_expected_verified_status)(
        source_metadata,
        dataset_id,
        completion_proof_required_version,
        reviewed_root_policy,
    )
    if (
        has_verification_profile
        and monolith_attr("_clean_text")(source_metadata.get("provider_directory_candidate_status"))
        != expected_verified_status
    ):
        raise RuntimeError("provider_directory_artifact_candidate_status_not_verified:" + dataset_id)
    is_subset = completion_proof_required_version == monolith_override(
        "SERVER_ISSUED_SUBSET_REQUIRED_VERSION", SERVER_ISSUED_SUBSET_REQUIRED_VERSION
    )
    campaign = monolith_attr("_clean_text")(
        source_metadata.get(monolith_attr("PROVIDER_DIRECTORY_VERIFICATION_CAMPAIGN_METADATA_KEY"))
    )
    if is_subset and (
        not _override(_is_reviewed_subset_source_metadata)(source_metadata) or campaign != verification_campaign_id
    ):
        raise RuntimeError("provider_directory_artifact_subset_contract_invalid:" + dataset_id)
    if completion_proof_required_version not in (
        None,
        monolith_override("SERVER_ISSUED_SUBSET_REQUIRED_VERSION", SERVER_ISSUED_SUBSET_REQUIRED_VERSION),
    ):
        raise RuntimeError("provider_directory_artifact_subset_contract_invalid:" + dataset_id)
    return has_verification_profile


def _artifact_reviewed_root_policy(
    source_record: Mapping[str, Any],
    publication_metadata: Mapping[str, Any],
    dataset_id: str,
) -> ReviewedRootPolicy | None:
    """Validate the explicit policy shared by source and dataset evidence."""

    source_metadata = monolith_attr("_source_metadata")(dict(source_record))
    has_source_policy = (
        monolith_override("REVIEWED_ROOT_POLICY_METADATA_KEY", REVIEWED_ROOT_POLICY_METADATA_KEY) in source_metadata
    )
    has_dataset_policy = (
        monolith_override("REVIEWED_ROOT_POLICY_METADATA_KEY", REVIEWED_ROOT_POLICY_METADATA_KEY)
        in publication_metadata
    )
    if has_source_policy != has_dataset_policy:
        raise RuntimeError("provider_directory_artifact_reviewed_root_policy_changed:" + dataset_id)
    if not has_source_policy:
        return None
    try:
        source_policy = _override(reviewed_root_policy_from_document)(
            source_metadata.get(
                monolith_override("REVIEWED_ROOT_POLICY_METADATA_KEY", REVIEWED_ROOT_POLICY_METADATA_KEY)
            )
        )
        dataset_policy = _override(reviewed_root_policy_from_document)(
            publication_metadata.get(
                monolith_override("REVIEWED_ROOT_POLICY_METADATA_KEY", REVIEWED_ROOT_POLICY_METADATA_KEY)
            )
        )
    except ValueError as exc:
        raise RuntimeError("provider_directory_artifact_reviewed_root_policy_invalid:" + dataset_id) from exc
    if source_policy != dataset_policy:
        raise RuntimeError("provider_directory_artifact_reviewed_root_policy_changed:" + dataset_id)
    return source_policy


def _artifact_dataset_root_policy(
    publication_metadata: Mapping[str, Any],
    dataset_id: str,
) -> ReviewedRootPolicy | None:
    """Parse only the immutable dataset policy for an incumbent artifact."""

    if (
        monolith_override("REVIEWED_ROOT_POLICY_METADATA_KEY", REVIEWED_ROOT_POLICY_METADATA_KEY)
        not in publication_metadata
    ):
        return None
    try:
        return _override(reviewed_root_policy_from_document)(
            publication_metadata.get(
                monolith_override("REVIEWED_ROOT_POLICY_METADATA_KEY", REVIEWED_ROOT_POLICY_METADATA_KEY)
            )
        )
    except ValueError as exc:
        raise RuntimeError("provider_directory_artifact_reviewed_root_policy_invalid:" + dataset_id) from exc


def _artifact_scope_source(
    source_record: dict[str, Any],
    completion_proof_cutoff: str | None,
    recorded_expected_resources: tuple[str, ...] | None,
    dataset_id: str,
    *,
    profile_required: bool,
) -> dict[str, Any]:
    """Reconstruct the source contract and validate its resource profile."""

    scope_source = _override(_artifact_source_with_subset_contract)(source_record, completion_proof_cutoff)
    current_expected_resources = _override(_endpoint_dataset_expected_resources)([scope_source])
    if profile_required and (
        recorded_expected_resources is None or current_expected_resources != recorded_expected_resources
    ):
        raise RuntimeError("provider_directory_artifact_candidate_resource_profile_changed:" + dataset_id)
    return scope_source


def _artifact_promotion_source_contract(
    source_record: dict[str, Any],
    publication_metadata: dict[str, Any],
    recorded_expected_resources: tuple[str, ...] | None,
    evidence: _ArtifactPromotionEvidence,
) -> tuple[tuple[str, ...], tuple[Any, ...]]:
    """Build and validate the current source contract for one promotion."""
    has_verification_profile = _override(_has_validated_artifact_verification_profile)(
        source_record,
        evidence.dataset_id,
        evidence.verification_campaign_id,
        evidence.completion_proof_required_version,
        evidence.reviewed_root_policy,
    )
    source_ids = _override(_artifact_verification_source_ids)(
        publication_metadata,
        evidence.dataset_id,
        source_record,
        is_required=has_verification_profile,
    )
    scope_source = _override(_artifact_scope_source)(
        source_record,
        evidence.completion_proof_cutoff,
        recorded_expected_resources,
        evidence.dataset_id,
        profile_required=has_verification_profile,
    )
    contract = _override(_artifact_source_verification_contract)(
        scope_source,
        verification_campaign_id=evidence.verification_campaign_id,
        verification_source_scope_hash=evidence.verification_source_scope_hash,
        source_ids=source_ids,
        completion_proof_cutoff=evidence.completion_proof_cutoff,
    )
    current_scope_hash = contract[-1][1]
    if has_verification_profile and (
        not evidence.verification_campaign_id
        or not evidence.verification_source_scope_hash
        or current_scope_hash != evidence.verification_source_scope_hash
    ):
        raise RuntimeError("provider_directory_artifact_candidate_source_scope_changed:" + evidence.dataset_id)
    return source_ids, contract


def _artifact_subset_contract_from_metadata(
    source_id: str,
    source_metadata: Mapping[str, Any],
    completion_proof_cutoff: str,
) -> CurrentVersionCensusContract:
    """Reconstruct one reviewed v3 contract from durable metadata."""
    const = _census_field_override
    resources = tuple(source_metadata["provider_directory_server_issued_subset_resources"])
    expected_nonempty_resources = tuple(source_metadata.get("provider_directory_expected_nonempty_resources", ()))
    start_url_by_resource = source_metadata[
        const("CURRENT_VERSION_CENSUS_START_URLS_FIELD", CURRENT_VERSION_CENSUS_START_URLS_FIELD)
    ]
    return _override(CurrentVersionCensusContract)(
        source_id=source_id,
        cutoff=completion_proof_cutoff,
        resources=resources,
        expected_nonempty_resources=expected_nonempty_resources,
        start_urls=tuple((resource_type, start_url_by_resource[resource_type]) for resource_type in resources),
        continuation_strategy=source_metadata[
            const(
                "CURRENT_VERSION_CENSUS_CONTINUATION_STRATEGY_FIELD", CURRENT_VERSION_CENSUS_CONTINUATION_STRATEGY_FIELD
            )
        ],
        strategy_version=source_metadata[
            const("CURRENT_VERSION_CENSUS_STRATEGY_VERSION_FIELD", CURRENT_VERSION_CENSUS_STRATEGY_VERSION_FIELD)
        ],
        contract_version=source_metadata[
            const("CURRENT_VERSION_CENSUS_CONTRACT_VERSION_FIELD", CURRENT_VERSION_CENSUS_CONTRACT_VERSION_FIELD)
        ],
        semantics=source_metadata[
            const("CURRENT_VERSION_CENSUS_METADATA_STRATEGY_FIELD", CURRENT_VERSION_CENSUS_METADATA_STRATEGY_FIELD)
        ],
        page_count=source_metadata[
            const("CURRENT_VERSION_CENSUS_PAGE_COUNT_FIELD", CURRENT_VERSION_CENSUS_PAGE_COUNT_FIELD)
        ],
        traversal_version=source_metadata[
            const("CURRENT_VERSION_CENSUS_TRAVERSAL_VERSION_FIELD", CURRENT_VERSION_CENSUS_TRAVERSAL_VERSION_FIELD)
        ],
        canonicalization_version=source_metadata[
            const(
                "CURRENT_VERSION_CENSUS_CANONICALIZATION_VERSION_FIELD",
                CURRENT_VERSION_CENSUS_CANONICALIZATION_VERSION_FIELD,
            )
        ],
        completion_scopes=tuple(
            source_metadata[
                const("CURRENT_VERSION_CENSUS_COMPLETION_SCOPES_FIELD", CURRENT_VERSION_CENSUS_COMPLETION_SCOPES_FIELD)
            ]
        ),
        campaign_id=monolith_attr("_clean_text")(
            source_metadata.get(monolith_attr("PROVIDER_DIRECTORY_VERIFICATION_CAMPAIGN_METADATA_KEY"))
        ),
    )


def _artifact_source_with_subset_contract(
    source_record: dict[str, Any],
    completion_proof_cutoff: str | None,
) -> dict[str, Any]:
    """Reconstruct the admitted v3 contract from durable neutral identity."""

    if completion_proof_cutoff is None:
        return source_record
    source_metadata = monolith_attr("_source_metadata")(source_record)
    if not _override(_is_reviewed_subset_source_metadata)(source_metadata):
        raise RuntimeError("provider_directory_artifact_subset_contract_invalid")
    contract = _override(_artifact_subset_contract_from_metadata)(
        monolith_attr("_clean_text")(source_record.get("source_id")) or "",
        source_metadata,
        completion_proof_cutoff,
    )
    if not contract.is_server_issued_subset_v3:
        raise RuntimeError("provider_directory_artifact_subset_contract_invalid")
    scoped_source_by_field = dict(source_record)
    scoped_source_by_field[
        monolith_override("CURRENT_VERSION_CENSUS_CONTRACT_FIELD", CURRENT_VERSION_CENSUS_CONTRACT_FIELD)
    ] = contract
    return scoped_source_by_field


def _artifact_current_source_scope_hashes(
    source_record: dict[str, Any],
    source_ids: tuple[str, ...],
    completion_proof_cutoff: str | None,
) -> tuple[str | None, str | None]:
    """Return legacy checkpoint and reviewed verification scope hashes."""
    scope_source = _override(_artifact_source_with_subset_contract)(
        source_record,
        completion_proof_cutoff,
    )
    checkpoint_identity = monolith_attr("_pagination_checkpoint_scope_identity")(
        scope_source,
        list(source_ids),
    )
    checkpoint_scope_hash = checkpoint_identity[1] if checkpoint_identity else None
    if not (_override(_is_artifact_source_verification_profile_present)(source_record) and checkpoint_scope_hash):
        return checkpoint_scope_hash, checkpoint_scope_hash
    subset_scope_hash = _override(_server_issued_subset_source_scope_hash)(
        [scope_source],
        list(source_ids),
    )
    if subset_scope_hash is not None:
        return checkpoint_scope_hash, subset_scope_hash
    reviewed_scope_hash = _override(_twin_root_verification_scope_hash)(
        [scope_source],
        list(source_ids),
        checkpoint_scope_hash,
    )
    return checkpoint_scope_hash, reviewed_scope_hash


def _artifact_source_identity_fields(
    source_metadata: dict[str, Any],
) -> tuple[Any, ...]:
    """Return the legacy-or-v3 source configuration identity fields."""

    return tuple(
        _override(_artifact_source_contract_json_value)(source_metadata, key)
        for key in _override(_source_contract_metadata_keys)(
            source_metadata,
            artifact=True,
        )
    )


def _artifact_source_verification_contract(
    source_record: dict[str, Any],
    *,
    verification_campaign_id: str | None,
    verification_source_scope_hash: str | None,
    source_ids: tuple[str, ...],
    completion_proof_cutoff: str | None,
) -> tuple[Any, ...]:
    """Freeze source admission and acquisition config used by an artifact."""
    contract_source = _override(_artifact_source_with_subset_contract)(
        source_record,
        completion_proof_cutoff,
    )
    source_metadata = monolith_attr("_source_metadata")(contract_source)
    checkpoint_scope_hash, current_verification_scope_hash = _override(_artifact_current_source_scope_hashes)(
        contract_source,
        source_ids,
        completion_proof_cutoff,
    )
    return (
        "provider-directory-artifact-source-contract-v1",
        _override(_artifact_source_contract_metadata_value)(
            source_metadata,
            "provider_directory_candidate_status",
        ),
        _override(_artifact_source_contract_metadata_value)(
            source_metadata,
            monolith_attr("PROVIDER_DIRECTORY_VERIFICATION_CAMPAIGN_METADATA_KEY"),
        ),
        _override(_artifact_source_contract_metadata_value)(
            source_metadata,
            monolith_attr("PROVIDER_DIRECTORY_CONFIGURED_ENDPOINT_METADATA_KEY"),
        ),
        ("dataset_verification_campaign_id", verification_campaign_id),
        (
            "dataset_verification_source_scope_hash",
            verification_source_scope_hash,
        ),
        (
            "current_expected_resources",
            _override(_endpoint_dataset_expected_resources)([contract_source]),
        ),
        *_override(_artifact_source_identity_fields)(source_metadata),
        ("acquisition_config", monolith_attr("_resource_import_group_key")(contract_source)),
        (
            "current_checkpoint_source_scope_hash",
            checkpoint_scope_hash,
        ),
        (
            "current_verification_source_scope_hash",
            current_verification_scope_hash,
        ),
    )


def _artifact_dataset_profiles_from_row(
    dataset_row_map: dict[str, Any],
    dataset_id: str,
) -> tuple[tuple[str, ...], tuple[str, ...], tuple[str, ...] | None]:
    selected_resources = _override(_artifact_dataset_resource_profile)(
        dataset_row_map.get("selected_resources"),
        dataset_id=dataset_id,
        field_name="selected_resources",
    )
    raw_recorded_expected_resources = dataset_row_map.get("recorded_expected_resources")
    if raw_recorded_expected_resources is None:
        source_record = monolith_attr("_json_object")(dataset_row_map.get("source_record_json"))
        expected_resources = _override(_endpoint_dataset_expected_resources)([source_record])
        recorded_expected_resources = None
    else:
        recorded_expected_resources = _override(_artifact_dataset_resource_profile)(
            raw_recorded_expected_resources,
            dataset_id=dataset_id,
            field_name="expected_resources",
        )
        expected_resources = recorded_expected_resources
    return (
        selected_resources,
        expected_resources,
        recorded_expected_resources,
    )


def _artifact_candidate_proof_fields(
    dataset_row_map: Mapping[str, Any],
    dataset_id: str,
    *,
    promotion_required: bool,
) -> tuple[str | None, str | None, dict[str, Any]]:
    """Validate and return the row proof fields required for promotion."""

    publication_metadata = monolith_attr("_json_object")(dataset_row_map.get("publication_metadata_json"))
    dataset_hash = monolith_attr("_clean_text")(dataset_row_map.get("dataset_hash"))
    validated_at_value = dataset_row_map.get("validated_at")
    validated_at = str(validated_at_value) if validated_at_value is not None else None
    if promotion_required and (not dataset_hash or validated_at is None or not publication_metadata):
        raise RuntimeError("provider_directory_artifact_validated_candidate_proof_invalid:" + dataset_id)
    return dataset_hash, validated_at, publication_metadata


def _artifact_publication_metadata_hash_from_row(
    dataset_row_map: Mapping[str, Any],
    publication_metadata: Mapping[str, Any],
) -> str:
    """Require an exact server digest or hash one legacy direct row."""

    if _override(is_source_storage_required)() and (
        dataset_row_map.get("normalized_receipt_present") is True or "publication_metadata_hash" not in dataset_row_map
    ):
        raise _override(ProviderDirectoryArtifactBuildStale)(
            "provider_directory_artifact_publication_metadata_hash_invalid"
        )
    if dataset_row_map.get("normalized_receipt_present") is True:
        content_proof_contract_id = dataset_row_map.get("content_proof_contract_id")
        content_proof_sha256 = dataset_row_map.get("content_proof_sha256")
        if (
            type(content_proof_contract_id) is not str
            or not content_proof_contract_id
            or type(content_proof_sha256) is not str
            or monolith_override("re", re).fullmatch(r"[0-9a-f]{64}", content_proof_sha256) is None
        ):
            raise _override(ProviderDirectoryArtifactBuildStale)(
                "provider_directory_artifact_publication_metadata_hash_invalid"
            )
        return monolith_override("subset_payload_sha256", subset_payload_sha256)(
            {
                "contract_id": (monolith_attr("PROVIDER_DIRECTORY_ARTIFACT_SELECTION_RECEIPT_CONTRACT_ID")),
                "publication_metadata": dict(publication_metadata),
                "content_proof_contract_id": content_proof_contract_id,
                "content_proof_sha256": content_proof_sha256,
            }
        )
    if "publication_metadata_hash" not in dataset_row_map:
        return _override(_identity_hash)(publication_metadata)
    metadata_hash = dataset_row_map.get("publication_metadata_hash")
    if type(metadata_hash) is not str or monolith_override("re", re).fullmatch(r"[0-9a-f]{64}", metadata_hash) is None:
        raise _override(ProviderDirectoryArtifactBuildStale)(
            "provider_directory_artifact_publication_metadata_hash_invalid"
        )
    return metadata_hash


def _artifact_completion_state_from_row(
    dataset_row_map: Mapping[str, Any],
) -> dict[str, Any]:
    """Return the direct completion marker and proof identity fields."""

    marker = dataset_row_map.get("completion_proof_required_version")
    completion_proof_cutoff = (
        monolith_attr("_clean_text")(dataset_row_map.get("completion_proof_cutoff"))
        if "completion_proof_cutoff" in dataset_row_map
        else monolith_attr("_clean_text")(
            monolith_attr("_json_object")(dataset_row_map.get("completion_proof_json")).get("cutoff")
        )
    )
    return {
        "completion_proof_required_version": (int(marker) if marker is not None else None),
        "completion_proof_sha256": monolith_attr("_clean_text")(dataset_row_map.get("completion_proof_sha256")),
        "completion_proof_cutoff": completion_proof_cutoff,
    }


def _artifact_dataset_scoped_state_from_row(
    dataset_row_map: Mapping[str, Any],
) -> dict[str, Any]:
    """Return exact dataset admission identity fields used only by Profile."""

    cohort_complete = dataset_row_map.get("dataset_scoped_cohort_complete")
    retry_exhausted = dataset_row_map.get("dataset_scoped_retry_exhausted_count")
    semantic_as_of = monolith_attr("_clean_text")(dataset_row_map.get("dataset_scoped_projection_as_of"))
    if dataset_row_map.get("source_id") == "cms-npd":
        semantic_as_of = monolith_attr("_dataset_semantic_projection_as_of")(
            dataset_row_map, monolith_attr("_dataset_resource_hash_contract")(dataset_row_map)
        )
    return {
        "dataset_scoped_ready": (dataset_row_map.get("dataset_scoped_ready") is True),
        "dataset_scoped_variant": monolith_attr("_clean_text")(dataset_row_map.get("dataset_scoped_variant")),
        "dataset_scoped_cohort_complete": cohort_complete if type(cohort_complete) is bool else None,
        "dataset_scoped_retry_exhausted_count": retry_exhausted if type(retry_exhausted) is int else None,
        "semantic_projection_as_of": semantic_as_of,
        "source_authority_id": monolith_attr("_clean_text")(dataset_row_map.get("dataset_scoped_authority_id")),
        "admission_id": monolith_attr("_clean_text")(dataset_row_map.get("dataset_scoped_admission_id")),
        "operation_key": monolith_attr("_clean_text")(dataset_row_map.get("dataset_scoped_operation_key")),
    }


def _artifact_dataset_authority_state_from_row(
    dataset_row_map: Mapping[str, Any],
    publication_metadata: Mapping[str, Any],
) -> dict[str, Any]:
    return {
        "publication_metadata_hash": _override(_artifact_publication_metadata_hash_from_row)(
            dataset_row_map,
            publication_metadata,
        ),
        "content_proof_admission_sha256": monolith_attr("_clean_text")(
            dataset_row_map.get("content_proof_admission_sha256")
        ),
        "normalized_receipt_present": (dataset_row_map.get("normalized_receipt_present") is True),
        "generic_admission_sealed": (dataset_row_map.get("generic_admission_sealed") is True),
        "artifact_selection_receipt_present": (dataset_row_map.get("artifact_selection_receipt_present") is True),
    }


def _unique_artifact_datasets(
    fence: ProviderDirectoryArtifactDatasetFence,
) -> list[ProviderDirectoryArtifactDataset]:
    datasets_by_id: dict[str, ProviderDirectoryArtifactDataset] = {}
    for dataset in fence.datasets:
        incumbent = datasets_by_id.setdefault(dataset.dataset_id, dataset)
        if incumbent.endpoint_id != dataset.endpoint_id:
            raise RuntimeError("provider_directory_artifact_dataset_endpoint_ambiguous:" + dataset.dataset_id)
    return [datasets_by_id[dataset_id] for dataset_id in sorted(datasets_by_id)]

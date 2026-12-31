# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Locked artifact dataset fence queries, authority checks, and endpoint state verification."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

from db.models import ProviderDirectoryEndpointDataset, ProviderDirectorySource, db
from db.plan_release_storage import storage_relation
from process import provider_directory_cms_desired_fence as cms_desired_fence
from process import provider_directory_named_edition as named_source_editions
from process.importers.provider_directory.artifact_sql import (
    _artifact_explicit_candidate_ids_ctes,
    _artifact_fence_dataset_rows_sql,
)
from process.importers.provider_directory.artifacts.artifact_locks import (
    _lock_artifact_fence_aliases,
    _lock_artifact_fence_endpoint_advisories,
    _lock_artifact_fence_endpoints,
)
from process.importers.provider_directory.artifacts.dataset_contracts import (
    _artifact_publication_metadata_hash_from_row,
    _artifact_source_verification_contract,
    _unique_artifact_datasets,
)
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.ingestion import _endpoint_dataset_expected_resources
from process.importers.provider_directory.publication import (
    ENDPOINT_DATASET_PUBLISHED,
    ProviderDirectoryArtifactBuildStale,
    ProviderDirectoryArtifactDataset,
    ProviderDirectoryArtifactDatasetFence,
    ProviderDirectoryPreparedProfileDelta,
    _identity_hash,
)
from process.provider_directory_fhir_root_policy import (
    POLICY_VERIFIED_STATUS as PROVIDER_DIRECTORY_ROOT_POLICY_VERIFIED,
)
from process.provider_directory_fhir_root_policy import ReviewedRootPolicy
from process.provider_directory_fhir_subset_completion import SERVER_ISSUED_SUBSET_REQUIRED_VERSION
from process.provider_directory_profile_uhc_flex import (
    is_uhc_flex_fence_dataset_ready,
    is_uhc_flex_profile_source,
    load_uhc_flex_profile_dataset_readiness,
    lock_uhc_flex_profile_publication,
)
from process.provider_directory_publication_catalog_authority import bootstrap_catalog_authority
from process.provider_directory_validated_publication_contract import (
    AUTOMATIC_GENERIC_ADMISSION_PUBLICATION_POLICY,
    AUTOMATIC_GENERIC_BOOTSTRAP_PUBLICATION_POLICY,
    AUTOMATIC_REVIEWED_SINGLE_ROOT_PUBLICATION_POLICY,
    AUTOMATIC_REVIEWED_TWIN_ROOT_PUBLICATION_POLICY,
    AUTOMATIC_VALIDATED_PUBLICATION_POLICY,
    ValidatedPublicationCandidate,
    canonical_utc_timestamp,
    validated_publication_source_status,
)
from process.provider_directory_validated_publication_policies import REVIEWED_PUBLICATION_POLICIES

__all__ = (
    "_artifact_eligible_validated_ids",
    "_artifact_fence_dataset_row_identity",
    "_artifact_fence_dataset_rows",
    "_assert_artifact_candidate_universe",
    "_assert_locked_artifact_endpoint_state",
    "_assert_locked_artifact_fence_aliases",
    "_assert_locked_artifact_fence_datasets",
    "_assert_locked_artifact_source_contract",
    "_assert_reviewed_activation_ready",
    "_assert_uhc_flex_profile_fence_ready",
    "_assert_validated_publication_candidate_fence",
    "_current_published_artifact_dataset_ids",
    "_expected_artifact_fence_dataset_identity",
    "_is_artifact_fence_dataset_row_exact",
    "_is_generic_catalog_authority_exact",
    "_is_generic_publication_authority_exact",
    "_is_legacy_twin_publication_authority_exact",
    "_is_reviewed_publication_authority_exact",
    "_is_validated_publication_authority_exact",
    "_is_validated_publication_identity_exact",
    "_is_validated_publication_incumbent_exact",
    "_lock_and_verify_artifact_dataset_fence",
    "_lock_artifact_cutover_fence",
    "_locked_artifact_dataset_ids",
    "_locked_dataset_rows_by_id",
    "_profile_cutover_lock_count",
    "_validated_artifact_dataset_ids",
    "_verify_provider_directory_artifact_dataset_fence",
)


def _override(default: Any) -> Any:
    return monolith_override(default.__name__, default)


async def _verify_provider_directory_artifact_dataset_fence(
    fence: ProviderDirectoryArtifactDatasetFence,
) -> None:
    dataset_rows = await _override(_artifact_fence_dataset_rows)(
        fence,
        monolith_override("db", db),
        for_update=False,
    )
    eligible_ids_by_endpoint = await _override(_artifact_eligible_validated_ids)(
        fence,
        monolith_override("db", db),
    )
    _override(_assert_locked_artifact_fence_datasets)(
        fence,
        dataset_rows,
        eligible_ids_by_endpoint,
    )
    await _override(_assert_uhc_flex_profile_fence_ready)(fence, monolith_override("db", db))


async def _lock_and_verify_artifact_dataset_fence(
    fence: ProviderDirectoryArtifactDatasetFence,
    executor: Any | None = None,
) -> None:
    """Fence alias and dataset identity while an artifact becomes live."""
    from process import provider_directory_published_source_replacement as published_replacement
    from process.provider_directory_generic_source_artifacts import is_fence_held

    if not fence.datasets or is_fence_held(monolith_module(), fence, executor):
        return
    query_executor = executor or monolith_override("db", db)
    if any(_override(is_uhc_flex_profile_source)(dataset.source_id) for dataset in fence.datasets):
        await _override(lock_uhc_flex_profile_publication)(query_executor)
    await _override(_lock_artifact_fence_endpoint_advisories)(fence, query_executor)
    await _override(_lock_artifact_fence_endpoints)(fence, query_executor)
    locked_alias_rows = await _override(_lock_artifact_fence_aliases)(
        fence,
        query_executor,
    )
    _override(_assert_locked_artifact_fence_aliases)(fence, locked_alias_rows)
    locked_dataset_rows = await _override(_artifact_fence_dataset_rows)(
        fence,
        query_executor,
        for_update=True,
    )
    eligible_ids_by_endpoint = await _override(_artifact_eligible_validated_ids)(
        fence,
        query_executor,
    )
    _override(_assert_locked_artifact_fence_datasets)(
        fence,
        locked_dataset_rows,
        eligible_ids_by_endpoint,
    )
    await _override(_assert_reviewed_activation_ready)(
        fence,
        query_executor,
    )
    await _override(_assert_uhc_flex_profile_fence_ready)(fence, query_executor)
    await published_replacement.verify_locked(monolith_module(), fence, query_executor)


async def _assert_reviewed_activation_ready(
    fence: ProviderDirectoryArtifactDatasetFence,
    executor: Any,
) -> None:
    """Recheck reviewed activation while source and dataset rows are locked."""

    candidate = getattr(fence, "validated_publication_candidate", None)
    if candidate is None:
        return
    legacy_reviewed = bool(
        candidate.automatic_publication_policy
        == monolith_override("AUTOMATIC_VALIDATED_PUBLICATION_POLICY", AUTOMATIC_VALIDATED_PUBLICATION_POLICY)
        and len(fence.datasets) == 1
        and fence.datasets[0].reviewed_root_policy is None
        and fence.datasets[0].verification_source_status
        == monolith_attr("PROVIDER_DIRECTORY_SUBSET_TWIN_ROOT_VERIFIED")
        and fence.datasets[0].completion_proof_required_version
        == monolith_override("SERVER_ISSUED_SUBSET_REQUIRED_VERSION", SERVER_ISSUED_SUBSET_REQUIRED_VERSION)
    )
    if (
        candidate.automatic_publication_policy
        not in monolith_override("REVIEWED_PUBLICATION_POLICIES", REVIEWED_PUBLICATION_POLICIES)
        and not legacy_reviewed
    ):
        return
    if (
        await executor.scalar(
            "SELECT "
            + _override(storage_relation)(
                monolith_attr("_schema")(),
                "provider_directory_reviewed_subset_activation_valid",
            )
            + "(:source_id);",
            source_id=candidate.source_id,
        )
        is not True
    ):
        raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_reviewed_subset_activation_changed")


async def _assert_uhc_flex_profile_fence_ready(
    fence: ProviderDirectoryArtifactDatasetFence,
    executor: Any,
) -> None:
    """Recheck the exact admission-backed cohort inside every fence."""

    for dataset in fence.datasets:
        if not _override(is_uhc_flex_profile_source)(dataset.source_id):
            continue
        readiness = await _override(load_uhc_flex_profile_dataset_readiness)(
            dataset.source_id,
            dataset.dataset_id,
            database=executor,
        )
        if not _override(is_uhc_flex_fence_dataset_ready)(dataset, readiness):
            raise _override(ProviderDirectoryArtifactBuildStale)(
                "provider_directory_artifact_dataset_scoped_readiness_changed:" + dataset.dataset_id
            )


async def _lock_artifact_cutover_fence(
    fence: ProviderDirectoryArtifactDatasetFence,
    *,
    profile_delta: ProviderDirectoryPreparedProfileDelta | None = None,
) -> None:
    """Give candidate metadata validation its own pre-cutover budget."""
    use_candidate_budget = profile_delta is None and fence.should_select_validated_candidates
    if use_candidate_budget:
        await monolith_override("db", db).status(
            f"SET LOCAL statement_timeout = '{monolith_attr('PROVIDER_DIRECTORY_ARTIFACT_FENCE_STATEMENT_TIMEOUT')}';"
        )
    await _override(_lock_and_verify_artifact_dataset_fence)(fence)
    if use_candidate_budget:
        await monolith_override("db", db).status(
            f"SET LOCAL statement_timeout = '{monolith_attr('PROVIDER_DIRECTORY_ARTIFACT_FENCE_STATEMENT_TIMEOUT')}';"
        )


def _assert_locked_artifact_fence_aliases(
    fence: ProviderDirectoryArtifactDatasetFence,
    locked_alias_rows: list[Any],
) -> None:
    """Ensure the held publication source scope remains exact."""
    alias_rows_by_source_id = {
        source_id: alias_row_map
        for alias_row in locked_alias_rows
        if (alias_row_map := monolith_attr("_pagination_checkpoint_row_mapping")(alias_row))
        and (source_id := monolith_attr("_clean_text")(alias_row_map.get("source_id")))
    }
    actual_source_endpoint_tuples = tuple(
        sorted(
            (
                source_id,
                monolith_attr("_clean_text")(alias_row_map.get("endpoint_id")) or "",
            )
            for source_id, alias_row_map in alias_rows_by_source_id.items()
        )
    )
    if actual_source_endpoint_tuples != fence.source_endpoint_tuples:
        raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_source_endpoint_dataset_changed")
    for dataset in fence.locked_alias_datasets:
        alias_row_map = alias_rows_by_source_id[dataset.source_id]
        source_record = monolith_attr("_json_object")(alias_row_map.get("source_record_json"))
        _override(_assert_locked_artifact_source_contract)(dataset, source_record)
        if dataset.recorded_expected_resources is not None:
            continue
        if _override(_endpoint_dataset_expected_resources)([source_record]) != dataset.expected_resources:
            raise _override(ProviderDirectoryArtifactBuildStale)(
                "provider_directory_endpoint_dataset_expected_metadata_changed"
            )


def _assert_locked_artifact_source_contract(
    dataset: ProviderDirectoryArtifactDataset,
    source_record: dict[str, Any],
) -> None:
    """Reject source admission or acquisition drift before artifact cutover."""
    expected_contract = dataset.source_verification_contract
    expected_hash = dataset.source_verification_contract_hash
    if not expected_contract and expected_hash is None:
        return
    if not expected_contract or expected_hash != _override(_identity_hash)(expected_contract):
        raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_source_verification_contract_invalid")
    current_contract = _override(_artifact_source_verification_contract)(
        source_record,
        verification_campaign_id=dataset.verification_campaign_id,
        verification_source_scope_hash=(dataset.verification_source_scope_hash),
        source_ids=dataset.verification_source_ids,
        completion_proof_cutoff=dataset.completion_proof_cutoff,
    )
    if current_contract != expected_contract or _override(_identity_hash)(current_contract) != expected_hash:
        raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_source_verification_contract_changed")


def _locked_artifact_dataset_ids(
    fence: ProviderDirectoryArtifactDatasetFence,
) -> list[str]:
    """Return the exact selected and incumbent dataset rows locked at cutover."""

    return sorted(
        {
            dataset_id
            for dataset in _override(_unique_artifact_datasets)(fence)
            for dataset_id in (
                dataset.dataset_id,
                dataset.expected_incumbent_dataset_id,
                dataset.previous_dataset_id,
            )
            if dataset_id
        }
    )


def _profile_cutover_lock_count(
    fence: ProviderDirectoryArtifactDatasetFence,
) -> int:
    """Count every bounded tuple-lock statement in one admitted cutover."""

    return (
        len(fence.endpoint_ids)
        + len(fence.locked_source_ids)
        + len(monolith_attr("_provider_directory_artifact_fence_locked_dataset_ids")(fence))
        + monolith_attr("PROVIDER_DIRECTORY_PROFILE_CUTOVER_FIXED_ROW_LOCK_COUNT")
    )


async def _artifact_fence_dataset_rows(
    fence: ProviderDirectoryArtifactDatasetFence,
    executor: Any,
    *,
    for_update: bool,
) -> list[Any]:
    selected_datasets = _override(_unique_artifact_datasets)(fence)
    query_params_by_name: dict[str, Any] = {
        "normalized_dataset_ids": sorted(
            dataset.dataset_id for dataset in selected_datasets if dataset.normalized_receipt_present
        ),
        "source_ids": fence.locked_source_ids,
        "published_status": monolith_override("ENDPOINT_DATASET_PUBLISHED", ENDPOINT_DATASET_PUBLISHED),
    }
    if for_update:
        locked_dataset_ids = monolith_attr("_provider_directory_artifact_fence_locked_dataset_ids")(fence)
        query_params_by_name.update(
            dataset_ids=locked_dataset_ids,
        )
    else:
        query_params_by_name["endpoint_ids"] = fence.endpoint_ids
    if any(dataset.storage_schema is not None for dataset in selected_datasets):
        return await monolith_override("named_source_editions", named_source_editions).artifact_fence_dataset_rows(
            monolith_module(),
            executor,
            selected_datasets,
            query_params_by_name,
            for_update=for_update,
        )
    return await executor.all(
        _override(_artifact_fence_dataset_rows_sql)(for_update=for_update), **query_params_by_name
    )


async def _artifact_eligible_validated_ids(
    fence: ProviderDirectoryArtifactDatasetFence,
    executor: Any,
) -> dict[str, list[str]]:
    if not fence.should_select_validated_candidates:
        return {}
    if not fence.locked_source_ids:
        return {}
    dataset_ref = monolith_attr("_unscoped_qt")(
        monolith_attr("_schema")(),
        _override(ProviderDirectoryEndpointDataset).__tablename__,
    )
    source_ref = monolith_attr("_unscoped_qt")(
        monolith_attr("_schema")(),
        _override(ProviderDirectorySource).__tablename__,
    )
    option_rows = await executor.all(
        f"""
        WITH {_override(_artifact_explicit_candidate_ids_ctes)(dataset_ref, source_ref)}
        SELECT endpoint_id, dataset_id
          FROM eligible_candidate_ids
         ORDER BY endpoint_id, dataset_id;
        """,
        source_ids=fence.locked_source_ids,
        validated_status=monolith_attr("ENDPOINT_DATASET_VALIDATED"),
    )
    eligible_ids_by_endpoint: dict[str, list[str]] = {}
    for option_row in option_rows:
        option_row_map = monolith_attr("_pagination_checkpoint_row_mapping")(option_row)
        endpoint_id = monolith_attr("_clean_text")(option_row_map.get("endpoint_id"))
        dataset_id = monolith_attr("_clean_text")(option_row_map.get("dataset_id"))
        if endpoint_id and dataset_id:
            eligible_ids_by_endpoint.setdefault(endpoint_id, []).append(dataset_id)
    return eligible_ids_by_endpoint


def _artifact_fence_dataset_row_identity(
    dataset_row_map: dict[str, Any],
) -> tuple[Any, ...]:
    validated_at = dataset_row_map.get("validated_at")
    raw_resource_count = dataset_row_map.get("resource_count")
    return (
        monolith_attr("_clean_text")(dataset_row_map.get("endpoint_id")),
        monolith_attr("_clean_text")(dataset_row_map.get("acquisition_root_run_id"))
        or monolith_attr("_clean_text")(dataset_row_map.get("import_run_id")),
        monolith_attr("_clean_text")(dataset_row_map.get("status")),
        dataset_row_map.get("is_current") is True,
        monolith_attr("_clean_text")(dataset_row_map.get("previous_dataset_id")),
        monolith_attr("_clean_text")(dataset_row_map.get("dataset_hash")),
        int(raw_resource_count) if raw_resource_count is not None else None,
        str(validated_at) if validated_at is not None else None,
        _override(_artifact_publication_metadata_hash_from_row)(
            dataset_row_map,
            monolith_attr("_json_object")(dataset_row_map.get("publication_metadata_json")),
        ),
        dataset_row_map.get("completion_proof_required_version"),
        monolith_attr("_clean_text")(dataset_row_map.get("completion_proof_sha256")),
    )


def _expected_artifact_fence_dataset_identity(
    dataset: ProviderDirectoryArtifactDataset,
) -> tuple[Any, ...]:
    return (
        dataset.endpoint_id,
        dataset.evidence_run_id,
        dataset.status,
        dataset.is_current,
        dataset.previous_dataset_id,
        dataset.dataset_hash,
        dataset.resource_count,
        dataset.validated_at,
        dataset.publication_metadata_hash,
        dataset.completion_proof_required_version,
        dataset.completion_proof_sha256,
    )


def _is_artifact_fence_dataset_row_exact(
    dataset: ProviderDirectoryArtifactDataset,
    dataset_row_map: dict[str, Any],
) -> bool:
    return monolith_override("cms_desired_fence", cms_desired_fence).is_dataset_row_exact(
        monolith_module(), dataset, dataset_row_map
    )


def _current_published_artifact_dataset_ids(
    dataset_row_maps: Iterable[dict[str, Any]],
    endpoint_id: str,
) -> list[str]:
    return sorted(
        monolith_attr("_clean_text")(dataset_row_map.get("dataset_id")) or ""
        for dataset_row_map in dataset_row_maps
        if monolith_attr("_clean_text")(dataset_row_map.get("endpoint_id")) == endpoint_id
        and dataset_row_map.get("is_current") is True
        and monolith_attr("_clean_text")(dataset_row_map.get("status"))
        == monolith_override("ENDPOINT_DATASET_PUBLISHED", ENDPOINT_DATASET_PUBLISHED)
        and dataset_row_map.get("superseded_at") is None
    )


def _validated_artifact_dataset_ids(
    dataset_row_maps: Iterable[dict[str, Any]],
) -> list[str]:
    return sorted(
        monolith_attr("_clean_text")(dataset_row_map.get("dataset_id")) or ""
        for dataset_row_map in dataset_row_maps
        if dataset_row_map.get("is_current") is not True
        and monolith_attr("_clean_text")(dataset_row_map.get("status")) == monolith_attr("ENDPOINT_DATASET_VALIDATED")
        and dataset_row_map.get("superseded_at") is None
    )


def _locked_dataset_rows_by_id(
    locked_dataset_rows: list[Any],
) -> dict[str, Mapping[str, Any]]:
    """Index locked dataset rows by their exact nonempty identifier."""
    return {
        dataset_id: dataset_row_map
        for dataset_row in locked_dataset_rows
        if (dataset_row_map := monolith_attr("_pagination_checkpoint_row_mapping")(dataset_row))
        and (dataset_id := monolith_attr("_clean_text")(dataset_row_map.get("dataset_id")))
    }


def _is_validated_publication_identity_exact(
    fence: ProviderDirectoryArtifactDatasetFence,
    dataset: ProviderDirectoryArtifactDataset,
    candidate: ValidatedPublicationCandidate,
    expected_current_dataset_id: str | None,
) -> bool:
    return bool(
        fence.should_select_validated_candidates
        and dataset.promote_on_cutover
        and dataset.source_id == candidate.source_id
        and dataset.endpoint_id == candidate.endpoint_id
        and dataset.dataset_id == candidate.dataset_id
        and dataset.dataset_hash == candidate.dataset_hash
        and dataset.evidence_run_id == candidate.acquisition_root_run_id
        and _override(canonical_utc_timestamp)(dataset.validated_at) == candidate.validated_at
        and dataset.previous_dataset_id == expected_current_dataset_id
        and dataset.expected_incumbent_dataset_id == expected_current_dataset_id
        and dataset.status == monolith_attr("ENDPOINT_DATASET_VALIDATED")
        and dataset.is_current is False
        and dataset.verification_source_ids == (candidate.source_id,)
        and dataset.reviewed_root_policy
        == {
            monolith_override(
                "AUTOMATIC_REVIEWED_SINGLE_ROOT_PUBLICATION_POLICY", AUTOMATIC_REVIEWED_SINGLE_ROOT_PUBLICATION_POLICY
            ): _override(ReviewedRootPolicy)(1),
            monolith_override(
                "AUTOMATIC_REVIEWED_TWIN_ROOT_PUBLICATION_POLICY", AUTOMATIC_REVIEWED_TWIN_ROOT_PUBLICATION_POLICY
            ): _override(ReviewedRootPolicy)(2),
        }.get(candidate.automatic_publication_policy)
    )


def _is_reviewed_publication_authority_exact(
    dataset: ProviderDirectoryArtifactDataset,
    candidate: ValidatedPublicationCandidate,
    locked_dataset_row: Mapping[str, Any],
) -> bool:
    proof_is_exact = bool(
        dataset.completion_proof_required_version == candidate.completion_proof_required_version
        and dataset.completion_proof_sha256 == candidate.completion_proof_sha256
        and dataset.verification_source_status
        == monolith_override("PROVIDER_DIRECTORY_ROOT_POLICY_VERIFIED", PROVIDER_DIRECTORY_ROOT_POLICY_VERIFIED)
        and dataset.verification_campaign_id == candidate.verification_campaign_id
        and dataset.verification_source_scope_hash == candidate.verification_source_scope_sha256
    )
    if candidate.automatic_publication_policy == (
        monolith_override(
            "AUTOMATIC_REVIEWED_TWIN_ROOT_PUBLICATION_POLICY", AUTOMATIC_REVIEWED_TWIN_ROOT_PUBLICATION_POLICY
        )
    ):
        return proof_is_exact and candidate.content_proof_admission_sha256 is None
    return bool(
        proof_is_exact
        and candidate.automatic_publication_policy
        == monolith_override(
            "AUTOMATIC_REVIEWED_SINGLE_ROOT_PUBLICATION_POLICY", AUTOMATIC_REVIEWED_SINGLE_ROOT_PUBLICATION_POLICY
        )
        and dataset.content_proof_admission_sha256 == candidate.content_proof_admission_sha256
        and dataset.generic_admission_sealed is True
        and dataset.artifact_selection_receipt_present is True
        and monolith_attr("_clean_text")(locked_dataset_row.get("content_proof_admission_sha256"))
        == candidate.content_proof_admission_sha256
        and locked_dataset_row.get("generic_admission_sealed") is True
        and locked_dataset_row.get("artifact_selection_receipt_present") is True
    )


def _is_legacy_twin_publication_authority_exact(
    dataset: ProviderDirectoryArtifactDataset,
    candidate: ValidatedPublicationCandidate,
) -> bool:
    expected_source_status = _override(validated_publication_source_status)(candidate)
    return bool(
        dataset.completion_proof_required_version == candidate.completion_proof_required_version
        and dataset.completion_proof_sha256 == candidate.completion_proof_sha256
        and dataset.verification_source_status == expected_source_status
        and dataset.verification_campaign_id == candidate.verification_campaign_id
        and dataset.verification_source_scope_hash == candidate.verification_source_scope_sha256
    )


def _is_generic_catalog_authority_exact(
    candidate: ValidatedPublicationCandidate,
) -> bool:
    if candidate.automatic_publication_policy == (
        monolith_override(
            "AUTOMATIC_GENERIC_ADMISSION_PUBLICATION_POLICY", AUTOMATIC_GENERIC_ADMISSION_PUBLICATION_POLICY
        )
    ):
        return bool(
            candidate.expected_current is not None
            and candidate.source_catalog_entry_id is None
            and candidate.source_catalog_digest_sha256 is None
        )
    if candidate.automatic_publication_policy != (
        monolith_override(
            "AUTOMATIC_GENERIC_BOOTSTRAP_PUBLICATION_POLICY", AUTOMATIC_GENERIC_BOOTSTRAP_PUBLICATION_POLICY
        )
    ):
        return False
    return bool(
        candidate.expected_current is None
        and _override(bootstrap_catalog_authority)(candidate.source_id)
        == (
            candidate.source_catalog_entry_id,
            candidate.source_catalog_digest_sha256,
        )
    )


def _is_generic_publication_authority_exact(
    dataset: ProviderDirectoryArtifactDataset,
    candidate: ValidatedPublicationCandidate,
    locked_dataset_row: Mapping[str, Any],
) -> bool:
    return bool(
        _override(_is_generic_catalog_authority_exact)(candidate)
        and dataset.content_proof_admission_sha256 == candidate.content_proof_admission_sha256
        and dataset.generic_admission_sealed is True
        and dataset.artifact_selection_receipt_present is True
        and dataset.completion_proof_required_version is None
        and dataset.completion_proof_sha256 is None
        and dataset.completion_proof_cutoff is None
        and dataset.verification_source_status is None
        and dataset.verification_campaign_id is None
        and dataset.verification_source_scope_hash is None
        and monolith_attr("_clean_text")(locked_dataset_row.get("content_proof_admission_sha256"))
        == candidate.content_proof_admission_sha256
        and locked_dataset_row.get("generic_admission_sealed") is True
        and locked_dataset_row.get("artifact_selection_receipt_present") is True
    )


def _is_validated_publication_authority_exact(
    dataset: ProviderDirectoryArtifactDataset,
    candidate: ValidatedPublicationCandidate,
    locked_dataset_row: Mapping[str, Any],
) -> bool:
    """Recheck the exact policy authority against locked candidate state."""

    if candidate.automatic_publication_policy == (
        monolith_override("AUTOMATIC_VALIDATED_PUBLICATION_POLICY", AUTOMATIC_VALIDATED_PUBLICATION_POLICY)
    ):
        return _override(_is_legacy_twin_publication_authority_exact)(dataset, candidate)
    if candidate.automatic_publication_policy in monolith_override(
        "REVIEWED_PUBLICATION_POLICIES", REVIEWED_PUBLICATION_POLICIES
    ):
        return _override(_is_reviewed_publication_authority_exact)(
            dataset,
            candidate,
            locked_dataset_row,
        )
    return _override(_is_generic_publication_authority_exact)(
        dataset,
        candidate,
        locked_dataset_row,
    )


def _is_validated_publication_incumbent_exact(
    expected_current: Any,
    dataset_rows_by_id: Mapping[str, Mapping[str, Any]],
) -> bool:
    if expected_current is None:
        return True
    incumbent = dataset_rows_by_id.get(expected_current.dataset_id)
    return bool(
        incumbent is not None
        and monolith_attr("_clean_text")(incumbent.get("endpoint_id")) == expected_current.endpoint_id
        and monolith_attr("_clean_text")(incumbent.get("dataset_hash")) == expected_current.dataset_hash
        and monolith_attr("_clean_text")(incumbent.get("acquisition_root_run_id"))
        == expected_current.acquisition_root_run_id
        and monolith_attr("_clean_text")(incumbent.get("status"))
        == monolith_override("ENDPOINT_DATASET_PUBLISHED", ENDPOINT_DATASET_PUBLISHED)
        and incumbent.get("is_current") is True
        and incumbent.get("published_at") is not None
        and incumbent.get("superseded_at") is None
    )


def _assert_validated_publication_candidate_fence(
    fence: ProviderDirectoryArtifactDatasetFence,
    dataset_rows_by_id: Mapping[str, Mapping[str, Any]],
) -> None:
    """Bind one automatic request to its candidate and current incumbent."""

    candidate = fence.validated_publication_candidate
    if candidate is None:
        return
    stale_reason = "provider_directory_validated_publication_fence_changed"
    if len(fence.datasets) != 1:
        raise _override(ProviderDirectoryArtifactBuildStale)(stale_reason)
    dataset = fence.datasets[0]
    locked_dataset_row = dataset_rows_by_id.get(dataset.dataset_id)
    if locked_dataset_row is None:
        raise _override(ProviderDirectoryArtifactBuildStale)(stale_reason)
    expected_current = candidate.expected_current
    expected_dataset_id = expected_current.dataset_id if expected_current is not None else None
    if (
        not _override(_is_validated_publication_identity_exact)(
            fence,
            dataset,
            candidate,
            expected_dataset_id,
        )
        or not _override(_is_validated_publication_authority_exact)(
            dataset,
            candidate,
            locked_dataset_row,
        )
        or not _override(_is_validated_publication_incumbent_exact)(
            expected_current,
            dataset_rows_by_id,
        )
    ):
        raise _override(ProviderDirectoryArtifactBuildStale)(stale_reason)


def _assert_locked_artifact_fence_datasets(
    fence: ProviderDirectoryArtifactDatasetFence,
    locked_dataset_rows: list[Any],
    eligible_ids_by_endpoint: dict[str, list[str]] | None = None,
) -> None:
    """Reverify selected datasets, candidates, and expected incumbents."""
    _override(_assert_artifact_candidate_universe)(fence, eligible_ids_by_endpoint)
    dataset_rows_by_id = _override(_locked_dataset_rows_by_id)(locked_dataset_rows)
    _override(_assert_validated_publication_candidate_fence)(fence, dataset_rows_by_id)
    rows_by_endpoint_id: dict[str, list[dict[str, Any]]] = {}
    current_ids_by_endpoint_id: dict[str, list[str]] = {}
    for dataset_row_map in dataset_rows_by_id.values():
        endpoint_id = monolith_attr("_clean_text")(dataset_row_map.get("endpoint_id"))
        if endpoint_id:
            rows_by_endpoint_id.setdefault(endpoint_id, []).append(dataset_row_map)
            raw_current_ids = dataset_row_map.get("locked_current_dataset_ids")
            if raw_current_ids is not None:
                current_ids = sorted(
                    dataset_id
                    for candidate in raw_current_ids
                    if (dataset_id := monolith_attr("_clean_text")(candidate))
                )
                prior_current_ids = current_ids_by_endpoint_id.setdefault(
                    endpoint_id,
                    current_ids,
                )
                if prior_current_ids != current_ids:
                    raise _override(ProviderDirectoryArtifactBuildStale)(
                        "provider_directory_endpoint_dataset_current_changed"
                    )
    for dataset in _override(_unique_artifact_datasets)(fence):
        _override(_assert_locked_artifact_endpoint_state)(
            dataset,
            rows_by_endpoint_id.get(dataset.endpoint_id, []),
            actual_current_ids=current_ids_by_endpoint_id.get(dataset.endpoint_id),
            should_select_validated_candidates=(fence.should_select_validated_candidates),
            eligible_dataset_ids=(
                eligible_ids_by_endpoint.get(dataset.endpoint_id, []) if eligible_ids_by_endpoint is not None else None
            ),
        )
        selected_dataset_row = dataset_rows_by_id.get(dataset.dataset_id)
        if selected_dataset_row is None or not _override(_is_artifact_fence_dataset_row_exact)(
            dataset, selected_dataset_row
        ):
            raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_endpoint_dataset_metadata_changed")


def _assert_artifact_candidate_universe(
    fence: ProviderDirectoryArtifactDatasetFence,
    eligible_ids_by_endpoint: dict[str, list[str]] | None,
) -> None:
    """Require the complete source-bound candidate set to remain exact."""

    if not fence.should_select_validated_candidates or eligible_ids_by_endpoint is None:
        return
    expected_candidate_ids = {
        (dataset.endpoint_id, dataset.dataset_id)
        for dataset in fence.locked_alias_datasets
        if dataset.promote_on_cutover
    }
    actual_candidate_ids = {
        (endpoint_id, dataset_id)
        for endpoint_id, dataset_ids in eligible_ids_by_endpoint.items()
        for dataset_id in dataset_ids
    }
    if actual_candidate_ids != expected_candidate_ids:
        raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_endpoint_dataset_candidate_changed")


def _assert_locked_artifact_endpoint_state(
    dataset: ProviderDirectoryArtifactDataset,
    endpoint_dataset_rows: list[dict[str, Any]],
    *,
    actual_current_ids: list[str] | None = None,
    should_select_validated_candidates: bool,
    eligible_dataset_ids: list[str] | None,
) -> None:
    """Require the locked endpoint to retain its selected candidate set."""
    if actual_current_ids is None:
        actual_current_ids = _override(_current_published_artifact_dataset_ids)(
            endpoint_dataset_rows,
            dataset.endpoint_id,
        )
    expected_incumbent_id = dataset.expected_incumbent_dataset_id if dataset.promote_on_cutover else dataset.dataset_id
    expected_current_ids = [expected_incumbent_id] if expected_incumbent_id else []
    if actual_current_ids != expected_current_ids:
        raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_endpoint_dataset_current_changed")
    if not should_select_validated_candidates:
        return
    actual_validated_ids = (
        sorted(eligible_dataset_ids)
        if eligible_dataset_ids is not None
        else _override(_validated_artifact_dataset_ids)(endpoint_dataset_rows)
    )
    expected_validated_ids = [dataset.dataset_id] if dataset.promote_on_cutover else []
    if actual_validated_ids != expected_validated_ids:
        raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_endpoint_dataset_candidate_changed")

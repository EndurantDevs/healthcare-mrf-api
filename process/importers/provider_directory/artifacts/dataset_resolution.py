# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Artifact dataset row hydration, selection validation, alias expansion, and repair targets."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import replace
from typing import Any

from db.models import ProviderDirectorySource, db
from process import provider_directory_cms_desired_fence as cms_desired_fence
from process import provider_directory_named_edition as named_source_editions
from process.importers.provider_directory.artifact_sql import (
    _artifact_dataset_retained_resources,
    _artifact_dataset_row_identity,
    _artifact_normalized_receipt_resources,
    _artifact_projected_retained_resources,
)
from process.importers.provider_directory.artifacts.dataset_contracts import (
    _artifact_candidate_proof_fields,
    _artifact_completion_state_from_row,
    _artifact_dataset_authority_state_from_row,
    _artifact_dataset_profiles_from_row,
    _artifact_dataset_scoped_state_from_row,
    _artifact_dataset_verification_fields,
    _artifact_reviewed_root_policy,
    _artifact_source_verification_contract,
    _artifact_source_with_subset_contract,
)
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.ingestion import _endpoint_dataset_expected_resources
from process.importers.provider_directory.publication import (
    ENDPOINT_DATASET_PUBLISHED,
    ProviderDirectoryArtifactBuildStale,
    ProviderDirectoryArtifactDataset,
    ProviderDirectoryArtifactDatasetFence,
    _identity_hash,
)
from process.provider_directory_fhir_root_policy import (
    POLICY_VERIFIED_STATUS as PROVIDER_DIRECTORY_ROOT_POLICY_VERIFIED,
)
from process.provider_directory_fhir_root_policy import REVIEWED_ROOT_POLICY_METADATA_KEY
from process.provider_directory_fhir_subset_completion import SERVER_ISSUED_SUBSET_REQUIRED_VERSION
from process.provider_directory_profile_uhc_flex import is_uhc_flex_profile_source
from process.provider_directory_source_coverage import acquisition_coverage_blocked_reason

__all__ = (
    "_artifact_dataset_for_source",
    "_artifact_dataset_profile_violations",
    "_artifact_dataset_row_verification_fields",
    "_artifact_dataset_rows_by_source",
    "_artifact_dataset_selection_from_row",
    "_artifact_dataset_source_ids",
    "_artifact_dataset_state_from_row",
    "_artifact_endpoint_selection_identity",
    "_artifact_payload_relation",
    "_artifact_promotion_alias_from_row",
    "_artifact_retained_resources_from_row",
    "_artifact_selection_snapshot",
    "_artifact_target_dependency_violation",
    "_assert_artifact_dataset_selection_state",
    "_assert_artifact_endpoint_consistency",
    "_assert_provider_directory_artifact_target_dependencies",
    "_collect_artifact_target_dependency_violations",
    "_expand_reviewed_artifact_promotion_aliases",
    "_hydrate_legacy_artifact_dataset_rows",
    "_provider_directory_artifact_dataset_from_row",
    "_provider_directory_artifact_resource_types",
    "_provider_directory_dataset_artifact_targets",
    "_resolve_provider_directory_artifact_datasets",
    "_reviewed_promotion_dataset_by_source_id",
    "_should_select_validated_artifacts",
    "_validate_artifact_finalized_content_proof",
    "_validate_provider_directory_artifact_datasets",
    "_validated_artifact_promotion_source",
    "resolve_provider_directory_artifact_repair_targets",
)


def _override(default: Any) -> Any:
    return monolith_override(default.__name__, default)


def _artifact_dataset_row_verification_fields(
    dataset_row_map: Mapping[str, Any],
    source_record: dict[str, Any],
    publication_metadata: dict[str, Any],
    recorded_expected_resources: tuple[str, ...],
    selection_state: dict[str, Any],
    dataset_id: str,
) -> dict[str, Any]:
    """Build verification fields from one already-validated dataset row."""

    return _override(_artifact_dataset_verification_fields)(
        source_record,
        publication_metadata,
        recorded_expected_resources,
        dataset_id,
        should_repoint_source_alias=(
            selection_state["promote_on_cutover"] or selection_state["reconcile_source_alias_on_cutover"]
        ),
        completion_proof_required_version=selection_state["completion_proof_required_version"],
        completion_proof_cutoff=selection_state["completion_proof_cutoff"],
    )


def _validate_artifact_finalized_content_proof(
    dataset_row_map: Mapping[str, Any],
    publication_metadata: Mapping[str, Any],
    evidence_run_id: str,
    dataset_id: str,
    *,
    source_id: str,
    dataset_scoped_ready: bool = False,
) -> None:
    """Bind an artifact row to the same finalized proof used by replay."""

    if _override(is_uhc_flex_profile_source)(source_id) and dataset_scoped_ready:
        return
    finalized_dataset_by_field = dict(dataset_row_map)
    finalized_dataset_by_field["acquisition_root_run_id"] = evidence_run_id
    try:
        monolith_attr("_validate_finalized_content_proof")(
            finalized_dataset_by_field,
            publication_metadata,
        )
    except RuntimeError as error:
        raise _override(ProviderDirectoryArtifactBuildStale)(
            "provider_directory_artifact_content_proof_invalid:" + dataset_id
        ) from error


def _artifact_retained_resources_from_row(
    dataset_row_map: Mapping[str, Any],
    value_by_name: Mapping[str, str | None],
    dataset_id: str,
    selected_resources: tuple[str, ...],
    publication_metadata: dict[str, Any],
) -> tuple[str, ...]:
    """Validate one selected row and return its exact retained resource set."""

    source_id = value_by_name["source_id"] or ""
    evidence_run_id = value_by_name["evidence_run_id"] or ""
    is_dataset_scoped_ready = dataset_row_map.get("dataset_scoped_ready") is True
    if dataset_row_map.get("normalized_receipt_present") is True:
        retained_resources = _override(_artifact_normalized_receipt_resources)(
            dataset_row_map,
            source_id=source_id,
            endpoint_id=value_by_name["endpoint_id"] or "",
            dataset_id=dataset_id,
            evidence_run_id=evidence_run_id,
            selected_resources=selected_resources,
            publication_metadata=publication_metadata,
        )
    elif "content_proof_valid" in dataset_row_map:
        if dataset_row_map.get("content_proof_valid") is not True:
            raise _override(ProviderDirectoryArtifactBuildStale)(
                "provider_directory_artifact_content_proof_invalid:" + dataset_id
            )
        retained_resources = _override(_artifact_projected_retained_resources)(
            dataset_row_map,
            source_id=source_id,
            endpoint_id=value_by_name["endpoint_id"] or "",
            dataset_id=dataset_id,
            evidence_run_id=evidence_run_id,
            selected_resources=selected_resources,
            publication_metadata=publication_metadata,
            dataset_scoped_ready=is_dataset_scoped_ready,
        )
    else:
        retained_resources = _override(_artifact_dataset_retained_resources)(
            source_id=source_id,
            endpoint_id=value_by_name["endpoint_id"] or "",
            dataset_id=dataset_id,
            evidence_run_id=evidence_run_id,
            selected_resources=selected_resources,
            publication_metadata=publication_metadata,
            dataset_scoped_ready=is_dataset_scoped_ready,
        )
        _override(_validate_artifact_finalized_content_proof)(
            dataset_row_map,
            publication_metadata,
            evidence_run_id,
            dataset_id,
            source_id=source_id,
            dataset_scoped_ready=is_dataset_scoped_ready,
        )
    return retained_resources


def _provider_directory_artifact_dataset_from_row(
    dataset_row: Any,
) -> ProviderDirectoryArtifactDataset | None:
    """Build one immutable artifact selection from a query result."""
    dataset_row_map = monolith_attr("_pagination_checkpoint_row_mapping")(dataset_row)
    identity = _override(_artifact_dataset_row_identity)(dataset_row_map)
    if identity is None:
        return None
    value_by_name, serving_endpoint_id = identity
    dataset_id = value_by_name["dataset_id"] or ""
    selected_resources, expected_resources, recorded_expected_resources = _override(
        _artifact_dataset_profiles_from_row
    )(dataset_row_map, dataset_id)
    selection_state = _override(_artifact_dataset_state_from_row)(
        dataset_row_map,
        dataset_id,
        value_by_name["endpoint_id"] or "",
    )
    source_record = monolith_attr("_json_object")(dataset_row_map.get("source_record_json"))
    if selection_state["promote_on_cutover"] and (
        coverage_issue := _override(acquisition_coverage_blocked_reason)(
            value_by_name["source_id"],
            monolith_attr("_canonical_base")(source_record.get("api_base")),
            monolith_attr("_canonical_base")(source_record.get("canonical_api_base")),
        )
    ):
        raise RuntimeError(f"provider_directory_artifact_coverage_blocked:{dataset_id}:{coverage_issue}")
    publication_metadata = monolith_attr("_json_object")(dataset_row_map.get("publication_metadata_json"))
    retained_resources = _override(_artifact_retained_resources_from_row)(
        dataset_row_map,
        value_by_name,
        dataset_id=dataset_id,
        selected_resources=selected_resources,
        publication_metadata=publication_metadata,
    )
    verification_fields_by_name = _override(_artifact_dataset_row_verification_fields)(
        dataset_row_map,
        source_record,
        publication_metadata,
        recorded_expected_resources,
        selection_state,
        dataset_id,
    )
    return _override(ProviderDirectoryArtifactDataset)(
        source_id=value_by_name["source_id"] or "",
        endpoint_id=value_by_name["endpoint_id"] or "",
        dataset_id=dataset_id,
        evidence_run_id=value_by_name["evidence_run_id"] or "",
        serving_endpoint_id=serving_endpoint_id,
        storage_schema=monolith_attr("_clean_text")(dataset_row_map.get("storage_schema")),
        selected_resources=selected_resources,
        retained_resources=retained_resources,
        expected_resources=expected_resources,
        recorded_expected_resources=recorded_expected_resources,
        **verification_fields_by_name,
        **selection_state,
    )


def _artifact_dataset_state_from_row(
    dataset_row_map: dict[str, Any],
    dataset_id: str,
    endpoint_id: str,
) -> dict[str, Any]:
    """Validate and project artifact lifecycle and completion state."""
    selection_state = _override(_artifact_dataset_selection_from_row)(
        dataset_row_map,
        dataset_id,
        endpoint_id,
    )
    should_promote_on_cutover = selection_state["should_promote_on_cutover"]
    should_reconcile_source_alias = selection_state["should_reconcile_source_alias"]
    dataset_hash, validated_at, publication_metadata = _override(_artifact_candidate_proof_fields)(
        dataset_row_map,
        dataset_id,
        promotion_required=should_promote_on_cutover,
    )
    raw_resource_count = dataset_row_map.get("resource_count")
    return {
        "status": selection_state["status"],
        "is_current": selection_state["is_current"],
        "previous_dataset_id": selection_state["previous_dataset_id"],
        "expected_incumbent_dataset_id": (selection_state["current_dataset_id"] if should_promote_on_cutover else None),
        "promote_on_cutover": should_promote_on_cutover,
        "reconcile_source_alias_on_cutover": (should_reconcile_source_alias),
        "dataset_hash": dataset_hash,
        "resource_count": int(raw_resource_count) if raw_resource_count is not None else None,
        "validated_at": validated_at,
        "published_at": selection_state["published_at"],
        **_override(_artifact_dataset_authority_state_from_row)(
            dataset_row_map,
            publication_metadata,
        ),
        **_override(_artifact_dataset_scoped_state_from_row)(dataset_row_map),
        **_override(_artifact_completion_state_from_row)(dataset_row_map),
    }


def _artifact_dataset_selection_from_row(
    dataset_row_map: dict[str, Any],
    dataset_id: str,
    endpoint_id: str,
) -> dict[str, Any]:
    status = monolith_attr("_clean_text")(dataset_row_map.get("status")) or monolith_override(
        "ENDPOINT_DATASET_PUBLISHED", ENDPOINT_DATASET_PUBLISHED
    )
    is_current = dataset_row_map.get("is_current")
    if not isinstance(is_current, bool):
        is_current = status == monolith_override("ENDPOINT_DATASET_PUBLISHED", ENDPOINT_DATASET_PUBLISHED)
    should_promote_on_cutover = bool(dataset_row_map.get("promote_on_cutover"))
    should_reconcile_source_alias = bool(dataset_row_map.get("reconcile_source_alias_on_cutover"))
    raw_current_count = dataset_row_map.get("current_dataset_count")
    current_dataset_count = int(raw_current_count) if raw_current_count is not None else (1 if is_current else 0)
    current_dataset_id = monolith_attr("_clean_text")(dataset_row_map.get("current_dataset_id"))
    if current_dataset_id is None and is_current:
        current_dataset_id = dataset_id
    raw_validated_count = dataset_row_map.get("validated_candidate_count")
    validated_candidate_count = (
        int(raw_validated_count) if raw_validated_count is not None else (1 if should_promote_on_cutover else 0)
    )
    previous_dataset_id = monolith_attr("_clean_text")(dataset_row_map.get("previous_dataset_id"))
    selection_state_map = {
        "status": status,
        "is_current": is_current,
        "should_promote_on_cutover": should_promote_on_cutover,
        "should_reconcile_source_alias": should_reconcile_source_alias,
        "current_dataset_count": current_dataset_count,
        "current_dataset_id": current_dataset_id,
        "validated_candidate_count": validated_candidate_count,
        "previous_dataset_id": previous_dataset_id,
        "published_at": (
            str(dataset_row_map["published_at"])
            if dataset_row_map.get("source_id") == "cms-npd"
            and status == monolith_override("ENDPOINT_DATASET_PUBLISHED", ENDPOINT_DATASET_PUBLISHED)
            and is_current is False
            and dataset_row_map.get("published_at") is not None
            and dataset_row_map.get("superseded_at") is None
            else None
        ),
    }
    _override(_assert_artifact_dataset_selection_state)(
        selection_state_map,
        dataset_id,
        endpoint_id,
    )
    return selection_state_map


def _assert_artifact_dataset_selection_state(
    selection_state: dict[str, Any],
    dataset_id: str,
    endpoint_id: str,
) -> None:
    monolith_override("cms_desired_fence", cms_desired_fence).require_dataset_selection_state(
        monolith_module(), selection_state, dataset_id, endpoint_id
    )


def _validate_provider_directory_artifact_datasets(
    dataset_rows: list[Any],
    requested_source_ids: list[str],
    *,
    should_select_validated_candidates: bool = False,
) -> ProviderDirectoryArtifactDatasetFence:
    """Turn a current-dataset query result into one exact alias fence."""
    rows_by_source_id = _override(_artifact_dataset_rows_by_source)(dataset_rows)
    selected_source_ids = _override(_artifact_dataset_source_ids)(
        rows_by_source_id,
        requested_source_ids,
    )
    selected_datasets = [
        _override(_artifact_dataset_for_source)(source_id, rows_by_source_id[source_id])
        for source_id in selected_source_ids
    ]
    _override(_assert_artifact_endpoint_consistency)(selected_datasets)
    return _override(ProviderDirectoryArtifactDatasetFence)(
        tuple(selected_datasets),
        should_select_validated_candidates=(should_select_validated_candidates),
    )


def _artifact_dataset_rows_by_source(
    dataset_rows: list[Any],
) -> dict[str, list[Any]]:
    rows_by_source_id: dict[str, list[Any]] = {}
    for dataset_row in dataset_rows:
        source_id = monolith_attr("_clean_text")(
            monolith_attr("_pagination_checkpoint_row_mapping")(dataset_row).get("source_id")
        )
        if source_id:
            rows_by_source_id.setdefault(source_id, []).append(dataset_row)
    return rows_by_source_id


def _artifact_dataset_source_ids(
    rows_by_source_id: dict[str, list[Any]],
    requested_source_ids: list[str],
) -> list[str]:
    missing_requested_aliases = [source_id for source_id in requested_source_ids if source_id not in rows_by_source_id]
    if missing_requested_aliases:
        raise RuntimeError("provider_directory_artifact_source_alias_missing:" + ",".join(missing_requested_aliases))
    selected_source_ids = list(requested_source_ids) if requested_source_ids else sorted(rows_by_source_id)
    if not selected_source_ids:
        raise RuntimeError("provider_directory_artifact_source_aliases_empty")
    return selected_source_ids


def _artifact_dataset_for_source(
    source_id: str,
    dataset_rows: list[Any],
) -> ProviderDirectoryArtifactDataset:
    """Build a promotion candidate only after full proof validation."""

    candidates = [
        dataset
        for dataset_row in dataset_rows
        if (dataset := _override(_provider_directory_artifact_dataset_from_row)(dataset_row)) is not None
    ]
    if not candidates:
        raise RuntimeError(f"provider_directory_artifact_current_dataset_missing:{source_id}")
    if len({candidate.dataset_id for candidate in candidates}) != 1 or len(candidates) != 1:
        raise RuntimeError(f"provider_directory_artifact_current_dataset_ambiguous:{source_id}")
    return candidates[0]


def _assert_artifact_endpoint_consistency(
    selected_datasets: list[ProviderDirectoryArtifactDataset],
) -> None:
    """Require every alias of an endpoint to carry one exact selection."""
    identity_by_endpoint_id: dict[str, tuple[Any, ...]] = {}
    for dataset in selected_datasets:
        selection_identity = _override(_artifact_endpoint_selection_identity)(dataset)
        incumbent_identity = identity_by_endpoint_id.setdefault(
            dataset.endpoint_id,
            selection_identity,
        )
        if incumbent_identity == selection_identity:
            continue
        if incumbent_identity[0] != dataset.dataset_id:
            raise RuntimeError("provider_directory_artifact_endpoint_dataset_ambiguous:" + dataset.endpoint_id)
        raise RuntimeError("provider_directory_artifact_endpoint_metadata_ambiguous:" + dataset.endpoint_id)


def _artifact_endpoint_selection_identity(
    dataset: ProviderDirectoryArtifactDataset,
) -> tuple[Any, ...]:
    return (
        dataset.dataset_id,
        dataset.selected_resources,
        dataset.artifact_resources,
        dataset.expected_resources,
        dataset.recorded_expected_resources,
        dataset.status,
        dataset.is_current,
        dataset.previous_dataset_id,
        dataset.expected_incumbent_dataset_id,
        dataset.promote_on_cutover,
        dataset.reconcile_source_alias_on_cutover,
        dataset.dataset_hash,
        dataset.resource_count,
        dataset.validated_at,
        dataset.publication_metadata_hash,
        dataset.completion_proof_required_version,
        dataset.completion_proof_sha256,
        dataset.completion_proof_cutoff,
        dataset.source_verification_contract_hash,
        dataset.dataset_scoped_ready,
        dataset.dataset_scoped_variant,
        dataset.dataset_scoped_cohort_complete,
        dataset.dataset_scoped_retry_exhausted_count,
        dataset.semantic_projection_as_of,
        dataset.source_authority_id,
        dataset.admission_id,
        dataset.operation_key,
        dataset.published_at,
        dataset.storage_schema,
    )


async def _hydrate_legacy_artifact_dataset_rows(
    dataset_rows: list[Any],
) -> list[dict[str, Any]]:
    """Normalize selected rows already validated by the bounded SQL projection."""

    return [dict(monolith_attr("_pagination_checkpoint_row_mapping")(dataset_row)) for dataset_row in dataset_rows]


def _artifact_payload_relation(schema: str, model: Any, datasets=()) -> str:
    """Overlay exact selected editions without consulting the later current pointer."""
    return monolith_override("named_source_editions", named_source_editions).artifact_payload_relation(
        monolith_module(), schema, model, datasets
    )


def _artifact_selection_snapshot(source_ids=None):
    """Resolve named pointers and selected headers in the caller's one snapshot."""
    return monolith_override("named_source_editions", named_source_editions).artifact_selection_snapshot(
        monolith_module(), source_ids
    )


async def _resolve_provider_directory_artifact_datasets(
    source_ids: list[str] | tuple[str, ...] | None,
    *,
    should_select_validated_candidates: bool = False,
    allow_published_replacement: bool = False,
) -> ProviderDirectoryArtifactDatasetFence:
    return await monolith_override("named_source_editions", named_source_editions).resolve_artifact_datasets(
        monolith_module(),
        source_ids,
        should_select_validated_candidates=should_select_validated_candidates,
        allow_published_replacement=allow_published_replacement,
    )


def _reviewed_promotion_dataset_by_source_id(
    fence: ProviderDirectoryArtifactDatasetFence,
) -> dict[str, ProviderDirectoryArtifactDataset]:
    dataset_by_source_id: dict[str, ProviderDirectoryArtifactDataset] = {}
    for dataset in fence.source_alias_cutover_datasets:
        expected_verified_status = (
            monolith_override("PROVIDER_DIRECTORY_ROOT_POLICY_VERIFIED", PROVIDER_DIRECTORY_ROOT_POLICY_VERIFIED)
            if dataset.reviewed_root_policy is not None
            else (
                monolith_attr("PROVIDER_DIRECTORY_SUBSET_TWIN_ROOT_VERIFIED")
                if dataset.completion_proof_required_version
                == monolith_override("SERVER_ISSUED_SUBSET_REQUIRED_VERSION", SERVER_ISSUED_SUBSET_REQUIRED_VERSION)
                else monolith_attr("PROVIDER_DIRECTORY_TWIN_ROOT_VERIFIED")
            )
        )
        if not (
            dataset.verification_source_status == expected_verified_status
            and dataset.verification_campaign_id
            and dataset.verification_source_scope_hash
            and dataset.verification_source_ids
            and (
                (
                    dataset.completion_proof_required_version
                    == monolith_override("SERVER_ISSUED_SUBSET_REQUIRED_VERSION", SERVER_ISSUED_SUBSET_REQUIRED_VERSION)
                    and dataset.completion_proof_sha256 is not None
                )
                or (dataset.completion_proof_required_version is None and dataset.completion_proof_sha256 is None)
            )
        ):
            continue
        for source_id in dataset.verification_source_ids:
            incumbent = dataset_by_source_id.setdefault(source_id, dataset)
            if incumbent.dataset_id != dataset.dataset_id:
                raise RuntimeError("provider_directory_artifact_promotion_source_ambiguous:" + source_id)
    return dataset_by_source_id


def _validated_artifact_promotion_source(
    dataset: ProviderDirectoryArtifactDataset,
    source_row: Any,
) -> tuple[str, str, dict[str, Any]]:
    source_row_map = monolith_attr("_pagination_checkpoint_row_mapping")(source_row)
    source_id = monolith_attr("_clean_text")(source_row_map.get("source_id"))
    serving_endpoint_id = monolith_attr("_clean_text")(source_row_map.get("endpoint_id"))
    source_record = monolith_attr("_json_object")(source_row_map.get("source_record_json"))
    source_metadata = monolith_attr("_source_metadata")(source_record)
    source_root_policy = _override(_artifact_reviewed_root_policy)(
        source_record,
        (
            {
                monolith_override(
                    "REVIEWED_ROOT_POLICY_METADATA_KEY", REVIEWED_ROOT_POLICY_METADATA_KEY
                ): dataset.reviewed_root_policy.document()
            }
            if dataset.reviewed_root_policy is not None
            else {}
        ),
        dataset.dataset_id,
    )
    scope_source = _override(_artifact_source_with_subset_contract)(
        source_record,
        dataset.completion_proof_cutoff,
    )
    if (
        not source_id
        or not serving_endpoint_id
        or monolith_attr("_clean_text")(source_metadata.get("provider_directory_candidate_status"))
        != dataset.verification_source_status
        or monolith_attr("_clean_text")(
            source_metadata.get(monolith_attr("PROVIDER_DIRECTORY_VERIFICATION_CAMPAIGN_METADATA_KEY"))
        )
        != dataset.verification_campaign_id
        or monolith_attr("_clean_text")(
            source_metadata.get(monolith_attr("PROVIDER_DIRECTORY_CONFIGURED_ENDPOINT_METADATA_KEY"))
        )
        != dataset.endpoint_id
        or _override(_endpoint_dataset_expected_resources)([scope_source]) != dataset.recorded_expected_resources
        or source_root_policy != dataset.reviewed_root_policy
    ):
        raise RuntimeError("provider_directory_artifact_promotion_source_contract_invalid:" + (source_id or "missing"))
    return source_id, serving_endpoint_id, scope_source


def _artifact_promotion_alias_from_row(
    dataset: ProviderDirectoryArtifactDataset,
    source_row: Any,
) -> ProviderDirectoryArtifactDataset:
    """Bind one locked source alias to its reviewed promotion contract."""

    source_id, serving_endpoint_id, scope_source = _override(_validated_artifact_promotion_source)(dataset, source_row)
    source_contract = _override(_artifact_source_verification_contract)(
        scope_source,
        verification_campaign_id=dataset.verification_campaign_id,
        verification_source_scope_hash=dataset.verification_source_scope_hash,
        source_ids=dataset.verification_source_ids,
        completion_proof_cutoff=dataset.completion_proof_cutoff,
    )
    if source_contract[-1][1] != dataset.verification_source_scope_hash:
        raise RuntimeError("provider_directory_artifact_promotion_source_scope_changed:" + source_id)
    return _override(replace)(
        dataset,
        source_id=source_id,
        serving_endpoint_id=serving_endpoint_id,
        source_verification_contract=source_contract,
        source_verification_contract_hash=_override(_identity_hash)(source_contract),
    )


async def _expand_reviewed_artifact_promotion_aliases(
    fence: ProviderDirectoryArtifactDatasetFence,
) -> ProviderDirectoryArtifactDatasetFence:
    dataset_by_source_id = _override(_reviewed_promotion_dataset_by_source_id)(fence)
    if not dataset_by_source_id:
        return fence
    source_ref = monolith_attr("_qt")(monolith_attr("_schema")(), _override(ProviderDirectorySource).__tablename__)
    source_rows = await monolith_override("db", db).all(
        f"""
        SELECT source_id, endpoint_id, to_jsonb(source) AS source_record_json
          FROM {source_ref} AS source
         WHERE source_id = ANY(CAST(:source_ids AS varchar[]))
         ORDER BY source_id;
        """,
        source_ids=sorted(dataset_by_source_id),
    )
    promotion_aliases = tuple(
        _override(_artifact_promotion_alias_from_row)(
            dataset_by_source_id[source_id],
            source_row,
        )
        for source_row in source_rows
        if (
            source_id := monolith_attr("_clean_text")(
                monolith_attr("_pagination_checkpoint_row_mapping")(source_row).get("source_id")
            )
        )
        and source_id in dataset_by_source_id
    )
    if {alias.source_id for alias in promotion_aliases} != set(dataset_by_source_id):
        raise RuntimeError("provider_directory_artifact_promotion_source_alias_missing")
    return _override(replace)(fence, promotion_aliases=promotion_aliases)


def _should_select_validated_artifacts(
    publish_artifacts_targets: set[str] | None,
) -> bool:
    """Select validated data only for a complete non-Profile serving bundle.

    Profile publication uses its separately attested global selection and
    capacity contract. Corroboration is an optional consumer of the serving
    bundle, so neither target may prevent the bundle from making a reviewed
    dataset current.
    """
    if publish_artifacts_targets is None:
        return True
    required_targets = set(monolith_attr("PROVIDER_DIRECTORY_PUBLISH_ARTIFACT_TARGETS")) - {
        "corroboration",
        "profile",
    }
    return required_targets.issubset(publish_artifacts_targets)


def _provider_directory_dataset_artifact_targets(
    publish_artifacts_targets: set[str] | None,
    *,
    publish_corroboration: bool,
) -> tuple[str, ...]:
    targets = [
        target
        for target in monolith_attr("PROVIDER_DIRECTORY_PUBLISH_ARTIFACT_TARGETS")
        if monolith_attr("is_provider_directory_publish_target_enabled")(publish_artifacts_targets, target)
        and (target != "corroboration" or publish_corroboration)
    ]
    return tuple(targets)


def _assert_provider_directory_artifact_target_dependencies(
    fence: ProviderDirectoryArtifactDatasetFence,
    *,
    publish_artifacts_targets: set[str] | None,
    publish_corroboration: bool,
) -> None:
    """Reject a target before scoped rows could omit its required evidence."""
    enabled_targets = _override(_provider_directory_dataset_artifact_targets)(
        publish_artifacts_targets,
        publish_corroboration=publish_corroboration,
    )
    for target in enabled_targets:
        missing_prerequisites = [
            prerequisite_target
            for prerequisite_target in monolith_attr("PROVIDER_DIRECTORY_ARTIFACT_TARGET_PREREQUISITES").get(target, ())
            if prerequisite_target not in enabled_targets
        ]
        if missing_prerequisites:
            raise RuntimeError(
                f"provider_directory_artifact_{target}_prerequisites_missing:" + ",".join(missing_prerequisites)
            )
    violations = _override(_artifact_dataset_profile_violations)(fence)
    violations.extend(_override(_collect_artifact_target_dependency_violations)(fence, enabled_targets))
    if violations:
        raise RuntimeError("provider_directory_artifact_target_dependencies_missing:" + ";".join(violations))


def resolve_provider_directory_artifact_repair_targets(
    fence: ProviderDirectoryArtifactDatasetFence,
    resource_types: tuple[str, ...] | frozenset[str],
    *,
    configured_targets: set[str] | None = None,
    publish_corroboration: bool = True,
) -> tuple[str, ...]:
    """Close the existing target dependencies without widening the repair selector."""
    selected_resources = frozenset(resource_types)
    if not selected_resources <= set(monolith_attr("RESOURCE_MODELS_BY_TYPE")):
        raise ValueError("provider_directory_artifact_repair_resources_invalid")
    if configured_targets is not None and not configured_targets <= set(
        monolith_attr("PROVIDER_DIRECTORY_PUBLISH_ARTIFACT_TARGETS")
    ):
        raise ValueError("provider_directory_artifact_repair_targets_invalid")
    allowed_targets = set(
        _override(_provider_directory_dataset_artifact_targets)(
            configured_targets,
            publish_corroboration=publish_corroboration,
        )
    )
    repair_targets = {
        artifact_target
        for artifact_target in allowed_targets
        if selected_resources.intersection(
            monolith_attr("PROVIDER_DIRECTORY_ARTIFACT_TARGET_RESOURCE_TYPES")[artifact_target]
        )
    }
    pending_targets = list(repair_targets)
    while pending_targets:
        for prerequisite in monolith_attr("PROVIDER_DIRECTORY_ARTIFACT_TARGET_PREREQUISITES").get(
            pending_targets.pop(), ()
        ):
            if prerequisite not in allowed_targets:
                raise RuntimeError("provider_directory_artifact_repair_prerequisite_disabled:" + prerequisite)
            if prerequisite not in repair_targets:
                repair_targets.add(prerequisite)
                pending_targets.append(prerequisite)
    ordered_targets = tuple(
        artifact_target
        for artifact_target in monolith_attr("PROVIDER_DIRECTORY_PUBLISH_ARTIFACT_TARGETS")
        if artifact_target in repair_targets
    )
    _override(_assert_provider_directory_artifact_target_dependencies)(
        fence,
        publish_artifacts_targets=set(ordered_targets),
        publish_corroboration=publish_corroboration,
    )
    return ordered_targets


def _artifact_dataset_profile_violations(
    fence: ProviderDirectoryArtifactDatasetFence,
) -> list[str]:
    """Return current datasets that cover less than their source profile."""
    violations: list[str] = []
    for dataset in fence.datasets:
        if dataset.selected_resources != dataset.expected_resources:
            violations.append(
                ":".join(
                    (
                        "dataset_profile",
                        dataset.source_id,
                        dataset.endpoint_id,
                        dataset.dataset_id,
                        ",".join(dataset.selected_resources),
                        ",".join(dataset.expected_resources),
                    )
                )
            )
        if (
            dataset.recorded_expected_resources is not None
            and dataset.recorded_expected_resources != dataset.expected_resources
        ):
            violations.append(
                ":".join(
                    (
                        "dataset_recorded_profile",
                        dataset.source_id,
                        dataset.endpoint_id,
                        dataset.dataset_id,
                        ",".join(dataset.recorded_expected_resources),
                        ",".join(dataset.expected_resources),
                    )
                )
            )
    return violations


def _provider_directory_artifact_resource_types(
    publish_artifacts_targets: set[str] | None,
    *,
    publish_corroboration: bool,
) -> frozenset[str]:
    """Return the immutable resource types read by enabled artifact targets."""
    enabled_targets = _override(_provider_directory_dataset_artifact_targets)(
        publish_artifacts_targets,
        publish_corroboration=publish_corroboration,
    )
    return frozenset().union(
        *(monolith_attr("PROVIDER_DIRECTORY_ARTIFACT_TARGET_RESOURCE_TYPES")[target] for target in enabled_targets)
    )


def _collect_artifact_target_dependency_violations(
    fence: ProviderDirectoryArtifactDatasetFence,
    enabled_targets: tuple[str, ...],
) -> list[str]:
    """Return source-specific artifact paths missing a complete alternative."""
    violations: list[str] = []
    sorted_datasets = sorted(
        fence.datasets,
        key=lambda dataset: (
            dataset.source_id,
            dataset.endpoint_id,
            dataset.dataset_id,
        ),
    )
    for artifact_target in enabled_targets:
        for dataset in sorted_datasets:
            violation = _override(_artifact_target_dependency_violation)(
                artifact_target,
                dataset,
            )
            if violation:
                violations.append(violation)
    return violations


def _artifact_target_dependency_violation(
    artifact_target: str,
    dataset: ProviderDirectoryArtifactDataset,
) -> str | None:
    """Return one missing dependency; roots decide applicability, the overlay may use sealed-proof linked families."""
    alternatives = monolith_attr("PROVIDER_DIRECTORY_ARTIFACT_TARGET_RESOURCE_ALTERNATIVES")[artifact_target]
    resources = set(dataset.selected_resources)
    covered = set(dataset.artifact_resources) if artifact_target == "address_overlay" else resources
    if artifact_target == "corroboration" and "InsurancePlan" not in resources:
        return None
    if not resources.intersection(set().union(*alternatives)):
        return None
    if any(alternative.issubset(covered) for alternative in alternatives):
        return None
    return ":".join(
        (
            artifact_target,
            dataset.source_id,
            dataset.endpoint_id,
            dataset.dataset_id,
            "|".join(",".join(sorted(alternative)) for alternative in alternatives),
        )
    )

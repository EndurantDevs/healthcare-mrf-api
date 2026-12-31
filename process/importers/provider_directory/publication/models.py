# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Typed artifact publication, cutover fence, and profile serving state models."""

from __future__ import annotations

import asyncio
import datetime
import hashlib
import json
from collections.abc import Awaitable, Callable, Iterable, Mapping
from dataclasses import dataclass, field
from typing import Any, NamedTuple, cast

from process import provider_directory_owned_wal_transaction as profile_owned_wal
from process import provider_directory_profile as profile_artifact
from process import provider_directory_profile_capacity as profile_capacity
from process import provider_directory_profile_capacity_runtime as profile_capacity_runtime
from process import provider_directory_profile_initial_contract as profile_initial_contract
from process.importers.provider_directory.compat import monolith_override
from process.provider_directory_fhir_root_policy import ReviewedRootPolicy
from process.provider_directory_profile_capacity_attestation import VerifiedDatabaseCapacityLease
from process.provider_directory_validated_publication_contract import ValidatedPublicationCandidate

__all__ = (
    "ENDPOINT_DATASET_PUBLISHED",
    "ProviderDirectoryArtifactBuildFence",
    "ProviderDirectoryArtifactBuildStale",
    "ProviderDirectoryArtifactCutoverConflict",
    "ProviderDirectoryArtifactDataset",
    "ProviderDirectoryArtifactDatasetFence",
    "ProviderDirectoryArtifactPromotionIdentity",
    "ProviderDirectoryArtifactPublishRequest",
    "ProviderDirectoryPreparedArtifactStage",
    "ProviderDirectoryPreparedProfileDelta",
    "_ArtifactBaselineProofFragments",
    "_ArtifactBaselineProofOptions",
    "_ArtifactContentProofIdentity",
    "_ArtifactDatasetProjectionOptions",
    "_ArtifactPromotionEvidence",
    "_ArtifactResourceMaterializationContext",
    "_ArtifactResourceMaterializationState",
    "_ArtifactScopeConsumptionOwner",
    "_ArtifactScopeMaterializationPlan",
    "_ArtifactScopeRecoveryCoordinate",
    "_PUBLISH_SCOPE_UNSET",
    "_ProfileAdmissionGeometry",
    "_ProfileAdmissionWorkload",
    "_ProfileAdoptionCandidate",
    "_ProfileAdoptionTargets",
    "_ProfileCapacityPreflightServing",
    "_ProfileCapacityReceiptContext",
    "_ProfileCompactStageContext",
    "_ProfileCompactStageRefs",
    "_ProfileCutoverObservation",
    "_ProfileCutoverRefs",
    "_ProfileMetadataCutoverInput",
    "_ProfileTargetCutoverInput",
    "_ProfileTargetCutoverProjection",
    "_ProviderDirectoryArtifactScopeBatchProjection",
    "_ProviderDirectoryArtifactScopeExactProjection",
    "_ProviderDirectoryArtifactScopeTableProjection",
    "_ProviderDirectoryProfileBatchExecution",
    "_ProviderDirectoryProfileBatchPlan",
    "_ProviderDirectoryProfileBatchPlanOptions",
    "_ProviderDirectoryProfileBuild",
    "_ProviderDirectoryProfileBuildCheckpointState",
    "_ProviderDirectoryProfileBuildCoordinates",
    "_ProviderDirectoryProfileCapacityAdmission",
    "_ProviderDirectoryProfileCapacityLayout",
    "_ProviderDirectoryProfileCompactBatch",
    "_ProviderDirectoryProfileCutoverCapacityForecast",
    "_ProviderDirectoryProfileDatabaseCapacityIdentity",
    "_ProviderDirectoryProfileDesiredIdentity",
    "_ProviderDirectoryProfileEvidenceBatch",
    "_ProviderDirectoryProfileEvidenceProjection",
    "_ProviderDirectoryProfileIdentityInputs",
    "_ProviderDirectoryProfileMaterializationIdentity",
    "_ProviderDirectoryProfileRelationStorageLayout",
    "_ProviderDirectoryProfileServingState",
    "_ProviderDirectoryProfileSourceContext",
    "_ProviderDirectoryProfileWalTracker",
    "_PublishedSourceReplacementFence",
    "_identity_hash",
    "_json_default",
    "_stable_identity_json",
)

ENDPOINT_DATASET_PUBLISHED = "published"
_PUBLISH_SCOPE_UNSET = object()


def _json_default(value: Any) -> Any:
    if isinstance(value, (datetime.date, datetime.datetime)):
        return value.isoformat()
    return str(value)


def _stable_identity_json(value: Any) -> str:
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        default=monolith_override("_json_default", _json_default),
    )


def _identity_hash(value: Any) -> str:
    stable_identity_json = monolith_override("_stable_identity_json", _stable_identity_json)
    return hashlib.sha256(stable_identity_json(value).encode("utf-8")).hexdigest()


class ProviderDirectoryArtifactCutoverConflict(RuntimeError):
    """Raised when a Provider Directory artifact cutover cannot acquire its lock."""


class ProviderDirectoryArtifactBuildStale(RuntimeError):
    """Raised when the live artifact changed after a stage copied from it."""


@dataclass(frozen=True)
class ProviderDirectoryArtifactBuildFence:
    """Qualified target and logical publication from which a stage was built."""

    target_name: tuple[str, str] | None = None
    target_publication: tuple = (False, None)
    alias_generation: int | None = None
    dependency_relation: str | None = None
    dependency_publication: tuple | None = None
    rollback_relation: str | None = None


@dataclass(frozen=True)
class ProviderDirectoryPreparedArtifactStage:
    """One logged stage ready for an atomic serving-relation cutover."""

    schema: str
    stage_table: str
    target_relation: str
    rename_stage_indexes: Callable[[str, str], Awaitable[None]]
    build_fence: ProviderDirectoryArtifactBuildFence | None = None
    retain_on_failed_bundle: bool = False
    resume_checkpoint: tuple[str, str] | None = None
    profile_initial_build: Any = None
    partition_swap_plan: Any = None
    retired_overlay_relation: str | None = None


@dataclass(frozen=True)
class ProviderDirectoryPreparedProfileDelta:
    """One bounded, replay-safe in-place global Profile generation delta."""

    schema: str
    build_id: str
    resume_lineage_hash: str
    owner_run_id: str | None
    evidence_stage: str
    profile_stage: str
    affected_npi_stage: str
    targets: dict[str, dict[str, str]]
    from_generation_id: str
    generation_id: str
    operation: str
    selection_proof_id: str
    control_generation: int
    authority_revision: int
    profile_schema_version: int
    profile_strategy_version: str
    executable_plan_hash: str
    from_source_vector_hash: str
    to_source_vector_hash: str
    to_source_vector: tuple[tuple[str, str], ...]
    from_source_context_vector_hash: str
    to_source_context_vector_hash: str
    to_source_context_vector: tuple[tuple[str, str], ...]
    refresh_source_ids: tuple[str, ...]
    removed_source_ids: tuple[str, ...]
    expected_evidence_rows: int
    expected_profile_rows: int
    profile_as_of: str
    from_capacity_geometry_status: str
    from_capacity_geometry_hash: str | None
    from_capacity_geometry_json: str | None
    capacity_geometry_status: str
    capacity_geometry_hash: str
    capacity_geometry_json: str
    retain_on_failed_bundle: bool = True
    resume_checkpoint: tuple[str, str] | None = None
    from_profile_as_of: str | None = None


@dataclass
class ProviderDirectoryArtifactPromotionIdentity:
    """Attempt-local revisions observed before swaps and before COMMIT acknowledgement."""

    stage: ProviderDirectoryPreparedArtifactStage
    publication_before: tuple[Any, ...] | None = None
    publication_revision: tuple[str, str] | None = None


@dataclass(frozen=True)
class _ProfileCutoverRefs:
    evidence_target: str
    profile_target: str
    evidence_stage: str
    profile_stage: str
    affected_npi: str
    changed_source_ids: list[str]


@dataclass(frozen=True)
class _ProfileTargetCutoverInput:
    target_layout: _ProviderDirectoryProfileRelationStorageLayout
    stage_layout: _ProviderDirectoryProfileRelationStorageLayout
    inserted_toast_chunks: int
    deleted_toast_chunks: int
    delta_input: profile_capacity.ProviderDirectoryProfileTargetDeltaInput


@dataclass(frozen=True)
class _ProfileMetadataCutoverInput:
    projection: profile_capacity.ProviderDirectoryProfileMetadataProjection
    layouts_by_name: dict[
        str,
        _ProviderDirectoryProfileRelationStorageLayout,
    ]
    deleted_toast_chunks_by_name: dict[str, int]
    payload_bytes_by_name: dict[str, int]


@dataclass(frozen=True)
class _ProfileCutoverObservation:
    wal_start_lsn: str
    wal_bytes: int
    evidence_target_bytes: int
    profile_target_bytes: int


@dataclass(frozen=True, slots=True)
class _ProfileTargetCutoverProjection:
    """Retain target inputs and their projected cutover capacity."""

    projection: profile_capacity.ProviderDirectoryProfileDeltaProjection
    evidence_input: _ProfileTargetCutoverInput
    profile_input: _ProfileTargetCutoverInput


@dataclass(frozen=True)
class ProviderDirectoryArtifactDataset:
    source_id: str
    endpoint_id: str
    dataset_id: str
    evidence_run_id: str
    serving_endpoint_id: str | None = None
    selected_resources: tuple[str, ...] = ()
    retained_resources: tuple[str, ...] = ()
    expected_resources: tuple[str, ...] = ()
    recorded_expected_resources: tuple[str, ...] | None = None
    status: str = ENDPOINT_DATASET_PUBLISHED
    is_current: bool = True
    previous_dataset_id: str | None = None
    expected_incumbent_dataset_id: str | None = None
    promote_on_cutover: bool = False
    reconcile_source_alias_on_cutover: bool = False
    dataset_hash: str | None = None
    resource_count: int | None = None
    validated_at: str | None = None
    publication_metadata_hash: str | None = None
    content_proof_admission_sha256: str | None = None
    normalized_receipt_present: bool = False
    generic_admission_sealed: bool = False
    artifact_selection_receipt_present: bool = False
    completion_proof_required_version: int | None = None
    completion_proof_sha256: str | None = None
    completion_proof_cutoff: str | None = None
    verification_source_status: str | None = None
    verification_campaign_id: str | None = None
    verification_source_scope_hash: str | None = None
    verification_source_ids: tuple[str, ...] = ()
    reviewed_root_policy: ReviewedRootPolicy | None = None
    source_verification_contract: tuple[Any, ...] = ()
    source_verification_contract_hash: str | None = None
    dataset_scoped_ready: bool = False
    dataset_scoped_variant: str | None = None
    dataset_scoped_cohort_complete: bool | None = None
    dataset_scoped_retry_exhausted_count: int | None = None
    semantic_projection_as_of: str | None = None
    source_authority_id: str | None = None
    admission_id: str | None = None
    operation_key: str | None = None
    published_at: str | None = None

    storage_schema: str | None = None

    @property
    def artifact_resources(self) -> tuple[str, ...]:
        """Return every proven family available to serving artifacts."""

        return self.retained_resources or self.selected_resources


@dataclass(frozen=True)
class _ProviderDirectoryArtifactScopeBatchProjection:
    """One ordered source or immutable-dataset projection coordinate."""

    batch_number: int
    source_id: str
    dataset_id: str | None
    evidence_run_id: str | None
    resource_type: str
    after_resource_id: str | None
    last_resource_id: str | None
    projected_rows: int
    projected_logical_bytes: int
    storage_schema: str | None = None

    def canonical_payload(self) -> dict[str, Any]:
        """Return this batch coordinate in deterministic hash form."""
        return {
            "batch_number": self.batch_number,
            "source_id": self.source_id,
            "dataset_id": self.dataset_id,
            "evidence_run_id": self.evidence_run_id,
            "resource_type": self.resource_type,
            "after_resource_id": self.after_resource_id,
            "last_resource_id": self.last_resource_id,
            "projected_rows": self.projected_rows,
            "projected_logical_bytes": self.projected_logical_bytes,
            **({"storage_schema": self.storage_schema} if self.storage_schema is not None else {}),
        }


@dataclass(frozen=True)
class _ProviderDirectoryArtifactScopeTableProjection:
    """Exact projected rows and logical tuple bytes for one scope table."""

    table_name: str
    resource_type: str
    projected_rows: int
    projected_logical_bytes: int
    batches: tuple[_ProviderDirectoryArtifactScopeBatchProjection, ...] = ()

    def canonical_payload(self) -> dict[str, Any]:
        """Return this table projection in deterministic hash form."""
        return {
            "table_name": self.table_name,
            "resource_type": self.resource_type,
            "projected_rows": self.projected_rows,
            "projected_logical_bytes": self.projected_logical_bytes,
            "batches": [batch.canonical_payload() for batch in self.batches],
        }


@dataclass(frozen=True)
class _ProviderDirectoryArtifactScopeExactProjection:
    """Canonical exact projection for every materialized artifact table."""

    tables: tuple[_ProviderDirectoryArtifactScopeTableProjection, ...]

    @property
    def projected_rows(self) -> int:
        """Return total source and resource rows across all scope tables."""
        return sum(table.projected_rows for table in self.tables)

    @property
    def projected_logical_bytes(self) -> int:
        """Return total projected tuple bytes across all scope tables."""
        return sum(table.projected_logical_bytes for table in self.tables)

    def canonical_payload(self) -> dict[str, Any]:
        """Return the ordered exact projection payload used for hashing."""
        return {
            "projection_schema": ("provider-directory-artifact-scope-exact-v2"),
            "projected_rows": self.projected_rows,
            "projected_logical_bytes": self.projected_logical_bytes,
            "tables": [table.canonical_payload() for table in self.tables],
        }

    @property
    def projection_hash(self) -> str:
        """Return the deterministic identity of the exact projection."""
        return monolith_override("_identity_hash", _identity_hash)(self.canonical_payload())


@dataclass(frozen=True)
class ProviderDirectoryArtifactDatasetFence:
    datasets: tuple[ProviderDirectoryArtifactDataset, ...]
    should_select_validated_candidates: bool = False
    promotion_aliases: tuple[ProviderDirectoryArtifactDataset, ...] = ()
    validated_publication_candidate: ValidatedPublicationCandidate | None = None

    @property
    def dataset_id_by_endpoint_id(self) -> dict[str, str]:
        """Return the immutable dataset selected for each endpoint."""
        return {dataset.endpoint_id: dataset.dataset_id for dataset in self.datasets}

    @property
    def incumbent_dataset_ids(
        self,
    ) -> dict[str, str | None]:
        """Return the current pointer expected before each cutover."""
        return {
            dataset.endpoint_id: (
                dataset.expected_incumbent_dataset_id if dataset.promote_on_cutover else dataset.dataset_id
            )
            for dataset in self.datasets
        }

    @property
    def promotion_datasets(self) -> list[ProviderDirectoryArtifactDataset]:
        """Return one promotion candidate per endpoint in lock order."""
        candidates_by_endpoint_id = {
            dataset.endpoint_id: dataset for dataset in self.datasets if dataset.promote_on_cutover
        }
        return [candidates_by_endpoint_id[endpoint_id] for endpoint_id in sorted(candidates_by_endpoint_id)]

    @property
    def source_alias_cutover_datasets(
        self,
    ) -> list[ProviderDirectoryArtifactDataset]:
        """Return datasets whose proven source aliases must move at cutover."""

        return [
            dataset
            for dataset in self.datasets
            if (dataset.promote_on_cutover or dataset.reconcile_source_alias_on_cutover)
        ]

    @property
    def locked_alias_datasets(self) -> tuple[ProviderDirectoryArtifactDataset, ...]:
        """Return output aliases plus the full reviewed promotion alias set."""
        dataset_by_source_id = {dataset.source_id: dataset for dataset in self.datasets}
        for promotion_alias in self.promotion_aliases:
            incumbent = dataset_by_source_id.setdefault(
                promotion_alias.source_id,
                promotion_alias,
            )
            if (
                incumbent.dataset_id != promotion_alias.dataset_id
                or incumbent.endpoint_id != promotion_alias.endpoint_id
            ):
                raise RuntimeError("provider_directory_artifact_promotion_alias_ambiguous:" + promotion_alias.source_id)
        return tuple(dataset_by_source_id[source_id] for source_id in sorted(dataset_by_source_id))

    @property
    def source_endpoint_dataset_tuples(self) -> tuple[tuple[str, str, str], ...]:
        """Return the source alias mapping that must still hold at cutover."""
        return tuple(
            sorted(
                (
                    dataset.source_id,
                    dataset.endpoint_id,
                    dataset.dataset_id,
                )
                for dataset in self.locked_alias_datasets
            )
        )

    @property
    def source_endpoint_tuples(self) -> tuple[tuple[str, str], ...]:
        """Return the serving alias mapping that must hold before cutover."""
        return tuple(
            sorted(
                (
                    dataset.source_id,
                    dataset.serving_endpoint_id or dataset.endpoint_id,
                )
                for dataset in self.locked_alias_datasets
            )
        )

    @property
    def published_source_endpoint_tuples(self) -> tuple[tuple[str, str], ...]:
        """Return the alias mapping expected after atomic publication."""
        return tuple(
            sorted(
                (
                    dataset.source_id,
                    (
                        dataset.endpoint_id
                        if (dataset.promote_on_cutover or dataset.reconcile_source_alias_on_cutover)
                        else dataset.serving_endpoint_id or dataset.endpoint_id
                    ),
                )
                for dataset in self.locked_alias_datasets
            )
        )

    @property
    def endpoint_ids(self) -> list[str]:
        """Return the endpoint rows that serialize artifact cutover."""
        return sorted(
            {
                endpoint_id
                for dataset in self.locked_alias_datasets
                for endpoint_id in (
                    dataset.endpoint_id,
                    dataset.serving_endpoint_id,
                )
                if endpoint_id
            }
        )

    @property
    def source_ids(self) -> list[str]:
        """Return only aliases included in materialized artifact output."""
        return sorted({dataset.source_id for dataset in self.datasets})

    @property
    def locked_source_ids(self) -> list[str]:
        """Return output and full reviewed promotion aliases to lock."""
        return sorted({dataset.source_id for dataset in self.locked_alias_datasets})


class _PublishedSourceReplacementFence(ProviderDirectoryArtifactDatasetFence):
    """Keep explicit replacement fences scope-required through dataclass copies."""


@dataclass(frozen=True, slots=True)
class _ArtifactBaselineProofFragments:
    dataset_ref: str
    metadata: str
    verification: str
    candidate_alias: str
    baseline_alias: str
    baseline_metadata: str
    baseline_metadata_join: str
    completion_marker_sql: str
    baseline_policy_sql: str
    baseline_contract_sql: str
    hash_identity_sql: str
    exact_proof_sql: str


@dataclass(frozen=True, slots=True)
class _ArtifactBaselineProofOptions:
    dataset_ref: str
    metadata: str
    verification: str
    candidate_alias: str = "dataset"
    baseline_alias: str = "verification_baseline"
    completion_proof_required_version: int | None = None
    reviewed_root_count: int | None = None
    require_reviewed_root_policy_absent: bool = False
    use_admission_seals: bool = False


@dataclass(frozen=True, slots=True)
class _ArtifactDatasetProjectionOptions:
    metadata_sealed: str = "false"
    content_proof_sealed: str = "false"
    legacy_bounded: str = "false"
    seal_consistent: str = "true"
    normalized_receipt_state: str | None = None
    content_proof_present_sql: str | None = None
    content_proof_contract_id_sql: str | None = None
    content_proof_sha256_sql: str | None = None


@dataclass(frozen=True)
class _ArtifactContentProofIdentity:
    resource_hash_contract: str
    semantic_projection_as_of: str | None
    proof_resource_scope: tuple[str, ...] | None


@dataclass(frozen=True, slots=True)
class _ArtifactPromotionEvidence:
    dataset_id: str
    verification_campaign_id: str | None
    verification_source_scope_hash: str | None
    completion_proof_required_version: int | None = None
    completion_proof_cutoff: str | None = None
    reviewed_root_policy: ReviewedRootPolicy | None = None


@dataclass(frozen=True)
class _ArtifactScopeConsumptionOwner:
    run_id: str
    build_id: str
    capacity_geometry_hash: str
    status: str
    finished_at: Any
    consumption: dict[str, Any]


@dataclass
class _ArtifactResourceMaterializationState:
    after_resource_id: str | None = None
    total_rows: int = 0
    batch_number: int = 0
    expected_batch_number: int = 0
    is_terminal_projection_observed: bool = False


@dataclass(frozen=True)
class _ArtifactResourceMaterializationContext:
    schema: str
    table_name: str
    model: Any
    dataset: ProviderDirectoryArtifactDataset
    resource_type: str
    insert_sql: str
    batch_size: int


@dataclass(frozen=True)
class _ArtifactScopeMaterializationPlan:
    source_table: str
    created_tables: list[str]
    relation_by_table: dict[str, str]
    resource_scope_jobs: tuple[tuple[Any, str], ...]
    model_by_table_name: dict[str, Any]


@dataclass(frozen=True)
class _ArtifactScopeRecoveryCoordinate:
    base_table_name: str
    prior_table_name: str
    current_table_name: str


@dataclass(frozen=True)
class ProviderDirectoryArtifactPublishRequest:
    """Typed inputs shared by Provider Directory artifact publication paths."""

    run_id: str | None
    metrics: dict[str, Any]
    source_ids: list[str] | tuple[str, ...] | None
    publish_corroboration: bool
    publish_artifacts_targets: set[str] | None
    seen_table: str | None = None
    address_key_run_id: str | None = None
    publish_scope_run_id: str | None | object = _PUBLISH_SCOPE_UNSET
    full_address_artifact_rebuild: bool = False

    @property
    def effective_publish_scope_run_id(self) -> str | None:
        """Return the explicit artifact scope or inherit the control run."""
        if self.publish_scope_run_id is _PUBLISH_SCOPE_UNSET:
            return self.run_id
        return cast(str | None, self.publish_scope_run_id)

    @property
    def address_artifact_source_ids(
        self,
    ) -> list[str] | tuple[str, ...] | None:
        """Return unscoped sources only for a reviewed full address rebuild."""
        if self.full_address_artifact_rebuild:
            return None
        return self.source_ids


@dataclass(frozen=True)
class _ProviderDirectoryProfileSourceContext:
    source_id: str
    endpoint_id: str
    canonical_api_base: str | None
    org_name: str | None
    plan_name: str | None
    authority_id: str | None = None


@dataclass(frozen=True)
class _ProviderDirectoryProfileServingState:
    status: str
    operation: str
    control_generation: int
    generation_id: str
    selection_proof_id: str
    authority_revision: int
    profile_schema_version: int
    profile_strategy_version: str
    source_vector: tuple[tuple[str, str], ...]
    source_vector_hash: str
    source_context_vector: tuple[tuple[str, str], ...]
    source_context_vector_hash: str
    executable_plan_hash: str
    targets: dict[str, dict[str, str]]
    evidence_rows: int
    profile_rows: int
    profile_as_of: str
    published_at: str
    capacity_geometry_status: str = "legacy_unavailable"
    capacity_geometry_hash: str | None = None
    capacity_geometry_json: str | None = None
    cutover_forecast_hash: str | None = None


@dataclass(frozen=True)
class _ProviderDirectoryProfileBuild:
    schema: str
    generation_id: str
    source_ids: tuple[str, ...]
    retained_source_ids: tuple[str, ...]
    dataset_ids: tuple[str, ...]
    profile_as_of: str
    evidence_stage: str
    profile_stage: str
    resume_lineage_hash: str = "0" * 64
    build_id: str | None = None
    owner_run_id: str | None = None
    batch_plan: _ProviderDirectoryProfileBatchPlan | None = None
    materialization_mode: str = "full_swap"
    current_source_vector: tuple[tuple[str, str], ...] = ()
    desired_source_vector: tuple[tuple[str, str], ...] = ()
    current_source_vector_hash: str | None = None
    desired_source_vector_hash: str | None = None
    current_source_context_vector: tuple[tuple[str, str], ...] = ()
    desired_source_context_vector: tuple[tuple[str, str], ...] = ()
    current_source_context_vector_hash: str | None = None
    desired_source_context_vector_hash: str | None = None
    removed_source_ids: tuple[str, ...] = ()
    affected_npi_stage: str | None = None
    selection_proof_id: str | None = None
    authority_revision: int | None = None
    serving_state: _ProviderDirectoryProfileServingState | None = None
    capacity_geometry_status: str = "legacy_unavailable"
    capacity_geometry_hash: str | None = None
    capacity_geometry_json: str | None = None
    named_datasets: tuple[ProviderDirectoryArtifactDataset, ...] = ()


@dataclass(frozen=True)
class _ProviderDirectoryProfileEvidenceBatch:
    kind: str
    source_id: str | None = None
    dataset_id: str | None = None
    fact_type: str | None = None
    role_bucket_count: int = 1
    role_bucket: int = 0


@dataclass(frozen=True)
class _ProviderDirectoryProfileEvidenceProjection:
    """Exact read-only cardinality and logical bytes for one fact batch."""

    projected_rows: int
    projected_logical_bytes: int


@dataclass(frozen=True)
class _ProviderDirectoryProfileCompactBatch:
    kind: str
    npi_start: int | None = None
    npi_end: int | None = None


@dataclass(frozen=True)
class _ProviderDirectoryProfileBatchPlan:
    has_existing_artifacts: bool
    include_copy_batch: bool
    evidence_batches: tuple[_ProviderDirectoryProfileEvidenceBatch, ...]
    compact_batches: tuple[_ProviderDirectoryProfileCompactBatch, ...]
    fingerprint: str
    evidence_window_size: int = 1
    compact_window_size: int = 1
    evidence_waves: tuple[tuple[int, int], ...] = ()
    compact_waves: tuple[tuple[int, int], ...] = ()
    materialization_mode: str = "full_swap"
    current_source_vector_hash: str | None = None
    desired_source_vector_hash: str | None = None
    current_source_context_vector_hash: str | None = None
    desired_source_context_vector_hash: str | None = None
    removed_source_ids: tuple[str, ...] = ()


@dataclass(frozen=True)
class _ProviderDirectoryProfileBatchPlanOptions:
    npi_batch_size: int = profile_artifact.PROFILE_NPI_BATCH_SIZE
    compact_ranges: tuple[tuple[int, int], ...] | None = None
    evidence_window_size: int | None = None
    compact_window_size: int | None = None
    materialization_mode: str = "full_swap"
    current_source_vector_hash: str | None = None
    desired_source_vector_hash: str | None = None
    current_source_context_vector_hash: str | None = None
    desired_source_context_vector_hash: str | None = None
    removed_source_ids: Iterable[str] = ()


@dataclass(frozen=True)
class _ProviderDirectoryProfileBatchExecution:
    include_copy_batch: bool
    evidence_batches: tuple[_ProviderDirectoryProfileEvidenceBatch, ...]
    compact_batches: tuple[_ProviderDirectoryProfileCompactBatch, ...]
    evidence_window_size: int
    compact_window_size: int
    evidence_waves: tuple[tuple[int, int], ...]
    compact_waves: tuple[tuple[int, int], ...]
    removed_source_ids: tuple[str, ...]


@dataclass(frozen=True)
class _ProviderDirectoryProfileBuildCheckpointState:
    evidence_next_batch: int
    evidence_total_batches: int
    profile_next_batch: int
    profile_total_batches: int
    state: str


@dataclass(frozen=True)
class _ProviderDirectoryProfileIdentityInputs:
    source_ids: list[str]
    retained_source_ids: list[str]
    dataset_ids: list[str]
    resume_lineage_hash: str
    batch_plan: _ProviderDirectoryProfileBatchPlan
    materialization_mode: str
    current_source_vector: tuple[tuple[str, str], ...]
    desired_source_vector: tuple[tuple[str, str], ...]
    current_source_vector_hash: str | None
    desired_source_vector_hash: str | None
    current_source_context_vector: tuple[tuple[str, str], ...]
    desired_source_context_vector: tuple[tuple[str, str], ...]
    current_source_context_vector_hash: str | None
    desired_source_context_vector_hash: str | None
    removed_source_ids: tuple[str, ...]
    serving_state: _ProviderDirectoryProfileServingState | None
    initial_targets: profile_initial_contract.InitialTargets | None = None


@dataclass(frozen=True)
class _ProviderDirectoryProfileDesiredIdentity:
    source_ids: list[str]
    dataset_ids: list[str]
    source_vector: tuple[tuple[str, str], ...]
    source_vector_hash: str
    source_context_vector: tuple[tuple[str, str], ...]
    source_context_vector_hash: str


@dataclass(frozen=True)
class _ProviderDirectoryProfileMaterializationIdentity:
    materialization_mode: str
    serving_state: _ProviderDirectoryProfileServingState | None
    current_source_vector: tuple[tuple[str, str], ...]
    current_source_vector_hash: str | None
    current_source_context_vector: tuple[tuple[str, str], ...]
    current_source_context_vector_hash: str | None
    removed_source_ids: tuple[str, ...]
    source_ids: list[str]
    dataset_ids: list[str]
    retained_source_ids: list[str]


@dataclass(frozen=True)
class _ProviderDirectoryProfileDatabaseCapacityIdentity:
    """Numeric PostgreSQL assumptions and configured logical relations."""

    wal_lsn: str
    relations: dict[str, dict[str, Any]]
    postgres_server_version_num: int
    postgres_block_size_bytes: int
    postgres_wal_block_size_bytes: int
    postgres_wal_segment_size_bytes: int
    postgres_full_page_writes: bool
    postgres_wal_compression: str
    postgres_wal_level: str
    postgres_wal_log_hints: bool
    postgres_data_checksums: bool
    postgres_default_toast_compression: str
    postgres_checkpoint_timeout_seconds: int
    postgres_max_wal_size_bytes: int


@dataclass(frozen=True)
class _ProviderDirectoryProfileRelationStorageLayout:
    """Exact relation identity plus name/OID-free cutover structure."""

    exact_fingerprint: str
    structural_fingerprint: str
    relation_oid: int
    toast_oid: int | None
    main_index_oids: tuple[int, ...]
    main_index_pages: tuple[int, ...]
    toast_index_oids: tuple[int, ...]
    toast_index_pages: tuple[int, ...]
    toastable_columns: tuple[str, ...]
    effective_tablespace_oids: tuple[int, ...]


@dataclass(frozen=True)
class _ProviderDirectoryProfileCapacityLayout:
    """Logical names and transient numeric layout measurements."""

    schema_name: str
    relation_name: str
    relation_oid: int
    toast_oid: int | None
    main_index_oids: tuple[int, ...]
    main_index_pages: tuple[int, ...]
    toast_index_oids: tuple[int, ...]
    toast_index_pages: tuple[int, ...]
    toastable_columns: tuple[str, ...]


@dataclass(frozen=True)
class _ProviderDirectoryProfileCapacityAdmission:
    """Verified one-time lease and its exact executable delta geometry."""

    geometry: profile_capacity.ProviderDirectoryProfileCapacityGeometry
    control_wal_projection: profile_capacity.ProviderDirectoryProfileControlWalProjection
    lease: VerifiedDatabaseCapacityLease
    database_identity: _ProviderDirectoryProfileDatabaseCapacityIdentity
    build_id: str
    run_id: str
    initial_wal_lsn: str
    wal_tracker: _ProviderDirectoryProfileWalTracker
    admitted_identity: _ProviderDirectoryProfileIdentityInputs | None = None
    initial_wal_offset_bytes: int = 0


@dataclass
class _ProviderDirectoryProfileWalTracker:
    """Race-safe consumption and outstanding windows under one signed lease."""

    accounted_control_operation_counts: dict[str, int] = field(default_factory=dict)
    accounted_relation_wal_bytes: dict[str, int] = field(default_factory=dict)
    completed_relation_classes: set[str] = field(default_factory=set)
    accounted_metadata_wal_bytes: int = 0
    pending_relation_wal_bytes: dict[str, int] = field(default_factory=dict)
    pending_control_wal_bytes: dict[object, int] = field(default_factory=dict)
    pending_metadata_wal_bytes: int = 0
    pending_growth_bytes: dict[str, int] = field(default_factory=dict)
    relation_refs_by_class: dict[str, set[str]] = field(default_factory=dict)
    target_bytes_before: dict[str, int] = field(default_factory=dict)
    target_window_totals: dict[str, dict[str, Any]] = field(default_factory=dict)
    owned_evidence_worker_outcomes: dict[asyncio.Task[Any], dict[str, Any]] = field(default_factory=dict)
    owned_evidence_wave_outcomes: list[dict[str, Any]] = field(default_factory=list)
    owned_evidence_wave_native_outcomes: list[dict[str, Any]] = field(default_factory=list)
    owned_evidence_preflight_outcomes: list[dict[str, Any]] = field(default_factory=list)
    owned_evidence_preflight_native_outcomes: list[dict[str, Any]] = field(default_factory=list)
    owned_compact_worker_outcomes: dict[asyncio.Task[Any], dict[str, Any]] = field(default_factory=dict)
    owned_control_maintenance_outcome: profile_owned_wal.OwnedWalTransaction | None = None
    owned_control_maintenance_custody: dict[str, Any] | None = None
    owned_control_transaction_groups: list[dict[str, Any]] = field(default_factory=list)
    owned_control_admission_group: dict[str, Any] | None = None
    owned_compact_wave_outcomes: list[dict[str, Any]] = field(default_factory=list)
    owned_compact_wave_native_outcomes: list[dict[str, Any]] = field(default_factory=list)
    owned_compact_preflight_outcomes: list[dict[str, Any]] = field(default_factory=list)
    owned_compact_preflight_native_outcomes: list[dict[str, Any]] = field(default_factory=list)
    unresolved_window: bool = False
    mutation_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)


@dataclass(frozen=True)
class _ProviderDirectoryProfileCutoverCapacityForecast:
    """Canonical versioned projection frozen before the first target DML."""

    target_projection: profile_capacity.ProviderDirectoryProfileDeltaProjection
    metadata_projection: profile_capacity.ProviderDirectoryProfileMetadataProjection
    forecast_hash: str
    forecast_json: str
    wal_start_lsn: str
    wal_bytes_before: int
    evidence_target_bytes_before: int
    profile_target_bytes_before: int


class _ProfileAdmissionWorkload(NamedTuple):
    """Read-only capacity inputs resolved before lease verification."""

    limits: profile_capacity_runtime.ProviderDirectoryProfileCapacityLimits
    limits_payload: dict[str, Any]
    limits_sha256: str
    artifact_projection: _ProviderDirectoryArtifactScopeExactProjection
    database_pool_size: int
    artifact_worker_count: int
    database_identity: _ProviderDirectoryProfileDatabaseCapacityIdentity
    batch_plan: _ProviderDirectoryProfileBatchPlan
    control_wal_plan_input: profile_capacity.ProfileControlWalPlanInput
    initial_receipt_layout: Any = None


@dataclass(frozen=True)
class _ProfileAdmissionGeometry:
    """Capacity geometry and its revalidated control-WAL projection."""

    geometry: profile_capacity.ProviderDirectoryProfileCapacityGeometry
    control_wal_projection: profile_capacity.ProviderDirectoryProfileControlWalProjection


class _ProfileCapacityPreflightServing(NamedTuple):
    state: _ProviderDirectoryProfileServingState
    payload: dict[str, Any]
    payload_sha256: str


class _ProfileCapacityReceiptContext(NamedTuple):
    workload: _ProfileAdmissionWorkload
    geometry_state: _ProfileAdmissionGeometry
    runtime_observation: Mapping[str, Any]
    serving: _ProfileCapacityPreflightServing
    quiescence: Mapping[str, Any]
    quiescence_sha256: str
    receipt_storage: Mapping[str, Any]
    issued_at: datetime.datetime
    observed_at: datetime.datetime


@dataclass(frozen=True)
class _ProviderDirectoryProfileBuildCoordinates:
    build_id: str
    evidence_stage: str
    profile_stage: str
    affected_npi_stage: str | None
    profile_as_of: str
    capacity_geometry_status: str
    capacity_geometry_hash: str | None
    capacity_geometry_json: str | None


@dataclass(frozen=True)
class _ProfileAdoptionTargets:
    profile_ref: str
    evidence_ref: str
    targets: dict[str, dict[str, str]]
    generation_id: str


@dataclass(frozen=True)
class _ProfileAdoptionCandidate:
    generation_id: str
    selection_result: Mapping[str, Any]
    source_vector: tuple[tuple[str, str], ...]
    source_context_vector: tuple[tuple[str, str], ...]
    profile_as_of: str
    targets: dict[str, dict[str, str]]
    profile_rows: int
    evidence_rows: int
    published_at: Any
    executable_plan_hash: str


@dataclass(frozen=True)
class _ProfileCompactStageContext:
    evidence_stage_ref: str
    profile_stage_ref: str
    evidence_target_ref: str
    affected_npi_ref: str | None
    is_source_delta: bool
    should_copy_unaffected_profiles: bool
    copy_profiles_sql: str
    profile_sql_args_by_name: dict[str, Any]
    profile_insert_sql: Any
    profile_count_sql: Any
    profile_params_by_name: dict[str, Any]


@dataclass(frozen=True)
class _ProfileCompactStageRefs:
    evidence_stage_ref: str
    profile_stage_ref: str
    evidence_target_ref: str
    affected_npi_ref: str | None
    is_source_delta: bool

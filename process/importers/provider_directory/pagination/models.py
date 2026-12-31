# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Typed pagination, partition, census, and bulk-export state models for Provider Directory FHIR."""

from __future__ import annotations

import contextlib
import datetime
from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping
from dataclasses import dataclass, field, replace
from typing import Any

from db.connection import ConnectionProxy
from process import provider_directory_bcbs_minnesota as bcbs_minnesota
from process.importers.provider_directory.compat import monolith_override
from process.provider_directory_fetch_types import (
    LastUpdatedPartitionFetchOptions,
    PaginationCheckpointContext,
    ResourceFetchResult,
)
from process.provider_directory_fhir_census_binding import CurrentVersionCensusContract
from process.provider_directory_fhir_root_policy import ReviewedRootPolicy
from process.provider_directory_resource_hash import (
    DEFAULT_RESOURCE_HASH_CONTRACT,
    RESOURCE_HASH_CONTRACTS,
    is_semantic_resource_hash_contract,
)
from process.provider_directory_time_partition import CountObservation, PartitionPlan, TimeWindow

__all__ = (
    "BULK_EXPORT_DEFAULT_OUTPUT_CONCURRENCY",
    "BulkExportCheckpointIdentity",
    "BulkExportFetchOptions",
    "BulkExportManifest",
    "BulkExportManifestOutput",
    "BulkExportOutputValidator",
    "BulkExportPollContext",
    "BulkExportPollOptions",
    "BulkExportRuntimeOptions",
    "BulkExportStreamOptions",
    "BulkExportStreamState",
    "BulkOutputRequest",
    "BulkOutputResumeOptions",
    "CareSourceCensusFetch",
    "CareSourceOpaqueCursorOutcome",
    "CurrentVersionCensusFetch",
    "CurrentVersionCensusOutcome",
    "CurrentVersionCensusTerminalState",
    "DEFAULT_BULK_EXPORT_MAX_PENDING_SECONDS",
    "DEFAULT_STREAM_BATCH_SIZE",
    "EndpointDatasetCandidate",
    "EndpointDatasetCandidateSelection",
    "EndpointDatasetContentProof",
    "EndpointDatasetVerificationProfile",
    "EndpointDatasetWriteScope",
    "LAST_UPDATED_PARTITION_STRATEGY_VERSION",
    "LastUpdatedCensusRequest",
    "LastUpdatedCompletenessCensus",
    "LastUpdatedCountFetch",
    "LastUpdatedPartitionConfig",
    "LastUpdatedPartitionInitialization",
    "LastUpdatedPartitionPassProof",
    "LastUpdatedPartitionProofCounts",
    "LastUpdatedPartitionResume",
    "LastUpdatedPartitionStage",
    "LastUpdatedPartitionStageOptions",
    "LastUpdatedPartitionState",
    "LastUpdatedWindowFetch",
    "PartitionCandidateStageRequest",
    "ProviderDirectoryPaginationTerminalFailure",
    "ScanPractitionerRoleFetchOptions",
    "UHCPlanGraphAcquisition",
    "UHCPlanGraphCollectionState",
    "UHCPlanGraphSnapshot",
    "_BulkCapabilityRefreshProgress",
    "_CurrentVersionCensusTerminalProofRejected",
    "_PaginationCheckpointGuardDatabase",
    "_PaginationCheckpointGuardLease",
    "_PractitionerRoleReverseLookupRequest",
    "_SERVER_ISSUED_SUBSET_INTERNAL_REPLAY_KEY",
    "_StreamedResourceRowBuffer",
    "_pagination_checkpoint_guard_key",
    "_sanitized_resource_diagnostics",
    "_validated_semantic_projection_as_of",
)

BULK_EXPORT_DEFAULT_OUTPUT_CONCURRENCY = 1
DEFAULT_BULK_EXPORT_MAX_PENDING_SECONDS = 7 * 24 * 60 * 60
DEFAULT_STREAM_BATCH_SIZE = 5000
LAST_UPDATED_PARTITION_STRATEGY_VERSION = "provider-directory-fhir-last-updated-v4"
_SERVER_ISSUED_SUBSET_INTERNAL_REPLAY_KEY = "_server_issued_subset_replay_evidence"


class ProviderDirectoryPaginationTerminalFailure(RuntimeError):
    """Carry only sanitized diagnostics for one non-resumable traversal."""

    def __init__(
        self,
        details: str,
        diagnostics_by_resource: Mapping[str, Any],
    ) -> None:
        super().__init__(details)
        sanitize_diagnostics = monolith_override(
            "_sanitized_resource_diagnostics",
            _sanitized_resource_diagnostics,
        )
        self.diagnostics_by_resource = sanitize_diagnostics(diagnostics_by_resource)


@dataclass(frozen=True)
class LastUpdatedPartitionConfig:
    """Strict source metadata for one resource's fail-closed acquisition."""

    start: datetime.datetime
    end: datetime.datetime | None
    end_mode: str
    ceiling: int
    minimum_width: datetime.timedelta
    boundary_precision: datetime.timedelta
    page_count: int
    volatile_metadata_paths: tuple[str, ...]
    maximum_pages_per_window: int | None = None
    versioned_search_limit: int | None = None
    census_mode: str | None = None

    def identity(self) -> dict[str, Any]:
        """Return stable metadata identity without a moving resolved cutoff."""
        identity = {
            "start": self.start.isoformat(timespec="microseconds"),
            "end": (self.end.isoformat(timespec="microseconds") if self.end is not None else self.end_mode),
            "ceiling": self.ceiling,
            "minimum_width_microseconds": int(self.minimum_width.total_seconds() * 1_000_000),
            "boundary_precision_microseconds": int(self.boundary_precision.total_seconds() * 1_000_000),
            "page_count": self.page_count,
            "volatile_metadata_paths": list(self.volatile_metadata_paths),
            "strategy_version": monolith_override(
                "LAST_UPDATED_PARTITION_STRATEGY_VERSION",
                LAST_UPDATED_PARTITION_STRATEGY_VERSION,
            ),
        }
        if self.maximum_pages_per_window is not None:
            identity["maximum_pages_per_window"] = self.maximum_pages_per_window
        if self.versioned_search_limit is not None:
            identity["versioned_search_limit"] = self.versioned_search_limit
        if self.census_mode is not None:
            identity["census_mode"] = self.census_mode
        return identity

    def root_end(self) -> datetime.datetime:
        """Resolve a fixed UTC root cutoff for a newly created acquisition."""
        if self.end is not None:
            return self.end
        datetime_module = monolith_override("datetime", datetime)
        return datetime_module.datetime.now(datetime_module.UTC)


@dataclass(frozen=True)
class LastUpdatedWindowFetch:
    resources: tuple[dict[str, Any], ...]
    pages_fetched: int
    complete: bool
    bounded: bool = False
    error: str | None = None
    transient: bool = False
    deadline_reached: bool = False
    retry_not_before: str | None = None
    first_page_gateway_timeout: bool = False


@dataclass(frozen=True)
class LastUpdatedCountFetch:
    observation: CountObservation | None
    pages_fetched: int = 1
    error: str | None = None
    transient: bool = False
    retry_not_before: str | None = None


@dataclass
class LastUpdatedCompletenessCensus:
    """Durable exact-count observations around one partition acquisition."""

    unfiltered_pre: int | None = None
    ranged_root_pre: int | None = None
    ranged_root_post: int | None = None
    unfiltered_post: int | None = None
    failure: str | None = None
    capped: dict[str, Any] | None = None
    leaf_sum: dict[str, Any] | None = None


@dataclass(frozen=True)
class LastUpdatedPartitionResume:
    plan: PartitionPlan
    census: LastUpdatedCompletenessCensus = field(default_factory=LastUpdatedCompletenessCensus)
    pages_processed: int = 0
    rows_processed: int = 0


@dataclass(frozen=True)
class LastUpdatedCensusRequest:
    field_name: str
    request_url: str
    expected_count: int | None


@dataclass
class LastUpdatedPartitionState:
    context: PaginationCheckpointContext
    plan: PartitionPlan
    census: LastUpdatedCompletenessCensus
    start_url: str
    pages_fetched: int
    rows_fetched: int
    deadline_at: float | None
    organization_recovery: bcbs_minnesota.OrganizationReferenceRecovery | None = None


@dataclass(frozen=True)
class UHCPlanGraphSnapshot:
    rows_by_resource: dict[str, list[dict[str, Any]]]
    pages_by_resource: dict[str, int]
    network_count: int
    error: str | None = None
    deadline_reached: bool = False


@dataclass(frozen=True)
class UHCPlanGraphAcquisition:
    snapshot: UHCPlanGraphSnapshot
    plan_graph_complete: bool
    collection_complete: bool = False
    stability_verified: bool = False


@dataclass
class UHCPlanGraphCollectionState:
    rows_by_id: dict[str, dict[str, Any]] = field(default_factory=dict)
    fingerprints_by_id: dict[str, str] = field(default_factory=dict)
    seen_urls: set[str] = field(default_factory=set)
    pages_fetched: int = 0
    expected_total: int | None = None


@dataclass
class _PaginationCheckpointGuardLease:
    context: PaginationCheckpointContext
    database: Any
    is_held: bool = True
    transaction: Any = None

    @property
    def lock_key(self) -> str:
        """Return the endpoint-scoped advisory-lock identity."""

        guard_key_fn = monolith_override(
            "_pagination_checkpoint_guard_key",
            _pagination_checkpoint_guard_key,
        )
        return guard_key_fn(self.context)


class _PaginationCheckpointGuardDatabase(ConnectionProxy):
    @contextlib.asynccontextmanager
    async def transaction(self) -> AsyncGenerator[ConnectionProxy]:
        """Commit one store transaction while retaining the session lock."""

        async with self._connection.begin():
            yield self


@dataclass(frozen=True)
class BulkExportCheckpointIdentity:
    checkpoint_id: str
    canonical_api_base: str
    resource_type: str
    source_scope_hash: str
    strategy_version: str
    acquisition_root_run_id: str
    owner_run_id: str
    retry_of_run_id: str | None
    endpoint_id: str
    dataset_id: str
    start_url: str
    start_url_hash: str
    lineage_verified: bool = False


@dataclass(frozen=True)
class BulkExportManifestOutput:
    output_index: int
    resource_type: str
    url: str
    url_hash: str
    identity_hash: str


@dataclass(frozen=True)
class BulkExportManifest:
    identity_hash: str
    payload: dict[str, Any]
    requires_access_token: bool
    outputs: tuple[BulkExportManifestOutput, ...]
    status_url: str | None = field(default=None, repr=False, compare=False)


@dataclass(frozen=True)
class BulkExportOutputValidator:
    content_length_bytes: int
    etag: str
    etag_hash: str
    output_expires_at: datetime.datetime | None


@dataclass(frozen=True)
class BulkExportStreamOptions:
    model: type
    timeout: int
    run_id: str | None
    row_batch_handler: Callable[[type, list[dict[str, Any]]], Awaitable[int]]
    row_batch_size: int
    retain_rows: bool
    polls: int
    ownership_probe: Callable[[], Awaitable[None]]
    range_resume_enabled: bool = False
    output_concurrency: int = BULK_EXPORT_DEFAULT_OUTPUT_CONCURRENCY


@dataclass(frozen=True)
class BulkOutputResumeOptions:
    row_progress_handler: Callable[[int, int], Awaitable[None]] | None
    resume_offset: int
    expected_etag: str | None
    expected_content_length: int | None
    cancel_probe: Callable[[], Awaitable[None]] | None = None


@dataclass(frozen=True)
class BulkOutputRequest:
    fetch_url: str
    headers_by_name: dict[str, str]


@dataclass(frozen=True)
class BulkExportFetchOptions:
    timeout: int
    run_id: str | None
    row_batch_handler: Callable[[type, list[dict[str, Any]]], Awaitable[int]]
    row_batch_size: int
    retain_rows: bool
    bulk_export_max_pending_seconds: int = DEFAULT_BULK_EXPORT_MAX_PENDING_SECONDS
    cancel_ctx: dict[str, Any] | None = None
    cancel_task: dict[str, Any] | None = None
    deadline_seconds: int = 0


@dataclass(frozen=True)
class BulkExportRuntimeOptions:
    cancel_ctx: dict[str, Any] | None = None
    cancel_task: dict[str, Any] | None = None
    deadline_seconds: int = 0
    row_batch_size: int = DEFAULT_STREAM_BATCH_SIZE
    retain_rows: bool = True


@dataclass(frozen=True)
class BulkExportPollOptions:
    lease_handler: Callable[[], Awaitable[None]] | None = None
    accepted_at: Any | None = None
    next_poll_at: Any | None = None
    max_pending_seconds: int = DEFAULT_BULK_EXPORT_MAX_PENDING_SECONDS
    next_poll_handler: Callable[[datetime.datetime], Awaitable[None]] | None = None
    cancel_probe: Callable[[], Awaitable[None]] | None = None


@dataclass(frozen=True)
class BulkExportPollContext:
    source_record: dict[str, Any]
    resource_type: str
    status_url: str
    poll_limit: int
    poll_seconds: int
    pending_deadline: datetime.datetime | None
    options: BulkExportPollOptions


@dataclass
class BulkExportStreamState:
    retained_resource_rows: list[dict[str, Any]] = field(default_factory=list)
    rows_written_this_run: int = 0
    outputs_processed: int = 0
    rows_fetched_this_run: int = 0
    row_limit_reached: bool = False
    error: str | None = None


@dataclass
class _BulkCapabilityRefreshProgress:
    retained_resource_rows: list[dict[str, Any]] = field(default_factory=list)
    rows_written_this_run: int = 0
    pages_fetched_this_run: int = 0

    def absorb(self, result: ResourceFetchResult) -> None:
        """Accumulate one retryable stream attempt."""
        self.retained_resource_rows.extend(result.rows)
        self.rows_written_this_run += result.rows_written
        self.pages_fetched_this_run += result.pages_fetched

    def merged_result(self, result: ResourceFetchResult) -> ResourceFetchResult:
        """Return a result including prior attempts from this worker run."""
        if not self.retained_resource_rows and not (self.rows_written_this_run or self.pages_fetched_this_run):
            return result
        return replace(
            result,
            rows=self.retained_resource_rows + result.rows,
            rows_written=self.rows_written_this_run + result.rows_written,
            pages_fetched=self.pages_fetched_this_run + result.pages_fetched,
        )


@dataclass(frozen=True)
class EndpointDatasetCandidate:
    endpoint_id: str
    dataset_id: str
    acquisition_root_run_id: str | None
    source_ids: tuple[str, ...]
    selected_resources: tuple[str, ...]
    import_run_id: str | None
    previous_dataset_id: str | None
    expected_resources: tuple[str, ...] = ()
    checkpoint_context: PaginationCheckpointContext | None = None
    reused_from_checkpoint: bool = False
    repair_empty_orphan: bool = False
    requires_twin_root_verification: bool = False
    reviewed_root_policy: ReviewedRootPolicy | None = None
    verification_campaign_id: str | None = None
    verification_source_scope_hash: str | None = None
    verification_role: str | None = None
    verification_baseline_dataset_id: str | None = None
    verification_terminal_status: str | None = None
    verification_terminal_metadata: dict[str, Any] | None = None
    already_validated: bool = False
    validated_metadata: dict[str, Any] | None = None
    already_published: bool = False
    published_metadata: dict[str, Any] | None = None
    completion_proof_required_version: int | None = None
    subset_contract: CurrentVersionCensusContract | None = None
    resource_hash_contract: str = DEFAULT_RESOURCE_HASH_CONTRACT
    semantic_projection_as_of: str | None = None
    proof_resource_scope: tuple[str, ...] | None = None
    source_release: dict[str, Any] | None = None
    registry_network_binding_metadata: dict[str, Any] | None = None
    import_completion: dict[str, Any] | None = None
    delta_observation: dict[str, Any] | None = None


@dataclass(frozen=True)
class EndpointDatasetCandidateSelection:
    dataset_id: str
    acquisition_root_run_id: str | None
    previous_dataset_id: str | None
    reused_from_checkpoint: bool
    repair_empty_orphan: bool = False
    requires_twin_root_verification: bool | None = None
    reviewed_root_policy: ReviewedRootPolicy | None = None
    verification_campaign_id: str | None = None
    verification_source_scope_hash: str | None = None
    verification_role: str | None = None
    verification_baseline_dataset_id: str | None = None
    verification_terminal_status: str | None = None
    verification_terminal_metadata: dict[str, Any] | None = None
    already_validated: bool = False
    validated_metadata: dict[str, Any] | None = None
    already_published: bool = False
    published_metadata: dict[str, Any] | None = None
    resource_hash_contract: str = DEFAULT_RESOURCE_HASH_CONTRACT
    semantic_projection_as_of: str | None = None
    proof_resource_scope: tuple[str, ...] | None = None
    require_retained_vsp_capture: bool = False
    allow_initial_nomi_capture: bool = False


@dataclass(frozen=True)
class EndpointDatasetWriteScope:
    dataset_id: str
    resource_hash_contract: str
    semantic_projection_as_of: str | None = None

    def __post_init__(self) -> None:
        """Reject incomplete or unknown dataset-write contracts."""

        hash_contracts = monolith_override("RESOURCE_HASH_CONTRACTS", RESOURCE_HASH_CONTRACTS)
        if not self.dataset_id or self.resource_hash_contract not in hash_contracts:
            raise ValueError("provider_directory_resource_hash_contract_required")
        is_semantic_contract = monolith_override(
            "is_semantic_resource_hash_contract",
            is_semantic_resource_hash_contract,
        )
        if is_semantic_contract(self.resource_hash_contract):
            monolith_override("_validated_semantic_projection_as_of", _validated_semantic_projection_as_of)(
                self.semantic_projection_as_of
            )


@dataclass(frozen=True)
class EndpointDatasetVerificationProfile:
    is_twin_root_required: bool
    campaign_id: str | None = None
    source_scope_hash: str | None = None
    reviewed_root_policy: ReviewedRootPolicy | None = None
    is_deprecated_multi_root_profile: bool = False


@dataclass(frozen=True)
class EndpointDatasetContentProof:
    dataset_hash: str
    resource_count: int
    resource_hashes: dict[str, str]
    resource_counts: dict[str, int]
    source_metrics: dict[str, int] | None = None
    proof_metadata: dict[str, Any] | None = None
    acquired_resource_hashes: dict[str, str] | None = None
    completion_proof: dict[str, Any] | None = None
    completion_proof_sha256: str | None = None


@dataclass(frozen=True)
class LastUpdatedPartitionInitialization:
    resource_type: str
    checkpoint_resource_type: str
    start_url_hash: str
    checkpoint_payload: str


@dataclass(frozen=True)
class LastUpdatedPartitionStage:
    rows: tuple[dict[str, Any], ...]
    candidate_hashes_by_id: dict[str, str]
    resource_hash_contract: str
    semantic_projection_as_of: str | None
    candidate_proof_records_by_id: dict[str, list[Any]] = field(default_factory=dict)
    occurrence_source_fingerprints_by_id: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class LastUpdatedPartitionStageOptions:
    """Bind one staged window to its fetch and occurrence identities."""

    run_id: str | None
    fetch_url: str
    occurrence_ids: tuple[str, ...] = ()
    source_fingerprints_by_id: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class LastUpdatedPartitionPassProof:
    """Carry one immutable pass proof between storage and replay checks."""

    resource_type: str
    window_id: str
    pass_number: int
    fingerprints_by_id: dict[str, str]
    candidate_hashes_by_id: dict[str, str] = field(default_factory=dict)
    candidate_records_by_id: dict[str, list[Any]] = field(default_factory=dict)
    source_fingerprints_by_id: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class PartitionCandidateStageRequest:
    """Carry one pass-two candidate staging request without loose identity."""

    source_record: dict[str, Any]
    resource_type: str
    model: type
    state: LastUpdatedPartitionState
    fetch_options: LastUpdatedPartitionFetchOptions
    config: LastUpdatedPartitionConfig
    window: TimeWindow
    window_fetch: LastUpdatedWindowFetch
    pass_number: int
    request_url: str
    staged_resources: tuple[dict[str, Any], ...]
    proof_resources: tuple[dict[str, Any], ...]
    occurrence_ids: tuple[str, ...]
    source_fingerprints_by_id: dict[str, str]


@dataclass(frozen=True)
class LastUpdatedPartitionProofCounts:
    leaf_count_sum: int
    pass1_unique: int
    pass2_unique: int
    staged_candidate_count: int
    invalid_candidate_count: int
    orphan_proof_count: int
    candidate_hashes_by_id: dict[str, str] | None = None


@dataclass(frozen=True)
class CareSourceCensusFetch:
    count: int | None
    error: str | None = None
    transient: bool = False
    retry_not_before: str | None = None


@dataclass(frozen=True)
class CareSourceOpaqueCursorOutcome:
    proof: dict[str, Any]
    error: str | None = None
    retryable: bool = False
    retry_not_before: str | None = None


@dataclass(frozen=True)
class CurrentVersionCensusFetch:
    count: int | None
    error: str | None = None
    transient: bool = False
    retry_not_before: str | None = None


@dataclass(frozen=True)
class CurrentVersionCensusOutcome:
    proof: dict[str, Any]
    error: str | None = None
    retryable: bool = False
    retry_not_before: str | None = None


@dataclass(frozen=True)
class CurrentVersionCensusTerminalState:
    """Terminal page coordinates and proof awaiting a post-count."""

    start_url: str
    proof_by_field: dict[str, Any]
    timeout_seconds: int
    rows_processed: int
    pages_processed: int
    expected_page_count: int
    terminal_page_entry_count: int
    recent_url_hashes: tuple[str, ...]


class _CurrentVersionCensusTerminalProofRejected(Exception):
    """Roll back terminal-page writes while retaining the rejected proof."""

    def __init__(self, proof_by_field: dict[str, Any]) -> None:
        super().__init__("provider_directory_current_version_census_terminal_proof_rejected")
        self.proof_by_field = proof_by_field


@dataclass(frozen=True)
class ScanPractitionerRoleFetchOptions:
    """Runtime controls for SCAN PractitionerRole reverse lookups."""

    per_resource_limit: int
    page_limit: int
    page_count: int
    timeout: int
    run_id: str | None
    row_batch_handler: Callable[[type, list[dict[str, Any]]], Awaitable[int]] | None = None
    row_batch_size: int = DEFAULT_STREAM_BATCH_SIZE
    retain_rows: bool = True
    cancel_ctx: dict[str, Any] | None = None
    cancel_task: dict[str, Any] | None = None
    deadline_seconds: int = 0
    source: dict[str, Any] | None = None
    seed_stage_table: str | None = None
    seed_source_ids: tuple[str, ...] = ()
    existing_seed_source_ids: tuple[str, ...] = ()
    seed_page_size: int = 5000
    resume_completed_seeds: bool = False
    seen_table: str | None = None


@dataclass
class _StreamedResourceRowBuffer:
    """Buffer resource rows before sending them to the streaming writer."""

    model: type
    row_batch_handler: Callable[[type, list[dict[str, Any]]], Awaitable[int]] | None
    row_batch_size: int
    pending_row_items: list[dict[str, Any]]
    rows_written: int = 0

    async def add(self, row: dict[str, Any]) -> None:
        """Add one row and flush when the configured batch size is reached."""
        if not self.row_batch_handler:
            return
        self.pending_row_items.append(row)
        if len(self.pending_row_items) >= max(1, self.row_batch_size):
            await self.flush()

    async def flush(self) -> None:
        """Flush buffered rows to the streaming writer."""
        if not self.row_batch_handler or not self.pending_row_items:
            return
        row_items = list(self.pending_row_items)
        self.pending_row_items.clear()
        self.rows_written += await self.row_batch_handler(self.model, row_items)


@dataclass(frozen=True)
class _PractitionerRoleReverseLookupRequest:
    """Immutable controls for a concurrent PractitionerRole reverse lookup."""

    source: dict[str, Any]
    rows_by_resource: dict[str, list[dict[str, Any]]]
    options: ScanPractitionerRoleFetchOptions
    resource_timeout: int
    deadline_at: float | None


def _pagination_checkpoint_guard_key(
    context: PaginationCheckpointContext,
) -> str:
    return f"provider-directory-pagination:{context.canonical_api_base}"


def _sanitized_resource_diagnostics(
    diagnostics: Mapping[str, Any],
) -> dict[str, Any]:
    """Remove internal replay evidence from operational/status payloads."""

    replay_key = monolith_override(
        "_SERVER_ISSUED_SUBSET_INTERNAL_REPLAY_KEY",
        _SERVER_ISSUED_SUBSET_INTERNAL_REPLAY_KEY,
    )
    return {
        resource_type: {
            field_name: field_value for field_name, field_value in diagnostic.items() if field_name != replay_key
        }
        for resource_type, diagnostic in diagnostics.items()
        if isinstance(diagnostic, Mapping)
    }


def _validated_semantic_projection_as_of(value: Any) -> str:
    """Validate one canonical root-scoped projection date."""

    if value is None:
        raise RuntimeError("provider_directory_semantic_projection_as_of_missing")
    if type(value) is not str or len(value) != 10 or value != value.strip():
        raise RuntimeError("provider_directory_semantic_projection_as_of_invalid")
    projection_as_of = value
    try:
        projection_date = datetime.date.fromisoformat(projection_as_of)
    except ValueError as error:
        raise RuntimeError("provider_directory_semantic_projection_as_of_invalid") from error
    if projection_date.isoformat() != projection_as_of:
        raise RuntimeError("provider_directory_semantic_projection_as_of_invalid")
    return projection_as_of

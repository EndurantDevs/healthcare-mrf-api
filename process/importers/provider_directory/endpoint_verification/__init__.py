# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Endpoint verification, twin-root proofs, progress, and catalog cleanup subpackage."""

from __future__ import annotations

from .candidate_admission import _assert_no_conflicting_endpoint_candidate as _assert_no_conflicting_endpoint_candidate
from .candidate_admission import _assert_twin_root_resource_hash_contract as _assert_twin_root_resource_hash_contract
from .candidate_admission import _candidate_hash_metadata as _candidate_hash_metadata
from .candidate_admission import (
    _candidate_with_locked_twin_root_admission as _candidate_with_locked_twin_root_admission,
)
from .candidate_admission import _compatible_twin_root_baseline as _compatible_twin_root_baseline
from .candidate_admission import _endpoint_dataset_candidate_metadata as _endpoint_dataset_candidate_metadata
from .candidate_admission import _endpoint_dataset_candidate_upsert_sql as _endpoint_dataset_candidate_upsert_sql
from .candidate_admission import _ensure_endpoint_dataset_candidate as _ensure_endpoint_dataset_candidate
from .candidate_admission import (
    _lock_endpoint_dataset_candidate_admission as _lock_endpoint_dataset_candidate_admission,
)
from .candidate_admission import _reset_new_endpoint_candidate as _reset_new_endpoint_candidate
from .candidate_admission import _upsert_endpoint_dataset_candidate as _upsert_endpoint_dataset_candidate
from .catalog_cleanup import SOURCE_CATALOG_STALE_TABLE_MODELS as SOURCE_CATALOG_STALE_TABLE_MODELS
from .catalog_cleanup import _configured_catalog_protected_source_ids as _configured_catalog_protected_source_ids
from .catalog_cleanup import _delete_source_catalog_rows_except as _delete_source_catalog_rows_except
from .catalog_cleanup import (
    _delete_stale_provider_directory_source_catalog as _delete_stale_provider_directory_source_catalog,
)
from .catalog_cleanup import _effective_resource_scan_concurrency as _effective_resource_scan_concurrency
from .catalog_cleanup import _env_int as _env_int
from .catalog_cleanup import _has_bound_resource_scan_checkpoint as _has_bound_resource_scan_checkpoint
from .catalog_cleanup import _has_parallel_resource_transport as _has_parallel_resource_transport
from .catalog_cleanup import _int_or_default as _int_or_default
from .catalog_cleanup import _is_bool_or_default as _is_bool_or_default
from .catalog_cleanup import _is_publish_corroboration_enabled as _is_publish_corroboration_enabled
from .catalog_cleanup import _is_source_catalog_stale_cleanup_enabled as _is_source_catalog_stale_cleanup_enabled
from .catalog_cleanup import _linked_resource_flush_rows as _linked_resource_flush_rows
from .catalog_cleanup import _partition_fetch_concurrency as _partition_fetch_concurrency
from .catalog_cleanup import _partition_window_concurrency as _partition_window_concurrency
from .catalog_cleanup import (
    _provider_directory_publish_artifact_targets as _provider_directory_publish_artifact_targets,
)
from .catalog_cleanup import _provider_directory_publish_target_skipped as _provider_directory_publish_target_skipped
from .catalog_cleanup import _resolve_protected_catalog_source_ids as _resolve_protected_catalog_source_ids
from .catalog_cleanup import _selected_resources as _selected_resources
from .catalog_cleanup import _source_resource_fetch_order as _source_resource_fetch_order
from .catalog_cleanup import _source_resource_scan_concurrency as _source_resource_scan_concurrency
from .catalog_cleanup import (
    is_provider_directory_publish_target_enabled as is_provider_directory_publish_target_enabled,
)
from .checkpoint_scope import _checkpoint_candidate_dataset_id as _checkpoint_candidate_dataset_id
from .checkpoint_scope import _checkpoint_candidate_dataset_sql as _checkpoint_candidate_dataset_sql
from .checkpoint_scope import _discard_pagination_guard_connection as _discard_pagination_guard_connection
from .checkpoint_scope import _endpoint_dataset_candidate_id as _endpoint_dataset_candidate_id
from .checkpoint_scope import _is_pagination_checkpoint_mode_enabled as _is_pagination_checkpoint_mode_enabled
from .checkpoint_scope import _json_text_list as _json_text_list
from .checkpoint_scope import (
    _open_pagination_checkpoint_guard_connection as _open_pagination_checkpoint_guard_connection,
)
from .checkpoint_scope import _pagination_checkpoint_connection_guard as _pagination_checkpoint_connection_guard
from .checkpoint_scope import _pagination_checkpoint_context as _pagination_checkpoint_context
from .checkpoint_scope import _pagination_checkpoint_root_run_id as _pagination_checkpoint_root_run_id
from .checkpoint_scope import _pagination_checkpoint_row_mapping as _pagination_checkpoint_row_mapping
from .checkpoint_scope import _pagination_checkpoint_scope_identity as _pagination_checkpoint_scope_identity
from .checkpoint_scope import _pagination_checkpoint_strategy_version as _pagination_checkpoint_strategy_version
from .checkpoint_scope import _pagination_checkpoint_worker_guard as _pagination_checkpoint_worker_guard
from .checkpoint_scope import _pagination_url_hash as _pagination_url_hash
from .checkpoint_scope import _validate_current_version_census_lineage as _validate_current_version_census_lineage
from .dataset_orphan import _assert_empty_endpoint_dataset_orphan as _assert_empty_endpoint_dataset_orphan
from .dataset_orphan import _assert_empty_orphan_candidate_identity as _assert_empty_orphan_candidate_identity
from .dataset_orphan import _candidate_proof_resource_scope as _candidate_proof_resource_scope
from .dataset_orphan import _current_endpoint_dataset_id as _current_endpoint_dataset_id
from .dataset_orphan import _dataset_proof_resource_scope as _dataset_proof_resource_scope
from .dataset_orphan import _dataset_resource_hash_contract as _dataset_resource_hash_contract
from .dataset_orphan import _dataset_semantic_projection_as_of as _dataset_semantic_projection_as_of
from .dataset_orphan import _empty_orphan_expected_metadata as _empty_orphan_expected_metadata
from .dataset_orphan import _endpoint_dataset_state as _endpoint_dataset_state
from .dataset_orphan import _has_empty_locked_candidate as _has_empty_locked_candidate
from .dataset_orphan import _resource_hash_contract_proof_scope as _resource_hash_contract_proof_scope
from .dataset_orphan import _selection_with_semantic_projection_as_of as _selection_with_semantic_projection_as_of
from .dataset_writes import _accumulated_endpoint_dataset_rows as _accumulated_endpoint_dataset_rows
from .dataset_writes import (
    _assert_practitioner_semantic_projection_as_of as _assert_practitioner_semantic_projection_as_of,
)
from .dataset_writes import _delete_stale_resource_rows as _delete_stale_resource_rows
from .dataset_writes import _delete_stale_rows_with_seen_table as _delete_stale_rows_with_seen_table
from .dataset_writes import _endpoint_dataset_batch_identity as _endpoint_dataset_batch_identity
from .dataset_writes import _endpoint_dataset_parent_metadata as _endpoint_dataset_parent_metadata
from .dataset_writes import (
    _endpoint_dataset_parent_proof_resource_scope as _endpoint_dataset_parent_proof_resource_scope,
)
from .dataset_writes import _endpoint_dataset_parent_selected_resources as _endpoint_dataset_parent_selected_resources
from .dataset_writes import _endpoint_dataset_write_scope as _endpoint_dataset_write_scope
from .dataset_writes import _EndpointDatasetBatchIdentity as _EndpointDatasetBatchIdentity
from .dataset_writes import _incoming_semantic_dataset_rows_by_id as _incoming_semantic_dataset_rows_by_id
from .dataset_writes import _lock_endpoint_dataset_resource_family as _lock_endpoint_dataset_resource_family
from .dataset_writes import _merged_semantic_dataset_payload as _merged_semantic_dataset_payload
from .dataset_writes import _persist_compatible_resource_rows as _persist_compatible_resource_rows
from .dataset_writes import _persist_endpoint_dataset_rows as _persist_endpoint_dataset_rows
from .dataset_writes import _prepared_resource_write_rows as _prepared_resource_write_rows
from .dataset_writes import _resolved_resource_write_identity as _resolved_resource_write_identity
from .dataset_writes import _resource_rows_with_location_contacts as _resource_rows_with_location_contacts
from .dataset_writes import _ResourceWriteIdentity as _ResourceWriteIdentity
from .dataset_writes import _upsert_deferred_resource_rows as _upsert_deferred_resource_rows
from .dataset_writes import _upsert_resource_rows as _upsert_resource_rows
from .dataset_writes import _validated_endpoint_dataset_resource_scope as _validated_endpoint_dataset_resource_scope
from .dataset_writes import _validated_semantic_dataset_payload as _validated_semantic_dataset_payload
from .progress import PROVIDER_DIRECTORY_PROGRESS_COUNTERS_DETAIL as PROVIDER_DIRECTORY_PROGRESS_COUNTERS_DETAIL
from .progress import PROVIDER_DIRECTORY_PROGRESS_STAGE_CATALOG as PROVIDER_DIRECTORY_PROGRESS_STAGE_CATALOG
from .progress import PROVIDER_DIRECTORY_PROGRESS_STAGE_ID_DETAIL as PROVIDER_DIRECTORY_PROGRESS_STAGE_ID_DETAIL
from .progress import PROVIDER_DIRECTORY_PROGRESS_STAGE_IDS as PROVIDER_DIRECTORY_PROGRESS_STAGE_IDS
from .progress import PROVIDER_DIRECTORY_PROGRESS_STAGE_IMPORT as PROVIDER_DIRECTORY_PROGRESS_STAGE_IMPORT
from .progress import (
    PROVIDER_DIRECTORY_PROGRESS_STAGE_ORDINAL_DETAIL as PROVIDER_DIRECTORY_PROGRESS_STAGE_ORDINAL_DETAIL,
)
from .progress import PROVIDER_DIRECTORY_PROGRESS_STAGE_PROBE as PROVIDER_DIRECTORY_PROGRESS_STAGE_PROBE
from .progress import PROVIDER_DIRECTORY_PROGRESS_STAGE_PUBLISH as PROVIDER_DIRECTORY_PROGRESS_STAGE_PUBLISH
from .progress import PROVIDER_DIRECTORY_PROGRESS_STAGE_SOURCES as PROVIDER_DIRECTORY_PROGRESS_STAGE_SOURCES
from .progress import _apply_provider_directory_progress_presentation as _apply_provider_directory_progress_presentation
from .progress import _can_limit_accept_more as _can_limit_accept_more
from .progress import _is_admitted_profile_progress_written as _is_admitted_profile_progress_written
from .progress import _is_profile_progress_phase_admitted as _is_profile_progress_phase_admitted
from .progress import _mark_provider_directory_progress as _mark_provider_directory_progress
from .progress import _persist_provider_directory_progress as _persist_provider_directory_progress
from .progress import _profile_progress_payload as _profile_progress_payload
from .progress import _provider_directory_import_progress_pct as _provider_directory_import_progress_pct
from .progress import _provider_directory_import_progress_scope as _provider_directory_import_progress_scope
from .progress import _provider_directory_progress_details as _provider_directory_progress_details
from .progress import _reserve_profile_progress as _reserve_profile_progress
from .resource_stats import _bulk_export_mode_metrics as _bulk_export_mode_metrics
from .resource_stats import _empty_resource_stats as _empty_resource_stats
from .resource_stats import _empty_subset_resource_stats as _empty_subset_resource_stats
from .resource_stats import _is_resource_fetch_complete_for_publish as _is_resource_fetch_complete_for_publish
from .resource_stats import _record_bulk_export_fetch_stats as _record_bulk_export_fetch_stats
from .resource_stats import _record_caresource_opaque_cursor_stats as _record_caresource_opaque_cursor_stats
from .resource_stats import _record_current_version_census_stats as _record_current_version_census_stats
from .resource_stats import _record_last_updated_partition_stats as _record_last_updated_partition_stats
from .resource_stats import _record_page_prefetch_stats as _record_page_prefetch_stats
from .resource_stats import _record_pagination_cooldown_stats as _record_pagination_cooldown_stats
from .resource_stats import _record_resource_completion as _record_resource_completion
from .resource_stats import _record_resource_fetch_stats as _record_resource_fetch_stats
from .resource_stats import _resource_fetch_completeness_diagnostics as _resource_fetch_completeness_diagnostics
from .resource_stats import _resource_fetch_diagnostic as _resource_fetch_diagnostic
from .resource_stats import _resource_fetch_metric_total as _resource_fetch_metric_total
from .resource_stats import _resource_fetch_timing_diagnostic as _resource_fetch_timing_diagnostic
from .resource_stats import _safe_source_fetch_diagnostic as _safe_source_fetch_diagnostic
from .resource_stats import (
    _sanitized_server_issued_subset_execution_proof as _sanitized_server_issued_subset_execution_proof,
)
from .resource_stats import _server_issued_subset_coverage as _server_issued_subset_coverage
from .resource_stats import (
    _server_issued_subset_internal_replay_evidence as _server_issued_subset_internal_replay_evidence,
)
from .resource_stats import _update_source_resource_import_metadata as _update_source_resource_import_metadata
from .source_grouping import (
    _REVIEWED_PARTITION_GENERATION_METADATA_KEYS as _REVIEWED_PARTITION_GENERATION_METADATA_KEYS,
)
from .source_grouping import _REVIEWED_SUBSET_GENERATION_METADATA_KEYS as _REVIEWED_SUBSET_GENERATION_METADATA_KEYS
from .source_grouping import _alohr_graphql_acquisition_contract as _alohr_graphql_acquisition_contract
from .source_grouping import (
    _assert_persisted_reviewed_partition_generations as _assert_persisted_reviewed_partition_generations,
)
from .source_grouping import (
    _assert_persisted_reviewed_subset_generations as _assert_persisted_reviewed_subset_generations,
)
from .source_grouping import _attach_provider_directory_endpoint_ids as _attach_provider_directory_endpoint_ids
from .source_grouping import _compatibility_storage_source as _compatibility_storage_source
from .source_grouping import _group_resource_import_sources as _group_resource_import_sources
from .source_grouping import _is_reviewed_partition_generation_exact as _is_reviewed_partition_generation_exact
from .source_grouping import _is_reviewed_subset_generation_exact as _is_reviewed_subset_generation_exact
from .source_grouping import _provider_directory_api_endpoint_row as _provider_directory_api_endpoint_row
from .source_grouping import _provider_directory_endpoint_metadata as _provider_directory_endpoint_metadata
from .source_grouping import _resource_endpoint_signature as _resource_endpoint_signature
from .source_grouping import _resource_import_group_key as _resource_import_group_key
from .source_grouping import _scoped_partition_source_record as _scoped_partition_source_record
from .source_grouping import _upsert_provider_directory_source_rows as _upsert_provider_directory_source_rows
from .source_grouping import _validate_provider_directory_endpoint_scope as _validate_provider_directory_endpoint_scope
from .subset_proofs import _is_embedded_twin_hash_contract_exact as _is_embedded_twin_hash_contract_exact
from .subset_proofs import _is_finalized_semantic_outcome_exact as _is_finalized_semantic_outcome_exact
from .subset_proofs import _is_finalized_semantic_twin_proof_exact as _is_finalized_semantic_twin_proof_exact
from .subset_proofs import _is_finalized_subset_content_exact as _is_finalized_subset_content_exact
from .subset_proofs import _is_nonnegative_resource_count as _is_nonnegative_resource_count
from .subset_proofs import _is_nonnegative_resource_count_map as _is_nonnegative_resource_count_map
from .subset_proofs import _validate_finalized_content_proof as _validate_finalized_content_proof
from .subset_proofs import _validate_finalized_subset_completion_pair as _validate_finalized_subset_completion_pair
from .subset_proofs import _validate_subset_coverage_totals as _validate_subset_coverage_totals
from .subset_proofs import _validate_subset_dataset_coverage as _validate_subset_dataset_coverage
from .subset_proofs import _validate_subset_resource_continuation as _validate_subset_resource_continuation
from .subset_proofs import _validate_subset_resource_coverage as _validate_subset_resource_coverage
from .subset_proofs import _validate_subset_resource_geometry as _validate_subset_resource_geometry
from .subset_proofs import _validate_subset_unresolved_coverage as _validate_subset_unresolved_coverage
from .subset_proofs import _validated_finalized_stored_proof as _validated_finalized_stored_proof
from .subset_proofs import _validated_parent_subset_completion_pair as _validated_parent_subset_completion_pair
from .subset_proofs import _validated_persisted_subset_completion_pair as _validated_persisted_subset_completion_pair
from .subset_proofs import _validated_subset_coverage_root as _validated_subset_coverage_root
from .twin_root_proofs import _assert_compatible_twin_root_baseline as _assert_compatible_twin_root_baseline
from .twin_root_proofs import _assert_matched_twin_root_dataset_proof as _assert_matched_twin_root_dataset_proof
from .twin_root_proofs import _is_twin_root_proof_hash_exact as _is_twin_root_proof_hash_exact
from .twin_root_proofs import _is_twin_root_proof_lineage_exact as _is_twin_root_proof_lineage_exact
from .twin_root_proofs import _twin_root_baseline_proof as _twin_root_baseline_proof
from .twin_root_proofs import _twin_root_dataset_proof as _twin_root_dataset_proof
from .twin_root_proofs import _twin_root_dataset_proof_state as _twin_root_dataset_proof_state
from .twin_root_proofs import _TwinRootDatasetProofState as _TwinRootDatasetProofState
from .verification_sql import _endpoint_verification_baseline_count_sql as _endpoint_verification_baseline_count_sql
from .verification_sql import _is_ordinary_endpoint_candidate as _is_ordinary_endpoint_candidate
from .verification_sql import _is_private_candidate_blocking as _is_private_candidate_blocking
from .verification_sql import _locked_endpoint_verification_filter_sql as _locked_endpoint_verification_filter_sql
from .verification_sql import _locked_endpoint_verification_state as _locked_endpoint_verification_state
from .verification_sql import _locked_endpoint_verification_state_sql as _locked_endpoint_verification_state_sql
from .verification_sql import _locked_private_verification_state as _locked_private_verification_state
from .verification_sql import _private_verification_state_sql as _private_verification_state_sql
from .verification_sql import (
    _retired_partition_candidate_nonblocking_sql as _retired_partition_candidate_nonblocking_sql,
)
from .verification_sql import _retired_partition_predecessor_sql as _retired_partition_predecessor_sql
from .verification_sql import _retired_partition_source_contract_sql as _retired_partition_source_contract_sql
from .verification_sql import _retired_partition_source_profile_sql as _retired_partition_source_profile_sql
from .verification_sql import _terminal_twin_successor_filter_sql as _terminal_twin_successor_filter_sql
from .verification_sql import (
    _validated_endpoint_candidate_blocks_admission_sql as _validated_endpoint_candidate_blocks_admission_sql,
)

__all__ = (
    "PROVIDER_DIRECTORY_PROGRESS_COUNTERS_DETAIL",
    "PROVIDER_DIRECTORY_PROGRESS_STAGE_CATALOG",
    "PROVIDER_DIRECTORY_PROGRESS_STAGE_IDS",
    "PROVIDER_DIRECTORY_PROGRESS_STAGE_ID_DETAIL",
    "PROVIDER_DIRECTORY_PROGRESS_STAGE_IMPORT",
    "PROVIDER_DIRECTORY_PROGRESS_STAGE_ORDINAL_DETAIL",
    "PROVIDER_DIRECTORY_PROGRESS_STAGE_PROBE",
    "PROVIDER_DIRECTORY_PROGRESS_STAGE_PUBLISH",
    "PROVIDER_DIRECTORY_PROGRESS_STAGE_SOURCES",
    "SOURCE_CATALOG_STALE_TABLE_MODELS",
    "_EndpointDatasetBatchIdentity",
    "_REVIEWED_PARTITION_GENERATION_METADATA_KEYS",
    "_REVIEWED_SUBSET_GENERATION_METADATA_KEYS",
    "_ResourceWriteIdentity",
    "_TwinRootDatasetProofState",
    "_accumulated_endpoint_dataset_rows",
    "_alohr_graphql_acquisition_contract",
    "_apply_provider_directory_progress_presentation",
    "_assert_compatible_twin_root_baseline",
    "_assert_empty_endpoint_dataset_orphan",
    "_assert_empty_orphan_candidate_identity",
    "_assert_matched_twin_root_dataset_proof",
    "_assert_no_conflicting_endpoint_candidate",
    "_assert_persisted_reviewed_partition_generations",
    "_assert_persisted_reviewed_subset_generations",
    "_assert_practitioner_semantic_projection_as_of",
    "_assert_twin_root_resource_hash_contract",
    "_attach_provider_directory_endpoint_ids",
    "_bulk_export_mode_metrics",
    "_can_limit_accept_more",
    "_candidate_hash_metadata",
    "_candidate_proof_resource_scope",
    "_candidate_with_locked_twin_root_admission",
    "_checkpoint_candidate_dataset_id",
    "_checkpoint_candidate_dataset_sql",
    "_compatibility_storage_source",
    "_compatible_twin_root_baseline",
    "_configured_catalog_protected_source_ids",
    "_current_endpoint_dataset_id",
    "_dataset_proof_resource_scope",
    "_dataset_resource_hash_contract",
    "_dataset_semantic_projection_as_of",
    "_delete_source_catalog_rows_except",
    "_delete_stale_provider_directory_source_catalog",
    "_delete_stale_resource_rows",
    "_delete_stale_rows_with_seen_table",
    "_discard_pagination_guard_connection",
    "_effective_resource_scan_concurrency",
    "_empty_orphan_expected_metadata",
    "_empty_resource_stats",
    "_empty_subset_resource_stats",
    "_endpoint_dataset_batch_identity",
    "_endpoint_dataset_candidate_id",
    "_endpoint_dataset_candidate_metadata",
    "_endpoint_dataset_candidate_upsert_sql",
    "_endpoint_dataset_parent_metadata",
    "_endpoint_dataset_parent_proof_resource_scope",
    "_endpoint_dataset_parent_selected_resources",
    "_endpoint_dataset_state",
    "_endpoint_dataset_write_scope",
    "_endpoint_verification_baseline_count_sql",
    "_ensure_endpoint_dataset_candidate",
    "_env_int",
    "_group_resource_import_sources",
    "_has_bound_resource_scan_checkpoint",
    "_has_empty_locked_candidate",
    "_has_parallel_resource_transport",
    "_incoming_semantic_dataset_rows_by_id",
    "_int_or_default",
    "_is_admitted_profile_progress_written",
    "_is_bool_or_default",
    "_is_embedded_twin_hash_contract_exact",
    "_is_finalized_semantic_outcome_exact",
    "_is_finalized_semantic_twin_proof_exact",
    "_is_finalized_subset_content_exact",
    "_is_nonnegative_resource_count",
    "_is_nonnegative_resource_count_map",
    "_is_ordinary_endpoint_candidate",
    "_is_pagination_checkpoint_mode_enabled",
    "_is_private_candidate_blocking",
    "_is_profile_progress_phase_admitted",
    "_is_publish_corroboration_enabled",
    "_is_resource_fetch_complete_for_publish",
    "_is_reviewed_partition_generation_exact",
    "_is_reviewed_subset_generation_exact",
    "_is_source_catalog_stale_cleanup_enabled",
    "_is_twin_root_proof_hash_exact",
    "_is_twin_root_proof_lineage_exact",
    "_json_text_list",
    "_linked_resource_flush_rows",
    "_lock_endpoint_dataset_candidate_admission",
    "_lock_endpoint_dataset_resource_family",
    "_locked_endpoint_verification_filter_sql",
    "_locked_endpoint_verification_state",
    "_locked_endpoint_verification_state_sql",
    "_locked_private_verification_state",
    "_mark_provider_directory_progress",
    "_merged_semantic_dataset_payload",
    "_open_pagination_checkpoint_guard_connection",
    "_pagination_checkpoint_connection_guard",
    "_pagination_checkpoint_context",
    "_pagination_checkpoint_root_run_id",
    "_pagination_checkpoint_row_mapping",
    "_pagination_checkpoint_scope_identity",
    "_pagination_checkpoint_strategy_version",
    "_pagination_checkpoint_worker_guard",
    "_pagination_url_hash",
    "_partition_fetch_concurrency",
    "_partition_window_concurrency",
    "_persist_compatible_resource_rows",
    "_persist_endpoint_dataset_rows",
    "_persist_provider_directory_progress",
    "_prepared_resource_write_rows",
    "_private_verification_state_sql",
    "_profile_progress_payload",
    "_provider_directory_api_endpoint_row",
    "_provider_directory_endpoint_metadata",
    "_provider_directory_import_progress_pct",
    "_provider_directory_import_progress_scope",
    "_provider_directory_progress_details",
    "_provider_directory_publish_artifact_targets",
    "_provider_directory_publish_target_skipped",
    "_record_bulk_export_fetch_stats",
    "_record_caresource_opaque_cursor_stats",
    "_record_current_version_census_stats",
    "_record_last_updated_partition_stats",
    "_record_page_prefetch_stats",
    "_record_pagination_cooldown_stats",
    "_record_resource_completion",
    "_record_resource_fetch_stats",
    "_reserve_profile_progress",
    "_reset_new_endpoint_candidate",
    "_resolve_protected_catalog_source_ids",
    "_resolved_resource_write_identity",
    "_resource_endpoint_signature",
    "_resource_fetch_completeness_diagnostics",
    "_resource_fetch_diagnostic",
    "_resource_fetch_metric_total",
    "_resource_fetch_timing_diagnostic",
    "_resource_hash_contract_proof_scope",
    "_resource_import_group_key",
    "_resource_rows_with_location_contacts",
    "_retired_partition_candidate_nonblocking_sql",
    "_retired_partition_predecessor_sql",
    "_retired_partition_source_contract_sql",
    "_retired_partition_source_profile_sql",
    "_safe_source_fetch_diagnostic",
    "_sanitized_server_issued_subset_execution_proof",
    "_scoped_partition_source_record",
    "_selected_resources",
    "_selection_with_semantic_projection_as_of",
    "_server_issued_subset_coverage",
    "_server_issued_subset_internal_replay_evidence",
    "_source_resource_fetch_order",
    "_source_resource_scan_concurrency",
    "_terminal_twin_successor_filter_sql",
    "_twin_root_baseline_proof",
    "_twin_root_dataset_proof",
    "_twin_root_dataset_proof_state",
    "_update_source_resource_import_metadata",
    "_upsert_deferred_resource_rows",
    "_upsert_endpoint_dataset_candidate",
    "_upsert_provider_directory_source_rows",
    "_upsert_resource_rows",
    "_validate_current_version_census_lineage",
    "_validate_finalized_content_proof",
    "_validate_finalized_subset_completion_pair",
    "_validate_provider_directory_endpoint_scope",
    "_validate_subset_coverage_totals",
    "_validate_subset_dataset_coverage",
    "_validate_subset_resource_continuation",
    "_validate_subset_resource_coverage",
    "_validate_subset_resource_geometry",
    "_validate_subset_unresolved_coverage",
    "_validated_endpoint_candidate_blocks_admission_sql",
    "_validated_endpoint_dataset_resource_scope",
    "_validated_finalized_stored_proof",
    "_validated_parent_subset_completion_pair",
    "_validated_persisted_subset_completion_pair",
    "_validated_semantic_dataset_payload",
    "_validated_subset_coverage_root",
    "is_provider_directory_publish_target_enabled",
)

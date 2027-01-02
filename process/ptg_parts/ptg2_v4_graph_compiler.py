# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Validated subprocess bridge for the adaptive Rust V4 graph compiler."""

from __future__ import annotations

import asyncio as asyncio
import os as os
from dataclasses import replace as replace

from process.ptg_graph_resource_admission import V4GraphResourceAdmissionError as V4GraphResourceAdmissionError
from process.ptg_parts.live_progress import current_live_progress_context as current_live_progress_context
from process.ptg_parts.live_progress import write_live_progress as write_live_progress
from process.ptg_parts.ptg2_shared_finalize import (
    _finite_process_memory_limit_bytes as _finite_process_memory_limit_bytes,
)
from process.ptg_pipeline.graph_v4.adaptive_layout import _ADAPTIVE_CANDIDATE_FIELDS as _ADAPTIVE_CANDIDATE_FIELDS
from process.ptg_pipeline.graph_v4.adaptive_layout import _ADAPTIVE_COST_FIELDS as _ADAPTIVE_COST_FIELDS
from process.ptg_pipeline.graph_v4.adaptive_layout import _ADAPTIVE_DECISION_FIELDS as _ADAPTIVE_DECISION_FIELDS
from process.ptg_pipeline.graph_v4.adaptive_layout import _ADAPTIVE_DIRECT_FIELDS as _ADAPTIVE_DIRECT_FIELDS
from process.ptg_pipeline.graph_v4.adaptive_layout import _ADAPTIVE_OPTION_FIELDS as _ADAPTIVE_OPTION_FIELDS
from process.ptg_pipeline.graph_v4.adaptive_layout import _ADAPTIVE_PATTERN_FIELDS as _ADAPTIVE_PATTERN_FIELDS
from process.ptg_pipeline.graph_v4.adaptive_layout import (
    _adaptive_layout_evidence_digest as _adaptive_layout_evidence_digest,
)
from process.ptg_pipeline.graph_v4.adaptive_layout import (
    _adaptive_options_from_summary as _adaptive_options_from_summary,
)
from process.ptg_pipeline.graph_v4.adaptive_layout import (
    _adaptive_selected_representation as _adaptive_selected_representation,
)
from process.ptg_pipeline.graph_v4.adaptive_layout import (
    _direct_candidate_from_summary as _direct_candidate_from_summary,
)
from process.ptg_pipeline.graph_v4.adaptive_layout import _is_adaptive_cost_consistent as _is_adaptive_cost_consistent
from process.ptg_pipeline.graph_v4.adaptive_layout import _is_summary_field_enabled as _is_summary_field_enabled
from process.ptg_pipeline.graph_v4.adaptive_layout import (
    _pattern_candidate_from_summary as _pattern_candidate_from_summary,
)
from process.ptg_pipeline.graph_v4.adaptive_layout import _summary_candidate_costs as _summary_candidate_costs
from process.ptg_pipeline.graph_v4.adaptive_layout import _summary_taxonomy_fields as _summary_taxonomy_fields
from process.ptg_pipeline.graph_v4.adaptive_layout import _validate_adaptive_digest as _validate_adaptive_digest
from process.ptg_pipeline.graph_v4.adaptive_layout import _validate_direct_candidate as _validate_direct_candidate
from process.ptg_pipeline.graph_v4.adaptive_layout import _validate_pattern_candidate as _validate_pattern_candidate
from process.ptg_pipeline.graph_v4.adaptive_layout import _validate_taxonomy_witness as _validate_taxonomy_witness
from process.ptg_pipeline.graph_v4.adaptive_layout import _validated_adaptive_candidate as _validated_adaptive_candidate
from process.ptg_pipeline.graph_v4.adaptive_layout import _validated_adaptive_options as _validated_adaptive_options
from process.ptg_pipeline.graph_v4.adaptive_layout import adaptive_layout_decision as adaptive_layout_decision
from process.ptg_pipeline.graph_v4.adaptive_layout import (
    v4_adaptive_layout_decision_from_summary as v4_adaptive_layout_decision_from_summary,
)
from process.ptg_pipeline.graph_v4.adaptive_layout import (
    validate_v4_adaptive_layout_decision as validate_v4_adaptive_layout_decision,
)
from process.ptg_pipeline.graph_v4.manifest_builder import _artifact_manifest as _artifact_manifest
from process.ptg_pipeline.graph_v4.manifest_builder import (
    _authenticate_taxonomy_rule_bundle as _authenticate_taxonomy_rule_bundle,
)
from process.ptg_pipeline.graph_v4.manifest_builder import (
    _build_v4_graph_manifest_shards as _build_v4_graph_manifest_shards,
)
from process.ptg_pipeline.graph_v4.manifest_builder import _checkpoint_binding as _checkpoint_binding
from process.ptg_pipeline.graph_v4.manifest_builder import _checkpoint_payload as _checkpoint_payload
from process.ptg_pipeline.graph_v4.manifest_builder import _is_valid_npi_scope_binding as _is_valid_npi_scope_binding
from process.ptg_pipeline.graph_v4.manifest_builder import _manifest_factor_counts as _manifest_factor_counts
from process.ptg_pipeline.graph_v4.manifest_builder import (
    _normalize_taxonomy_rule_slice as _normalize_taxonomy_rule_slice,
)
from process.ptg_pipeline.graph_v4.manifest_builder import _npi_scope_artifact_manifest as _npi_scope_artifact_manifest
from process.ptg_pipeline.graph_v4.manifest_builder import _npi_scope_binding_digest as _npi_scope_binding_digest
from process.ptg_pipeline.graph_v4.manifest_builder import _npi_scope_metadata as _npi_scope_metadata
from process.ptg_pipeline.graph_v4.manifest_builder import (
    _npi_scope_shard_binding_digest as _npi_scope_shard_binding_digest,
)
from process.ptg_pipeline.graph_v4.manifest_builder import (
    _tax_identity_artifact_manifest as _tax_identity_artifact_manifest,
)
from process.ptg_pipeline.graph_v4.manifest_builder import _tax_manifest_expectation as _tax_manifest_expectation
from process.ptg_pipeline.graph_v4.manifest_builder import (
    _tax_policy_descriptor_sha256 as _tax_policy_descriptor_sha256,
)
from process.ptg_pipeline.graph_v4.manifest_builder import _tax_source_ordinal_digest as _tax_source_ordinal_digest
from process.ptg_pipeline.graph_v4.manifest_builder import _validate_checkpoint as _validate_checkpoint
from process.ptg_pipeline.graph_v4.manifest_builder import (
    _validate_tax_identity_artifact_file as _validate_tax_identity_artifact_file,
)
from process.ptg_pipeline.graph_v4.manifest_builder import (
    _validated_inferred_taxonomy_input as _validated_inferred_taxonomy_input,
)
from process.ptg_pipeline.graph_v4.manifest_builder import _validated_npi_scope_input as _validated_npi_scope_input
from process.ptg_pipeline.graph_v4.manifest_builder import (
    _validated_tax_identity_artifact_counts as _validated_tax_identity_artifact_counts,
)
from process.ptg_pipeline.graph_v4.manifest_builder import (
    _validated_tax_identity_artifact_metadata as _validated_tax_identity_artifact_metadata,
)
from process.ptg_pipeline.graph_v4.manifest_builder import (
    _validated_taxonomy_member_artifact as _validated_taxonomy_member_artifact,
)
from process.ptg_pipeline.graph_v4.manifest_builder import _write_checkpoint as _write_checkpoint
from process.ptg_pipeline.graph_v4.manifest_builder import (
    build_v4_graph_compiler_manifest as build_v4_graph_compiler_manifest,
)
from process.ptg_pipeline.graph_v4.models import _ARTIFACT_FIELD_BY_NAME as _ARTIFACT_FIELD_BY_NAME
from process.ptg_pipeline.graph_v4.models import _NPI_SCOPE_FIELD as _NPI_SCOPE_FIELD
from process.ptg_pipeline.graph_v4.models import _OUTPUT_FILE_BY_NAME as _OUTPUT_FILE_BY_NAME
from process.ptg_pipeline.graph_v4.models import _PG_COPY_HEADER as _PG_COPY_HEADER
from process.ptg_pipeline.graph_v4.models import _PG_COPY_TRAILER as _PG_COPY_TRAILER
from process.ptg_pipeline.graph_v4.models import _PROGRESS_PHASE_BOUNDS as _PROGRESS_PHASE_BOUNDS
from process.ptg_pipeline.graph_v4.models import _PROGRESS_PHASES as _PROGRESS_PHASES
from process.ptg_pipeline.graph_v4.models import (
    _REQUIRED_MEMBERSHIP_SHARD_FIELDS as _REQUIRED_MEMBERSHIP_SHARD_FIELDS,
)
from process.ptg_pipeline.graph_v4.models import _REQUIRED_SHARD_FIELDS as _REQUIRED_SHARD_FIELDS
from process.ptg_pipeline.graph_v4.models import _TAX_IDENTITY_AUTHORITY_CONTRACT as _TAX_IDENTITY_AUTHORITY_CONTRACT
from process.ptg_pipeline.graph_v4.models import (
    _TAX_IDENTITY_CANDIDATE_PREFIX_CONTRACT as _TAX_IDENTITY_CANDIDATE_PREFIX_CONTRACT,
)
from process.ptg_pipeline.graph_v4.models import (
    _TAX_IDENTITY_DICTIONARY_ENTRY_UPPER_BOUND_BYTES as _TAX_IDENTITY_DICTIONARY_ENTRY_UPPER_BOUND_BYTES,
)
from process.ptg_pipeline.graph_v4.models import _TAX_IDENTITY_FIELD as _TAX_IDENTITY_FIELD
from process.ptg_pipeline.graph_v4.models import _TAX_IDENTITY_FORMAT as _TAX_IDENTITY_FORMAT
from process.ptg_pipeline.graph_v4.models import (
    _TAX_IDENTITY_GROUP_ENTRY_UPPER_BOUND_BYTES as _TAX_IDENTITY_GROUP_ENTRY_UPPER_BOUND_BYTES,
)
from process.ptg_pipeline.graph_v4.models import _TAX_IDENTITY_HMAC_CONTRACT as _TAX_IDENTITY_HMAC_CONTRACT
from process.ptg_pipeline.graph_v4.models import (
    _TAX_IDENTITY_NORMALIZATION_CONTRACT as _TAX_IDENTITY_NORMALIZATION_CONTRACT,
)
from process.ptg_pipeline.graph_v4.models import _TAX_IDENTITY_PROJECTION_CONTRACT as _TAX_IDENTITY_PROJECTION_CONTRACT
from process.ptg_pipeline.graph_v4.models import _TAX_IDENTITY_RECORD_BYTES as _TAX_IDENTITY_RECORD_BYTES
from process.ptg_pipeline.graph_v4.models import _TAX_IDENTITY_VERSION as _TAX_IDENTITY_VERSION
from process.ptg_pipeline.graph_v4.models import (
    _TAX_POLICY_DESCRIPTOR_HASH_DOMAIN as _TAX_POLICY_DESCRIPTOR_HASH_DOMAIN,
)
from process.ptg_pipeline.graph_v4.models import _TAX_POLICY_ID as _TAX_POLICY_ID
from process.ptg_pipeline.graph_v4.models import (
    _TAX_SOURCE_IDENTITY_COPY_UPPER_BOUND as _TAX_SOURCE_IDENTITY_COPY_UPPER_BOUND,
)
from process.ptg_pipeline.graph_v4.models import _TAX_SOURCE_ORDINAL_CONTRACT as _TAX_SOURCE_ORDINAL_CONTRACT
from process.ptg_pipeline.graph_v4.models import (
    _TAX_SOURCE_ORDINAL_FIXED_UPPER_BOUND_BYTES as _TAX_SOURCE_ORDINAL_FIXED_UPPER_BOUND_BYTES,
)
from process.ptg_pipeline.graph_v4.models import _TAX_SOURCE_ORDINAL_HASH_DOMAIN as _TAX_SOURCE_ORDINAL_HASH_DOMAIN
from process.ptg_pipeline.graph_v4.models import _TAX_STATE_CODE_BY_NAME as _TAX_STATE_CODE_BY_NAME
from process.ptg_pipeline.graph_v4.models import (
    _V4_GRAPH_MODEL_MEMORY_RESERVE_BYTES as _V4_GRAPH_MODEL_MEMORY_RESERVE_BYTES,
)
from process.ptg_pipeline.graph_v4.models import (
    PTG2_V4_ADAPTIVE_LAYOUT_COST_CONTRACT as PTG2_V4_ADAPTIVE_LAYOUT_COST_CONTRACT,
)
from process.ptg_pipeline.graph_v4.models import (
    PTG2_V4_ADAPTIVE_LAYOUT_DECISION_CONTRACT as PTG2_V4_ADAPTIVE_LAYOUT_DECISION_CONTRACT,
)
from process.ptg_pipeline.graph_v4.models import (
    PTG2_V4_ADAPTIVE_LAYOUT_SELECTION_POLICY as PTG2_V4_ADAPTIVE_LAYOUT_SELECTION_POLICY,
)
from process.ptg_pipeline.graph_v4.models import PTG2_V4_DENSE_MEMBERSHIP_FORMAT as PTG2_V4_DENSE_MEMBERSHIP_FORMAT
from process.ptg_pipeline.graph_v4.models import PTG2_V4_GRAPH_CHECKPOINT_FORMAT as PTG2_V4_GRAPH_CHECKPOINT_FORMAT
from process.ptg_pipeline.graph_v4.models import (
    PTG2_V4_GRAPH_CHECKPOINT_MAX_BYTES as PTG2_V4_GRAPH_CHECKPOINT_MAX_BYTES,
)
from process.ptg_pipeline.graph_v4.models import PTG2_V4_GRAPH_CHECKPOINT_NAME as PTG2_V4_GRAPH_CHECKPOINT_NAME
from process.ptg_pipeline.graph_v4.models import PTG2_V4_GRAPH_COMPILER_BIN_ENV as PTG2_V4_GRAPH_COMPILER_BIN_ENV
from process.ptg_pipeline.graph_v4.models import (
    PTG2_V4_GRAPH_DEFAULT_MAX_CANDIDATE_PATTERN_MEMBERS as PTG2_V4_GRAPH_DEFAULT_MAX_CANDIDATE_PATTERN_MEMBERS,
)
from process.ptg_pipeline.graph_v4.models import (
    PTG2_V4_GRAPH_DEFAULT_MAX_FACTOR_EDGES as PTG2_V4_GRAPH_DEFAULT_MAX_FACTOR_EDGES,
)
from process.ptg_pipeline.graph_v4.models import (
    PTG2_V4_GRAPH_DEFAULT_MAX_INFERRED_TAXONOMY_CANDIDATES as PTG2_V4_GRAPH_DEFAULT_MAX_INFERRED_TAXONOMY_CANDIDATES,
)
from process.ptg_pipeline.graph_v4.models import (
    PTG2_V4_GRAPH_DEFAULT_MAX_MODEL_BYTES as PTG2_V4_GRAPH_DEFAULT_MAX_MODEL_BYTES,
)
from process.ptg_pipeline.graph_v4.models import (
    PTG2_V4_GRAPH_ENCODING_OPTION_NAMES as PTG2_V4_GRAPH_ENCODING_OPTION_NAMES,
)
from process.ptg_pipeline.graph_v4.models import PTG2_V4_GRAPH_ENCODING_POLICY as PTG2_V4_GRAPH_ENCODING_POLICY
from process.ptg_pipeline.graph_v4.models import PTG2_V4_GRAPH_ERROR_TAIL_BYTES as PTG2_V4_GRAPH_ERROR_TAIL_BYTES
from process.ptg_pipeline.graph_v4.models import PTG2_V4_GRAPH_HEARTBEAT_SECONDS as PTG2_V4_GRAPH_HEARTBEAT_SECONDS
from process.ptg_pipeline.graph_v4.models import (
    PTG2_V4_GRAPH_MAX_FACTOR_EDGES_ENV as PTG2_V4_GRAPH_MAX_FACTOR_EDGES_ENV,
)
from process.ptg_pipeline.graph_v4.models import PTG2_V4_GRAPH_MAX_MODEL_BYTES_ENV as PTG2_V4_GRAPH_MAX_MODEL_BYTES_ENV
from process.ptg_pipeline.graph_v4.models import (
    PTG2_V4_GRAPH_SCRATCH_OWNER_BYTES as PTG2_V4_GRAPH_SCRATCH_OWNER_BYTES,
)
from process.ptg_pipeline.graph_v4.models import PTG2_V4_GRAPH_SCRATCH_OWNER_NAME as PTG2_V4_GRAPH_SCRATCH_OWNER_NAME
from process.ptg_pipeline.graph_v4.models import PTG2_V4_GRAPH_SUMMARY_FORMAT as PTG2_V4_GRAPH_SUMMARY_FORMAT
from process.ptg_pipeline.graph_v4.models import PTG2_V4_GRAPH_SUMMARY_MAX_BYTES as PTG2_V4_GRAPH_SUMMARY_MAX_BYTES
from process.ptg_pipeline.graph_v4.models import (
    PTG2_V4_INFERRED_TAXONOMY_CATALOG_CONTRACT as PTG2_V4_INFERRED_TAXONOMY_CATALOG_CONTRACT,
)
from process.ptg_pipeline.graph_v4.models import (
    PTG2_V4_INFERRED_TAXONOMY_INPUT_CONTRACT as PTG2_V4_INFERRED_TAXONOMY_INPUT_CONTRACT,
)
from process.ptg_pipeline.graph_v4.models import (
    PTG2_V4_INFERRED_TAXONOMY_VECTOR_FORMAT as PTG2_V4_INFERRED_TAXONOMY_VECTOR_FORMAT,
)
from process.ptg_pipeline.graph_v4.models import PTG2_V4_NPI_SCOPE_ARTIFACT_FORMAT as PTG2_V4_NPI_SCOPE_ARTIFACT_FORMAT
from process.ptg_pipeline.graph_v4.models import (
    PTG2_V4_NPI_SCOPE_BINDING_CONTRACT as PTG2_V4_NPI_SCOPE_BINDING_CONTRACT,
)
from process.ptg_pipeline.graph_v4.models import (
    PTG2_V4_NPI_SCOPE_BINDING_HASH_DOMAIN as PTG2_V4_NPI_SCOPE_BINDING_HASH_DOMAIN,
)
from process.ptg_pipeline.graph_v4.models import PTG2_V4_NPI_SCOPE_FORMAT as PTG2_V4_NPI_SCOPE_FORMAT
from process.ptg_pipeline.graph_v4.models import (
    PTG2_V4_NPI_SCOPE_RETENTION_CONTRACT as PTG2_V4_NPI_SCOPE_RETENTION_CONTRACT,
)
from process.ptg_pipeline.graph_v4.models import (
    PTG2_V4_NPI_SCOPE_SHARD_BINDING_CONTRACT as PTG2_V4_NPI_SCOPE_SHARD_BINDING_CONTRACT,
)
from process.ptg_pipeline.graph_v4.models import (
    PTG2_V4_NPI_SCOPE_SHARD_BINDING_HASH_DOMAIN as PTG2_V4_NPI_SCOPE_SHARD_BINDING_HASH_DOMAIN,
)
from process.ptg_pipeline.graph_v4.models import PTG2_V4_PROGRESS_MAX_LINE_BYTES as PTG2_V4_PROGRESS_MAX_LINE_BYTES
from process.ptg_pipeline.graph_v4.models import PTG2_V4_PROGRESS_PREFIX as PTG2_V4_PROGRESS_PREFIX
from process.ptg_pipeline.graph_v4.models import PTG2_V4_PROGRESS_VERSION as PTG2_V4_PROGRESS_VERSION
from process.ptg_pipeline.graph_v4.models import PTG2_V4_SHARED_FORMAT_VERSION as PTG2_V4_SHARED_FORMAT_VERSION
from process.ptg_pipeline.graph_v4.models import V4GraphCompilationResult as V4GraphCompilationResult
from process.ptg_pipeline.graph_v4.models import V4GraphNpiScopePreparation as V4GraphNpiScopePreparation
from process.ptg_pipeline.graph_v4.models import V4GraphOutputArtifact as V4GraphOutputArtifact
from process.ptg_pipeline.graph_v4.models import _canonical_json_bytes as _canonical_json_bytes
from process.ptg_pipeline.graph_v4.models import _compiler_output_owner_path as _compiler_output_owner_path
from process.ptg_pipeline.graph_v4.models import _CompilerProgressState as _CompilerProgressState
from process.ptg_pipeline.graph_v4.models import _CompilerSummaryExpectation as _CompilerSummaryExpectation
from process.ptg_pipeline.graph_v4.models import _create_compiler_output as _create_compiler_output
from process.ptg_pipeline.graph_v4.models import (
    _default_max_estimated_model_bytes as _default_max_estimated_model_bytes,
)
from process.ptg_pipeline.graph_v4.models import _effective_compiler_options as _effective_compiler_options
from process.ptg_pipeline.graph_v4.models import _length_prefixed_digest_field as _length_prefixed_digest_field
from process.ptg_pipeline.graph_v4.models import _length_prefixed_sha256 as _length_prefixed_sha256
from process.ptg_pipeline.graph_v4.models import _load_json_bytes as _load_json_bytes
from process.ptg_pipeline.graph_v4.models import _positive_env_int as _positive_env_int
from process.ptg_pipeline.graph_v4.models import _private_scratch_child as _private_scratch_child
from process.ptg_pipeline.graph_v4.models import _regular_file_without_symlink as _regular_file_without_symlink
from process.ptg_pipeline.graph_v4.models import (
    _resource_admission_option_defaults as _resource_admission_option_defaults,
)
from process.ptg_pipeline.graph_v4.models import _sha256_file as _sha256_file
from process.ptg_pipeline.graph_v4.models import _strict_json_object as _strict_json_object
from process.ptg_pipeline.graph_v4.models import _strict_nonnegative_int as _strict_nonnegative_int
from process.ptg_pipeline.graph_v4.models import _strict_sha256 as _strict_sha256
from process.ptg_pipeline.graph_v4.models import _validate_compiler_output_owner as _validate_compiler_output_owner
from process.ptg_pipeline.graph_v4.models import v4_graph_encoding_policy as v4_graph_encoding_policy
from process.ptg_pipeline.graph_v4.npi_scope import _AuthenticatedReadStream as _AuthenticatedReadStream
from process.ptg_pipeline.graph_v4.npi_scope import _completed_npi_scope_preparation as _completed_npi_scope_preparation
from process.ptg_pipeline.graph_v4.npi_scope import _is_same_file_identity as _is_same_file_identity
from process.ptg_pipeline.graph_v4.npi_scope import (
    _normalized_source_npi_scope_entries as _normalized_source_npi_scope_entries,
)
from process.ptg_pipeline.graph_v4.npi_scope import _npi_scope_run_files as _npi_scope_run_files
from process.ptg_pipeline.graph_v4.npi_scope import _npi_scope_shards as _npi_scope_shards
from process.ptg_pipeline.graph_v4.npi_scope import _NpiScopeRunFiles as _NpiScopeRunFiles
from process.ptg_pipeline.graph_v4.npi_scope import _open_authenticated_reciprocal as _open_authenticated_reciprocal
from process.ptg_pipeline.graph_v4.npi_scope import _open_reciprocal_descriptor as _open_reciprocal_descriptor
from process.ptg_pipeline.graph_v4.npi_scope import _read_npi_scope_summary as _read_npi_scope_summary
from process.ptg_pipeline.graph_v4.npi_scope import _rebuilt_npi_scopes as _rebuilt_npi_scopes
from process.ptg_pipeline.graph_v4.npi_scope import _run_npi_scope_process as _run_npi_scope_process
from process.ptg_pipeline.graph_v4.npi_scope import _source_shard_id as _source_shard_id
from process.ptg_pipeline.graph_v4.npi_scope import _validate_reciprocal_header as _validate_reciprocal_header
from process.ptg_pipeline.graph_v4.npi_scope import _wait_npi_scope_process as _wait_npi_scope_process
from process.ptg_pipeline.graph_v4.npi_scope import _write_npi_scope_from_reciprocal as _write_npi_scope_from_reciprocal
from process.ptg_pipeline.graph_v4.npi_scope import _write_npi_scope_manifest as _write_npi_scope_manifest
from process.ptg_pipeline.graph_v4.npi_scope import _write_npi_scope_rows as _write_npi_scope_rows
from process.ptg_pipeline.graph_v4.npi_scope import (
    prepare_provider_graph_v4_npi_scope_rust as prepare_provider_graph_v4_npi_scope_rust,
)
from process.ptg_pipeline.graph_v4.npi_scope import prepare_v4_npi_scope as prepare_v4_npi_scope
from process.ptg_pipeline.graph_v4.prefix_diagnostics import (
    _has_inconsistent_prefix_totals as _has_inconsistent_prefix_totals,
)
from process.ptg_pipeline.graph_v4.prefix_diagnostics import _has_prefix_owner_values as _has_prefix_owner_values
from process.ptg_pipeline.graph_v4.prefix_diagnostics import _has_work_overflow as _has_work_overflow
from process.ptg_pipeline.graph_v4.prefix_diagnostics import _observe_counter as _observe_counter
from process.ptg_pipeline.graph_v4.prefix_diagnostics import _online_prefix_owner as _online_prefix_owner
from process.ptg_pipeline.graph_v4.prefix_diagnostics import _OnlinePrefixOwner as _OnlinePrefixOwner
from process.ptg_pipeline.graph_v4.prefix_diagnostics import _prefix_counts as _prefix_counts
from process.ptg_pipeline.graph_v4.prefix_diagnostics import _prefix_group_npi_work as _prefix_group_npi_work
from process.ptg_pipeline.graph_v4.prefix_diagnostics import (
    _prefix_group_npi_work_by_dimension as _prefix_group_npi_work_by_dimension,
)
from process.ptg_pipeline.graph_v4.prefix_diagnostics import _prefix_source_work as _prefix_source_work
from process.ptg_pipeline.graph_v4.prefix_diagnostics import _prefix_work_by_dimension as _prefix_work_by_dimension
from process.ptg_pipeline.graph_v4.prefix_diagnostics import _PrefixCounts as _PrefixCounts
from process.ptg_pipeline.graph_v4.prefix_diagnostics import _PrefixDiagnosticContext as _PrefixDiagnosticContext
from process.ptg_pipeline.graph_v4.prefix_diagnostics import (
    _validate_npi_pattern_diagnostics as _validate_npi_pattern_diagnostics,
)
from process.ptg_pipeline.graph_v4.prefix_diagnostics import (
    _validate_online_prefix_owner as _validate_online_prefix_owner,
)
from process.ptg_pipeline.graph_v4.prefix_diagnostics import (
    _validate_prefix_diagnostics as _validate_prefix_diagnostics,
)
from process.ptg_pipeline.graph_v4.prefix_diagnostics import _validate_prefix_totals as _validate_prefix_totals
from process.ptg_pipeline.graph_v4.prefix_diagnostics import (
    _validate_worst_prefix_owner as _validate_worst_prefix_owner,
)
from process.ptg_pipeline.graph_v4.prefix_diagnostics import _worst_prefix_owner as _worst_prefix_owner
from process.ptg_pipeline.graph_v4.prefix_diagnostics import _WorstPrefixOwner as _WorstPrefixOwner
from process.ptg_pipeline.graph_v4.progress_and_copy import _consume_compiler_stderr as _consume_compiler_stderr
from process.ptg_pipeline.graph_v4.progress_and_copy import _consume_pg_binary_field as _consume_pg_binary_field
from process.ptg_pipeline.graph_v4.progress_and_copy import _count_pg_binary_rows as _count_pg_binary_rows
from process.ptg_pipeline.graph_v4.progress_and_copy import _emit_compile_progress as _emit_compile_progress
from process.ptg_pipeline.graph_v4.progress_and_copy import _emit_npi_scope_progress as _emit_npi_scope_progress
from process.ptg_pipeline.graph_v4.progress_and_copy import _iter_pg_binary_rows as _iter_pg_binary_rows
from process.ptg_pipeline.graph_v4.progress_and_copy import (
    _publish_compiler_progress_state as _publish_compiler_progress_state,
)
from process.ptg_pipeline.graph_v4.progress_and_copy import _read_bounded as _read_bounded
from process.ptg_pipeline.graph_v4.progress_and_copy import _read_error_tail as _read_error_tail
from process.ptg_pipeline.graph_v4.progress_and_copy import (
    _read_prefix_override_metadata as _read_prefix_override_metadata,
)
from process.ptg_pipeline.graph_v4.progress_and_copy import (
    _resolve_v4_graph_compiler_binary as _resolve_v4_graph_compiler_binary,
)
from process.ptg_pipeline.graph_v4.progress_and_copy import _summary_path as _summary_path
from process.ptg_pipeline.graph_v4.progress_and_copy import _terminate_process as _terminate_process
from process.ptg_pipeline.graph_v4.progress_and_copy import (
    _validate_reference_manifest as _validate_reference_manifest,
)
from process.ptg_pipeline.graph_v4.runner import compile_provider_graph_v4_rust as compile_provider_graph_v4_rust
from process.ptg_pipeline.graph_v4.summary_validation import _normalize_observe_counters as _normalize_observe_counters
from process.ptg_pipeline.graph_v4.summary_validation import _normalized_observe_value as _normalized_observe_value
from process.ptg_pipeline.graph_v4.summary_validation import _validate_compiler_summary as _validate_compiler_summary
from process.ptg_pipeline.graph_v4.summary_validation import (
    _validate_tax_identity_summary as _validate_tax_identity_summary,
)
from process.ptg_pipeline.graph_v4.summary_validation import (
    _validate_tax_source_binding as _validate_tax_source_binding,
)
from process.ptg_pipeline.graph_v4.summary_validation import (
    _validate_tax_summary_contract as _validate_tax_summary_contract,
)
from process.ptg_pipeline.graph_v4.summary_validation import (
    _validate_tax_summary_counts as _validate_tax_summary_counts,
)

__all__ = [
    "PTG2_V4_GRAPH_COMPILER_BIN_ENV",
    "PTG2_V4_GRAPH_ENCODING_POLICY",
    "V4GraphCompilationResult",
    "V4GraphNpiScopePreparation",
    "V4GraphOutputArtifact",
    "V4GraphResourceAdmissionError",
    "build_v4_graph_compiler_manifest",
    "compile_provider_graph_v4_rust",
    "prepare_provider_graph_v4_npi_scope_rust",
]

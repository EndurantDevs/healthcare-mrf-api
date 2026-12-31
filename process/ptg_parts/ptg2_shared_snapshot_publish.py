# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""End-to-end physical publication for strict shared-block PTG V3."""

from __future__ import annotations

import asyncio
import hashlib as hashlib
import hmac as hmac
import json as json
import os as os
import re as re
import shutil as shutil
import stat as stat
import struct as struct
import sys as sys
import tempfile
import time
import uuid as uuid
from collections.abc import Callable, Iterable, Mapping
from contextlib import nullcontext
from pathlib import Path
from typing import Any

from sqlalchemy.ext.asyncio import create_async_engine as create_async_engine
from sqlalchemy.pool import NullPool as NullPool

from api.ptg2_code_filters import INFERRED_PROVIDER_TAXONOMY_RULES as INFERRED_PROVIDER_TAXONOMY_RULES
from db.connection import db
from process.ptg_parts.db_tables import _quote_ident as _quote_ident
from process.ptg_parts.ptg2_block_build_pins import SharedBlockBuildPinLease as SharedBlockBuildPinLease
from process.ptg_parts.ptg2_block_build_pins import delete_shared_block_build_pins as delete_shared_block_build_pins
from process.ptg_parts.ptg2_invalid_price_exclusion import (
    validate_invalid_price_exclusion_evidence,
)
from process.ptg_parts.ptg2_lifecycle_lock import (
    acquire_ptg2_source_lifecycle_lock as acquire_ptg2_source_lifecycle_lock,
)
from process.ptg_parts.ptg2_lifecycle_lock import ptg2_lifecycle_transaction as ptg2_lifecycle_transaction
from process.ptg_parts.ptg2_lifecycle_lock import run_with_ptg2_lifecycle_retry as run_with_ptg2_lifecycle_retry
from process.ptg_parts.ptg2_provider_quarantine import (
    validate_provider_identifier_quarantine,
)
from process.ptg_parts.ptg2_schema import resolve_ptg2_schema
from process.ptg_parts.ptg2_shared_audit import publish_shared_audit_sample
from process.ptg_parts.ptg2_shared_audit import sealed_audit_sample_metadata as sealed_audit_sample_metadata
from process.ptg_parts.ptg2_shared_audit import sealed_or_published_audit_metadata as sealed_or_published_audit_metadata
from process.ptg_parts.ptg2_shared_blocks import PTG2_V3_COLD_LOOKUP_CONTRACT as PTG2_V3_COLD_LOOKUP_CONTRACT
from process.ptg_parts.ptg2_shared_blocks import (
    PTG2_V3_PRICE_MEMBERSHIP_SEMANTICS as PTG2_V3_PRICE_MEMBERSHIP_SEMANTICS,
)
from process.ptg_parts.ptg2_shared_blocks import (
    PTG2_V3_SERVING_MULTIPLICITY_SEMANTICS,
    PTG2_V3_SHARED_GENERATION,
    SharedLayoutBuildOwnership,
    _validate_authoritative_mapping_summary,
    seal_shared_layout,
    shared_support_digest,
    summarize_native_v4_finalizer_mappings,
    summarize_shared_snapshot_mappings,
    touch_shared_layout_build,
)
from process.ptg_parts.ptg2_shared_blocks import PTG2_V3_SHARED_BLOCK_LAYOUT as PTG2_V3_SHARED_BLOCK_LAYOUT
from process.ptg_parts.ptg2_shared_blocks import SharedBlockReference as SharedBlockReference
from process.ptg_parts.ptg2_shared_finalize import (
    PTG2_V3_DURABLE_SCRATCH_DURABILITY,
    PTG2_V3_EPHEMERAL_SCRATCH_DURABILITY,
    OwnedServingRunInputs,
    observe_v3_finalizer_progress,
    run_v3_direct_finalizer,
)
from process.ptg_parts.ptg2_shared_graph import SharedGraphConversionResult as SharedGraphConversionResult
from process.ptg_parts.ptg2_shared_price import (
    PTG2_V3_PRICE_KEY_ORDER,
    PreparedSharedPriceArtifacts,
    _await_cleanup_task,
    cleanup_prepared_shared_price_artifacts,
    export_shared_price_key_map,
    observe_shared_price_progress,
    publish_shared_price_artifacts,
)
from process.ptg_parts.ptg2_shared_price import PreparedSharedPriceKeyMap as PreparedSharedPriceKeyMap
from process.ptg_parts.ptg2_shared_price import prepare_shared_price_artifacts as prepare_shared_price_artifacts
from process.ptg_parts.ptg2_shared_publish import SharedBlockCopyMetrics as SharedBlockCopyMetrics
from process.ptg_parts.ptg2_shared_publish import V4CASBlockStagePublication as V4CASBlockStagePublication
from process.ptg_parts.ptg2_shared_publish import _copy_binary_file_to_stage as _copy_binary_file_to_stage
from process.ptg_parts.ptg2_shared_publish import _publish_v4_cas_in_session as _publish_v4_cas_in_session
from process.ptg_parts.ptg2_shared_publish import (
    _validated_coverage_scope_id,
    publish_shared_finalizer_dictionaries,
    publish_shared_graph,
)
from process.ptg_parts.ptg2_shared_publish import copy_shared_block_binary_file as copy_shared_block_binary_file
from process.ptg_parts.ptg2_shared_publish import create_shared_block_stage as create_shared_block_stage
from process.ptg_parts.ptg2_shared_publish import prepare_v4_cas_block_stage as prepare_v4_cas_block_stage
from process.ptg_parts.ptg2_shared_publish import publish_shared_block_stage as publish_shared_block_stage
from process.ptg_parts.ptg2_shared_publish import shared_block_stage_name as shared_block_stage_name
from process.ptg_parts.ptg2_shared_publish import (
    shared_graph_bundles_from_artifacts as shared_graph_bundles_from_artifacts,
)
from process.ptg_parts.ptg2_shared_reuse import SharedLogicalPlanScope as SharedLogicalPlanScope
from process.ptg_parts.ptg2_shared_reuse import (
    SharedPhysicalArtifactIdentity,
    normalized_full_rebuild_scope_digest,
    shared_layout_support_digest,
)
from process.ptg_parts.ptg2_shared_reuse import SharedSnapshotSourceAssignment as SharedSnapshotSourceAssignment
from process.ptg_parts.ptg2_shared_reuse import (
    deterministic_source_key_assignments as deterministic_source_key_assignments,
)
from process.ptg_parts.ptg2_shared_reuse import shared_source_set_metadata as shared_source_set_metadata
from process.ptg_parts.ptg2_snapshot_candidates import attach_snapshot_candidates as attach_snapshot_candidates
from process.ptg_parts.ptg2_snapshot_candidates import copy_snapshot_candidate as copy_snapshot_candidate
from process.ptg_parts.ptg2_snapshot_candidates import snapshot_candidate_reads as snapshot_candidate_reads
from process.ptg_parts.ptg2_snapshot_sources_tx import SnapshotSourcesTxContext as SnapshotSourcesTxContext
from process.ptg_parts.ptg2_snapshot_sources_tx import (
    publish_snapshot_sources_with_retry as publish_snapshot_sources_with_retry,
)
from process.ptg_parts.ptg2_source_witness_store import publish_shared_source_witness
from process.ptg_parts.ptg2_tax_identity_source_artifact import (
    prepare_tax_identity_source_projection as prepare_tax_identity_source_projection,
)
from process.ptg_parts.ptg2_tax_identity_source_projection import (
    TaxIdentitySourcePublication as TaxIdentitySourcePublication,
)
from process.ptg_parts.ptg2_tax_identity_source_publish import (
    publish_staged_tax_identity_source_projection as publish_staged_tax_identity_source_projection,
)
from process.ptg_parts.ptg2_tax_identity_source_stage import (
    stage_tax_identity_source_projection as stage_tax_identity_source_projection,
)
from process.ptg_parts.ptg2_v4_audit import publish_v4_audit_sample
from process.ptg_parts.ptg2_v4_finalizer_map_sidecars import (
    PackedMapNativeReceipt as PackedMapNativeReceipt,
)
from process.ptg_parts.ptg2_v4_finalizer_maps import (
    PTG2_V4_FINALIZER_MAP_CONTRACT,
)
from process.ptg_parts.ptg2_v4_graph_compiler import V4GraphCompilationResult as V4GraphCompilationResult
from process.ptg_parts.ptg2_v4_graph_compiler import V4GraphNpiScopePreparation as V4GraphNpiScopePreparation
from process.ptg_parts.ptg2_v4_graph_compiler import compile_provider_graph_v4_rust as compile_provider_graph_v4_rust
from process.ptg_parts.ptg2_v4_graph_compiler import (
    prepare_provider_graph_v4_npi_scope_rust as prepare_provider_graph_v4_npi_scope_rust,
)
from process.ptg_parts.ptg2_v4_graph_compiler import (
    v4_adaptive_layout_decision_from_summary as v4_adaptive_layout_decision_from_summary,
)
from process.ptg_parts.ptg2_v4_snapshot_maps import PTG2_V4_GRAPH_DIAGNOSTIC_FIELDS as PTG2_V4_GRAPH_DIAGNOSTIC_FIELDS
from process.ptg_parts.ptg2_v4_snapshot_maps import PTG2_V4_GRAPH_RESOURCE_FIELDS as PTG2_V4_GRAPH_RESOURCE_FIELDS
from process.ptg_parts.ptg2_v4_snapshot_maps import PTG2_V4_NPI_TABLE as PTG2_V4_NPI_TABLE
from process.ptg_parts.ptg2_v4_snapshot_maps import (
    PTG2_V4_SHARED_GENERATION,
    seal_v4_shared_layout,
    touch_v4_shared_layout_build,
)
from process.ptg_parts.ptg2_v4_snapshot_maps import V4SnapshotMapSummary as V4SnapshotMapSummary
from process.ptg_parts.ptg2_v4_snapshot_maps import (
    lock_v4_shared_layout_for_map_write as lock_v4_shared_layout_for_map_write,
)
from process.ptg_parts.ptg2_v4_snapshot_maps import publish_v4_heavy_owners as publish_v4_heavy_owners
from process.ptg_parts.ptg2_v4_snapshot_maps import publish_v4_relation_manifests as publish_v4_relation_manifests
from process.ptg_parts.ptg2_v4_snapshot_maps import publish_v4_snapshot_maps as publish_v4_snapshot_maps
from process.ptg_parts.ptg2_v4_stale_metadata_fence import (
    lock_writable_snapshot as lock_writable_snapshot,
)
from process.ptg_parts.ptg2_v4_taxonomy_candidates import V4InferredTaxonomyPublication as V4InferredTaxonomyPublication
from process.ptg_parts.ptg2_v4_taxonomy_candidates import (
    publish_prepared_v4_inferred_taxonomy_candidates as publish_prepared_v4_inferred_taxonomy_candidates,
)
from process.ptg_parts.ptg2_v4_taxonomy_candidates import (
    stage_v4_inferred_taxonomy_compiler_copy as stage_v4_inferred_taxonomy_compiler_copy,
)
from process.ptg_parts.rust_scanner import (
    convert_membership_shards_to_shared_graph_rust as convert_membership_shards_to_shared_graph_rust,
)
from process.ptg_pipeline.publish import _FINALIZER_STAGE_NAME_DOMAIN as _FINALIZER_STAGE_NAME_DOMAIN
from process.ptg_pipeline.publish import (
    _REQUIRED_OBJECT_KINDS,
    _REQUIRED_PRICE_OBJECT_KINDS,
    SharedSnapshotPublication,
    _compile_v4_provider_graph,
    _convert_shared_graph_natively,
    _EarlyFinalizerInputs,
    _export_provider_set_key_map,
    _finalizer_block_stage_name,
    _FinalizerBlockStageRequest,
    _integer,
    _mapping,
    _MeasuredPublicationProgress,
    _physical_serving_index,
    _prepare_price_with_early_finalizer,
    _PreparedFinalizer,
    _PreparedPricePublication,
    _progress_callback_kwargs,
    _publish_finalizer_block_stage,
    _publish_v4_graph,
    _run_independent_publication_lanes,
    _seal_with_retry,
    _sealed_or_published_audit_metadata,
    _sealed_shared_serving_index,
    _taxonomy_copy_complete,
    _V4GraphCoordinates,
    delete_unpublished_shared_v3_snapshot_sources,
    delete_unpublished_snapshot_sources,
    publish_shared_v3_snapshot_sources,
    validate_reused_shared_v3_snapshot_sources,
    validate_reused_snapshot_sources,
)
from process.ptg_pipeline.publish import _V4_DICTIONARY_BATCH_CONTRACT as _V4_DICTIONARY_BATCH_CONTRACT
from process.ptg_pipeline.publish import _V4_DICTIONARY_DEFAULT_RANGE_ROWS as _V4_DICTIONARY_DEFAULT_RANGE_ROWS
from process.ptg_pipeline.publish import _V4_DICTIONARY_ESTIMATED_ROW_BYTES as _V4_DICTIONARY_ESTIMATED_ROW_BYTES
from process.ptg_pipeline.publish import _V4_DICTIONARY_FALLBACK_RANGE_ROWS as _V4_DICTIONARY_FALLBACK_RANGE_ROWS
from process.ptg_pipeline.publish import (
    _V4_DICTIONARY_FIXED_WORK_OVERHEAD_BYTES as _V4_DICTIONARY_FIXED_WORK_OVERHEAD_BYTES,
)
from process.ptg_pipeline.publish import _V4_DICTIONARY_HEARTBEAT_SECONDS as _V4_DICTIONARY_HEARTBEAT_SECONDS
from process.ptg_pipeline.publish import (
    _V4_DICTIONARY_MAX_ESTIMATED_ROW_WORK_BYTES as _V4_DICTIONARY_MAX_ESTIMATED_ROW_WORK_BYTES,
)
from process.ptg_pipeline.publish import (
    _V4_DICTIONARY_PUBLICATION_BATCH_CONTRACT as _V4_DICTIONARY_PUBLICATION_BATCH_CONTRACT,
)
from process.ptg_pipeline.publish import (
    _V4_DICTIONARY_RECOVERY_STATEMENT_SECONDS as _V4_DICTIONARY_RECOVERY_STATEMENT_SECONDS,
)
from process.ptg_pipeline.publish import _V4_DICTIONARY_SLOW_STATEMENT_SECONDS as _V4_DICTIONARY_SLOW_STATEMENT_SECONDS
from process.ptg_pipeline.publish import _V4_TAX_AUTHORITY_CONTRACT as _V4_TAX_AUTHORITY_CONTRACT
from process.ptg_pipeline.publish import _V4_TAX_CANDIDATE_PREFIX_CONTRACT as _V4_TAX_CANDIDATE_PREFIX_CONTRACT
from process.ptg_pipeline.publish import _V4_TAX_CONTENT_DOMAIN as _V4_TAX_CONTENT_DOMAIN
from process.ptg_pipeline.publish import _V4_TAX_HMAC_CONTRACT as _V4_TAX_HMAC_CONTRACT
from process.ptg_pipeline.publish import _V4_TAX_IDENTITY_MANIFEST_CONTRACT as _V4_TAX_IDENTITY_MANIFEST_CONTRACT
from process.ptg_pipeline.publish import _V4_TAX_IDENTITY_PROJECTION_CONTRACT as _V4_TAX_IDENTITY_PROJECTION_CONTRACT
from process.ptg_pipeline.publish import _V4_TAX_NORMALIZATION_CONTRACT as _V4_TAX_NORMALIZATION_CONTRACT
from process.ptg_pipeline.publish import _V4_TAX_POLICY_DESCRIPTOR_DOMAIN as _V4_TAX_POLICY_DESCRIPTOR_DOMAIN
from process.ptg_pipeline.publish import _V4_TAX_POLICY_ID as _V4_TAX_POLICY_ID
from process.ptg_pipeline.publish import _V4_TAX_SOURCE_ORDINAL_CONTRACT as _V4_TAX_SOURCE_ORDINAL_CONTRACT
from process.ptg_pipeline.publish import _V4_TAX_SOURCE_ORDINAL_DOMAIN as _V4_TAX_SOURCE_ORDINAL_DOMAIN
from process.ptg_pipeline.publish import _V4_TAX_STATE_CODE as _V4_TAX_STATE_CODE
from process.ptg_pipeline.publish import _V4_TAX_SUMMARY_FIELDS as _V4_TAX_SUMMARY_FIELDS
from process.ptg_pipeline.publish import _append_v4_tax_group_digest as _append_v4_tax_group_digest
from process.ptg_pipeline.publish import (
    _attach_v4_dictionary_publication_contract as _attach_v4_dictionary_publication_contract,
)
from process.ptg_pipeline.publish import _authenticated_v4_copy_file as _authenticated_v4_copy_file
from process.ptg_pipeline.publish import _await_v4_dictionary_statement as _await_v4_dictionary_statement
from process.ptg_pipeline.publish import _can_delete_unpublished_sources as _can_delete_unpublished_sources
from process.ptg_pipeline.publish import _cancel_price_pipeline_tasks as _cancel_price_pipeline_tasks
from process.ptg_pipeline.publish import _cleanup_v4_dictionary_attempt as _cleanup_v4_dictionary_attempt
from process.ptg_pipeline.publish import _cleanup_v4_graph_inputs as _cleanup_v4_graph_inputs
from process.ptg_pipeline.publish import _close_v4_taxonomy_scope as _close_v4_taxonomy_scope
from process.ptg_pipeline.publish import _complete_early_finalizer_pipeline as _complete_early_finalizer_pipeline
from process.ptg_pipeline.publish import _complete_price_without_finalizer as _complete_price_without_finalizer
from process.ptg_pipeline.publish import _completed_prepared_price as _completed_prepared_price
from process.ptg_pipeline.publish import _copy_authenticated_v4_compiler_input as _copy_authenticated_v4_compiler_input
from process.ptg_pipeline.publish import _copy_finalizer_block as _copy_finalizer_block
from process.ptg_pipeline.publish import _copy_finalizer_lane as _copy_finalizer_lane
from process.ptg_pipeline.publish import _copy_v4_taxonomy_scope as _copy_v4_taxonomy_scope
from process.ptg_pipeline.publish import _count_v4_target_keys as _count_v4_target_keys
from process.ptg_pipeline.publish import (
    _delete_unbound_snapshot_source_metadata as _delete_unbound_snapshot_source_metadata,
)
from process.ptg_pipeline.publish import _drop_finalizer_block_stage as _drop_finalizer_block_stage
from process.ptg_pipeline.publish import _drop_v4_dictionary_stages as _drop_v4_dictionary_stages
from process.ptg_pipeline.publish import _EarlyFinalizerResult as _EarlyFinalizerResult
from process.ptg_pipeline.publish import _export_price_map_and_run_finalizer as _export_price_map_and_run_finalizer
from process.ptg_pipeline.publish import _finalizer_block_stage_guard as _finalizer_block_stage_guard
from process.ptg_pipeline.publish import _FinalizerBlockPublicationResult as _FinalizerBlockPublicationResult
from process.ptg_pipeline.publish import _has_expected_v4_tax_contract as _has_expected_v4_tax_contract
from process.ptg_pipeline.publish import _has_out_of_range_dictionary_key as _has_out_of_range_dictionary_key
from process.ptg_pipeline.publish import _insert_v4_sparse_batch as _insert_v4_sparse_batch
from process.ptg_pipeline.publish import _insert_v4_tax_manifest as _insert_v4_tax_manifest
from process.ptg_pipeline.publish import _iter_v4_block_references as _iter_v4_block_references
from process.ptg_pipeline.publish import (
    _logical_snapshot_source_set_update_sql as _logical_snapshot_source_set_update_sql,
)
from process.ptg_pipeline.publish import _matching_v4_sparse_batch_count as _matching_v4_sparse_batch_count
from process.ptg_pipeline.publish import _normalized_v4_target_key as _normalized_v4_target_key
from process.ptg_pipeline.publish import _output_file as _output_file
from process.ptg_pipeline.publish import _parse_v4_reference_line as _parse_v4_reference_line
from process.ptg_pipeline.publish import _persist_logical_snapshot_source_set as _persist_logical_snapshot_source_set
from process.ptg_pipeline.publish import _physical_finalizer_fields as _physical_finalizer_fields
from process.ptg_pipeline.publish import _physical_provider_graph as _physical_provider_graph
from process.ptg_pipeline.publish import _prepare_v4_taxonomy_compiler_input as _prepare_v4_taxonomy_compiler_input
from process.ptg_pipeline.publish import _PreparedPriceKeyFuture as _PreparedPriceKeyFuture
from process.ptg_pipeline.publish import _publish_finalizer_stage_mappings as _publish_finalizer_stage_mappings
from process.ptg_pipeline.publish import _publish_packed_finalizer_block_stage as _publish_packed_finalizer_block_stage
from process.ptg_pipeline.publish import _publish_prepared_price_with_timing as _publish_prepared_price_with_timing
from process.ptg_pipeline.publish import _publish_v4_dense_dictionary_ranges as _publish_v4_dense_dictionary_ranges
from process.ptg_pipeline.publish import _publish_v4_dictionaries_and_maps as _publish_v4_dictionaries_and_maps
from process.ptg_pipeline.publish import _publish_v4_dictionary_range as _publish_v4_dictionary_range
from process.ptg_pipeline.publish import _publish_v4_dictionary_stage_ranges as _publish_v4_dictionary_stage_ranges
from process.ptg_pipeline.publish import _publish_v4_sparse_batch as _publish_v4_sparse_batch
from process.ptg_pipeline.publish import (
    _publish_v4_sparse_dictionary_stage_ranges as _publish_v4_sparse_dictionary_stage_ranges,
)
from process.ptg_pipeline.publish import _publish_v4_sparse_ranges as _publish_v4_sparse_ranges
from process.ptg_pipeline.publish import _publish_v4_tax_group_ranges as _publish_v4_tax_group_ranges
from process.ptg_pipeline.publish import _publish_v4_tax_identity_manifest as _publish_v4_tax_identity_manifest
from process.ptg_pipeline.publish import _queue_failed_v4_graph_blocks as _queue_failed_v4_graph_blocks
from process.ptg_pipeline.publish import _reject_v4_dictionary_extra_keys as _reject_v4_dictionary_extra_keys
from process.ptg_pipeline.publish import _require_v4_atomic_coordinate_counts as _require_v4_atomic_coordinate_counts
from process.ptg_pipeline.publish import _require_v4_atomic_map_publication as _require_v4_atomic_map_publication
from process.ptg_pipeline.publish import (
    _require_v4_compilation_layout_selection as _require_v4_compilation_layout_selection,
)
from process.ptg_pipeline.publish import _require_v4_reference_digest as _require_v4_reference_digest
from process.ptg_pipeline.publish import _row_mapping as _row_mapping
from process.ptg_pipeline.publish import _sha256_path_from_open_file as _sha256_path_from_open_file
from process.ptg_pipeline.publish import _snapshot_source_rows as _snapshot_source_rows
from process.ptg_pipeline.publish import _stored_v4_tax_manifest as _stored_v4_tax_manifest
from process.ptg_pipeline.publish import _taxonomy_input_complete as _taxonomy_input_complete
from process.ptg_pipeline.publish import _v4_compiler_artifact as _v4_compiler_artifact
from process.ptg_pipeline.publish import _v4_dictionary_range_contract as _v4_dictionary_range_contract
from process.ptg_pipeline.publish import _v4_dictionary_range_end as _v4_dictionary_range_end
from process.ptg_pipeline.publish import _v4_dictionary_ranges as _v4_dictionary_ranges
from process.ptg_pipeline.publish import _v4_reference_contract as _v4_reference_contract
from process.ptg_pipeline.publish import _v4_sparse_batch_boundary as _v4_sparse_batch_boundary
from process.ptg_pipeline.publish import _v4_sparse_dictionary_summary as _v4_sparse_dictionary_summary
from process.ptg_pipeline.publish import _v4_tax_artifact_byte_count as _v4_tax_artifact_byte_count
from process.ptg_pipeline.publish import _v4_tax_content_hasher as _v4_tax_content_hasher
from process.ptg_pipeline.publish import _v4_tax_contract_counts as _v4_tax_contract_counts
from process.ptg_pipeline.publish import _v4_tax_contract_header as _v4_tax_contract_header
from process.ptg_pipeline.publish import _v4_tax_length_prefixed_digest as _v4_tax_length_prefixed_digest
from process.ptg_pipeline.publish import _v4_tax_manifest_values as _v4_tax_manifest_values
from process.ptg_pipeline.publish import _v4_tax_policy_descriptor as _v4_tax_policy_descriptor
from process.ptg_pipeline.publish import _v4_tax_source_ordinal_digest as _v4_tax_source_ordinal_digest
from process.ptg_pipeline.publish import _v4_tax_summary_count as _v4_tax_summary_count
from process.ptg_pipeline.publish import _v4_tax_summary_digest as _v4_tax_summary_digest
from process.ptg_pipeline.publish import _v4_taxonomy_copy_progress as _v4_taxonomy_copy_progress
from process.ptg_pipeline.publish import _v4_taxonomy_scope_session as _v4_taxonomy_scope_session
from process.ptg_pipeline.publish import _V4AtomicPublishContext as _V4AtomicPublishContext
from process.ptg_pipeline.publish import _V4CompilerCopySpec as _V4CompilerCopySpec
from process.ptg_pipeline.publish import _V4DenseDictionaryStage as _V4DenseDictionaryStage
from process.ptg_pipeline.publish import _V4DictionaryBatchSizer as _V4DictionaryBatchSizer
from process.ptg_pipeline.publish import _V4DictionaryPublicationBatchContract as _V4DictionaryPublicationBatchContract
from process.ptg_pipeline.publish import _V4GraphPublication as _V4GraphPublication
from process.ptg_pipeline.publish import _V4MeasuredCopyReader as _V4MeasuredCopyReader
from process.ptg_pipeline.publish import _V4ReferenceContract as _V4ReferenceContract
from process.ptg_pipeline.publish import _V4TaxIdentityContract as _V4TaxIdentityContract
from process.ptg_pipeline.publish import _V4TaxIdentityPublication as _V4TaxIdentityPublication
from process.ptg_pipeline.publish import _validate_v4_copy_file as _validate_v4_copy_file
from process.ptg_pipeline.publish import _validate_v4_dictionary_stage as _validate_v4_dictionary_stage
from process.ptg_pipeline.publish import _validate_v4_sparse_dictionary_stage as _validate_v4_sparse_dictionary_stage
from process.ptg_pipeline.publish import _validate_v4_sparse_target as _validate_v4_sparse_target
from process.ptg_pipeline.publish import _validate_v4_tax_identity_set as _validate_v4_tax_identity_set
from process.ptg_pipeline.publish import _validate_v4_tax_identity_stages as _validate_v4_tax_identity_stages
from process.ptg_pipeline.publish import _validated_dense_dictionary_range_sum as _validated_dense_dictionary_range_sum
from process.ptg_pipeline.publish import _validated_v4_dense_dictionary_sum as _validated_v4_dense_dictionary_sum
from process.ptg_pipeline.publish import _validated_v4_tax_identity_contract as _validated_v4_tax_identity_contract
from process.ptg_pipeline.publish import _verify_v4_tax_stage_digest as _verify_v4_tax_stage_digest
from process.ptg_pipeline.publish import _verify_v4_tax_token_stage as _verify_v4_tax_token_stage
from process.ptg_pipeline.publish import _wait_for_v4_graph_compilation as _wait_for_v4_graph_compilation


async def _publish_prepared_shared_layout(
    *,
    schema_name: str,
    manifest_stage_table: str,
    reserved_snapshot_key: int,
    build_token: str,
    expected_coverage_scope_id: bytes,
    logical_snapshot_id: str,
    expected_source_identities: Iterable[Mapping[str, Any] | SharedPhysicalArtifactIdentity],
    serving_run_entries: Iterable[Mapping[str, Any]],
    code_dictionary_entries: Iterable[Mapping[str, Any]],
    provider_set_metadata_entries: Iterable[Mapping[str, Any]],
    source_audit_witness_entries: Iterable[Mapping[str, Any]],
    expected_raw_source_sha256: Iterable[str],
    graph_artifact_entries: Iterable[dict[str, Any]],
    provider_identifier_quarantine: Mapping[str, Any],
    prepared_price: PreparedSharedPriceArtifacts,
    publication_started_at: float,
    price_prepare_seconds: float,
    invalid_price_exclusion: Mapping[str, Any] | None = None,
    scratch_parent: str | Path | None = None,
    prepared_work_directory: str | Path | None = None,
    prepared_finalizer: _PreparedFinalizer | None = None,
    prepared_price_publication: _PreparedPricePublication | None = None,
    full_rebuild_scope_digest: str | None = None,
    provider_graph_v4: bool = False,
    compressed_acquisition_bytes: int | None = None,
    empty_npi_tin_only_normalization_count: int | None = None,
    tax_identity_source_artifacts: Iterable[Mapping[str, Any]] | None = None,
    progress_callback: Callable[[str, Mapping[str, int]], None] | None = None,
    progress_interval_seconds: float = 4.0,
    consume_serving_inputs: bool = False,
) -> SharedSnapshotPublication:
    """Finalize, validate, publish, and atomically seal one physical layout."""

    publication_timing_map: dict[str, float] = {
        "price_prepare_seconds": float(price_prepare_seconds),
    }

    def record_stage(stage_name: str, started_at: float) -> None:
        """Record elapsed wall time for a named publication stage."""

        publication_timing_map[f"{stage_name}_seconds"] = time.monotonic() - started_at

    def completed_stage(stage_name: str, **counters_by_name: int) -> None:
        """Report exact completed rows/bytes/batches for one bounded stage."""

        if progress_callback is None:
            return
        normalized_by_name = {str(name): int(value) for name, value in counters_by_name.items() if int(value) >= 0}
        normalized_by_name["completed_batches"] = normalized_by_name.get("completed_batches", 0) + 1
        progress_callback(stage_name, normalized_by_name)

    shared_generation = PTG2_V4_SHARED_GENERATION if provider_graph_v4 else PTG2_V3_SHARED_GENERATION
    if provider_graph_v4 and (
        compressed_acquisition_bytes is None
        or int(compressed_acquisition_bytes) <= 0
        or empty_npi_tin_only_normalization_count is None
        or int(empty_npi_tin_only_normalization_count) < 0
    ):
        raise RuntimeError("PTG V4 publication requires authenticated resource evidence")
    configured_schema = resolve_ptg2_schema()
    if str(schema_name).strip() != configured_schema:
        raise RuntimeError("strict shared publication must use the configured PostgreSQL schema")
    coverage_scope_id = _validated_coverage_scope_id(expected_coverage_scope_id)
    quarantine = validate_provider_identifier_quarantine(provider_identifier_quarantine)
    exclusion_evidence = (
        validate_invalid_price_exclusion_evidence(invalid_price_exclusion)
        if invalid_price_exclusion is not None
        else None
    )

    async def touch_build() -> None:
        """Refresh the reserved layout's build heartbeat transactionally."""

        async with db.transaction() as session:
            touch = touch_v4_shared_layout_build if provider_graph_v4 else touch_shared_layout_build
            await touch(
                session,
                schema_name=schema_name,
                snapshot_key=int(reserved_snapshot_key),
                build_token=str(build_token),
            )

    await touch_build()

    work_directory_context = (
        tempfile.TemporaryDirectory(
            prefix=("ptg2-v4-shared-publish-" if provider_graph_v4 else "ptg2-v3-shared-publish-"),
            dir=str(scratch_parent) if scratch_parent is not None else None,
        )
        if prepared_work_directory is None
        else nullcontext(str(prepared_work_directory))
    )
    with work_directory_context as raw_work_directory:
        if prepared_finalizer is None:
            direct_finalizer_progress = _MeasuredPublicationProgress(
                "finalizer",
                progress_callback,
                interval_seconds=progress_interval_seconds,
            )
            stage_started_at = time.monotonic()
            price_key_map_path = await export_shared_price_key_map(
                prepared_price,
                Path(raw_work_directory) / "price-key-map.copy",
            )
            record_stage("price_key_map_export", stage_started_at)
            if progress_callback is not None:
                completed_stage(
                    "price key map export",
                    exported_bytes=price_key_map_path.stat().st_size,
                    exported_rows=int(prepared_price.price_set_count),
                )
            stage_started_at = time.monotonic()
            try:
                with observe_v3_finalizer_progress(
                    direct_finalizer_progress.add if progress_callback is not None else None
                ):
                    finalizer_summary_by_field = await run_v3_direct_finalizer(
                        work_directory=raw_work_directory,
                        serving_run_entries=(
                            OwnedServingRunInputs(serving_run_entries)
                            if consume_serving_inputs is True
                            else serving_run_entries
                        ),
                        code_dictionary_entries=code_dictionary_entries,
                        provider_set_metadata_entries=provider_set_metadata_entries,
                        expected_source_identities=expected_source_identities,
                        price_key_map_input=price_key_map_path,
                        price_key_map_row_count=prepared_price.price_set_count,
                        scratch_durability=(
                            PTG2_V3_EPHEMERAL_SCRATCH_DURABILITY
                            if prepared_work_directory is None
                            else PTG2_V3_DURABLE_SCRATCH_DURABILITY
                        ),
                    )
            finally:
                direct_finalizer_progress.flush()
            record_stage("finalizer", stage_started_at)
        else:
            finalizer_summary_by_field = dict(prepared_finalizer.summary)
            publication_timing_map.update(
                {
                    "price_key_map_export_seconds": float(prepared_finalizer.price_key_map_export_seconds),
                    "finalizer_seconds": float(prepared_finalizer.finalizer_seconds),
                    "price_key_ready_finalizer_wall_seconds": float(prepared_finalizer.overlap_wall_seconds),
                }
            )
        await touch_build()
        finalizer_blocks = _mapping(
            finalizer_summary_by_field.get("blocks"),
            "blocks",
        )
        serving_block_summary = _mapping(finalizer_blocks.get("serving"), "serving blocks")
        price_block_summary = _mapping(
            finalizer_blocks.get("price_dictionary"),
            "price dictionary blocks",
        )
        stage_started_at = time.monotonic()
        dictionary_publication = await publish_shared_finalizer_dictionaries(
            dict(finalizer_summary_by_field),
            schema_name=schema_name,
            snapshot_key=int(reserved_snapshot_key),
            build_token=build_token,
            expected_coverage_scope_id=coverage_scope_id,
            provider_set_metadata_entries=provider_set_metadata_entries,
            expected_generation=shared_generation,
        )
        record_stage("dictionary_publish", stage_started_at)
        if progress_callback is not None:
            completed_stage(
                "dictionary publication",
                published_rows=(
                    int(dictionary_publication.code_count)
                    + int(dictionary_publication.provider_set_count)
                    + int(dictionary_publication.serving_rate_count)
                ),
            )
        await touch_build()
        stage_started_at = time.monotonic()
        provider_set_keys = await _export_provider_set_key_map(
            schema_name=schema_name,
            snapshot_key=int(reserved_snapshot_key),
            output_path=Path(raw_work_directory) / "provider-set-authoritative.tsv",
        )
        record_stage("provider_set_key_export", stage_started_at)
        if progress_callback is not None:
            completed_stage(
                "provider set key export",
                exported_bytes=provider_set_keys.stat().st_size,
                exported_rows=int(dictionary_publication.provider_set_count),
            )
        stage_started_at = time.monotonic()
        if provider_graph_v4:
            graph_artifact_entries = tuple(dict(entry) for entry in graph_artifact_entries)
            graph_conversion = await _compile_v4_provider_graph(
                graph_artifact_entries=graph_artifact_entries,
                provider_set_key_map_path=provider_set_keys,
                work_directory=Path(raw_work_directory),
                schema_name=schema_name,
                touch_build=touch_build,
                progress_callback=progress_callback,
            )
        else:
            graph_conversion = await _convert_shared_graph_natively(
                graph_artifact_entries=graph_artifact_entries,
                provider_set_key_map_path=provider_set_keys,
                work_directory=Path(raw_work_directory),
            )
        record_stage("provider_graph_convert", stage_started_at)
        if progress_callback is not None:
            completed_stage(
                "provider graph conversion",
                converted_blocks=int(graph_conversion.block_count),
            )

        block_stage = _finalizer_block_stage_name(int(reserved_snapshot_key), build_token)

        async def publish_finalizer_blocks() -> Any:
            """Publish finalizer serving and price blocks."""

            lane_progress = _MeasuredPublicationProgress(
                "serving block publication",
                progress_callback,
                interval_seconds=progress_interval_seconds,
            )
            stage_started_at = time.monotonic()
            try:
                return await _publish_finalizer_block_stage(
                    _FinalizerBlockStageRequest(
                        schema_name=schema_name,
                        stage_table=block_stage,
                        snapshot_key=int(reserved_snapshot_key),
                        build_token=build_token,
                        expected_generation=shared_generation,
                        finalizer_summary=finalizer_summary_by_field,
                        serving_summary=serving_block_summary,
                        price_summary=price_block_summary,
                        work_directory=Path(raw_work_directory),
                        packed=provider_graph_v4,
                        progress_callback=(lane_progress.add if progress_callback is not None else None),
                    )
                )
            finally:
                lane_progress.flush()
                record_stage("serving_block_publish", stage_started_at)

        async def publish_provider_graph() -> Any:
            """Publish provider graph blocks and relational owner metadata."""

            lane_progress = _MeasuredPublicationProgress(
                "provider graph publication",
                progress_callback,
                interval_seconds=progress_interval_seconds,
            )
            stage_started_at = time.monotonic()
            try:
                if provider_graph_v4:
                    graph_publication = await _publish_v4_graph(
                        graph_conversion,
                        publication_context=_V4GraphCoordinates(
                            schema_name=schema_name,
                            logical_snapshot_id=logical_snapshot_id,
                            snapshot_key=int(reserved_snapshot_key),
                            build_token=build_token,
                        ),
                        compressed_acquisition_bytes=int(compressed_acquisition_bytes or 0),
                        empty_npi_tin_only_normalization_count=int(empty_npi_tin_only_normalization_count or 0),
                        tax_identity_source_artifacts=(tax_identity_source_artifacts),
                        **_progress_callback_kwargs(lane_progress.add if progress_callback is not None else None),
                        heartbeat_callback=(lane_progress.heartbeat if progress_callback is not None else None),
                    )
                    _taxonomy_copy_complete(
                        graph_conversion,
                        progress_callback,
                    )
                    return graph_publication
                return await publish_shared_graph(
                    graph_conversion,
                    schema_name=schema_name,
                    snapshot_key=int(reserved_snapshot_key),
                    build_token=build_token,
                    **_progress_callback_kwargs(lane_progress.add if progress_callback is not None else None),
                )
            finally:
                lane_progress.flush()
                record_stage("provider_graph_publish", stage_started_at)

        dense_keys = _mapping(
            finalizer_summary_by_field.get("dense_keys"),
            "dense keys",
        )
        price_dense = _mapping(dense_keys.get("price"), "dense price keys")
        expected_price_set_count = _integer(price_dense.get("count"), "price key count")
        expected_price_key_order = str(price_dense.get("ordering") or "")
        if (
            prepared_price.price_set_count != expected_price_set_count
            or expected_price_key_order != PTG2_V3_PRICE_KEY_ORDER
        ):
            raise RuntimeError("strict V3 finalizer price keys disagree with prepared price publication")

        async def publish_price() -> Any:
            """Publish dense price dictionaries and membership blocks."""

            if prepared_price_publication is not None:
                publication_timing_map["price_publish_seconds"] = float(prepared_price_publication.publish_seconds)
                return prepared_price_publication.publication
            lane_progress = _MeasuredPublicationProgress(
                "price publication",
                progress_callback,
                interval_seconds=progress_interval_seconds,
            )
            stage_started_at = time.monotonic()
            try:
                with observe_shared_price_progress(lane_progress.add if progress_callback is not None else None):
                    return await publish_shared_price_artifacts(
                        schema_name=schema_name,
                        manifest_stage_table=manifest_stage_table,
                        snapshot_key=int(reserved_snapshot_key),
                        build_token=build_token,
                        expected_price_set_count=expected_price_set_count,
                        expected_price_key_order=expected_price_key_order,
                        prepared=prepared_price,
                        expected_generation=shared_generation,
                    )
            finally:
                lane_progress.flush()
                record_stage("price_publish", stage_started_at)

        async def publish_source_witness() -> Any:
            """Publish the bounded source-fidelity witness."""

            lane_progress = _MeasuredPublicationProgress(
                "source witness publication",
                progress_callback,
                interval_seconds=progress_interval_seconds,
            )
            stage_started_at = time.monotonic()
            try:
                return await publish_shared_source_witness(
                    schema_name=schema_name,
                    build_ownership=SharedLayoutBuildOwnership(
                        snapshot_key=int(reserved_snapshot_key),
                        build_token=build_token,
                    ),
                    entries=tuple(source_audit_witness_entries),
                    expected_raw_source_sha256=tuple(expected_raw_source_sha256),
                    expected_generation=shared_generation,
                    **_progress_callback_kwargs(lane_progress.add if progress_callback is not None else None),
                )
            finally:
                lane_progress.flush()
                record_stage("source_witness_publish", stage_started_at)

        independent_publish_started_at = time.monotonic()
        try:
            (
                finalizer_block_result,
                graph_publication,
                price_publication,
                source_witness_publication,
            ) = await _run_independent_publication_lanes(
                finalizer_blocks=publish_finalizer_blocks,
                provider_graph=publish_provider_graph,
                price=publish_price,
                source_witness=publish_source_witness,
                serialize_price_before_finalizer=provider_graph_v4,
            )
        finally:
            # The V4 audit re-authenticates the compiler's bounded witness
            # against the packed graph before seal.  Keep that witness alive
            # until the audit has completed; the V3 publisher has no such
            # post-publication dependency.
            if not provider_graph_v4:
                graph_conversion.cleanup()
        record_stage(
            "independent_publish_wall",
            independent_publish_started_at,
        )
        finalizer_block_publication = finalizer_block_result.publication
        finalizer_block_copy_manifest = finalizer_block_result.copy_manifest()
        await touch_build()
        stage_started_at = time.monotonic()
        async with db.transaction() as session:
            summary_loader = (
                summarize_native_v4_finalizer_mappings
                if provider_graph_v4 and finalizer_block_publication.contract == PTG2_V4_FINALIZER_MAP_CONTRACT
                else summarize_shared_snapshot_mappings
            )
            mapping_summary = await summary_loader(
                session,
                schema_name=schema_name,
                snapshot_key=int(reserved_snapshot_key),
            )
        record_stage("mapping_summary", stage_started_at)
        if progress_callback is not None:
            completed_stage(
                "mapping summary",
                summarized_rows=int(mapping_summary.mapping_count),
                summarized_blocks=int(mapping_summary.unique_block_count),
            )
        _validate_authoritative_mapping_summary(
            mapping_summary,
            finalizer_block_publication,
            *(() if provider_graph_v4 else (graph_publication,)),
            price_publication,
        )
        if provider_graph_v4 and (
            mapping_summary.packed_mapping_count != int(finalizer_block_publication.mapping_count)
            or mapping_summary.relational_mapping_count != int(price_publication.mapping_count)
        ):
            raise RuntimeError("PTG V4 mapping lane counts changed after publication")
        observed_kinds = set(mapping_summary.object_kinds)
        missing_kinds = (_REQUIRED_PRICE_OBJECT_KINDS if provider_graph_v4 else _REQUIRED_OBJECT_KINDS) - observed_kinds
        if missing_kinds:
            raise RuntimeError(f"strict V3 physical layout is missing required blocks: {sorted(missing_kinds)}")
        core_support_map = {
            "contract_version": 3 if provider_graph_v4 else 1,
            "serving_multiplicity_semantics": (PTG2_V3_SERVING_MULTIPLICITY_SEMANTICS),
            "finalizer_dictionaries": dictionary_publication.support_digest.hex(),
            "provider_graph": graph_publication.support_digest.hex(),
            "price_attributes": price_publication.support_digest.hex(),
            "source_witness": source_witness_publication.support_digest.hex(),
            "provider_identifier_quarantine": quarantine["sha256"],
        }
        if exclusion_evidence is not None:
            core_support_map["invalid_price_exclusion"] = exclusion_evidence["sha256"]
        if provider_graph_v4:
            # The V4 root digest owns only the factored provider graph. Bind
            # the finalizer and rate mappings separately into support identity.
            source_projection_by_field = dict(graph_publication.provider_tax_identity_source)
            if not source_projection_by_field:
                raise RuntimeError("PTG V4 publication omitted source-local tax identity evidence")
            core_support_map["provider_tax_identity_source"] = source_projection_by_field
            if mapping_summary.packed_mapping_digest is None or mapping_summary.relational_mapping_digest is None:
                raise RuntimeError("PTG V4 mapping component evidence is missing")
            core_support_map["packed_finalizer_mapping"] = {
                "mapping_digest": mapping_summary.packed_mapping_digest.hex(),
                "mapping_count": int(mapping_summary.packed_mapping_count),
                "map_root_digest": finalizer_block_publication.map_digest.hex(),
            }
            core_support_map["relational_price_mapping"] = {
                "mapping_digest": mapping_summary.relational_mapping_digest.hex(),
                "mapping_count": int(mapping_summary.relational_mapping_count),
            }
        core_support_digest = shared_support_digest(core_support_map)
        price_membership_summary = _mapping(
            price_publication.stream_summaries.get("price_set_atom_memberships_v3"),
            "price membership stream summary",
        )
        price_membership_block_span = _integer(
            price_membership_summary.get("block_span"),
            "price membership block span",
        )
        if price_membership_block_span <= 0:
            raise RuntimeError("strict V3 price membership block span must be positive")
        stage_started_at = time.monotonic()
        audit_build_ownership = SharedLayoutBuildOwnership(
            snapshot_key=int(reserved_snapshot_key),
            build_token=build_token,
        )
        if provider_graph_v4:
            try:
                audit_publication = await publish_v4_audit_sample(
                    schema_name=schema_name,
                    build_ownership=audit_build_ownership,
                    logical_snapshot_id=str(logical_snapshot_id),
                    finalizer_summary=finalizer_summary_by_field,
                    mapping_digest=graph_publication.map_summary.map_digest,
                    core_support_digest=core_support_digest,
                    atom_key_bits=int(price_publication.atom_key_bits),
                    price_membership_block_span=price_membership_block_span,
                    graph_compilation=graph_conversion,
                    inferred_taxonomy_candidates=(graph_publication.inferred_taxonomy_candidates),
                )
            finally:
                graph_conversion.cleanup()
        else:
            audit_publication = await publish_shared_audit_sample(
                schema_name=schema_name,
                build_ownership=audit_build_ownership,
                logical_snapshot_id=str(logical_snapshot_id),
                finalizer_summary=finalizer_summary_by_field,
                mapping_digest=mapping_summary.mapping_digest,
                core_support_digest=core_support_digest,
                atom_key_bits=int(price_publication.atom_key_bits),
                price_membership_block_span=price_membership_block_span,
            )
        record_stage("audit_publish", stage_started_at)
        if progress_callback is not None:
            completed_stage(
                "audit publication",
                published_rows=int(audit_publication.row_count),
            )
        await touch_build()
        support_digest = shared_layout_support_digest(
            core_support=core_support_map,
            audit_sample=audit_publication.metadata,
            source_witness=source_witness_publication.metadata,
            full_rebuild_scope_digest=full_rebuild_scope_digest,
        )
        stored_byte_count = (
            int(finalizer_block_publication.stored_byte_count)
            + int(finalizer_block_publication.stored_map_byte_count if provider_graph_v4 else 0)
            + int(graph_publication.stored_byte_count)
            + int(price_publication.stored_byte_count)
            + int(source_witness_publication.stored_byte_count)
        )
        provisional_serving_index = _physical_serving_index(
            snapshot_key=int(reserved_snapshot_key),
            coverage_scope_id=coverage_scope_id,
            finalizer_summary=finalizer_summary_by_field,
            price_publication=price_publication,
            graph_publication=graph_publication,
            code_count=dictionary_publication.code_count,
            full_rebuild_scope_digest=full_rebuild_scope_digest,
        )
        provisional_serving_index.update(
            {
                "provider_identifier_quarantine": quarantine,
                "finalizer_block_copy": dict(finalizer_block_copy_manifest),
                "audit_sample": dict(audit_publication.metadata),
                "source_witness": dict(source_witness_publication.metadata),
                "storage_bytes": int(stored_byte_count),
            }
        )
        if exclusion_evidence is not None:
            provisional_serving_index["invalid_price_exclusion"] = exclusion_evidence
        if provider_graph_v4:
            provisional_serving_index["finalizer_mapping"] = finalizer_block_publication.manifest()
        provisional_serving_index["timings"] = {
            **dict(provisional_serving_index.get("timings") or {}),
            **publication_timing_map,
        }
        stage_started_at = time.monotonic()
        seal_progress = (
            _MeasuredPublicationProgress(
                "snapshot seal",
                progress_callback,
                interval_seconds=progress_interval_seconds,
            )
            if provider_graph_v4
            else None
        )

        async def _seal_shared_layout_tx():
            async with db.transaction() as session:
                if provider_graph_v4:
                    tx_sealed = await seal_v4_shared_layout(
                        session,
                        schema_name=schema_name,
                        snapshot_key=int(reserved_snapshot_key),
                        build_token=str(build_token),
                        expected_summary=graph_publication.map_summary,
                        support_digest=support_digest,
                        layout_manifest={"serving_index": provisional_serving_index},
                        progress_callback=seal_progress.add,
                    )
                else:
                    tx_sealed = await seal_shared_layout(
                        session,
                        schema_name=schema_name,
                        snapshot_key=int(reserved_snapshot_key),
                        build_token=str(build_token),
                        expected_summary=mapping_summary,
                        support_digest=support_digest,
                        layout_manifest={"serving_index": provisional_serving_index},
                    )
                tx_audit_metadata = await _sealed_or_published_audit_metadata(
                    session,
                    sealed=tx_sealed,
                    schema_name=schema_name,
                    logical_snapshot_id=logical_snapshot_id,
                    expected_generation=(PTG2_V4_SHARED_GENERATION if provider_graph_v4 else PTG2_V3_SHARED_GENERATION),
                    published_metadata=audit_publication.metadata,
                )
                return tx_sealed, tx_audit_metadata

        sealed, sealed_audit_metadata_map = await _seal_with_retry(_seal_shared_layout_tx)
        if seal_progress is not None:
            seal_progress.flush()
        record_stage("seal", stage_started_at)
        if progress_callback is not None:
            completed_stage(
                "snapshot seal",
                sealed_rows=int(
                    graph_publication.mapping_count if provider_graph_v4 else mapping_summary.mapping_count
                ),
            )
        publication_timing_map["shared_publish_total_seconds"] = time.monotonic() - publication_started_at
        serving_index = (
            await _sealed_shared_serving_index(
                schema_name=schema_name,
                snapshot_key=int(sealed.snapshot_key),
                expected_generation=PTG2_V4_SHARED_GENERATION,
            )
            if provider_graph_v4
            else dict(provisional_serving_index)
        )
        serving_index["timings"] = {
            **dict(serving_index.get("timings") or {}),
            **publication_timing_map,
        }
        serving_index["shared_snapshot_key"] = int(sealed.snapshot_key)
        serving_index["audit_sample"] = sealed_audit_metadata_map
        return SharedSnapshotPublication(
            snapshot_key=int(sealed.snapshot_key),
            serving_index=serving_index,
            object_kinds=(graph_publication.object_kinds if provider_graph_v4 else mapping_summary.object_kinds),
            mapping_count=(graph_publication.mapping_count if provider_graph_v4 else mapping_summary.mapping_count),
            unique_block_count=(
                graph_publication.unique_block_count if provider_graph_v4 else mapping_summary.unique_block_count
            ),
            mapping_digest=(
                graph_publication.map_summary.map_digest if provider_graph_v4 else mapping_summary.mapping_digest
            ),
            finalizer_summary=dict(finalizer_summary_by_field),
            layout_reused_at_seal=bool(sealed.reused),
            stored_byte_count=stored_byte_count,
        )


async def publish_strict_shared_v3_layout(
    *,
    schema_name: str,
    manifest_stage_table: str,
    reserved_snapshot_key: int,
    build_token: str,
    expected_coverage_scope_id: bytes,
    logical_snapshot_id: str,
    expected_source_identities: Iterable[Mapping[str, Any] | SharedPhysicalArtifactIdentity],
    serving_run_entries: Iterable[Mapping[str, Any]],
    code_dictionary_entries: Iterable[Mapping[str, Any]],
    provider_set_metadata_entries: Iterable[Mapping[str, Any]],
    source_audit_witness_entries: Iterable[Mapping[str, Any]],
    price_set_summary_source_count: int | None = None,
    expected_raw_source_sha256: Iterable[str],
    graph_artifact_entries: Iterable[dict[str, Any]],
    provider_identifier_quarantine: Mapping[str, Any],
    invalid_price_exclusion: Mapping[str, Any] | None = None,
    scratch_parent: str | Path | None = None,
    full_rebuild_scope_digest: str | None = None,
    provider_graph_v4: bool = False,
    compressed_acquisition_entries: Iterable[Mapping[str, Any]] | None = None,
    empty_npi_tin_only_normalization_count: int | None = None,
    tax_identity_source_artifacts: Iterable[Mapping[str, Any]] | None = None,
    progress_callback: Callable[[str, Mapping[str, int]], None] | None = None,
    progress_interval_seconds: float = 4.0,
    consume_serving_inputs: bool = False,
) -> SharedSnapshotPublication:
    """Prepare exact price ranks once, then publish and clean every temporary map."""

    normalized_rebuild_digest = normalized_full_rebuild_scope_digest(full_rebuild_scope_digest)
    serving_run_entries = tuple(serving_run_entries)
    code_dictionary_entries = tuple(code_dictionary_entries)
    provider_set_metadata_entries = tuple(provider_set_metadata_entries)
    expected_source_identities = tuple(expected_source_identities)
    expected_raw_source_digests = tuple(str(raw_hash or "").strip().lower() for raw_hash in expected_raw_source_sha256)
    source_artifacts = tuple(dict(entry) for entry in (tax_identity_source_artifacts or ()))
    compressed_acquisition_bytes: int | None = None
    if provider_graph_v4:
        if empty_npi_tin_only_normalization_count is None or int(empty_npi_tin_only_normalization_count) < 0:
            raise RuntimeError("PTG V4 empty-NPI TIN-only normalization evidence is invalid")
        byte_count_by_hash: dict[str, int] = {}
        for raw_entry in tuple(compressed_acquisition_entries or ()):
            raw_hash = str(raw_entry.get("raw_sha256") or "").strip().lower()
            try:
                byte_count = int(raw_entry.get("byte_count"))
            except (TypeError, ValueError) as exc:
                raise RuntimeError("PTG V4 compressed acquisition entry is invalid") from exc
            if (
                len(raw_hash) != 64
                or any(character not in "0123456789abcdef" for character in raw_hash)
                or byte_count <= 0
                or (raw_hash in byte_count_by_hash and byte_count_by_hash[raw_hash] != byte_count)
            ):
                raise RuntimeError("PTG V4 compressed acquisition entry is invalid")
            byte_count_by_hash[raw_hash] = byte_count
        if set(byte_count_by_hash) != set(expected_raw_source_digests):
            raise RuntimeError("PTG V4 compressed acquisition inputs do not match source hashes")
        compressed_acquisition_bytes = sum(byte_count_by_hash.values())
        if compressed_acquisition_bytes <= 0:
            raise RuntimeError("PTG V4 compressed acquisition bytes must be positive")
        if not source_artifacts:
            raise RuntimeError("PTG V4 publication requires source-local tax identity evidence")
    publication_started_at = time.monotonic()
    configured_schema = resolve_ptg2_schema()
    if str(schema_name).strip() != configured_schema:
        raise RuntimeError("strict V3 publication must use the configured PostgreSQL schema")
    shared_generation = PTG2_V4_SHARED_GENERATION if provider_graph_v4 else PTG2_V3_SHARED_GENERATION
    async with db.transaction() as session:
        touch = touch_v4_shared_layout_build if provider_graph_v4 else touch_shared_layout_build
        await touch(
            session,
            schema_name=schema_name,
            snapshot_key=int(reserved_snapshot_key),
            build_token=str(build_token),
        )
    with tempfile.TemporaryDirectory(
        prefix=("ptg2-v4-shared-publish-" if provider_graph_v4 else "ptg2-v3-shared-publish-"),
        dir=str(scratch_parent) if scratch_parent is not None else None,
    ) as raw_work_directory:
        price_work_progress = _MeasuredPublicationProgress(
            "price preparation and publication",
            progress_callback,
            interval_seconds=progress_interval_seconds,
        )
        finalizer_progress = _MeasuredPublicationProgress(
            "finalizer",
            progress_callback,
            interval_seconds=progress_interval_seconds,
        )

        async def publish_prepared_price_early(
            prepared: PreparedSharedPriceArtifacts,
        ) -> Any:
            """Publish price blocks while the independent finalizer is active."""

            return await publish_shared_price_artifacts(
                schema_name=schema_name,
                manifest_stage_table=manifest_stage_table,
                snapshot_key=int(reserved_snapshot_key),
                build_token=build_token,
                expected_price_set_count=int(prepared.price_set_count),
                expected_price_key_order=PTG2_V3_PRICE_KEY_ORDER,
                prepared=prepared,
                expected_generation=shared_generation,
            )

        with observe_shared_price_progress(price_work_progress.add if progress_callback is not None else None):
            (
                prepared_price,
                price_prepare_seconds,
                prepared_finalizer,
                prepared_price_publication,
            ) = await _prepare_price_with_early_finalizer(
                schema_name=schema_name,
                manifest_stage_table=manifest_stage_table,
                price_set_summary_source_count=price_set_summary_source_count,
                finalizer_inputs=_EarlyFinalizerInputs(
                    raw_work_directory=raw_work_directory,
                    serving_run_entries=serving_run_entries,
                    code_dictionary_entries=code_dictionary_entries,
                    provider_set_metadata_entries=provider_set_metadata_entries,
                    expected_source_identities=expected_source_identities,
                    consume_serving_inputs=consume_serving_inputs,
                ),
                publish_prepared_price=publish_prepared_price_early,
                finalizer_progress_callback=(finalizer_progress.add if progress_callback is not None else None),
            )
        price_work_progress.flush()
        finalizer_progress.flush()
        try:
            publication = await _publish_prepared_shared_layout(
                schema_name=schema_name,
                manifest_stage_table=manifest_stage_table,
                reserved_snapshot_key=int(reserved_snapshot_key),
                build_token=build_token,
                expected_coverage_scope_id=expected_coverage_scope_id,
                logical_snapshot_id=logical_snapshot_id,
                expected_source_identities=expected_source_identities,
                serving_run_entries=serving_run_entries,
                code_dictionary_entries=code_dictionary_entries,
                provider_set_metadata_entries=provider_set_metadata_entries,
                source_audit_witness_entries=source_audit_witness_entries,
                expected_raw_source_sha256=expected_raw_source_digests,
                graph_artifact_entries=graph_artifact_entries,
                provider_identifier_quarantine=provider_identifier_quarantine,
                invalid_price_exclusion=invalid_price_exclusion,
                prepared_price=prepared_price,
                publication_started_at=publication_started_at,
                price_prepare_seconds=price_prepare_seconds,
                scratch_parent=scratch_parent,
                prepared_work_directory=raw_work_directory,
                prepared_finalizer=prepared_finalizer,
                prepared_price_publication=prepared_price_publication,
                full_rebuild_scope_digest=normalized_rebuild_digest,
                provider_graph_v4=provider_graph_v4,
                compressed_acquisition_bytes=compressed_acquisition_bytes,
                empty_npi_tin_only_normalization_count=(empty_npi_tin_only_normalization_count),
                tax_identity_source_artifacts=source_artifacts,
                progress_callback=progress_callback,
                progress_interval_seconds=progress_interval_seconds,
                consume_serving_inputs=consume_serving_inputs,
            )
        except BaseException:
            cleanup_task = asyncio.create_task(cleanup_prepared_shared_price_artifacts(prepared_price))
            await _await_cleanup_task(cleanup_task)
            raise
        cleanup_task = asyncio.create_task(cleanup_prepared_shared_price_artifacts(prepared_price))
        await _await_cleanup_task(cleanup_task, propagate_cancellation=True)
        return publication


__all__ = [
    "SharedSnapshotPublication",
    "delete_unpublished_shared_v3_snapshot_sources",
    "delete_unpublished_snapshot_sources",
    "publish_shared_v3_snapshot_sources",
    "publish_strict_shared_v3_layout",
    "validate_reused_shared_v3_snapshot_sources",
    "validate_reused_snapshot_sources",
]

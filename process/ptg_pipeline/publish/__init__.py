# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Decomposed PTG shared snapshot publication modules."""

from __future__ import annotations

from pathlib import Path

from process.ptg_pipeline.publish.compat import publish_override as publish_override
from process.ptg_pipeline.publish.early_finalizer import _cancel_price_pipeline_tasks as _cancel_price_pipeline_tasks
from process.ptg_pipeline.publish.early_finalizer import (
    _complete_early_finalizer_pipeline as _complete_early_finalizer_pipeline,
)
from process.ptg_pipeline.publish.early_finalizer import (
    _complete_price_without_finalizer as _complete_price_without_finalizer,
)
from process.ptg_pipeline.publish.early_finalizer import _completed_prepared_price as _completed_prepared_price
from process.ptg_pipeline.publish.early_finalizer import (
    _export_price_map_and_run_finalizer as _export_price_map_and_run_finalizer,
)
from process.ptg_pipeline.publish.early_finalizer import (
    _prepare_price_with_early_finalizer as _prepare_price_with_early_finalizer,
)
from process.ptg_pipeline.publish.early_finalizer import (
    _publish_prepared_price_with_timing as _publish_prepared_price_with_timing,
)
from process.ptg_pipeline.publish.early_finalizer import (
    _run_independent_publication_lanes as _run_independent_publication_lanes,
)
from process.ptg_pipeline.publish.finalizer_blocks import (
    _convert_shared_graph_natively as _convert_shared_graph_natively,
)
from process.ptg_pipeline.publish.finalizer_blocks import _copy_finalizer_block as _copy_finalizer_block
from process.ptg_pipeline.publish.finalizer_blocks import _copy_finalizer_lane as _copy_finalizer_lane
from process.ptg_pipeline.publish.finalizer_blocks import _drop_finalizer_block_stage as _drop_finalizer_block_stage
from process.ptg_pipeline.publish.finalizer_blocks import _export_provider_set_key_map as _export_provider_set_key_map
from process.ptg_pipeline.publish.finalizer_blocks import _finalizer_block_stage_guard as _finalizer_block_stage_guard
from process.ptg_pipeline.publish.finalizer_blocks import _finalizer_block_stage_name as _finalizer_block_stage_name
from process.ptg_pipeline.publish.finalizer_blocks import _integer as _integer
from process.ptg_pipeline.publish.finalizer_blocks import _mapping as _mapping
from process.ptg_pipeline.publish.finalizer_blocks import _output_file as _output_file
from process.ptg_pipeline.publish.finalizer_blocks import (
    _publish_finalizer_block_stage as _publish_finalizer_block_stage,
)
from process.ptg_pipeline.publish.finalizer_blocks import (
    _publish_finalizer_stage_mappings as _publish_finalizer_stage_mappings,
)
from process.ptg_pipeline.publish.finalizer_blocks import (
    _publish_packed_finalizer_block_stage as _publish_packed_finalizer_block_stage,
)
from process.ptg_pipeline.publish.models import _FINALIZER_STAGE_NAME_DOMAIN as _FINALIZER_STAGE_NAME_DOMAIN
from process.ptg_pipeline.publish.models import _REQUIRED_OBJECT_KINDS as _REQUIRED_OBJECT_KINDS
from process.ptg_pipeline.publish.models import _REQUIRED_PRICE_OBJECT_KINDS as _REQUIRED_PRICE_OBJECT_KINDS
from process.ptg_pipeline.publish.models import _V4_DICTIONARY_BATCH_CONTRACT as _V4_DICTIONARY_BATCH_CONTRACT
from process.ptg_pipeline.publish.models import _V4_DICTIONARY_DEFAULT_RANGE_ROWS as _V4_DICTIONARY_DEFAULT_RANGE_ROWS
from process.ptg_pipeline.publish.models import _V4_DICTIONARY_ESTIMATED_ROW_BYTES as _V4_DICTIONARY_ESTIMATED_ROW_BYTES
from process.ptg_pipeline.publish.models import _V4_DICTIONARY_FALLBACK_RANGE_ROWS as _V4_DICTIONARY_FALLBACK_RANGE_ROWS
from process.ptg_pipeline.publish.models import (
    _V4_DICTIONARY_FIXED_WORK_OVERHEAD_BYTES as _V4_DICTIONARY_FIXED_WORK_OVERHEAD_BYTES,
)
from process.ptg_pipeline.publish.models import _V4_DICTIONARY_HEARTBEAT_SECONDS as _V4_DICTIONARY_HEARTBEAT_SECONDS
from process.ptg_pipeline.publish.models import (
    _V4_DICTIONARY_MAX_ESTIMATED_ROW_WORK_BYTES as _V4_DICTIONARY_MAX_ESTIMATED_ROW_WORK_BYTES,
)
from process.ptg_pipeline.publish.models import (
    _V4_DICTIONARY_PUBLICATION_BATCH_CONTRACT as _V4_DICTIONARY_PUBLICATION_BATCH_CONTRACT,
)
from process.ptg_pipeline.publish.models import (
    _V4_DICTIONARY_RECOVERY_STATEMENT_SECONDS as _V4_DICTIONARY_RECOVERY_STATEMENT_SECONDS,
)
from process.ptg_pipeline.publish.models import (
    _V4_DICTIONARY_SLOW_STATEMENT_SECONDS as _V4_DICTIONARY_SLOW_STATEMENT_SECONDS,
)
from process.ptg_pipeline.publish.models import _V4_TAX_AUTHORITY_CONTRACT as _V4_TAX_AUTHORITY_CONTRACT
from process.ptg_pipeline.publish.models import _V4_TAX_CANDIDATE_PREFIX_CONTRACT as _V4_TAX_CANDIDATE_PREFIX_CONTRACT
from process.ptg_pipeline.publish.models import _V4_TAX_CONTENT_DOMAIN as _V4_TAX_CONTENT_DOMAIN
from process.ptg_pipeline.publish.models import _V4_TAX_HMAC_CONTRACT as _V4_TAX_HMAC_CONTRACT
from process.ptg_pipeline.publish.models import _V4_TAX_IDENTITY_MANIFEST_CONTRACT as _V4_TAX_IDENTITY_MANIFEST_CONTRACT
from process.ptg_pipeline.publish.models import (
    _V4_TAX_IDENTITY_PROJECTION_CONTRACT as _V4_TAX_IDENTITY_PROJECTION_CONTRACT,
)
from process.ptg_pipeline.publish.models import _V4_TAX_NORMALIZATION_CONTRACT as _V4_TAX_NORMALIZATION_CONTRACT
from process.ptg_pipeline.publish.models import _V4_TAX_POLICY_DESCRIPTOR_DOMAIN as _V4_TAX_POLICY_DESCRIPTOR_DOMAIN
from process.ptg_pipeline.publish.models import _V4_TAX_POLICY_ID as _V4_TAX_POLICY_ID
from process.ptg_pipeline.publish.models import _V4_TAX_SOURCE_ORDINAL_CONTRACT as _V4_TAX_SOURCE_ORDINAL_CONTRACT
from process.ptg_pipeline.publish.models import _V4_TAX_SOURCE_ORDINAL_DOMAIN as _V4_TAX_SOURCE_ORDINAL_DOMAIN
from process.ptg_pipeline.publish.models import _V4_TAX_STATE_CODE as _V4_TAX_STATE_CODE
from process.ptg_pipeline.publish.models import _V4_TAX_SUMMARY_FIELDS as _V4_TAX_SUMMARY_FIELDS
from process.ptg_pipeline.publish.models import SharedSnapshotPublication as SharedSnapshotPublication
from process.ptg_pipeline.publish.models import _EarlyFinalizerInputs as _EarlyFinalizerInputs
from process.ptg_pipeline.publish.models import _EarlyFinalizerResult as _EarlyFinalizerResult
from process.ptg_pipeline.publish.models import _FinalizerBlockPublicationResult as _FinalizerBlockPublicationResult
from process.ptg_pipeline.publish.models import _FinalizerBlockStageRequest as _FinalizerBlockStageRequest
from process.ptg_pipeline.publish.models import _MeasuredPublicationProgress as _MeasuredPublicationProgress
from process.ptg_pipeline.publish.models import _PreparedFinalizer as _PreparedFinalizer
from process.ptg_pipeline.publish.models import _PreparedPriceKeyFuture as _PreparedPriceKeyFuture
from process.ptg_pipeline.publish.models import _PreparedPricePublication as _PreparedPricePublication
from process.ptg_pipeline.publish.models import _progress_callback_kwargs as _progress_callback_kwargs
from process.ptg_pipeline.publish.models import _V4AtomicPublishContext as _V4AtomicPublishContext
from process.ptg_pipeline.publish.models import _V4CompilerCopySpec as _V4CompilerCopySpec
from process.ptg_pipeline.publish.models import _V4DenseDictionaryStage as _V4DenseDictionaryStage
from process.ptg_pipeline.publish.models import _V4DictionaryBatchSizer as _V4DictionaryBatchSizer
from process.ptg_pipeline.publish.models import (
    _V4DictionaryPublicationBatchContract as _V4DictionaryPublicationBatchContract,
)
from process.ptg_pipeline.publish.models import _V4GraphCoordinates as _V4GraphCoordinates
from process.ptg_pipeline.publish.models import _V4GraphPublication as _V4GraphPublication
from process.ptg_pipeline.publish.models import _V4MeasuredCopyReader as _V4MeasuredCopyReader
from process.ptg_pipeline.publish.models import _V4ReferenceContract as _V4ReferenceContract
from process.ptg_pipeline.publish.models import _V4TaxIdentityContract as _V4TaxIdentityContract
from process.ptg_pipeline.publish.models import _V4TaxIdentityPublication as _V4TaxIdentityPublication
from process.ptg_pipeline.publish.serving_index import (
    _attach_v4_dictionary_publication_contract as _attach_v4_dictionary_publication_contract,
)
from process.ptg_pipeline.publish.serving_index import _physical_finalizer_fields as _physical_finalizer_fields
from process.ptg_pipeline.publish.serving_index import _physical_provider_graph as _physical_provider_graph
from process.ptg_pipeline.publish.serving_index import _physical_serving_index as _physical_serving_index
from process.ptg_pipeline.publish.serving_index import _seal_with_retry as _seal_with_retry
from process.ptg_pipeline.publish.serving_index import (
    _sealed_or_published_audit_metadata as _sealed_or_published_audit_metadata,
)
from process.ptg_pipeline.publish.serving_index import _sealed_shared_serving_index as _sealed_shared_serving_index
from process.ptg_pipeline.publish.source_sets import _can_delete_unpublished_sources as _can_delete_unpublished_sources
from process.ptg_pipeline.publish.source_sets import (
    _delete_unbound_snapshot_source_metadata as _delete_unbound_snapshot_source_metadata,
)
from process.ptg_pipeline.publish.source_sets import (
    _logical_snapshot_source_set_update_sql as _logical_snapshot_source_set_update_sql,
)
from process.ptg_pipeline.publish.source_sets import (
    _persist_logical_snapshot_source_set as _persist_logical_snapshot_source_set,
)
from process.ptg_pipeline.publish.source_sets import _row_mapping as _row_mapping
from process.ptg_pipeline.publish.source_sets import _snapshot_source_rows as _snapshot_source_rows
from process.ptg_pipeline.publish.source_sets import (
    delete_unpublished_shared_v3_snapshot_sources as delete_unpublished_shared_v3_snapshot_sources,
)
from process.ptg_pipeline.publish.source_sets import (
    delete_unpublished_snapshot_sources as delete_unpublished_snapshot_sources,
)
from process.ptg_pipeline.publish.source_sets import (
    publish_shared_v3_snapshot_sources as publish_shared_v3_snapshot_sources,
)
from process.ptg_pipeline.publish.source_sets import (
    validate_reused_shared_v3_snapshot_sources as validate_reused_shared_v3_snapshot_sources,
)
from process.ptg_pipeline.publish.source_sets import (
    validate_reused_snapshot_sources as validate_reused_snapshot_sources,
)
from process.ptg_pipeline.publish.v4_compiler_io import _authenticated_v4_copy_file as _authenticated_v4_copy_file
from process.ptg_pipeline.publish.v4_compiler_io import _cleanup_v4_graph_inputs as _cleanup_v4_graph_inputs
from process.ptg_pipeline.publish.v4_compiler_io import _close_v4_taxonomy_scope as _close_v4_taxonomy_scope
from process.ptg_pipeline.publish.v4_compiler_io import _compile_v4_provider_graph as _compile_v4_provider_graph
from process.ptg_pipeline.publish.v4_compiler_io import (
    _copy_authenticated_v4_compiler_input as _copy_authenticated_v4_compiler_input,
)
from process.ptg_pipeline.publish.v4_compiler_io import _copy_v4_taxonomy_scope as _copy_v4_taxonomy_scope
from process.ptg_pipeline.publish.v4_compiler_io import (
    _prepare_v4_taxonomy_compiler_input as _prepare_v4_taxonomy_compiler_input,
)
from process.ptg_pipeline.publish.v4_compiler_io import _sha256_path_from_open_file as _sha256_path_from_open_file
from process.ptg_pipeline.publish.v4_compiler_io import _taxonomy_copy_complete as _taxonomy_copy_complete
from process.ptg_pipeline.publish.v4_compiler_io import _taxonomy_input_complete as _taxonomy_input_complete
from process.ptg_pipeline.publish.v4_compiler_io import _v4_taxonomy_copy_progress as _v4_taxonomy_copy_progress
from process.ptg_pipeline.publish.v4_compiler_io import _v4_taxonomy_scope_session as _v4_taxonomy_scope_session
from process.ptg_pipeline.publish.v4_compiler_io import _validate_v4_copy_file as _validate_v4_copy_file
from process.ptg_pipeline.publish.v4_compiler_io import _wait_for_v4_graph_compilation as _wait_for_v4_graph_compilation
from process.ptg_pipeline.publish.v4_dictionaries import (
    _await_v4_dictionary_statement as _await_v4_dictionary_statement,
)
from process.ptg_pipeline.publish.v4_dictionaries import (
    _cleanup_v4_dictionary_attempt as _cleanup_v4_dictionary_attempt,
)
from process.ptg_pipeline.publish.v4_dictionaries import _count_v4_target_keys as _count_v4_target_keys
from process.ptg_pipeline.publish.v4_dictionaries import _drop_v4_dictionary_stages as _drop_v4_dictionary_stages
from process.ptg_pipeline.publish.v4_dictionaries import (
    _has_out_of_range_dictionary_key as _has_out_of_range_dictionary_key,
)
from process.ptg_pipeline.publish.v4_dictionaries import _insert_v4_sparse_batch as _insert_v4_sparse_batch
from process.ptg_pipeline.publish.v4_dictionaries import (
    _matching_v4_sparse_batch_count as _matching_v4_sparse_batch_count,
)
from process.ptg_pipeline.publish.v4_dictionaries import _normalized_v4_target_key as _normalized_v4_target_key
from process.ptg_pipeline.publish.v4_dictionaries import (
    _publish_v4_dense_dictionary_ranges as _publish_v4_dense_dictionary_ranges,
)
from process.ptg_pipeline.publish.v4_dictionaries import _publish_v4_dictionary_range as _publish_v4_dictionary_range
from process.ptg_pipeline.publish.v4_dictionaries import (
    _publish_v4_dictionary_stage_ranges as _publish_v4_dictionary_stage_ranges,
)
from process.ptg_pipeline.publish.v4_dictionaries import _publish_v4_sparse_batch as _publish_v4_sparse_batch
from process.ptg_pipeline.publish.v4_dictionaries import (
    _publish_v4_sparse_dictionary_stage_ranges as _publish_v4_sparse_dictionary_stage_ranges,
)
from process.ptg_pipeline.publish.v4_dictionaries import _publish_v4_sparse_ranges as _publish_v4_sparse_ranges
from process.ptg_pipeline.publish.v4_dictionaries import (
    _reject_v4_dictionary_extra_keys as _reject_v4_dictionary_extra_keys,
)
from process.ptg_pipeline.publish.v4_dictionaries import _v4_dictionary_range_contract as _v4_dictionary_range_contract
from process.ptg_pipeline.publish.v4_dictionaries import _v4_dictionary_range_end as _v4_dictionary_range_end
from process.ptg_pipeline.publish.v4_dictionaries import _v4_dictionary_ranges as _v4_dictionary_ranges
from process.ptg_pipeline.publish.v4_dictionaries import _v4_sparse_batch_boundary as _v4_sparse_batch_boundary
from process.ptg_pipeline.publish.v4_dictionaries import _v4_sparse_dictionary_summary as _v4_sparse_dictionary_summary
from process.ptg_pipeline.publish.v4_dictionaries import _validate_v4_dictionary_stage as _validate_v4_dictionary_stage
from process.ptg_pipeline.publish.v4_dictionaries import (
    _validate_v4_sparse_dictionary_stage as _validate_v4_sparse_dictionary_stage,
)
from process.ptg_pipeline.publish.v4_dictionaries import _validate_v4_sparse_target as _validate_v4_sparse_target
from process.ptg_pipeline.publish.v4_dictionaries import (
    _validated_dense_dictionary_range_sum as _validated_dense_dictionary_range_sum,
)
from process.ptg_pipeline.publish.v4_dictionaries import (
    _validated_v4_dense_dictionary_sum as _validated_v4_dense_dictionary_sum,
)
from process.ptg_pipeline.publish.v4_graph_publish import (
    _publish_v4_dictionaries_and_maps as _publish_v4_dictionaries_and_maps,
)
from process.ptg_pipeline.publish.v4_graph_publish import _publish_v4_graph as _publish_v4_graph
from process.ptg_pipeline.publish.v4_references import _iter_v4_block_references as _iter_v4_block_references
from process.ptg_pipeline.publish.v4_references import _parse_v4_reference_line as _parse_v4_reference_line
from process.ptg_pipeline.publish.v4_references import _queue_failed_v4_graph_blocks as _queue_failed_v4_graph_blocks
from process.ptg_pipeline.publish.v4_references import (
    _require_v4_atomic_coordinate_counts as _require_v4_atomic_coordinate_counts,
)
from process.ptg_pipeline.publish.v4_references import (
    _require_v4_atomic_map_publication as _require_v4_atomic_map_publication,
)
from process.ptg_pipeline.publish.v4_references import (
    _require_v4_compilation_layout_selection as _require_v4_compilation_layout_selection,
)
from process.ptg_pipeline.publish.v4_references import _require_v4_reference_digest as _require_v4_reference_digest
from process.ptg_pipeline.publish.v4_references import _v4_compiler_artifact as _v4_compiler_artifact
from process.ptg_pipeline.publish.v4_references import _v4_reference_contract as _v4_reference_contract
from process.ptg_pipeline.publish.v4_tax_identity import _append_v4_tax_group_digest as _append_v4_tax_group_digest
from process.ptg_pipeline.publish.v4_tax_identity import _has_expected_v4_tax_contract as _has_expected_v4_tax_contract
from process.ptg_pipeline.publish.v4_tax_identity import _insert_v4_tax_manifest as _insert_v4_tax_manifest
from process.ptg_pipeline.publish.v4_tax_identity import _publish_v4_tax_group_ranges as _publish_v4_tax_group_ranges
from process.ptg_pipeline.publish.v4_tax_identity import (
    _publish_v4_tax_identity_manifest as _publish_v4_tax_identity_manifest,
)
from process.ptg_pipeline.publish.v4_tax_identity import _stored_v4_tax_manifest as _stored_v4_tax_manifest
from process.ptg_pipeline.publish.v4_tax_identity import _v4_tax_artifact_byte_count as _v4_tax_artifact_byte_count
from process.ptg_pipeline.publish.v4_tax_identity import _v4_tax_content_hasher as _v4_tax_content_hasher
from process.ptg_pipeline.publish.v4_tax_identity import _v4_tax_contract_counts as _v4_tax_contract_counts
from process.ptg_pipeline.publish.v4_tax_identity import _v4_tax_contract_header as _v4_tax_contract_header
from process.ptg_pipeline.publish.v4_tax_identity import (
    _v4_tax_length_prefixed_digest as _v4_tax_length_prefixed_digest,
)
from process.ptg_pipeline.publish.v4_tax_identity import _v4_tax_manifest_values as _v4_tax_manifest_values
from process.ptg_pipeline.publish.v4_tax_identity import _v4_tax_policy_descriptor as _v4_tax_policy_descriptor
from process.ptg_pipeline.publish.v4_tax_identity import _v4_tax_source_ordinal_digest as _v4_tax_source_ordinal_digest
from process.ptg_pipeline.publish.v4_tax_identity import _v4_tax_summary_count as _v4_tax_summary_count
from process.ptg_pipeline.publish.v4_tax_identity import _v4_tax_summary_digest as _v4_tax_summary_digest
from process.ptg_pipeline.publish.v4_tax_identity import _validate_v4_tax_identity_set as _validate_v4_tax_identity_set
from process.ptg_pipeline.publish.v4_tax_identity import (
    _validate_v4_tax_identity_stages as _validate_v4_tax_identity_stages,
)
from process.ptg_pipeline.publish.v4_tax_identity import (
    _validated_v4_tax_identity_contract as _validated_v4_tax_identity_contract,
)
from process.ptg_pipeline.publish.v4_tax_identity import _verify_v4_tax_stage_digest as _verify_v4_tax_stage_digest
from process.ptg_pipeline.publish.v4_tax_identity import _verify_v4_tax_token_stage as _verify_v4_tax_token_stage

_SHARED_V3_PUBLISH_RELATIVE_PATHS = (
    ("ptg.py",),
    ("ptg_parts", "copy_load.py"),
    ("ptg_parts", "rust_scanner.py"),
    ("ptg_parts", "ptg2_manifest_publish.py"),
    ("ptg_parts", "ptg2_provider_quarantine.py"),
    ("ptg_parts", "ptg2_serving_binary_v3.py"),
    ("ptg_parts", "ptg2_serving_binary_v3_code_sets.py"),
    ("ptg_parts", "ptg2_serving_binary_v3_primitives.py"),
    ("ptg_parts", "ptg2_serving_binary_v3_types.py"),
    ("ptg_parts", "ptg2_shared_audit.py"),
    ("ptg_parts", "ptg2_shared_block_copy.py"),
    ("ptg_parts", "ptg2_shared_blocks.py"),
    ("ptg_parts", "ptg2_shared_finalize.py"),
    ("ptg_parts", "ptg2_shared_graph.py"),
    ("ptg_parts", "ptg2_shared_price.py"),
    ("ptg_parts", "ptg2_shared_publish.py"),
    ("ptg_parts", "ptg2_shared_reuse.py"),
    ("ptg_parts", "ptg2_shared_snapshot_publish.py"),
    ("ptg_parts", "ptg2_source_witness.py"),
    ("ptg_parts", "ptg2_source_witness_codec.py"),
    ("ptg_parts", "ptg2_source_witness_contract.py"),
    ("ptg_pipeline", "__init__.py"),
    ("ptg_pipeline", "allowed_publish.py"),
    ("ptg_pipeline", "artifact_handoff.py"),
    ("ptg_pipeline", "candidate_reuse.py"),
    ("ptg_pipeline", "cli_entrypoint.py"),
    ("ptg_pipeline", "compat.py"),
    ("ptg_pipeline", "fenced_persistence.py"),
    ("ptg_pipeline", "job_identity.py"),
    ("ptg_pipeline", "lease_execution.py"),
    ("ptg_pipeline", "lease_models.py"),
    ("ptg_pipeline", "lease_orchestrator.py"),
    ("ptg_pipeline", "lease_setup.py"),
    ("ptg_pipeline", "manifest_copy.py"),
    ("ptg_pipeline", "pointer_reconciliation.py"),
    ("ptg_pipeline", "reused_publish.py"),
    ("ptg_pipeline", "shared_v3_metadata.py"),
    ("ptg_pipeline", "strict_v3_parse.py"),
    ("ptg_pipeline", "terminal_lifecycle.py"),
    ("ptg_pipeline", "toc_processing.py"),
    ("ptg_pipeline", "publish", "__init__.py"),
    ("ptg_pipeline", "publish", "compat.py"),
    ("ptg_pipeline", "publish", "early_finalizer.py"),
    ("ptg_pipeline", "publish", "finalizer_blocks.py"),
    ("ptg_pipeline", "publish", "models.py"),
    ("ptg_pipeline", "publish", "serving_index.py"),
    ("ptg_pipeline", "publish", "source_sets.py"),
)
_SHARED_V4_PUBLISH_RELATIVE_PATHS = (
    ("ptg_pipeline", "graph_v4", "__init__.py"),
    ("ptg_pipeline", "graph_v4", "adaptive_layout.py"),
    ("ptg_pipeline", "graph_v4", "compat.py"),
    ("ptg_pipeline", "graph_v4", "manifest_builder.py"),
    ("ptg_pipeline", "graph_v4", "models.py"),
    ("ptg_pipeline", "graph_v4", "npi_scope.py"),
    ("ptg_pipeline", "graph_v4", "prefix_diagnostics.py"),
    ("ptg_pipeline", "graph_v4", "progress_and_copy.py"),
    ("ptg_pipeline", "graph_v4", "runner.py"),
    ("ptg_pipeline", "graph_v4", "summary_validation.py"),
    ("ptg_pipeline", "publish", "v4_compiler_io.py"),
    ("ptg_pipeline", "publish", "v4_dictionaries.py"),
    ("ptg_pipeline", "publish", "v4_graph_publish.py"),
    ("ptg_pipeline", "publish", "v4_graph_stages.py"),
    ("ptg_pipeline", "publish", "v4_references.py"),
    ("ptg_pipeline", "publish", "v4_tax_identity.py"),
    ("ptg_parts", "ptg2_v4_audit.py"),
    ("ptg_parts", "ptg2_v4_finalizer_map_digest.py"),
    ("ptg_parts", "ptg2_v4_finalizer_map_sidecars.py"),
    ("ptg_parts", "ptg2_v4_finalizer_map_sql.py"),
    ("ptg_parts", "ptg2_v4_finalizer_mapping_receipt.py"),
    ("ptg_parts", "ptg2_v4_finalizer_mapping_summary.py"),
    ("ptg_parts", "ptg2_v4_finalizer_maps.py"),
    ("ptg_parts", "ptg2_v4_finalizer_native.py"),
    ("ptg_parts", "ptg2_v4_finalizer_publish.py"),
    ("ptg_parts", "ptg2_v4_graph_compiler.py"),
    ("ptg_parts", "ptg2_v4_preflight.py"),
    ("ptg_parts", "ptg2_v4_snapshot_maps.py"),
    ("ptg_parts", "ptg2_v4_taxonomy_candidates.py"),
    ("ptg_parts", "ptg2_tax_identity_source_binding.py"),
    ("ptg_parts", "ptg2_tax_identity_source_aggregate_reuse.py"),
    ("ptg_parts", "ptg2_tax_identity_source_artifact.py"),
    ("ptg_parts", "ptg2_tax_identity_source_binding_vector.py"),
    ("ptg_parts", "ptg2_tax_identity_source_copy.py"),
    ("ptg_parts", "ptg2_tax_identity_source_files.py"),
    ("ptg_parts", "ptg2_tax_identity_source_observations.py"),
    ("ptg_parts", "ptg2_tax_identity_source_persisted.py"),
    ("ptg_parts", "ptg2_tax_identity_source_preflight.py"),
    ("ptg_parts", "ptg2_tax_identity_source_projection.py"),
    ("ptg_parts", "ptg2_tax_identity_source_publish.py"),
    ("ptg_parts", "ptg2_tax_identity_source_seal_validation.py"),
    ("ptg_parts", "ptg2_tax_identity_source_stage.py"),
    ("ptg_parts", "ptg2_tax_identity_source_target_preflight.py"),
    ("ptg_parts", "ptg2_tax_identity_source_validation.py"),
)


def shared_v3_publisher_sources(
    source_root: Path,
    *,
    include_provider_graph_v4: bool,
) -> tuple[Path, ...]:
    """Return source paths whose bytes define the shared publisher identity."""
    publisher_sources = tuple(source_root.joinpath(*parts) for parts in _SHARED_V3_PUBLISH_RELATIVE_PATHS)
    if not include_provider_graph_v4:
        return publisher_sources
    return (
        *publisher_sources,
        source_root.parent / "api" / "ptg2_code_filters.py",
        *(source_root.joinpath(*parts) for parts in _SHARED_V4_PUBLISH_RELATIVE_PATHS),
    )


__all__ = [
    "SharedSnapshotPublication",
    "delete_unpublished_shared_v3_snapshot_sources",
    "delete_unpublished_snapshot_sources",
    "publish_override",
    "publish_shared_v3_snapshot_sources",
    "shared_v3_publisher_sources",
    "validate_reused_shared_v3_snapshot_sources",
    "validate_reused_snapshot_sources",
]

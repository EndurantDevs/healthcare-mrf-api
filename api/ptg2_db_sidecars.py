# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Strict cache-free PostgreSQL readers for shared-block PTG V3 serving."""

from __future__ import annotations

import hashlib as hashlib

from api.ptg2_candidate_audit_capacity import INTEGER_KEY_ORDERING_BYTES as INTEGER_KEY_ORDERING_BYTES
from api.ptg2_candidate_audit_capacity import (
    INTEGER_KEY_ORDERING_MEMBERSHIP_BYTES as INTEGER_KEY_ORDERING_MEMBERSHIP_BYTES,
)
from api.ptg2_candidate_audit_capacity import INTEGER_KEY_SET_BYTES as INTEGER_KEY_SET_BYTES
from api.ptg2_candidate_audit_capacity import INTEGER_KEY_SET_MEMBERSHIP_BYTES as INTEGER_KEY_SET_MEMBERSHIP_BYTES
from api.ptg2_candidate_audit_capacity import INTEGER_KEY_TUPLE_BYTES as INTEGER_KEY_TUPLE_BYTES
from api.ptg2_candidate_audit_capacity import INTEGER_KEY_TUPLE_MEMBERSHIP_BYTES as INTEGER_KEY_TUPLE_MEMBERSHIP_BYTES
from api.ptg2_candidate_audit_capacity import (
    CandidateAuditDecodedRetentionBudget as CandidateAuditDecodedRetentionBudget,
)
from api.ptg2_candidate_audit_capacity import retain_unique_integer_key_set as retain_unique_integer_key_set
from api.ptg2_candidate_audit_capacity import retain_unique_integer_keys as retain_unique_integer_keys
from api.ptg2_native_decode import forward_provider_consumers as forward_provider_consumers
from api.ptg2_native_decode import require_forward_provider_key as require_forward_provider_key
from api.ptg2_native_decode import try_visit_native_forward_fragment as try_visit_native_forward_fragment
from api.ptg2_native_decode import try_visit_native_forward_occurrences as try_visit_native_forward_occurrences
from api.ptg2_native_decode import visit_python_multi_source_occurrences as visit_python_multi_source_occurrences
from api.ptg2_shared_blocks import (
    _SHARED_MAPPING_DEFAULT_MAX_RETAINED_BYTES as _SHARED_MAPPING_DEFAULT_MAX_RETAINED_BYTES,
)
from api.ptg2_shared_blocks import _SHARED_MAPPING_RECORD_RETAINED_BYTES as _SHARED_MAPPING_RECORD_RETAINED_BYTES
from api.ptg2_shared_blocks import PTG2_SHARED_PROJECTION_GENERATIONS as PTG2_SHARED_PROJECTION_GENERATIONS
from api.ptg2_shared_blocks import PTG2SharedBlockError as PTG2SharedBlockError
from api.ptg2_shared_blocks import SharedGraphReadLimitError as SharedGraphReadLimitError
from api.ptg2_shared_blocks import SharedMappingReadLimitError as SharedMappingReadLimitError
from api.ptg2_shared_blocks import _require_complete_shared_mapping as _require_complete_shared_mapping
from api.ptg2_shared_blocks import _shared_block_read_request as _shared_block_read_request
from api.ptg2_shared_blocks import _SharedMappingAccumulator as _SharedMappingAccumulator
from api.ptg2_shared_blocks import _stream_shared_mapping_records as _stream_shared_mapping_records
from api.ptg2_shared_blocks import claim_shared_block_processing as claim_shared_block_processing
from api.ptg2_shared_blocks import claim_shared_logical_payload_processing as claim_shared_logical_payload_processing
from api.ptg2_shared_blocks import decode_dense_source_header as decode_dense_source_header
from api.ptg2_shared_blocks import dense_source_key_bits as dense_source_key_bits
from api.ptg2_shared_blocks import fetch_shared_blocks as fetch_shared_blocks
from api.ptg2_shared_blocks import fetch_shared_graph_members as fetch_shared_graph_members
from api.ptg2_shared_blocks import prepare_shared_block_payload as prepare_shared_block_payload
from api.ptg2_shared_blocks import read_strict_uvarint as read_strict_uvarint
from api.ptg2_shared_blocks import register_shared_logical_payload as register_shared_logical_payload
from api.ptg2_shared_blocks import stream_shared_blocks as stream_shared_blocks
from api.ptg_serving.sidecars.forward_batch import _budgeted_forward_input_length as _budgeted_forward_input_length
from api.ptg_serving.sidecars.forward_batch import _claim_forward_request_workspace as _claim_forward_request_workspace
from api.ptg_serving.sidecars.forward_batch import _forward_batch_fragment_views as _forward_batch_fragment_views
from api.ptg_serving.sidecars.forward_batch import (
    _forward_batch_shards_and_filters as _forward_batch_shards_and_filters,
)
from api.ptg_serving.sidecars.forward_batch import _forward_block_occurrence_filter as _forward_block_occurrence_filter
from api.ptg_serving.sidecars.forward_batch import _forward_code_fragment_views as _forward_code_fragment_views
from api.ptg_serving.sidecars.forward_batch import _forward_filter_map_entry_count as _forward_filter_map_entry_count
from api.ptg_serving.sidecars.forward_batch import (
    _forward_fragment_physical_identity as _forward_fragment_physical_identity,
)
from api.ptg_serving.sidecars.forward_batch import _forward_occurrence_filter_count as _forward_occurrence_filter_count
from api.ptg_serving.sidecars.forward_batch import (
    _forward_provider_filter_copy_count as _forward_provider_filter_copy_count,
)
from api.ptg_serving.sidecars.forward_batch import (
    _forward_source_filter_copy_count as _forward_source_filter_copy_count,
)
from api.ptg_serving.sidecars.forward_batch import _freeze_forward_occurrence_batch as _freeze_forward_occurrence_batch
from api.ptg_serving.sidecars.forward_batch import (
    _mutable_forward_occurrence_batch_retained_bytes as _mutable_forward_occurrence_batch_retained_bytes,
)
from api.ptg_serving.sidecars.forward_batch import _MutableForwardOccurrenceBatch as _MutableForwardOccurrenceBatch
from api.ptg_serving.sidecars.forward_batch import (
    _new_mutable_forward_occurrence_batch as _new_mutable_forward_occurrence_batch,
)
from api.ptg_serving.sidecars.forward_batch import (
    _normalized_batch_occurrence_filters as _normalized_batch_occurrence_filters,
)
from api.ptg_serving.sidecars.forward_batch import (
    _normalized_batch_provider_filters as _normalized_batch_provider_filters,
)
from api.ptg_serving.sidecars.forward_batch import _normalized_batch_source_filters as _normalized_batch_source_filters
from api.ptg_serving.sidecars.forward_batch import (
    _retained_forward_rows_by_coordinate as _retained_forward_rows_by_coordinate,
)
from api.ptg_serving.sidecars.forward_batch import (
    _validate_forward_batch_occurrence_scopes as _validate_forward_batch_occurrence_scopes,
)
from api.ptg_serving.sidecars.forward_batch import (
    _validate_forward_occurrence_scope as _validate_forward_occurrence_scope,
)
from api.ptg_serving.sidecars.forward_batch import _validated_forward_rows_by_block as _validated_forward_rows_by_block
from api.ptg_serving.sidecars.forward_batch import (
    forward_occurrence_batch_retained_bytes as forward_occurrence_batch_retained_bytes,
)
from api.ptg_serving.sidecars.forward_decode import (
    _DEFAULT_DECODE_DENSE_SOURCE_HEADER as _DEFAULT_DECODE_DENSE_SOURCE_HEADER,
)
from api.ptg_serving.sidecars.forward_decode import _DEFAULT_DENSE_SOURCE_KEY_AT as _DEFAULT_DENSE_SOURCE_KEY_AT
from api.ptg_serving.sidecars.forward_decode import _DEFAULT_READ_STRICT_UVARINT as _DEFAULT_READ_STRICT_UVARINT
from api.ptg_serving.sidecars.forward_decode import (
    _DEFAULT_VISIT_FORWARD_OCCURRENCES as _DEFAULT_VISIT_FORWARD_OCCURRENCES,
)
from api.ptg_serving.sidecars.forward_decode import (
    _decode_code_records_with_source_count as _decode_code_records_with_source_count,
)
from api.ptg_serving.sidecars.forward_decode import (
    _decode_forward_fragment_unchecked as _decode_forward_fragment_unchecked,
)
from api.ptg_serving.sidecars.forward_decode import _decode_forward_occurrences as _decode_forward_occurrences
from api.ptg_serving.sidecars.forward_decode import _decode_forward_shards_for_code as _decode_forward_shards_for_code
from api.ptg_serving.sidecars.forward_decode import (
    _decode_serving_binary_by_code_record as _decode_serving_binary_by_code_record,
)
from api.ptg_serving.sidecars.forward_decode import (
    _decode_serving_binary_by_code_record_unchecked as _decode_serving_binary_by_code_record_unchecked,
)
from api.ptg_serving.sidecars.forward_decode import (
    _decode_serving_binary_code_records as _decode_serving_binary_code_records,
)
from api.ptg_serving.sidecars.forward_decode import _dense_source_key_at as _dense_source_key_at
from api.ptg_serving.sidecars.forward_decode import _dense_source_vector_view as _dense_source_vector_view
from api.ptg_serving.sidecars.forward_decode import (
    _has_default_forward_fragment_hooks as _has_default_forward_fragment_hooks,
)
from api.ptg_serving.sidecars.forward_decode import _normalized_source_filter as _normalized_source_filter
from api.ptg_serving.sidecars.forward_decode import _ordered_forward_fragments as _ordered_forward_fragments
from api.ptg_serving.sidecars.forward_decode import (
    _validated_forward_price_key_array as _validated_forward_price_key_array,
)
from api.ptg_serving.sidecars.forward_decode import (
    _visit_code_records_with_source_count as _visit_code_records_with_source_count,
)
from api.ptg_serving.sidecars.forward_decode import (
    _visit_forward_fragment_unchecked as _visit_forward_fragment_unchecked,
)
from api.ptg_serving.sidecars.forward_decode import _visit_forward_occurrences as _visit_forward_occurrences
from api.ptg_serving.sidecars.forward_decode import _visit_forward_provider as _visit_forward_provider
from api.ptg_serving.sidecars.forward_decode import _visit_forward_shards_for_code as _visit_forward_shards_for_code
from api.ptg_serving.sidecars.forward_decode import (
    _visit_serving_binary_by_code_record as _visit_serving_binary_by_code_record,
)
from api.ptg_serving.sidecars.forward_decode import (
    _visit_single_source_forward_occurrences as _visit_single_source_forward_occurrences,
)
from api.ptg_serving.sidecars.forward_index import _append_forward_price_membership as _append_forward_price_membership
from api.ptg_serving.sidecars.forward_index import (
    _build_frozen_forward_price_index as _build_frozen_forward_price_index,
)
from api.ptg_serving.sidecars.forward_index import _decoded_forward_batch_keys as _decoded_forward_batch_keys
from api.ptg_serving.sidecars.forward_index import (
    _emit_forward_batch_logical_views as _emit_forward_batch_logical_views,
)
from api.ptg_serving.sidecars.forward_index import (
    _fetch_forward_batch_fragment_views as _fetch_forward_batch_fragment_views,
)
from api.ptg_serving.sidecars.forward_index import _forward_fanout_capture as _forward_fanout_capture
from api.ptg_serving.sidecars.forward_index import (
    _forward_views_by_physical_identity as _forward_views_by_physical_identity,
)
from api.ptg_serving.sidecars.forward_index import _freeze_forward_price_index as _freeze_forward_price_index
from api.ptg_serving.sidecars.forward_index import (
    _lookup_forward_occurrences_batch_claimed as _lookup_forward_occurrences_batch_claimed,
)
from api.ptg_serving.sidecars.forward_index import (
    _mutable_forward_index_retained_bytes as _mutable_forward_index_retained_bytes,
)
from api.ptg_serving.sidecars.forward_index import _mutable_forward_price_index as _mutable_forward_price_index
from api.ptg_serving.sidecars.forward_index import (
    _parse_forward_batch_physical_fragments_once as _parse_forward_batch_physical_fragments_once,
)
from api.ptg_serving.sidecars.forward_index import (
    _parse_physical_forward_fragment_once as _parse_physical_forward_fragment_once,
)
from api.ptg_serving.sidecars.forward_index import _visit_forward_batch_keys as _visit_forward_batch_keys
from api.ptg_serving.sidecars.forward_index import (
    _visit_forward_batch_keys_with_retention as _visit_forward_batch_keys_with_retention,
)
from api.ptg_serving.sidecars.forward_index import lookup_binary_code_batch_from_db as lookup_binary_code_batch_from_db
from api.ptg_serving.sidecars.forward_index import (
    lookup_forward_occurrences_batch_from_db as lookup_forward_occurrences_batch_from_db,
)
from api.ptg_serving.sidecars.forward_index import (
    lookup_forward_price_index_from_db as lookup_forward_price_index_from_db,
)
from api.ptg_serving.sidecars.forward_prefix import _collect_forward_prefix as _collect_forward_prefix
from api.ptg_serving.sidecars.forward_prefix import _forward_prefix_collector as _forward_prefix_collector
from api.ptg_serving.sidecars.forward_prefix import _forward_prefix_rank as _forward_prefix_rank
from api.ptg_serving.sidecars.forward_prefix import _forward_response_rank as _forward_response_rank
from api.ptg_serving.sidecars.forward_prefix import _ForwardPrefixCollector as _ForwardPrefixCollector
from api.ptg_serving.sidecars.forward_prefix import _materialize_forward_prefix as _materialize_forward_prefix
from api.ptg_serving.sidecars.forward_prefix import _RetainedForwardPrefixOccurrence as _RetainedForwardPrefixOccurrence
from api.ptg_serving.sidecars.forward_prefix import has_serving_binary_code_block as has_serving_binary_code_block
from api.ptg_serving.sidecars.forward_prefix import (
    lookup_code_prefix_occurrences_from_db as lookup_code_prefix_occurrences_from_db,
)
from api.ptg_serving.sidecars.forward_prefix import lookup_code_prefix_rows_from_db as lookup_code_prefix_rows_from_db
from api.ptg_serving.sidecars.forward_prefix import lookup_price_ids_from_db as lookup_price_ids_from_db
from api.ptg_serving.sidecars.forward_prefix import (
    lookup_serving_binary_by_code_prefix_from_db as lookup_serving_binary_by_code_prefix_from_db,
)
from api.ptg_serving.sidecars.forward_prefix import serving_binary_code_block_exists as serving_binary_code_block_exists
from api.ptg_serving.sidecars.forward_rows import _flatten_forward_shard_keys as _flatten_forward_shard_keys
from api.ptg_serving.sidecars.forward_rows import _group_forward_fragments_by_code as _group_forward_fragments_by_code
from api.ptg_serving.sidecars.forward_rows import _lookup_forward_references as _lookup_forward_references
from api.ptg_serving.sidecars.forward_rows import _materialize_forward_rows as _materialize_forward_rows
from api.ptg_serving.sidecars.forward_rows import (
    _provider_counts_for_decoded_keys as _provider_counts_for_decoded_keys,
)
from api.ptg_serving.sidecars.forward_rows import _shared_provider_counts_for_keys as _shared_provider_counts_for_keys
from api.ptg_serving.sidecars.forward_rows import lookup_code_rows_from_db as lookup_code_rows_from_db
from api.ptg_serving.sidecars.forward_rows import (
    lookup_serving_binary_by_code_from_db as lookup_serving_binary_by_code_from_db,
)
from api.ptg_serving.sidecars.logical_blocks import _assembled_logical_blocks as _assembled_logical_blocks
from api.ptg_serving.sidecars.logical_blocks import _claim_logical_block_processing as _claim_logical_block_processing
from api.ptg_serving.sidecars.logical_blocks import _fragments_by_logical_key as _fragments_by_logical_key
from api.ptg_serving.sidecars.logical_blocks import _logical_block_physical_hashes as _logical_block_physical_hashes
from api.ptg_serving.sidecars.logical_blocks import (
    _logical_blocks_by_physical_identity as _logical_blocks_by_physical_identity,
)
from api.ptg_serving.sidecars.logical_blocks import _prepare_logical_block_fragments as _prepare_logical_block_fragments
from api.ptg_serving.sidecars.logical_blocks import _shared_logical_blocks_by_key as _shared_logical_blocks_by_key
from api.ptg_serving.sidecars.logical_blocks import _SharedLogicalBlock as _SharedLogicalBlock
from api.ptg_serving.sidecars.models import (
    _FORWARD_COORDINATE_MAP_RETAINED_BYTES as _FORWARD_COORDINATE_MAP_RETAINED_BYTES,
)
from api.ptg_serving.sidecars.models import _FORWARD_COORDINATE_RETAINED_BYTES as _FORWARD_COORDINATE_RETAINED_BYTES
from api.ptg_serving.sidecars.models import (
    _FORWARD_DISCOVERED_SHARD_RETAINED_BYTES as _FORWARD_DISCOVERED_SHARD_RETAINED_BYTES,
)
from api.ptg_serving.sidecars.models import _FORWARD_FANOUT_ROW_RETAINED_BYTES as _FORWARD_FANOUT_ROW_RETAINED_BYTES
from api.ptg_serving.sidecars.models import (
    _FORWARD_FILTER_MAP_ENTRY_RETAINED_BYTES as _FORWARD_FILTER_MAP_ENTRY_RETAINED_BYTES,
)
from api.ptg_serving.sidecars.models import (
    _FORWARD_FRAGMENT_WORKSPACE_RETAINED_BYTES as _FORWARD_FRAGMENT_WORKSPACE_RETAINED_BYTES,
)
from api.ptg_serving.sidecars.models import (
    _FORWARD_OCCURRENCE_BATCH_FROZEN_CODE_RETAINED_BYTES as _FORWARD_OCCURRENCE_BATCH_FROZEN_CODE_RETAINED_BYTES,
)
from api.ptg_serving.sidecars.models import (
    _FORWARD_OCCURRENCE_BATCH_FROZEN_ROW_RETAINED_BYTES as _FORWARD_OCCURRENCE_BATCH_FROZEN_ROW_RETAINED_BYTES,
)
from api.ptg_serving.sidecars.models import (
    _FORWARD_OCCURRENCE_BATCH_MAP_RETAINED_BYTES as _FORWARD_OCCURRENCE_BATCH_MAP_RETAINED_BYTES,
)
from api.ptg_serving.sidecars.models import (
    _FORWARD_OCCURRENCE_BATCH_MUTABLE_CODE_RETAINED_BYTES as _FORWARD_OCCURRENCE_BATCH_MUTABLE_CODE_RETAINED_BYTES,
)
from api.ptg_serving.sidecars.models import (
    _FORWARD_OCCURRENCE_BATCH_ROW_RETAINED_BYTES as _FORWARD_OCCURRENCE_BATCH_ROW_RETAINED_BYTES,
)
from api.ptg_serving.sidecars.models import _FORWARD_OCCURRENCE_RETAINED_BYTES as _FORWARD_OCCURRENCE_RETAINED_BYTES
from api.ptg_serving.sidecars.models import (
    _FORWARD_OCCURRENCE_WORKSPACE_RETAINED_BYTES as _FORWARD_OCCURRENCE_WORKSPACE_RETAINED_BYTES,
)
from api.ptg_serving.sidecars.models import _FORWARD_PRICE_KEY_RETAINED_BYTES as _FORWARD_PRICE_KEY_RETAINED_BYTES
from api.ptg_serving.sidecars.models import (
    _FORWARD_PROVIDER_FILTER_COPY_RETAINED_BYTES as _FORWARD_PROVIDER_FILTER_COPY_RETAINED_BYTES,
)
from api.ptg_serving.sidecars.models import _FORWARD_REQUEST_BASE_RETAINED_BYTES as _FORWARD_REQUEST_BASE_RETAINED_BYTES
from api.ptg_serving.sidecars.models import _FORWARD_REQUEST_CODE_RETAINED_BYTES as _FORWARD_REQUEST_CODE_RETAINED_BYTES
from api.ptg_serving.sidecars.models import _FORWARD_RESULT_MAP_RETAINED_BYTES as _FORWARD_RESULT_MAP_RETAINED_BYTES
from api.ptg_serving.sidecars.models import (
    _FORWARD_RESULT_OCCURRENCE_RETAINED_BYTES as _FORWARD_RESULT_OCCURRENCE_RETAINED_BYTES,
)
from api.ptg_serving.sidecars.models import (
    _FORWARD_RESULT_PRICE_KEY_RETAINED_BYTES as _FORWARD_RESULT_PRICE_KEY_RETAINED_BYTES,
)
from api.ptg_serving.sidecars.models import (
    _FORWARD_SOURCE_FILTER_COPY_RETAINED_BYTES as _FORWARD_SOURCE_FILTER_COPY_RETAINED_BYTES,
)
from api.ptg_serving.sidecars.models import _IDENTIFIER_RE as _IDENTIFIER_RE
from api.ptg_serving.sidecars.models import _PRICE_ATOM_RETAINED_BYTES as _PRICE_ATOM_RETAINED_BYTES
from api.ptg_serving.sidecars.models import (
    _PRICE_MEMBERSHIP_OWNER_RETAINED_BYTES as _PRICE_MEMBERSHIP_OWNER_RETAINED_BYTES,
)
from api.ptg_serving.sidecars.models import (
    _PRICE_MEMBERSHIP_PHYSICAL_IDENTITY_DOMAIN as _PRICE_MEMBERSHIP_PHYSICAL_IDENTITY_DOMAIN,
)
from api.ptg_serving.sidecars.models import _PRICE_MEMBERSHIP_RETAINED_BYTES as _PRICE_MEMBERSHIP_RETAINED_BYTES
from api.ptg_serving.sidecars.models import _PROVIDER_CODE_DECODED_BUCKET_BYTES as _PROVIDER_CODE_DECODED_BUCKET_BYTES
from api.ptg_serving.sidecars.models import _PROVIDER_CODE_DECODED_MAP_BYTES as _PROVIDER_CODE_DECODED_MAP_BYTES
from api.ptg_serving.sidecars.models import (
    _PROVIDER_CODE_DECODED_MEMBERSHIP_BYTES as _PROVIDER_CODE_DECODED_MEMBERSHIP_BYTES,
)
from api.ptg_serving.sidecars.models import _SERVING_BINARY_BY_CODE_BLOCK_SPAN as _SERVING_BINARY_BY_CODE_BLOCK_SPAN
from api.ptg_serving.sidecars.models import (
    _SERVING_BINARY_BY_CODE_DICTIONARY_KIND as _SERVING_BINARY_BY_CODE_DICTIONARY_KIND,
)
from api.ptg_serving.sidecars.models import (
    _SERVING_BINARY_BY_CODE_PROVIDER_SHARD_KIND as _SERVING_BINARY_BY_CODE_PROVIDER_SHARD_KIND,
)
from api.ptg_serving.sidecars.models import (
    _SERVING_BINARY_BY_CODE_PROVIDER_SHARD_SPAN_DEFAULT as _SERVING_BINARY_BY_CODE_PROVIDER_SHARD_SPAN_DEFAULT,
)
from api.ptg_serving.sidecars.models import _SERVING_BINARY_MAX_DENSE_KEY as _SERVING_BINARY_MAX_DENSE_KEY
from api.ptg_serving.sidecars.models import (
    MAX_PRICE_MEMBERSHIP_ALIAS_RETAINED_BYTES as MAX_PRICE_MEMBERSHIP_ALIAS_RETAINED_BYTES,
)
from api.ptg_serving.sidecars.models import MAX_PRICE_MEMBERSHIP_CACHED_BLOCKS as MAX_PRICE_MEMBERSHIP_CACHED_BLOCKS
from api.ptg_serving.sidecars.models import (
    MAX_PRICE_MEMBERSHIP_CACHED_FRAGMENTS as MAX_PRICE_MEMBERSHIP_CACHED_FRAGMENTS,
)
from api.ptg_serving.sidecars.models import (
    PRICE_MEMBERSHIP_ALIAS_INDEX_RETAINED_BYTES_PER_BLOCK as PRICE_MEMBERSHIP_ALIAS_INDEX_RETAINED_BYTES_PER_BLOCK,
)
from api.ptg_serving.sidecars.models import (
    PRICE_MEMBERSHIP_TRANSIENT_BYTES_PER_FRAGMENT as PRICE_MEMBERSHIP_TRANSIENT_BYTES_PER_FRAGMENT,
)
from api.ptg_serving.sidecars.models import ForwardReadBudget as ForwardReadBudget
from api.ptg_serving.sidecars.models import ForwardReadBudgetExceeded as ForwardReadBudgetExceeded
from api.ptg_serving.sidecars.models import PTG2ServingBinaryRow as PTG2ServingBinaryRow
from api.ptg_serving.sidecars.models import _forward_code_key_retention_peaks as _forward_code_key_retention_peaks
from api.ptg_serving.sidecars.models import _forward_visit_retention_upper_bound as _forward_visit_retention_upper_bound
from api.ptg_serving.sidecars.models import _ForwardBatchFragmentView as _ForwardBatchFragmentView
from api.ptg_serving.sidecars.models import _ForwardBatchOptions as _ForwardBatchOptions
from api.ptg_serving.sidecars.models import _ForwardFanoutCapture as _ForwardFanoutCapture
from api.ptg_serving.sidecars.models import _ForwardFragmentCursor as _ForwardFragmentCursor
from api.ptg_serving.sidecars.models import _ForwardFragmentValidation as _ForwardFragmentValidation
from api.ptg_serving.sidecars.models import _ForwardLookupOptions as _ForwardLookupOptions
from api.ptg_serving.sidecars.models import _ForwardShardVisitOptions as _ForwardShardVisitOptions
from api.ptg_serving.sidecars.models import _ForwardTemporaryRetention as _ForwardTemporaryRetention
from api.ptg_serving.sidecars.models import _ParsedForwardFragment as _ParsedForwardFragment
from api.ptg_serving.sidecars.models import _PreparedProviderSetFilter as _PreparedProviderSetFilter
from api.ptg_serving.sidecars.models import _ProviderCodeRequests as _ProviderCodeRequests
from api.ptg_serving.sidecars.models import _ValidatedProviderCodeRequests as _ValidatedProviderCodeRequests
from api.ptg_serving.sidecars.models import (
    forward_price_index_retention_upper_bound as forward_price_index_retention_upper_bound,
)
from api.ptg_serving.sidecars.models import (
    forward_price_row_retention_upper_bound as forward_price_row_retention_upper_bound,
)
from api.ptg_serving.sidecars.pages_and_graph import _provider_page_for_alias as _provider_page_for_alias
from api.ptg_serving.sidecars.pages_and_graph import has_shared_provider_pages_in_db as has_shared_provider_pages_in_db
from api.ptg_serving.sidecars.pages_and_graph import lookup_shared_code_page_from_db as lookup_shared_code_page_from_db
from api.ptg_serving.sidecars.pages_and_graph import (
    lookup_shared_graph_members_from_db as lookup_shared_graph_members_from_db,
)
from api.ptg_serving.sidecars.pages_and_graph import (
    lookup_shared_provider_pages_from_db as lookup_shared_provider_pages_from_db,
)
from api.ptg_serving.sidecars.price_atoms import _claim_price_membership_retention as _claim_price_membership_retention
from api.ptg_serving.sidecars.price_atoms import _decode_price_atom_block as _decode_price_atom_block
from api.ptg_serving.sidecars.price_atoms import (
    _decode_price_membership_alias_group as _decode_price_membership_alias_group,
)
from api.ptg_serving.sidecars.price_atoms import (
    _preflight_price_membership_aliases_from_db as _preflight_price_membership_aliases_from_db,
)
from api.ptg_serving.sidecars.price_atoms import _price_atoms_from_aliases as _price_atoms_from_aliases
from api.ptg_serving.sidecars.price_atoms import (
    _price_keys_for_membership_aliases as _price_keys_for_membership_aliases,
)
from api.ptg_serving.sidecars.price_atoms import (
    _price_membership_block_identities as _price_membership_block_identities,
)
from api.ptg_serving.sidecars.price_atoms import _price_membership_blocks as _price_membership_blocks
from api.ptg_serving.sidecars.price_atoms import _price_membership_read_plan as _price_membership_read_plan
from api.ptg_serving.sidecars.price_atoms import (
    _price_membership_read_record_limit as _price_membership_read_record_limit,
)
from api.ptg_serving.sidecars.price_atoms import _PriceMembershipAliasCache as _PriceMembershipAliasCache
from api.ptg_serving.sidecars.price_atoms import _PriceMembershipAliasKey as _PriceMembershipAliasKey
from api.ptg_serving.sidecars.price_atoms import _PriceMembershipAliasOwner as _PriceMembershipAliasOwner
from api.ptg_serving.sidecars.price_atoms import _PriceMembershipBlockIdentity as _PriceMembershipBlockIdentity
from api.ptg_serving.sidecars.price_atoms import _PriceMembershipBlockKey as _PriceMembershipBlockKey
from api.ptg_serving.sidecars.price_atoms import _PriceMembershipReadPlan as _PriceMembershipReadPlan
from api.ptg_serving.sidecars.price_atoms import (
    _retain_missing_price_membership_identities as _retain_missing_price_membership_identities,
)
from api.ptg_serving.sidecars.price_atoms import _retain_price_atom_alias_group as _retain_price_atom_alias_group
from api.ptg_serving.sidecars.price_atoms import (
    _retain_price_membership_identities as _retain_price_membership_identities,
)
from api.ptg_serving.sidecars.price_atoms import _retained_price_memberships as _retained_price_memberships
from api.ptg_serving.sidecars.price_atoms import _RetainedPriceAtoms as _RetainedPriceAtoms
from api.ptg_serving.sidecars.price_atoms import (
    _validated_price_membership_identity as _validated_price_membership_identity,
)
from api.ptg_serving.sidecars.price_atoms import (
    lookup_price_atom_memberships_from_db as lookup_price_atom_memberships_from_db,
)
from api.ptg_serving.sidecars.price_atoms import (
    lookup_shared_price_atom_memberships_from_db as lookup_shared_price_atom_memberships_from_db,
)
from api.ptg_serving.sidecars.price_atoms import lookup_shared_price_atoms_from_db as lookup_shared_price_atoms_from_db
from api.ptg_serving.sidecars.provider_codes import (
    _AUDIT_INTEGER_MAP_BUCKET_BYTES as _AUDIT_INTEGER_MAP_BUCKET_BYTES,
)
from api.ptg_serving.sidecars.provider_codes import _AUDIT_INTEGER_MAP_BYTES as _AUDIT_INTEGER_MAP_BYTES
from api.ptg_serving.sidecars.provider_codes import (
    _AUDIT_INTEGER_SET_MEMBERSHIP_BYTES as _AUDIT_INTEGER_SET_MEMBERSHIP_BYTES,
)
from api.ptg_serving.sidecars.provider_codes import (
    _claim_decoded_provider_code_bucket as _claim_decoded_provider_code_bucket,
)
from api.ptg_serving.sidecars.provider_codes import _decoded_provider_code_offsets as _decoded_provider_code_offsets
from api.ptg_serving.sidecars.provider_codes import _freeze_provider_code_requests as _freeze_provider_code_requests
from api.ptg_serving.sidecars.provider_codes import (
    _lookup_prepared_code_map_from_db as _lookup_prepared_code_map_from_db,
)
from api.ptg_serving.sidecars.provider_codes import (
    _lookup_provider_code_keys_from_db as _lookup_provider_code_keys_from_db,
)
from api.ptg_serving.sidecars.provider_codes import (
    _normalize_provider_code_requests as _normalize_provider_code_requests,
)
from api.ptg_serving.sidecars.provider_codes import _ordered_code_intersection as _ordered_code_intersection
from api.ptg_serving.sidecars.provider_codes import _postgres_integer_key as _postgres_integer_key
from api.ptg_serving.sidecars.provider_codes import _provider_code_decode_plan as _provider_code_decode_plan
from api.ptg_serving.sidecars.provider_codes import _provider_code_keys_from_aliases as _provider_code_keys_from_aliases
from api.ptg_serving.sidecars.provider_codes import _provider_retention_callback as _provider_retention_callback
from api.ptg_serving.sidecars.provider_codes import _ProviderCodeAliasContext as _ProviderCodeAliasContext
from api.ptg_serving.sidecars.provider_codes import _ProviderCodeDecodePlan as _ProviderCodeDecodePlan
from api.ptg_serving.sidecars.provider_codes import _ProviderCodeRetentionBudget as _ProviderCodeRetentionBudget
from api.ptg_serving.sidecars.provider_codes import _requested_alias_counts as _requested_alias_counts
from api.ptg_serving.sidecars.provider_codes import (
    _requested_code_keys_by_representative_offset as _requested_code_keys_by_representative_offset,
)
from api.ptg_serving.sidecars.provider_codes import _requested_offsets_by_block as _requested_offsets_by_block
from api.ptg_serving.sidecars.provider_codes import _retain_provider_aliases as _retain_provider_aliases
from api.ptg_serving.sidecars.provider_codes import (
    _retain_provider_code_alias_group as _retain_provider_code_alias_group,
)
from api.ptg_serving.sidecars.provider_codes import _retain_provider_code_groups as _retain_provider_code_groups
from api.ptg_serving.sidecars.provider_codes import (
    _validate_provider_code_request_capacity as _validate_provider_code_request_capacity,
)
from api.ptg_serving.sidecars.provider_codes import _validated_prepared_keys as _validated_prepared_keys
from api.ptg_serving.sidecars.provider_codes import (
    lookup_provider_code_intersections_from_db as lookup_provider_code_intersections_from_db,
)
from api.ptg_serving.sidecars.provider_codes import (
    lookup_provider_code_keys_from_db as lookup_provider_code_keys_from_db,
)
from api.ptg_serving.sidecars.provider_codes import lookup_provider_code_map_from_db as lookup_provider_code_map_from_db
from api.ptg_serving.sidecars.provider_codes import (
    lookup_shared_provider_code_intersections_from_db as lookup_shared_provider_code_intersections_from_db,
)
from api.ptg_serving.sidecars.provider_codes import (
    lookup_shared_provider_code_keys_from_db as lookup_shared_provider_code_keys_from_db,
)
from api.ptg_serving.sidecars.provider_codes import (
    lookup_shared_provider_code_map_from_db as lookup_shared_provider_code_map_from_db,
)
from api.ptg_serving.sidecars.shards import _collect_forward_shard_keys as _collect_forward_shard_keys
from api.ptg_serving.sidecars.shards import _computed_forward_shard_keys as _computed_forward_shard_keys
from api.ptg_serving.sidecars.shards import _decode_serving_binary_payload as _decode_serving_binary_payload
from api.ptg_serving.sidecars.shards import _dictionary_alias_values as _dictionary_alias_values
from api.ptg_serving.sidecars.shards import _dictionary_fragments_by_hash as _dictionary_fragments_by_hash
from api.ptg_serving.sidecars.shards import _discover_forward_shard_keys as _discover_forward_shard_keys
from api.ptg_serving.sidecars.shards import _fetch_shared_block_fragments as _fetch_shared_block_fragments
from api.ptg_serving.sidecars.shards import _forward_code_block_bounds as _forward_code_block_bounds
from api.ptg_serving.sidecars.shards import _forward_provider_range_for_block as _forward_provider_range_for_block
from api.ptg_serving.sidecars.shards import _forward_provider_shard_block_key as _forward_provider_shard_block_key
from api.ptg_serving.sidecars.shards import _forward_shard_keys_for_read as _forward_shard_keys_for_read
from api.ptg_serving.sidecars.shards import _id_text as _id_text
from api.ptg_serving.sidecars.shards import _iterate_forward_query_rows as _iterate_forward_query_rows
from api.ptg_serving.sidecars.shards import _legacy_forward_shard_rows as _legacy_forward_shard_rows
from api.ptg_serving.sidecars.shards import _normalized_code_key as _normalized_code_key
from api.ptg_serving.sidecars.shards import _normalized_price_item_count as _normalized_price_item_count
from api.ptg_serving.sidecars.shards import _normalized_provider_set_filter as _normalized_provider_set_filter
from api.ptg_serving.sidecars.shards import _normalized_provider_shard_span as _normalized_provider_shard_span
from api.ptg_serving.sidecars.shards import (
    _packed_finalizer_block_keys_by_range as _packed_finalizer_block_keys_by_range,
)
from api.ptg_serving.sidecars.shards import _prepare_provider_set_filter as _prepare_provider_set_filter
from api.ptg_serving.sidecars.shards import _read_uvarint as _read_uvarint
from api.ptg_serving.sidecars.shards import _required_shared_snapshot_key as _required_shared_snapshot_key
from api.ptg_serving.sidecars.shards import _row_mapping as _row_mapping
from api.ptg_serving.sidecars.shards import _safe_qualified_table_name as _safe_qualified_table_name
from api.ptg_serving.sidecars.shards import (
    _serving_binary_dictionary_values_for_keys as _serving_binary_dictionary_values_for_keys,
)
from api.ptg_serving.sidecars.shards import _serving_binary_payload_rows as _serving_binary_payload_rows
from api.ptg_serving.sidecars.shards import (
    _serving_binary_payload_rows_for_keys as _serving_binary_payload_rows_for_keys,
)
from api.ptg_serving.sidecars.shards import _shared_dictionary_values_for_keys as _shared_dictionary_values_for_keys
from api.ptg_serving.sidecars.shards import (
    _shared_serving_binary_payload_rows_for_keys as _shared_serving_binary_payload_rows_for_keys,
)
from api.ptg_serving.sidecars.shards import _validate_dictionary_keys as _validate_dictionary_keys
from process.ptg_parts.db_tables import (
    _quote_ident as _quote_ident,
)
from process.ptg_parts.ptg2_manifest_artifacts import ManifestReadLimitError as ManifestReadLimitError
from process.ptg_parts.ptg2_manifest_artifacts import PTG2ManifestArtifactError as PTG2ManifestArtifactError
from process.ptg_parts.ptg2_v4_finalizer_maps import FinalizerMapError as FinalizerMapError
from process.ptg_parts.ptg2_v4_finalizer_maps import has_complete_v4_finalizer_map as has_complete_v4_finalizer_map
from process.ptg_parts.ptg2_v4_finalizer_range_reader import (
    load_v4_finalizer_range_keys as load_v4_finalizer_range_keys,
)

# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

from __future__ import annotations

import asyncio
import datetime
import importlib
import logging
import os
import re
import time
from collections.abc import Awaitable, Callable, Iterable, Mapping
from dataclasses import dataclass

from arq import create_pool

from db.models import (
    EntityAddressEvidence as EntityAddressEvidence,
)
from db.models import (
    EntityAddressMedicationBridge as EntityAddressMedicationBridge,
)
from db.models import (
    EntityAddressNetworkBridge as EntityAddressNetworkBridge,
)
from db.models import (
    EntityAddressPlanBridge as EntityAddressPlanBridge,
)
from db.models import (
    EntityAddressProcedureBridge as EntityAddressProcedureBridge,
)
from db.models import (
    EntityAddressUnified as EntityAddressUnified,
)
from db.models import (
    FacilityAnchorNPICandidate as FacilityAnchorNPICandidate,
)
from db.models import (
    db as db,
)
from db.models import entity_address_unified as address_model_mod
from process import address_corroboration_phase as payer_corroboration_phase
from process import addresses as address_sql
from process import cms_npd_typed_address_source as cms_npd_source
from process import entity_address_aggregation_batch as aggregate_batches
from process import entity_address_archive_fill as archive_fill
from process import entity_address_batch as address_batches
from process import entity_address_candidate_preparation as candidate_preparation
from process import entity_address_cutover_blockers as cutover_blockers_mod
from process import entity_address_geo_rewrite as geo_rewrite
from process import entity_address_partial_projection as partial_projection
from process import entity_address_phone_consensus as phone_consensus
from process import entity_address_post_stage_fast as post_stage_fast
from process import entity_address_pre_cutover as pre_cutover_mod
from process import entity_address_preparation_admission as preparation_admission
from process import entity_address_prepared_doctors as prepared_doctors_mod
from process import entity_address_publish_validation as _publish_guard
from process import entity_address_result_generation as result_generation_mod
from process import entity_address_rows_native as row_preparation_mod
from process import entity_address_rows_preparation as prepared_rows_mod
from process import entity_address_scratch_cleanup as scratch_cleanup
from process import entity_address_source_sharding as source_sharding
from process import provider_directory_named_edition as named_source_editions
from process import provider_directory_profile as profile_artifact
from process import provider_directory_serving_recovery as serving_recovery_mod
from process import provider_geo_search as provider_geo_search
from process.address_corroboration_rust_runner import (
    publish_context_source_stats as publish_context_source_stats,
)
from process.addresses import normalization as _addr_normalization
from process.addresses import publish as _addr_publish
from process.addresses import runtime as _addr_runtime
from process.addresses import staging as _addr_staging
from process.addresses.constants import (
    ALIAS_BASE_ADDRESS_VERSION_PREFIX as ALIAS_BASE_ADDRESS_VERSION_PREFIX,
)
from process.addresses.constants import (
    ARCHIVE_COORDINATE_EPSILON_DEGREES as ARCHIVE_COORDINATE_EPSILON_DEGREES,
)
from process.addresses.constants import (
    ARCHIVE_IDENTITY_VERSION as ARCHIVE_IDENTITY_VERSION,
)
from process.addresses.constants import (
    BASE_ADDRESS_VERSION as BASE_ADDRESS_VERSION,
)
from process.addresses.constants import (
    DEFAULT_AGGREGATE_CONCURRENCY as DEFAULT_AGGREGATE_CONCURRENCY,
)
from process.addresses.constants import (
    DEFAULT_AGGREGATE_SHARDS as DEFAULT_AGGREGATE_SHARDS,
)
from process.addresses.constants import (
    DEFAULT_AGGREGATE_SOURCE_RECORD_IDS as DEFAULT_AGGREGATE_SOURCE_RECORD_IDS,
)
from process.addresses.constants import (
    DEFAULT_BUILD_CODE_BRIDGES as DEFAULT_BUILD_CODE_BRIDGES,
)
from process.addresses.constants import (
    DEFAULT_BUILD_FACILITY_CANDIDATES as DEFAULT_BUILD_FACILITY_CANDIDATES,
)
from process.addresses.constants import (
    DEFAULT_BUILD_NETWORK_BRIDGE as DEFAULT_BUILD_NETWORK_BRIDGE,
)
from process.addresses.constants import (
    DEFAULT_COMPACT_SOURCE_RECORD_IDS as DEFAULT_COMPACT_SOURCE_RECORD_IDS,
)
from process.addresses.constants import (
    DEFAULT_COMPACT_SOURCE_RECORD_IDS_BY_REWRITE as DEFAULT_COMPACT_SOURCE_RECORD_IDS_BY_REWRITE,
)
from process.addresses.constants import (
    DEFAULT_CUTOVER_LOCK_TIMEOUT as DEFAULT_CUTOVER_LOCK_TIMEOUT,
)
from process.addresses.constants import (
    DEFAULT_CUTOVER_RETRY_ATTEMPTS as DEFAULT_CUTOVER_RETRY_ATTEMPTS,
)
from process.addresses.constants import (
    DEFAULT_CUTOVER_RETRY_BACKOFF_MS as DEFAULT_CUTOVER_RETRY_BACKOFF_MS,
)
from process.addresses.constants import (
    DEFAULT_CUTOVER_RETRY_MAX_BACKOFF_MS as DEFAULT_CUTOVER_RETRY_MAX_BACKOFF_MS,
)
from process.addresses.constants import (
    DEFAULT_DEFER_PUBLISH_VALIDATION as DEFAULT_DEFER_PUBLISH_VALIDATION,
)
from process.addresses.constants import (
    DEFAULT_ENABLE_INFERENCE as DEFAULT_ENABLE_INFERENCE,
)
from process.addresses.constants import (
    DEFAULT_ENABLE_NAME_FALLBACK_INFERENCE as DEFAULT_ENABLE_NAME_FALLBACK_INFERENCE,
)
from process.addresses.constants import (
    DEFAULT_ENABLE_NPI_OTHER_IDENTIFIER_INFERENCE as DEFAULT_ENABLE_NPI_OTHER_IDENTIFIER_INFERENCE,
)
from process.addresses.constants import (
    DEFAULT_ENABLE_NPPES_BROAD_INFERENCE as DEFAULT_ENABLE_NPPES_BROAD_INFERENCE,
)
from process.addresses.constants import (
    DEFAULT_ENABLE_NPPES_NAME_INFERENCE as DEFAULT_ENABLE_NPPES_NAME_INFERENCE,
)
from process.addresses.constants import (
    DEFAULT_ENRICH_CONCURRENCY as DEFAULT_ENRICH_CONCURRENCY,
)
from process.addresses.constants import (
    DEFAULT_ENRICH_SHARDS as DEFAULT_ENRICH_SHARDS,
)
from process.addresses.constants import (
    DEFAULT_EVIDENCE_CONCURRENCY as DEFAULT_EVIDENCE_CONCURRENCY,
)
from process.addresses.constants import (
    DEFAULT_EVIDENCE_SHARDS as DEFAULT_EVIDENCE_SHARDS,
)
from process.addresses.constants import (
    DEFAULT_FACILITY_ANCHOR_NPI_CANDIDATE_INCLUDE_NPPES as DEFAULT_FACILITY_ANCHOR_NPI_CANDIDATE_INCLUDE_NPPES,
)
from process.addresses.constants import (
    DEFAULT_FACILITY_ANCHOR_NPI_CANDIDATE_INCLUDE_OTHER_IDENTIFIER as DEFAULT_FACILITY_ANCHOR_NPI_CANDIDATE_INCLUDE_OTHER_IDENTIFIER,
)
from process.addresses.constants import (
    DEFAULT_FACILITY_ANCHOR_NPI_CANDIDATE_LIMIT as DEFAULT_FACILITY_ANCHOR_NPI_CANDIDATE_LIMIT,
)
from process.addresses.constants import (
    DEFAULT_FACILITY_CANDIDATE_SHARDS as DEFAULT_FACILITY_CANDIDATE_SHARDS,
)
from process.addresses.constants import (
    DEFAULT_FINAL_SUMMARY_COUNTS as DEFAULT_FINAL_SUMMARY_COUNTS,
)
from process.addresses.constants import (
    DEFAULT_INLINE_SOURCE_EVIDENCE as DEFAULT_INLINE_SOURCE_EVIDENCE,
)
from process.addresses.constants import (
    DEFAULT_KEEP_RAW_STAGE as DEFAULT_KEEP_RAW_STAGE,
)
from process.addresses.constants import (
    DEFAULT_MEDICATION_BRIDGE_SHARDS as DEFAULT_MEDICATION_BRIDGE_SHARDS,
)
from process.addresses.constants import (
    DEFAULT_MIN_ROWS as DEFAULT_MIN_ROWS,
)
from process.addresses.constants import (
    DEFAULT_POST_PUBLISH_INDEX_CONCURRENTLY as DEFAULT_POST_PUBLISH_INDEX_CONCURRENTLY,
)
from process.addresses.constants import (
    DEFAULT_POST_PUBLISH_INDEX_PROFILE as DEFAULT_POST_PUBLISH_INDEX_PROFILE,
)
from process.addresses.constants import (
    DEFAULT_PROCEDURE_BRIDGE_SHARDS as DEFAULT_PROCEDURE_BRIDGE_SHARDS,
)
from process.addresses.constants import (
    DEFAULT_PROVIDER_DIRECTORY_PARTIAL_SCOPE as DEFAULT_PROVIDER_DIRECTORY_PARTIAL_SCOPE,
)
from process.addresses.constants import (
    DEFAULT_PROVIDER_DIRECTORY_SOURCE_BATCH_SIZE as DEFAULT_PROVIDER_DIRECTORY_SOURCE_BATCH_SIZE,
)
from process.addresses.constants import (
    DEFAULT_RAW_GROUP_INDEX_PROFILE as DEFAULT_RAW_GROUP_INDEX_PROFILE,
)
from process.addresses.constants import (
    DEFAULT_REQUIRE_INLINE_SOURCE_EVIDENCE as DEFAULT_REQUIRE_INLINE_SOURCE_EVIDENCE,
)
from process.addresses.constants import (
    DEFAULT_SERVING_ONLY_REFRESH as DEFAULT_SERVING_ONLY_REFRESH,
)
from process.addresses.constants import (
    DEFAULT_SOURCE_CONCURRENCY as DEFAULT_SOURCE_CONCURRENCY,
)
from process.addresses.constants import (
    DEFAULT_SOURCE_TABLE_SHARDS as DEFAULT_SOURCE_TABLE_SHARDS,
)
from process.addresses.constants import (
    DEFAULT_SPLIT_ARRAY_AGGREGATES as DEFAULT_SPLIT_ARRAY_AGGREGATES,
)
from process.addresses.constants import (
    DEFAULT_SQL_JIT as DEFAULT_SQL_JIT,
)
from process.addresses.constants import (
    DEFAULT_SQL_LOCK_TIMEOUT as DEFAULT_SQL_LOCK_TIMEOUT,
)
from process.addresses.constants import (
    DEFAULT_SQL_MAINTENANCE_WORK_MEM as DEFAULT_SQL_MAINTENANCE_WORK_MEM,
)
from process.addresses.constants import (
    DEFAULT_SQL_STATEMENT_TIMEOUT as DEFAULT_SQL_STATEMENT_TIMEOUT,
)
from process.addresses.constants import (
    DEFAULT_SQL_SYNCHRONOUS_COMMIT as DEFAULT_SQL_SYNCHRONOUS_COMMIT,
)
from process.addresses.constants import (
    DEFAULT_SQL_TEMP_FILE_LIMIT as DEFAULT_SQL_TEMP_FILE_LIMIT,
)
from process.addresses.constants import (
    DEFAULT_SQL_WORK_MEM as DEFAULT_SQL_WORK_MEM,
)
from process.addresses.constants import (
    DEFAULT_STAGE_INDEX_CONCURRENCY as DEFAULT_STAGE_INDEX_CONCURRENCY,
)
from process.addresses.constants import (
    DEFAULT_STAGE_INDEX_PROFILE as DEFAULT_STAGE_INDEX_PROFILE,
)
from process.addresses.constants import (
    DEFAULT_SUPPORT_CODE_LOCATION_INDEXES as DEFAULT_SUPPORT_CODE_LOCATION_INDEXES,
)
from process.addresses.constants import (
    DEFAULT_SUPPORT_HEAP_LOAD as DEFAULT_SUPPORT_HEAP_LOAD,
)
from process.addresses.constants import (
    DEFAULT_SUPPORT_INDEX_CONCURRENCY as DEFAULT_SUPPORT_INDEX_CONCURRENCY,
)
from process.addresses.constants import (
    DEFAULT_SUPPORT_STAGE_CONCURRENCY as DEFAULT_SUPPORT_STAGE_CONCURRENCY,
)
from process.addresses.constants import (
    DEFAULT_TEST_LIMIT_PER_SOURCE as DEFAULT_TEST_LIMIT_PER_SOURCE,
)
from process.addresses.constants import (
    DEFAULT_UNLOGGED_STAGE as DEFAULT_UNLOGGED_STAGE,
)
from process.addresses.constants import (
    ENTITY_ADDRESS_REFRESH_MODE_FULL as ENTITY_ADDRESS_REFRESH_MODE_FULL,
)
from process.addresses.constants import (
    ENTITY_ADDRESS_REFRESH_MODE_PROVIDER_DIRECTORY_PARTIAL as ENTITY_ADDRESS_REFRESH_MODE_PROVIDER_DIRECTORY_PARTIAL,
)
from process.addresses.constants import (
    ENTITY_ADDRESS_REFRESH_MODES as ENTITY_ADDRESS_REFRESH_MODES,
)
from process.addresses.constants import (
    ENTITY_ADDRESS_UNIFIED_QUEUE_NAME as ENTITY_ADDRESS_UNIFIED_QUEUE_NAME,
)
from process.addresses.constants import (
    GEO_ASSURANCE_CHANGES_TABLE as GEO_ASSURANCE_CHANGES_TABLE,
)
from process.addresses.constants import (
    HOSPITAL_FACILITY_TAXONOMY_CODES as HOSPITAL_FACILITY_TAXONOMY_CODES,
)
from process.addresses.constants import (
    POST_PUBLISH_INDEX_PROFILES as POST_PUBLISH_INDEX_PROFILES,
)
from process.addresses.constants import (
    POSTGRES_IDENTIFIER_MAX_LENGTH as POSTGRES_IDENTIFIER_MAX_LENGTH,
)
from process.addresses.constants import (
    PROVIDER_DIRECTORY_COMPATIBILITY_ADDRESS_TABLES as PROVIDER_DIRECTORY_COMPATIBILITY_ADDRESS_TABLES,
)
from process.addresses.constants import (
    PROVIDER_DIRECTORY_DATASET_FENCE_TABLES as PROVIDER_DIRECTORY_DATASET_FENCE_TABLES,
)
from process.addresses.constants import (
    PROVIDER_DIRECTORY_PARTIAL_SCOPE_INDEX as PROVIDER_DIRECTORY_PARTIAL_SCOPE_INDEX,
)
from process.addresses.constants import (
    RAW_GROUP_INDEX_PROFILES as RAW_GROUP_INDEX_PROFILES,
)
from process.addresses.constants import (
    STAGE_INDEX_PROFILES as STAGE_INDEX_PROFILES,
)
from process.addresses.constants import (
    SUPPORT_TABLE_MODELS as SUPPORT_TABLE_MODELS,
)
from process.addresses.constants import (
    _CutoverLockUnavailable as _CutoverLockUnavailable,
)
from process.addresses.constants import (
    _PostPublishIndexBuild as _PostPublishIndexBuild,
)
from process.addresses.constants import (
    _StageTableSwap as _StageTableSwap,
)
from process.addresses.constants import (
    _SupportBridgeSpec as _SupportBridgeSpec,
)
from process.addresses.constants import (
    _SupportStageContext as _SupportStageContext,
)
from process.addresses.constants import (
    _SupportStagePlan as _SupportStagePlan,
)
from process.addresses.constants import (
    _SupportStageStatement as _SupportStageStatement,
)
from process.addresses.publish import (
    publish_entity_address_unified_generation as publish_entity_address_unified_generation,
)
from process.control_lifecycle import mark_control_run as mark_control_run
from process.entity_address_candidate_preparation import (
    _PROVIDER_DIRECTORY_PARTIAL_OVERLAY_SOURCE_TEMPLATE as _PROVIDER_DIRECTORY_PARTIAL_OVERLAY_SOURCE_TEMPLATE,
)
from process.entity_address_candidate_preparation import (
    PreparedEntityAddressGeneration as PreparedEntityAddressGeneration,
)
from process.entity_address_candidate_preparation import (
    ProviderDirectoryAddressDatasetPin as ProviderDirectoryAddressDatasetPin,
)
from process.entity_address_candidate_preparation import (
    ProviderDirectoryAddressPreparationInput as ProviderDirectoryAddressPreparationInput,
)
from process.entity_address_candidate_preparation import (
    cleanup_prepared_entity_address_generation as cleanup_prepared_entity_address_generation,
)
from process.entity_address_candidate_preparation import (
    prepare_provider_directory_entity_address as prepare_provider_directory_entity_address,
)
from process.entity_address_candidate_preparation import (
    publish_prepared_entity_address_generation as publish_prepared_entity_address_generation,
)
from process.entity_address_cutover_contract import (
    EntityAddressCutoverCallbacks as EntityAddressCutoverCallbacks,
)
from process.entity_address_cutover_contract import (
    activate_named_geo_candidate as _activate_named_geo_candidate_impl,
)
from process.entity_address_cutover_contract import (
    apply_cutover_support_patches as _apply_cutover_support_patches_impl,
)
from process.entity_address_cutover_contract import (
    apply_transaction_sql_settings as apply_transaction_sql_settings,
)
from process.entity_address_cutover_contract import (
    entity_address_tuned_transaction as entity_address_tuned_transaction,
)
from process.entity_address_cutover_contract import (
    postgres_sqlstate as postgres_sqlstate,
)
from process.entity_address_cutover_contract import (
    preserve_transaction_sql_settings as preserve_transaction_sql_settings,
)
from process.entity_address_cutover_contract import (
    require_caller_owned_cutover_transaction as require_caller_owned_cutover_transaction,
)
from process.entity_address_cutover_contract import (
    require_geo_candidate_stage as _require_geo_candidate_stage_impl,
)
from process.entity_address_cutover_contract import (
    run_publish_validation_operations as run_publish_validation_operations,
)
from process.entity_address_dependency_bindings import (
    activate_geo_assurance_candidate_sql as _activate_geo_assurance_candidate_sql_impl,
)
from process.entity_address_dependency_bindings import (
    lock_selected_publication_dependencies as lock_selected_publication_dependencies,
)
from process.entity_address_dependency_bindings import (
    preflight_publication_dependencies as preflight_publication_dependencies,
)
from process.entity_address_dependency_bindings import (
    record_geo_assurance_candidate_sql as _record_geo_assurance_candidate_sql_impl,
)
from process.entity_address_dependency_bindings import (
    selected_publication_dependencies as selected_publication_dependencies,
)
from process.entity_address_dependency_bindings import (
    validate_schema_name as _validate_schema_name,
)
from process.entity_address_replacement import ReplacementComposeRequest as _ReplacementComposeRequest
from process.entity_address_replacement import address_copy_columns as _entity_address_column_names
from process.entity_address_replacement import (
    compose_replacement_stage_rows as _compose_provider_directory_replacement_stage_rows,
)
from process.entity_address_replacement import (
    copy_stage_entity_rows_sql as _copy_stage_entity_rows_sql_impl,
)
from process.entity_address_replacement import (
    copy_unaffected_rows_by_location_sql as _copy_unaffected_rows_by_location_sql_impl,
)
from process.entity_address_replacement import (
    create_replacement_stage_sql as _create_provider_directory_replacement_stage_sql,
)
from process.entity_address_replacement import read_live_generation_token as _read_live_generation_token
from process.entity_address_replacement import (
    should_use_logged_replacement_stage as _should_use_logged_replacement_stage,
)
from process.entity_address_search_index_sql import partial_scope_index_sql
from process.entity_address_serving_receipt import (
    ordinary_address_receipt_callbacks as ordinary_address_receipt_callbacks,
)
from process.ext import address_alias_sql as address_alias_sql
from process.ext.address_canon_v7 import (
    CURRENT_ADDRESS_CANON_RULESET_VERSION as CURRENT_ADDRESS_CANON_RULESET_VERSION,
)
from process.ext.address_format import (
    ADDRESS_FORMAT_FUNCTION as ADDRESS_FORMAT_FUNCTION,
)
from process.ext.address_format import (
    ADDRESS_FORMAT_SOURCE as ADDRESS_FORMAT_SOURCE,
)
from process.ext.address_format import (
    ADDRESS_FORMAT_VERSION as ADDRESS_FORMAT_VERSION,
)
from process.ext.utils import ensure_database as ensure_database
from process.ext.utils import make_class as make_class
from process.ext.utils import my_init_db as my_init_db
from process.ext.utils import print_time_info as print_time_info
from process.import_free_space import _require_free_space as _require_free_space
from process.import_free_space import free_space_floor as free_space_floor
from process.import_free_space import run_above_free_space_floor as run_above_free_space_floor
from process.live_progress import enqueue_live_progress as enqueue_live_progress
from process.live_progress import write_live_progress as write_live_progress
from process.live_progress import write_phase_progress as _emit_phase_progress_impl
from process.provider_directory_generic_source_artifacts import (
    address_batch_publications as address_batch_publications,
)
from process.provider_directory_generic_source_artifacts import (
    assert_address_batch_current as assert_address_batch_current,
)
from process.provider_directory_generic_source_artifacts import (
    lock_address_source_fence as lock_address_source_fence,
)
from process.provider_directory_generic_source_artifacts import (
    validate_dataset_fence_scope as _validate_provider_directory_dataset_fence_scope,
)
from process.redis_config import build_redis_settings
from process.registry.factory import lazy_module_proxy
from process.serialization import deserialize_job, serialize_job

logger = logging.getLogger(__name__)

geo_projection = lazy_module_proxy("api.ptg2_geo_projection")

# Re-exported module/helper seams preserved for runtime monkeypatching and sibling callers.
address_model = address_model_mod
cutover_blockers = cutover_blockers_mod
pre_cutover = pre_cutover_mod
prepared_doctors = prepared_doctors_mod
prepared_rows = prepared_rows_mod
publish_validation = _publish_guard
result_generation = result_generation_mod
row_preparation = row_preparation_mod
serving_recovery = serving_recovery_mod
_activate_named_geo_candidate = _activate_named_geo_candidate_impl
_apply_cutover_support_patches = _apply_cutover_support_patches_impl
_require_geo_candidate_stage = _require_geo_candidate_stage_impl
_activate_geo_assurance_candidate_sql = _activate_geo_assurance_candidate_sql_impl
_record_geo_assurance_candidate_sql = _record_geo_assurance_candidate_sql_impl
_copy_stage_entity_rows_sql = _copy_stage_entity_rows_sql_impl
_copy_unaffected_rows_by_location_sql = _copy_unaffected_rows_by_location_sql_impl
_emit_phase_progress = _emit_phase_progress_impl

# Extracted runtime helpers (process/addresses/runtime.py).
_SqlPhaseProgress = _addr_runtime.SqlPhaseProgress
_archived_identifier = _addr_runtime.archived_identifier
_clean_optional = _addr_runtime.clean_optional
_coerce_rowcount = _addr_runtime.coerce_rowcount
_coerce_str_list = _addr_runtime.coerce_str_list
_emit_sql_progress = _addr_runtime.emit_sql_progress
_ensure_schema_exists = _addr_runtime.ensure_schema_exists
_entity_address_sql_settings = _addr_runtime.entity_address_sql_settings
_env_int = _addr_runtime.env_int
_env_sql_setting = _addr_runtime.env_sql_setting
_execute_sql_phase = _addr_runtime.execute_sql_phase
_fallback_summary_counts = _addr_runtime.fallback_summary_counts
_format_seconds = _addr_runtime.format_seconds
_has_positive_source_limit = _addr_runtime.has_positive_source_limit
_hospital_facility_taxonomy_codes_sql = _addr_runtime.hospital_facility_taxonomy_codes_sql
_int_context_metric = _addr_runtime.int_context_metric
_is_env_enabled = _addr_runtime.is_env_enabled
_is_publish_requested = _addr_runtime.is_publish_requested
_is_task_flag_enabled = _addr_runtime.is_task_flag_enabled
_is_truthy = _addr_runtime.is_truthy
_location_key_shard_filter_sql = _addr_runtime.location_key_shard_filter_sql
_normalize_import_id = _addr_runtime.normalize_import_id
_phase_timing_rows = _addr_runtime.phase_timing_rows
_provider_directory_source_batch_size = _addr_runtime.provider_directory_source_batch_size
_provider_directory_source_id_batches = _addr_runtime.provider_directory_source_id_batches
_record_phase_timing = _addr_runtime.record_phase_timing
_row_mapping = _addr_runtime.row_mapping
_run_prepared_source_phase = _addr_runtime.run_prepared_source_phase
_runtime_config_metrics = _addr_runtime.runtime_config_metrics
_sql_literal = _addr_runtime.sql_literal
_stage_summary_counts = _addr_runtime.stage_summary_counts
_status_with_entity_address_tuning = _addr_runtime.status_with_entity_address_tuning
_string_array_literal = _addr_runtime.string_array_literal

# Extracted address normalization expressions (process/addresses/normalization/).
_ADDRESS_CHECKSUM_EXPRESSIONS_BY_FIELD = _addr_normalization._ADDRESS_CHECKSUM_EXPRESSIONS_BY_FIELD
_LOCATION_KEY_EXPRESSIONS_BY_FIELD = _addr_normalization._LOCATION_KEY_EXPRESSIONS_BY_FIELD
_address_checksum_expr = _addr_normalization.address_checksum_expr
_address_key_expr = _addr_normalization.address_key_expr
_address_role_id_expr = _addr_normalization.address_role_id_expr
_aggregate_shard_expr = _addr_normalization.aggregate_shard_expr
_alnum_norm_expr = _addr_normalization.alnum_norm_expr
_canonical_contact_number_expr = _addr_normalization.canonical_contact_number_expr
_contact_country_key_expr = _addr_normalization.contact_country_key_expr
_contact_digits_expr = _addr_normalization.contact_digits_expr
_contact_extension_expr = _addr_normalization.contact_extension_expr
_contact_main_expr = _addr_normalization.contact_main_expr
_coordinate_country_key_expr = _addr_normalization.coordinate_country_key_expr
_coordinate_from_text_pair_sql = _addr_normalization.coordinate_from_text_pair_sql
_coordinate_pair_plausible_sql = _addr_normalization.coordinate_pair_plausible_sql
_dedupe_key_expr = _addr_normalization.dedupe_key_expr
_is_address_canon_available = _addr_normalization.is_address_canon_available
_is_key_v2_enabled = _addr_normalization.is_key_v2_enabled
_location_key_expr = _addr_normalization.location_key_expr
_npi_entity_name_expr = _addr_normalization.npi_entity_name_expr
_npi_entity_subtype_expr = _addr_normalization.npi_entity_subtype_expr
_nullish_text_expr = _addr_normalization.nullish_text_expr
_phone_norm_expr = _addr_normalization.phone_norm_expr
_source_id_expr = _addr_normalization.source_id_expr
_address_source_keyable_predicate = _addr_normalization.source_keyable_predicate
_source_mask_expr = _addr_normalization.source_mask_expr
_source_priority_expr = _addr_normalization.source_priority_expr
_address_source_state_present_predicate = _addr_normalization.source_state_present_predicate
_address_source_text_present_predicate = _addr_normalization.source_text_present_predicate
_address_source_us_country_predicate = _addr_normalization.source_us_country_predicate
_address_source_zip5_present_predicate = _addr_normalization.source_zip5_present_predicate
_state_norm_expr = _addr_normalization.state_norm_expr
_street_soft_norm_expr = _addr_normalization.street_soft_norm_expr
_zip5_norm_expr = _addr_normalization.zip5_norm_expr

# Extracted staging DDL, indexing, compaction, sharding, and materialization SQL (process/addresses/staging/).
_ENSURE_STAGE_PRIMARY_KEY_SQL = _addr_staging._ENSURE_STAGE_PRIMARY_KEY_SQL
_RAW_STAGE_COLUMNS_SQL = _addr_staging._RAW_STAGE_COLUMNS_SQL
_StageIndexProgress = _addr_staging._StageIndexProgress
_SupportIndexProgress = _addr_staging._SupportIndexProgress
_analyze_post_publish_table = _addr_staging.analyze_post_publish_table
_build_guarded_stage_index = _addr_staging.build_guarded_stage_index
_build_post_publish_index = _addr_staging.build_post_publish_index
_build_stage_index = _addr_staging.build_stage_index
_compact_hot_row_source_record_ids = _addr_staging.compact_hot_row_record_ids
_compact_record_ids_by_metadata_reset = _addr_staging.compact_record_ids_metadata_reset
_compact_stage_table_name = _addr_staging.compact_stage_table_name
_compacted_source_record_ids_expr = _addr_staging.compacted_source_record_ids_expr
_create_post_publish_indexes = _addr_staging.create_post_publish_indexes
_create_stage_indexes = _addr_staging.create_stage_indexes
_create_support_stage_indexes = _addr_staging.create_support_stage_indexes
_direct_materialize_aggregated_cte_sql = _addr_staging.direct_aggregated_cte_sql
_direct_materialize_checksum_sql = _addr_staging.direct_checksum_sql
_direct_materialize_header_sql = _addr_staging.direct_header_sql
_direct_materialize_location_key_sql = _addr_staging.direct_location_key_sql
_direct_materialize_normalized_cte_sql = _addr_staging.direct_normalized_cte_sql
_direct_materialize_sanitized_cte_sql = _addr_staging.direct_sanitized_cte_sql
_direct_materialize_select_sql = _addr_staging.direct_select_sql
_disable_autovacuum_sql = _addr_staging.disable_autovacuum_sql
_drop_invalid_post_publish_index = _addr_staging.drop_invalid_post_publish_index
_drop_stage_primary_key_sql = _addr_staging.drop_stage_primary_key_sql
_ensure_post_publish_extensions = _addr_staging.ensure_post_publish_extensions
_ensure_stage_primary_key = _addr_staging.ensure_stage_primary_key
_ensure_stage_primary_key_sql = _addr_staging.ensure_stage_primary_key_sql
_entity_address_unified_columns = _addr_staging.entity_address_unified_columns
_evidence_stage_table_name = _addr_staging.evidence_stage_table_name
_expand_source_shards = _addr_staging.expand_source_shards
_guarded_post_publish_index = _addr_staging.guarded_post_publish_index
_index_support_stage = _addr_staging.index_support_stage
_insert_raw_base_rows_cte_sql = _addr_staging.insert_raw_base_rows_sql
_insert_raw_from_source_sql = _addr_staging.insert_raw_from_source_sql
_insert_raw_header_sql = _addr_staging.insert_raw_header_sql
_insert_raw_normalized_cte_sql = _addr_staging.insert_raw_normalized_sql
_insert_raw_sanitized_cte_sql = _addr_staging.insert_raw_sanitized_sql
_insert_raw_select_sql = _addr_staging.insert_raw_select_sql
_integer_ranges = _addr_staging.integer_ranges
_is_main_index_enabled = _addr_staging.is_main_index_enabled
_is_post_publish_index_invalid = _addr_staging.is_post_publish_index_invalid
_is_postgis_unavailable_error = _addr_staging.is_postgis_unavailable_error
_is_stage_index_enabled = _addr_staging.is_stage_index_enabled
_is_support_code_location_index = _addr_staging.is_support_code_location_index
_materialize_from_raw_sql = _addr_staging.materialize_from_raw_sql
_materialize_sql = _addr_staging.materialize_sql
_npi_table_ranges = _addr_staging.npi_table_ranges
_post_publish_index_plan = _addr_staging.post_publish_index_plan
_post_publish_index_profile = _addr_staging.post_publish_index_profile
_prepare_inference_stage_indexes = _addr_staging.prepare_inference_stage_indexes
_prepare_raw_stage_sql = _addr_staging.prepare_raw_stage_sql
_prepare_support_stage_tables = _addr_staging.prepare_support_stage_tables
_raw_materialize_aggregate_address_sql = _addr_staging.raw_aggregate_address_sql
_raw_aggregate_group_index_sql = _addr_staging.raw_aggregate_group_index_sql
_raw_materialize_aggregate_identity_sql = _addr_staging.raw_aggregate_identity_sql
_raw_array_aggregation_sql = _addr_staging.raw_array_aggregation_sql
_raw_group_index_profile = _addr_staging.raw_group_index_profile
_raw_inline_array_aggregation_sql = _addr_staging.raw_inline_array_agg_sql
_raw_materialize_insert_header_sql = _addr_staging.raw_insert_header_sql
_raw_materialize_insert_tail_sql = _addr_staging.raw_insert_tail_sql
_raw_materialize_select_address_sql = _addr_staging.raw_select_address_sql
_raw_materialize_select_assurance_sql = _addr_staging.raw_select_assurance_sql
_raw_materialize_shard_filter_sql = _addr_staging.raw_shard_filter_sql
_raw_split_array_cte_sql = _addr_staging.raw_split_array_cte_sql
_raw_split_array_filter_sql = _addr_staging.raw_split_array_filter_sql
_raw_split_array_join_sql = _addr_staging.raw_split_array_join_sql
_raw_split_array_selects_sql = _addr_staging.raw_split_array_selects_sql
_raw_stage_table_name = _addr_staging.raw_stage_table_name
_record_post_publish_index_result = _addr_staging.record_post_publish_index_result
_replace_source_record_ids_metadata_column = _addr_staging.replace_record_ids_metadata_column
_provider_directory_replacement_stage_table_name = _addr_staging.replacement_stage_table_name
_report_stage_index_progress = _addr_staging.report_stage_index_progress
_report_support_index_progress = _addr_staging.report_support_index_progress
_require_geo_taxonomy_stage_index = _addr_staging.require_geo_taxonomy_index
_required_geo_taxonomy_stage_index_sql = _addr_staging.required_geo_taxonomy_index_sql
_rewrite_compacted_source_record_ids_stage = _addr_staging.rewrite_compacted_record_ids_stage
_run_concurrent_support_indexes = _addr_staging.run_concurrent_support_indexes
_run_post_publish_ddl = _addr_staging.run_post_publish_ddl
_run_post_publish_indexes = _addr_staging.run_post_publish_indexes
_run_stage_index_statements = _addr_staging.run_stage_index_statements
_set_logged_table_sql = _addr_staging.set_logged_table_sql
_set_unlogged_table_sql = _addr_staging.set_unlogged_table_sql
_shard_source_selects = _addr_staging.shard_source_selects
_should_aggregate_source_record_ids = _addr_staging.should_aggregate_source_record_ids
_should_build_post_publish_concurrently = _addr_staging.should_build_post_publish_concurrently
_should_compute_final_summary_counts = _addr_staging.should_compute_final_summary_counts
_should_defer_publish_validation = _addr_staging.should_defer_publish_validation
_should_keep_raw_stage = _addr_staging.should_keep_raw_stage
_should_require_inline_evidence = _addr_staging.should_require_inline_evidence
_source_record_ids_select_sql = _addr_staging.source_record_ids_select_sql
_source_shard_specs = _addr_staging.source_shard_specs
_stage_index_name = _addr_staging.stage_index_name
_stage_index_profile = _addr_staging.stage_index_profile
_stage_index_statements = _addr_staging.stage_index_statements
_support_stage_classes = _addr_staging.support_stage_classes

# Extracted publish, cutover, validation, and schema operations (process/addresses/publish/).
_acquire_cutover_locks = _addr_publish.acquire_cutover_locks
_cutover_relation_sets = _addr_publish.cutover_relation_sets
_cutover_retry_settings = _addr_publish.cutover_retry_settings
_drop_stage_artifacts = _addr_publish.drop_stage_artifacts
_ensure_promoted_stage_logged = _addr_publish.ensure_promoted_stage_logged
_ensure_entity_address_unified_live_columns = _addr_publish.ensure_unified_live_columns
_entity_address_cutover_plan = _addr_publish.entity_address_cutover_plan
_existing_cutover_relations = _addr_publish.existing_cutover_relations
_finish_cutover_after_swap = _addr_publish.finish_cutover_after_swap
_has_table = _addr_publish.has_table
_has_table_column = _addr_publish.has_table_column
_is_location_primary_key_validated = _addr_publish.is_location_pk_validated
_is_retryable_cutover_lock_error = _addr_publish.is_retryable_cutover_lock_error
_is_support_bridge_reuse_available = _addr_publish.is_support_bridge_reuse_available
_promote_approved_facility_anchor_npi_candidates = _addr_publish.promote_approved_facility_candidates
_promote_facility_npi_candidates_sql = _addr_publish.promote_facility_candidates_sql
_publish_staged_entity_address_tables = _addr_publish.publish_staged_address_tables
_run_entity_address_cutover = _addr_publish.run_entity_address_cutover
_run_publish_validation = _addr_publish.run_publish_validation
_stage_table_persistence = _addr_publish.stage_table_persistence
_swap_stage_table = _addr_publish.swap_stage_table
_validate_publish_integrity = _addr_publish.validate_publish_integrity
_validate_publish_row_count = _addr_publish.validate_publish_row_count
_verify_logged_replacement_stage = _addr_publish.verify_logged_replacement_stage


def _entity_address_refresh_mode(task: dict) -> str:
    raw = task.get("refresh_mode") or task.get("mode") or task.get("refresh_scope") or ""
    normalized_mode = str(raw).strip().lower().replace("_", "-")
    if not normalized_mode:
        return ENTITY_ADDRESS_REFRESH_MODE_FULL
    if normalized_mode in {"full", "rebuild", "full-rebuild"}:
        return ENTITY_ADDRESS_REFRESH_MODE_FULL
    if normalized_mode in {"ptg-partial", "partial-ptg", "ptg", "ptg-source", "ptg-source-refresh"}:
        logger.warning(
            "entity-address-unified refresh_mode=%s is obsolete because PTG no longer "
            "publishes address rows; running a full unified-address refresh instead.",
            raw,
        )
        return ENTITY_ADDRESS_REFRESH_MODE_FULL
    if normalized_mode in {
        "provider-directory-partial",
        "partial-provider-directory",
        "provider-directory",
        "provider-directory-fhir",
        "fhir-provider-directory",
    }:
        return ENTITY_ADDRESS_REFRESH_MODE_PROVIDER_DIRECTORY_PARTIAL
    raise ValueError(
        f"Unsupported entity-address-unified refresh_mode {raw!r}; "
        f"expected one of {sorted(ENTITY_ADDRESS_REFRESH_MODES)}"
    )


def _entity_address_provider_directory_source_ids(task: dict) -> list[str]:
    explicit = task.get("provider_directory_source_ids") or task.get("provider_directory_source_id")
    return _coerce_str_list(explicit)


def _entity_address_provider_directory_run_id(task: dict) -> str | None:
    return _clean_optional(task.get("provider_directory_run_id"))


def _entity_address_provider_directory_dataset_id(task: dict) -> str | None:
    return _clean_optional(task.get("provider_directory_dataset_id"))


def _provider_directory_current_dataset_fence_query(db_schema: str, named_editions=()) -> str:
    """Keep the ordinary publication query on its shared source-fence helper."""
    from process.provider_directory_generic_source_artifacts import current_dataset_fence_query

    return current_dataset_fence_query(db_schema, named_editions)


async def _assert_current_provider_directory_dataset(
    db_schema: str,
    *,
    source_id: str,
    expected_dataset_id: str,
    expected_root_run_id: str,
) -> None:
    """Fail when the source no longer identifies one exact current dataset."""
    if candidate_preparation.current() is not None:
        return await candidate_preparation.assert_selected_dataset(
            db_schema, source_id, expected_dataset_id, expected_root_run_id
        )

    from process import provider_directory_published_source_replacement as replacement

    directory = importlib.import_module("process.provider_directory_fhir")
    if await replacement.is_address_selection_current(
        directory,
        db_schema,
        source_id,
        expected_dataset_id,
        expected_root_run_id,
    ):
        return

    async with directory._artifact_selection_snapshot([source_id]) as named_editions:
        dataset_row = await preparation_admission.read_first(
            db,
            _provider_directory_current_dataset_fence_query(db_schema, named_editions),
            source_id=source_id,
            expected_dataset_id=expected_dataset_id,
            expected_root_run_id=expected_root_run_id,
        )
    if dataset_row is None or _clean_optional(_row_mapping(dataset_row).get("dataset_id")) != expected_dataset_id:
        raise RuntimeError("entity-address-unified Provider Directory dataset fence changed")
    provider_directory_fhir = importlib.import_module("process.provider_directory_fhir")
    try:
        await provider_directory_fhir.ensure_provider_directory_published_source_alias(
            source_id=source_id,
            expected_dataset_id=expected_dataset_id,
            expected_root_run_id=expected_root_run_id,
        )
    except RuntimeError as exc:
        raise RuntimeError("entity-address-unified Provider Directory dataset fence changed") from exc


def _entity_address_provider_directory_partial_scope(task: dict) -> str:
    raw = task.get("provider_directory_partial_scope") or DEFAULT_PROVIDER_DIRECTORY_PARTIAL_SCOPE
    value = str(raw).strip().lower().replace("_", "-")
    if value in {"latest", "latest-run", "latest-complete", "latest-completed-run"}:
        return "latest-run"
    if value in {"all", "full", "unscoped"}:
        return "all"
    raise ValueError(f"Unsupported provider_directory_partial_scope {raw!r}; expected latest-run or all")


async def _run_sql_phase(
    statement: str,
    *,
    context: dict,
    phase: str,
    run_id: str | None = None,
    unit: str = "run",
    done: int | None = None,
    total: int | None = None,
    pct: float | None = None,
    message: str | None = None,
    emit_start: bool = False,
    emit_done: bool = False,
    execute: Callable[[str], Awaitable[int | None]] | None = None,
) -> int | None:
    return await _execute_sql_phase(
        statement,
        context=context,
        phase=phase,
        progress=_SqlPhaseProgress(
            run_id=run_id,
            unit=unit,
            done=done,
            total=total,
            pct=pct,
            message=message,
            emit_start=emit_start,
            emit_done=emit_done,
        ),
        execute=execute,
    )


async def _assert_cutover_has_no_dependent_views(
    db_schema: str,
    live_table_names: Iterable[str],
) -> None:
    """Fail before materialization when a cutover table has dependent views."""
    relation_names = sorted(
        {
            relation_name
            for live_table_name in live_table_names
            for relation_name in (live_table_name, f"{live_table_name}_old")
        }
    )
    dependency_records = await preparation_admission.read_all(
        db,
        """
        SELECT DISTINCT
               format('%I.%I', target_namespace.nspname, target_relation.relname),
               format('%I.%I', dependent_namespace.nspname, dependent_relation.relname)
          FROM pg_class AS target_relation
          JOIN pg_namespace AS target_namespace
            ON target_namespace.oid = target_relation.relnamespace
          JOIN pg_depend AS dependency
            ON dependency.refclassid = 'pg_class'::regclass
           AND dependency.refobjid = target_relation.oid
           AND dependency.classid = 'pg_rewrite'::regclass
          JOIN pg_rewrite AS rewrite_rule
            ON rewrite_rule.oid = dependency.objid
          JOIN pg_class AS dependent_relation
            ON dependent_relation.oid = rewrite_rule.ev_class
          JOIN pg_namespace AS dependent_namespace
            ON dependent_namespace.oid = dependent_relation.relnamespace
         WHERE target_namespace.nspname = :db_schema
           AND target_relation.relname = ANY(CAST(:relation_names AS text[]))
           AND target_relation.relkind IN ('r', 'p')
           AND dependent_relation.relkind IN ('v', 'm')
         ORDER BY 1, 2;
        """,
        db_schema=db_schema,
        relation_names=relation_names,
    )
    dependencies = [f"{dependency_record[0]} -> {dependency_record[1]}" for dependency_record in dependency_records]
    if dependencies:
        raise RuntimeError("entity-address-unified cutover has dependent views: " + ", ".join(dependencies))


def _provider_directory_scope_filter_sql(
    alias: str,
    *,
    source_ids: list[str] | tuple[str, ...] | None = None,
    run_id: str | None = None,
    indent: str = "                   ",
) -> str:
    clauses: list[str] = []
    if source_ids:
        clauses.append(f"{alias}.source_id = ANY({_string_array_literal(list(source_ids))})")
    if run_id:
        clauses.append(f"{alias}.last_seen_run_id = {_sql_literal(run_id)}")
    if not clauses:
        return ""
    return "".join(f"\n{indent}AND {clause}" for clause in clauses)


def _provider_directory_live_source_filter_sql(
    db_schema: str,
    alias: str,
    *,
    source_ids: list[str] | tuple[str, ...] | None = None,
) -> str:
    """Filter live unified-address rows to selected Provider Directory endpoint siblings."""
    return source_sharding.live_source_filter_sql(
        importlib.import_module(__name__), db_schema, alias, source_ids=source_ids
    )


def _missing_provider_directory_fence_relations(available: dict[str, bool]) -> list[str]:
    return [
        table_name for table_name in PROVIDER_DIRECTORY_DATASET_FENCE_TABLES if not available.get(table_name, False)
    ]


def _validate_provider_directory_fence(
    available: dict[str, bool],
    *,
    has_compatibility_data: bool,
    partial_refresh: bool,
) -> None:
    missing_relations = _missing_provider_directory_fence_relations(available)
    if not missing_relations or not (partial_refresh or has_compatibility_data):
        return
    raise RuntimeError(
        "entity-address-unified Provider Directory projection requires current "
        "dataset fence relations: " + ", ".join(missing_relations)
    )


async def _has_provider_directory_compatibility_data(
    db_schema: str,
    available: dict[str, bool],
) -> bool:
    table_names = [
        table_name for table_name in PROVIDER_DIRECTORY_COMPATIBILITY_ADDRESS_TABLES if available.get(table_name, False)
    ]
    if not table_names:
        return False
    existence_checks = " OR ".join(
        f"EXISTS (SELECT 1 FROM {db_schema}.{table_name} LIMIT 1)" for table_name in table_names
    )
    return bool(await preparation_admission.read_scalar(db, f"SELECT {existence_checks};"))


_provider_directory_current_overlay_ctes_sql = candidate_preparation.current_overlay_ctes


def _latest_provider_directory_partial_scope_sql(db_schema: str, *, has_member_record_ids: bool = True) -> str:
    return f"""
    {_provider_directory_current_overlay_ctes_sql(db_schema, has_member_record_ids=has_member_record_ids)}
    SELECT
        dataset_run_id::varchar AS run_id,
        ARRAY_AGG(DISTINCT source_id ORDER BY source_id)::varchar[] AS source_ids,
        COUNT(*)::bigint AS source_count,
        MAX(dataset_published_at) AS latest_updated_at,
        ARRAY['current_overlay']::varchar[] AS scope_sources
      FROM current_overlay
  GROUP BY dataset_run_id
  ORDER BY MAX(dataset_published_at) DESC NULLS LAST, dataset_run_id DESC
     LIMIT 1;
    """


async def _latest_provider_directory_partial_scope(db_schema: str) -> tuple[str | None, list[str], list[str]]:
    if not await _has_table(db_schema, "provider_directory_source"):
        return None, [], []
    try:
        row = await preparation_admission.read_first(db, _latest_provider_directory_partial_scope_sql(db_schema))
    except Exception as exc:
        from api.provider_directory_overlay_members import is_undefined_member_column_error

        if not is_undefined_member_column_error(exc):
            raise
        row = await preparation_admission.read_first(
            db, _latest_provider_directory_partial_scope_sql(db_schema, has_member_record_ids=False)
        )
    if not row:
        return None, [], []
    values = row._mapping if hasattr(row, "_mapping") else row
    source_ids = _coerce_str_list(values.get("source_ids"))
    scope_sources = _coerce_str_list(values.get("scope_sources"))
    return _clean_optional(values.get("run_id")), source_ids, scope_sources


def _provider_directory_reference_resource_id_sql(reference: str, resource_type: str) -> str:
    return profile_artifact.fhir_reference_resource_id_sql(reference, resource_type)


def _provider_directory_referenced_plans_sql(
    db_schema: str,
    owner_alias: str,
    has_insurance_plan: bool,
) -> str:
    if not has_insurance_plan:
        return (
            "SELECT NULL::varchar AS resource_id, NULL::varchar AS plan_identifier, "
            "'[]'::jsonb AS network_refs WHERE FALSE"
        )
    plan_resource_id = _provider_directory_reference_resource_id_sql(
        "plan_ref.value",
        "InsurancePlan",
    )
    return f"""
        SELECT DISTINCT
            insurance_plan.resource_id::varchar AS resource_id,
            NULLIF(BTRIM(insurance_plan.plan_identifier), '')::varchar AS plan_identifier,
            COALESCE(insurance_plan.network_refs::jsonb, '[]'::jsonb) AS network_refs
          FROM jsonb_array_elements_text(
                COALESCE({owner_alias}.insurance_plan_refs::jsonb, '[]'::jsonb)
          ) AS plan_ref(value)
          JOIN {db_schema}.provider_directory_insurance_plan AS insurance_plan
            ON insurance_plan.source_id = {owner_alias}.source_id
           AND insurance_plan.resource_id = {plan_resource_id}
    """


def _provider_directory_resolved_networks_sql(
    db_schema: str,
    owner_alias: str,
    *,
    has_network_catalog: bool,
    has_organization: bool,
) -> str:
    network_resource_id = _provider_directory_reference_resource_id_sql(
        "network_ref.reference",
        "Organization",
    )
    joins: list[str] = []
    name_candidates: list[str] = []
    if has_network_catalog:
        joins.append(
            f"LEFT JOIN {db_schema}.provider_directory_network_catalog AS network_catalog "
            f"ON network_catalog.source_id = {owner_alias}.source_id "
            f"AND network_catalog.network_resource_id = network_ref.network_resource_id"
        )
        name_candidates.append("network_catalog.provider_directory_network_name")
    if has_organization:
        joins.append(
            f"LEFT JOIN {db_schema}.provider_directory_organization AS network_organization "
            f"ON network_organization.source_id = {owner_alias}.source_id "
            f"AND network_organization.resource_id = network_ref.network_resource_id "
            "AND network_organization.active IS DISTINCT FROM false"
        )
        name_candidates.append("network_organization.name")
    if not name_candidates:
        return "SELECT NULL::varchar AS resource_id, NULL::varchar AS network_name WHERE FALSE"
    network_name = f"NULLIF(BTRIM(COALESCE({', '.join(name_candidates)})), '')"
    return f"""
        SELECT DISTINCT
            network_ref.network_resource_id::varchar AS resource_id,
            {network_name}::varchar AS network_name
          FROM (
                SELECT {network_resource_id}::varchar AS network_resource_id
                  FROM network_references AS network_ref
          ) AS network_ref
          {" ".join(joins)}
         WHERE network_ref.network_resource_id IS NOT NULL
           AND {network_name} IS NOT NULL
    """


def _provider_directory_plan_network_join_sql(
    db_schema: str,
    owner_alias: str,
    available: dict[str, bool],
    *,
    include_insurance_plans: bool,
) -> str:
    referenced_plans_sql = _provider_directory_referenced_plans_sql(
        db_schema,
        owner_alias,
        include_insurance_plans and available.get("provider_directory_insurance_plan", False),
    )
    resolved_networks_sql = _provider_directory_resolved_networks_sql(
        db_schema,
        owner_alias,
        has_network_catalog=available.get("provider_directory_network_catalog", False),
        has_organization=available.get("provider_directory_organization", False),
    )
    return f"""
                  LEFT JOIN LATERAL (
                      WITH referenced_plans AS MATERIALIZED (
                          {referenced_plans_sql}
                      ), network_references AS (
                          SELECT network_ref.value::varchar AS reference
                            FROM jsonb_array_elements_text(
                                  COALESCE({owner_alias}.network_refs::jsonb, '[]'::jsonb)
                            ) AS network_ref(value)
                          UNION
                          SELECT plan_network_ref.value::varchar AS reference
                            FROM referenced_plans AS referenced_plan
                           CROSS JOIN LATERAL jsonb_array_elements_text(
                                  referenced_plan.network_refs
                           ) AS plan_network_ref(value)
                      ), resolved_networks AS (
                          {resolved_networks_sql}
                      )
                      SELECT
                          ARRAY(
                              SELECT DISTINCT plan_identifier
                                FROM referenced_plans
                               WHERE plan_identifier IS NOT NULL
                            ORDER BY plan_identifier
                          )::varchar[] AS plan_identifiers,
                          ARRAY(
                              SELECT network_name
                                FROM resolved_networks
                            ORDER BY network_name
                          )::varchar[] AS network_names
                  ) AS plan_network_evidence ON TRUE"""


def _source_selects(
    db_schema: str,
    available: dict[str, bool],
    *,
    test_limit_per_source: int | None = None,
    provider_directory_source_ids: list[str] | tuple[str, ...] | None = None,
    provider_directory_run_id: str | None = None,
    is_address_canon_available: bool = True,
) -> list[str]:
    """Build normalized source queries for unified address materialization."""
    select_context = address_sql.SourceSelectContext(
        db_schema=db_schema,
        available=available,
        base_address_version=BASE_ADDRESS_VERSION,
        semantic_now_sql=candidate_preparation.semantic_now_sql(),
        hospital_taxonomy_codes_sql=_hospital_facility_taxonomy_codes_sql("                                "),
        is_address_canon_available=is_address_canon_available,
        npi_entity_name_expr=_npi_entity_name_expr,
        npi_entity_subtype_expr=_npi_entity_subtype_expr,
        address_keyable_predicate=_address_source_keyable_predicate,
        coordinate_from_text_pair_sql=_coordinate_from_text_pair_sql,
        provider_directory_scope_filter_sql=lambda alias: _provider_directory_scope_filter_sql(
            alias,
            source_ids=provider_directory_source_ids,
            run_id=provider_directory_run_id,
        ),
        provider_directory_plan_network_join_sql=lambda alias, include_plans: _provider_directory_plan_network_join_sql(
            db_schema,
            alias,
            available,
            include_insurance_plans=include_plans,
        ),
    )
    selects = address_sql.build_source_selects(select_context)
    selects += cms_npd_source.eau_source_selects(importlib.import_module(__name__), db_schema, available)
    return [_bounded_source_select_sql(select, test_limit_per_source) for select in selects]


def _partial_overlay_npi_context_sql(
    db_schema: str,
    available: dict[str, bool],
) -> tuple[str, str, tuple[str, str, str, str]]:
    """Return optional NPI joins and array expressions for overlay projection."""

    npi_join = f"LEFT JOIN {db_schema}.npi AS n ON n.npi = overlay.npi" if available.get("npi", False) else ""
    if not available.get("npi_address", False):
        return npi_join, "", ("ARRAY[0]::int[]",) * 4
    return (
        npi_join,
        f"""
        LEFT JOIN LATERAL (
            SELECT
                pa.taxonomy_array,
                pa.plans_network_array,
                pa.procedures_array,
                pa.medications_array
              FROM {db_schema}.npi_address AS pa
             WHERE pa.npi = overlay.npi
               AND pa.type = 'primary'
             ORDER BY pa.checksum
             LIMIT 1
        ) AS pa ON TRUE
        """,
        (
            "COALESCE(pa.taxonomy_array, ARRAY[0]::int[])::int[]",
            "COALESCE(pa.plans_network_array, ARRAY[0]::int[])::int[]",
            "COALESCE(pa.procedures_array, ARRAY[0]::int[])::int[]",
            "COALESCE(pa.medications_array, ARRAY[0]::int[])::int[]",
        ),
    )


def _provider_directory_partial_overlay_source_select(
    db_schema: str,
    available: dict[str, bool],
    *,
    source_ids: list[str] | tuple[str, ...] | None = None,
    run_id: str | None = None,
    affected_group_table: str | None = None,
) -> str:
    """Project only current, dataset-member Provider Directory overlay rows."""
    scoped = candidate_preparation.active_overlay_scope()
    if scoped is not None and not source_ids and not run_id and not affected_group_table:
        has_members = bool(available.get("provider_directory_address_overlay.member_record_ids", True))
        return candidate_preparation.scoped_full_overlay_source_sql(
            importlib.import_module(__name__), db_schema, available, scoped, has_member_record_ids=has_members
        )
    cached = partial_projection.cached_overlay_source(
        importlib.import_module(__name__),
        db_schema,
        available,
        source_ids=source_ids,
        run_id=run_id,
        affected_group_table=affected_group_table,
    )
    if cached is not None:
        return cached
    npi_join, primary_npi_address_join, array_expressions = _partial_overlay_npi_context_sql(db_schema, available)
    entity_name = _npi_entity_name_expr("n") if npi_join else "NULL::varchar"
    entity_subtype = _npi_entity_subtype_expr("n") if npi_join else "NULL::varchar"
    address_predicate = _address_source_keyable_predicate(
        first_line="overlay.first_line",
        city="overlay.city_name",
        state="COALESCE(overlay.state_name, overlay.state_code)",
        zip_code="overlay.postal_code",
        country="COALESCE(NULLIF(overlay.country_code, ''), 'US')",
    )
    return _PROVIDER_DIRECTORY_PARTIAL_OVERLAY_SOURCE_TEMPLATE.format(
        current_overlay_ctes=_provider_directory_current_overlay_ctes_sql(
            db_schema,
            source_ids=source_ids,
            run_id=run_id,
            affected_group_table=affected_group_table,
            has_member_record_ids=bool(available.get("provider_directory_address_overlay.member_record_ids", True)),
        ),
        entity_name=entity_name,
        entity_subtype=entity_subtype,
        taxonomy_array=array_expressions[0],
        plans_network_array=array_expressions[1],
        procedures_array=array_expressions[2],
        medications_array=array_expressions[3],
        base_address_version=BASE_ADDRESS_VERSION,
        overlay_updated_at=candidate_preparation.overlay_updated_at_sql(),
        npi_join=npi_join,
        primary_npi_address_join=primary_npi_address_join,
        address_predicate=address_predicate,
    )


def _bounded_source_select_sql(source_select: str, row_limit: int | None) -> str:
    if not row_limit or row_limit <= 0:
        return source_select
    return f"(\nSELECT * FROM (\n{source_select.strip()}\n) AS src LIMIT {int(row_limit)}\n)"


def _current_provider_directory_source_selects(
    db_schema: str,
    available: dict[str, bool],
    source_selects: list[str],
    *,
    source_ids: list[str] | tuple[str, ...] | None = None,
    run_id: str | None = None,
    test_limit_per_source: int | None = None,
    has_compatibility_data: bool = False,
    partial_refresh: bool = False,
) -> list[str]:
    _validate_provider_directory_fence(
        available,
        has_compatibility_data=has_compatibility_data,
        partial_refresh=partial_refresh,
    )
    current_source_selects = [
        source_select
        for source_select in source_selects
        if not _is_provider_directory_source_select(db_schema, source_select)
    ]
    if _missing_provider_directory_fence_relations(available):
        return [candidate_preparation.source_sql(db_schema, sql) for sql in current_source_selects]
    overlay_source_select = _provider_directory_partial_overlay_source_select(
        db_schema,
        available,
        source_ids=source_ids,
        run_id=run_id,
    )
    current_source_selects.append(_bounded_source_select_sql(overlay_source_select, test_limit_per_source))
    from process.provider_directory_cms_typed_offices import cms_typed_office_source

    typed_source = cms_typed_office_source(
        importlib.import_module(__name__),
        db_schema,
        available,
        source_ids=source_ids,
        run_id=run_id,
        partial_refresh=partial_refresh,
    )
    if typed_source is not None:
        current_source_selects.append(_bounded_source_select_sql(typed_source, test_limit_per_source))
    return [candidate_preparation.source_sql(db_schema, sql) for sql in current_source_selects]


def _entity_address_evidence_group_match_sql(group_alias: str, row_alias: str) -> str:
    return address_batches.group_match_sql(importlib.import_module(__name__), group_alias, row_alias)


def _entity_address_row_npi_expr(row_alias: str) -> str:
    return (
        f"COALESCE({row_alias}.npi, CASE\n"
        f"            WHEN {row_alias}.entity_type = 'npi' AND {row_alias}.entity_id ~ '^[0-9]+$'\n"
        f"                THEN {row_alias}.entity_id::bigint\n"
        f"            ELSE NULL::bigint\n"
        f"        END)"
    )


def _partial_affected_group_table(stage_table: str) -> str:
    return _archived_identifier(stage_table, "_pd_groups")


def _affected_live_location_table(stage_table: str) -> str:
    return _archived_identifier(stage_table, "_pd_live_locations")


def _is_provider_directory_source_select(db_schema: str, source_select: str) -> bool:
    return (
        partial_projection.is_cached_source_sql(source_select)
        or f"FROM {db_schema}.provider_directory_practitioner_role AS role" in source_select
        or f"FROM {db_schema}.provider_directory_organization_affiliation AS affiliation" in source_select
        or f"FROM {db_schema}.provider_directory_organization AS organization" in source_select
        or f"FROM {db_schema}.{candidate_preparation.table_name('provider_directory_address_overlay')} AS overlay"
        in source_select
    )


def _provider_directory_current_group_select_sql(source_select: str) -> str:
    return address_batches.current_group_select_sql(importlib.import_module(__name__), source_select)


def _prepare_partial_affected_groups_sql(db_schema, group_table, source_selects, *, source_ids=None):
    return address_batches.prepare_partial_groups_sql(
        importlib.import_module(__name__), db_schema, group_table, source_selects, source_ids=source_ids
    )


def _index_affected_groups_sql(db_schema: str, group_table: str) -> str:
    index_name = _archived_identifier(f"{group_table}_idx_group", "")
    return f"""
    CREATE INDEX {index_name}
        ON {db_schema}.{group_table} (
            entity_npi,
            entity_type,
            entity_id,
            address_key,
            street_key,
            city_key,
            state_key,
            zip_key,
            country_key
        );
    """


def _index_partial_affected_groups_sql(db_schema: str, group_table: str) -> str:
    return _index_affected_groups_sql(db_schema, group_table)


def _partial_scope_index_preflight_sql(db_schema: str) -> str:
    return partial_scope_index_sql(_sql_literal(db_schema), _sql_literal(PROVIDER_DIRECTORY_PARTIAL_SCOPE_INDEX))


async def _preflight_provider_directory_partial_scope_index(db_schema: str) -> None:
    index_is_valid = await preparation_admission.read_scalar(
        db, candidate_preparation.scope_index_sql(_partial_scope_index_preflight_sql(db_schema))
    )
    if index_is_valid:
        return
    raise RuntimeError(
        "entity-address-unified provider-directory-partial refresh requires valid index "
        f"{db_schema}.{PROVIDER_DIRECTORY_PARTIAL_SCOPE_INDEX}; publish "
        "provider_directory_address_overlay through Provider Directory artifact publication "
        "or repair the index online outside the import path before retrying."
    )


def _affected_group_source_select_sql(db_schema: str, source_select: str, group_table: str) -> str:
    source_select = _prefilter_npi_source_select_sql(db_schema, source_select, group_table)
    return f"""
    SELECT src.*
      FROM (
        {source_select.strip()}
      ) AS src
     WHERE EXISTS (
            SELECT 1
              FROM {db_schema}.{group_table} AS affected
             WHERE {_entity_address_evidence_group_match_sql("affected", "src")}
     )
    """


def _affected_npi_source_select_sql(db_schema: str, source_select: str, group_table: str) -> str:
    prefiltered = _prefilter_npi_source_select_sql(db_schema, source_select, group_table)
    if prefiltered != source_select and partial_projection.context_npi_relation(group_table) is not None:
        return prefiltered
    return f"""
    SELECT src.*
      FROM (
        {prefiltered.strip()}
      ) AS src
     WHERE src.npi IS NOT NULL
       AND EXISTS (
            SELECT 1
              FROM {db_schema}.{group_table} AS affected
             WHERE affected.entity_npi IS NOT NULL
               AND affected.entity_npi = src.npi
     )
    """


def _prefilter_npi_source_select_sql(db_schema: str, source_select: str, group_table: str) -> str:
    npi_relation = partial_projection.context_npi_relation(group_table)
    if npi_relation is not None:
        affected_join = (
            f"\n              JOIN {npi_relation} AS affected_npi\n                ON affected_npi.npi = {{alias}}.npi"
        )
    else:
        affected_join = f"""
              JOIN (
                    SELECT DISTINCT entity_npi
                      FROM {db_schema}.{group_table}
                     WHERE entity_npi IS NOT NULL
              ) AS affected_npi
                ON affected_npi.entity_npi = {{alias}}.npi"""
    doctors_table = candidate_preparation.table_name("doctor_clinician_address")
    markers = (
        (f"FROM {db_schema}.npi_address AS a", "a"),
        (f"FROM {db_schema}.{doctors_table} AS d", "d"),
        (f"FROM {db_schema}.doctor_clinician_address AS d", "d"),
        (f"FROM {db_schema}.cms_npd_address AS c", "c"),
        (f"FROM {db_schema}.mrf_address AS a", "a"),
        (f"FROM {db_schema}.provider_enrollment_ffs AS f", "f"),
    )
    for marker, alias in markers:
        if marker in source_select:
            return source_select.replace(
                marker,
                marker + affected_join.format(alias=alias),
                1,
            )
    return source_select


def _provider_directory_partial_source_selects(
    db_schema: str,
    source_selects: list[str],
    *,
    affected_group_table: str,
) -> list[str]:
    filtered_selects: list[str] = []
    provider_selects = 0
    for source_select in source_selects:
        if _is_provider_directory_source_select(db_schema, source_select):
            filtered_selects.append(source_select)
            provider_selects += 1
        else:
            filtered_selects.append(_affected_npi_source_select_sql(db_schema, source_select, affected_group_table))
    if not provider_selects:
        return []
    return filtered_selects


def _provider_directory_partial_replacement_source_selects(
    db_schema: str,
    available: dict[str, bool],
    base_source_selects: list[str],
    *,
    affected_group_table: str,
    test_limit_per_source: int | None = None,
    has_compatibility_data: bool = False,
) -> list[str]:
    """Rebuild affected NPIs with every current Provider Directory source."""

    _validate_provider_directory_fence(
        available,
        has_compatibility_data=has_compatibility_data,
        partial_refresh=True,
    )
    current_source_selects = [
        source_select
        for source_select in base_source_selects
        if not _is_provider_directory_source_select(db_schema, source_select)
    ]
    overlay_source_select = _provider_directory_partial_overlay_source_select(
        db_schema,
        available,
        affected_group_table=affected_group_table,
    )
    current_source_selects.append(_bounded_source_select_sql(overlay_source_select, test_limit_per_source))
    return _provider_directory_partial_source_selects(
        db_schema,
        [candidate_preparation.source_sql(db_schema, sql) for sql in current_source_selects],
        affected_group_table=affected_group_table,
    )


def _entity_address_column_list() -> str:
    return ", ".join(_entity_address_column_names())


def _copy_unaffected_live_entity_rows_sql(
    db_schema: str,
    *,
    live_table: str,
    stage_table: str,
    affected_group_table: str,
    replacement_lookup_table: str | None = None,
    on_conflict: bool = True,
) -> str:
    columns = _entity_address_column_names()
    column_list = ", ".join(columns)
    select_list = ", ".join(f"live.{column}" for column in columns)
    replacement_lookup_table = replacement_lookup_table or stage_table
    on_conflict_sql = "ON CONFLICT (location_key) DO NOTHING" if on_conflict else ""
    live_npi_expr = _entity_address_row_npi_expr("live")
    return f"""
    WITH affected_npis AS MATERIALIZED (
        SELECT DISTINCT affected.entity_npi
          FROM {db_schema}.{affected_group_table} AS affected
         WHERE affected.entity_npi IS NOT NULL
    ), affected_unknown_groups AS MATERIALIZED (
        SELECT affected.*
          FROM {db_schema}.{affected_group_table} AS affected
         WHERE affected.entity_npi IS NULL
    )
    INSERT INTO {db_schema}.{stage_table} ({column_list})
    SELECT {select_list}
      FROM {db_schema}.{live_table} AS live
      LEFT JOIN affected_npis AS affected_npi
        ON affected_npi.entity_npi = {live_npi_expr}
      LEFT JOIN {db_schema}.{replacement_lookup_table} AS replacement
        ON replacement.location_key = live.location_key
     WHERE affected_npi.entity_npi IS NULL
       AND NOT EXISTS (
            SELECT 1
              FROM affected_unknown_groups AS affected
             WHERE {_entity_address_evidence_group_match_sql("affected", "live")}
       )
       AND replacement.location_key IS NULL
    {on_conflict_sql};
    """


def _prepare_affected_live_locations_sql(
    db_schema: str,
    *,
    live_table: str,
    affected_group_table: str,
    replacement_lookup_table: str,
    affected_location_table: str,
) -> str:
    """Materialize distinct live and staged location keys touched by a partial refresh."""
    return source_sharding.prepare_affected_live_locations_sql(
        importlib.import_module(__name__),
        db_schema,
        live_table=live_table,
        affected_group_table=affected_group_table,
        replacement_lookup_table=replacement_lookup_table,
        affected_location_table=affected_location_table,
    )


def _index_affected_live_locations_sql(
    db_schema: str,
    affected_location_table: str,
) -> str:
    index_name = _archived_identifier(f"{affected_location_table}_idx_location", "")
    return f"""
    CREATE UNIQUE INDEX {index_name}
        ON {db_schema}.{affected_location_table} (location_key);
    """


async def _address_alias_generation(db_schema: str) -> int:
    """Read the supported alias generation used by derived address artifacts."""
    row = await preparation_admission.read_first(db, address_alias_sql.active_alias_generation_sql(schema=db_schema))
    if row is None:
        raise RuntimeError("address alias singleton state is missing")
    if int(row.schema_version) != address_alias_sql.ADDRESS_ALIAS_SCHEMA_VERSION:
        raise RuntimeError(f"unsupported address alias schema version: {row.schema_version}")
    if int(row.active_ruleset_version) != address_alias_sql.ADDRESS_ALIAS_RULESET_VERSION:
        raise RuntimeError(f"unsupported address alias ruleset: {row.active_ruleset_version}")
    return int(row.generation)


def _uses_provider_directory_overlay(
    db_schema: str,
    source_selects: list[str],
) -> bool:
    overlay_from = (
        f"FROM {db_schema}.{candidate_preparation.table_name('provider_directory_address_overlay')} AS overlay"
    )
    return any(overlay_from in source_select for source_select in source_selects)


async def _provider_directory_overlay_alias_fence(db_schema: str) -> tuple[int, tuple[str, str], str]:
    """Return the named overlay's alias generation and logical publication revision."""
    row = await preparation_admission.read_first(
        db,
        f"""
        SELECT receipt.generation, receipt.updated_at,
               to_regclass(:overlay_relation) IS NOT NULL AS relation_exists
        FROM {db_schema}.{address_alias_sql.ADDRESS_ALIAS_ARTIFACT_STATE_TABLE} AS receipt
        WHERE receipt.artifact_name = :artifact_name;
        """,
        overlay_relation=f"{db_schema}.provider_directory_address_overlay",
        artifact_name="provider_directory_address_overlay",
    )
    if row is None:
        raise RuntimeError("Provider Directory address overlay alias-generation receipt is missing")
    if not row.relation_exists:
        raise RuntimeError("Provider Directory address overlay relation is missing")
    return int(row.generation), (db_schema, "provider_directory_address_overlay"), row.updated_at.isoformat()


async def _capture_provider_directory_overlay_alias_fence(
    db_schema: str, source_selects: list[str], context: dict
) -> None:
    """Capture the selected overlay publication before the address build."""
    await candidate_preparation.capture_selected_overlay_fence(db_schema, source_selects, context)


async def _assert_provider_directory_overlay_alias_fence(db_schema: str, context: dict) -> None:
    """Recheck the selected overlay publication at cutover."""
    await candidate_preparation.assert_selected_overlay_fence(db_schema, context)


_RAW_ALIAS_INTEGRITY_SQL = address_batches.ALIAS_INTEGRITY_SQL


@dataclass
class _AliasIntegrityProgress:
    run_id: str | None
    total: int
    started: float
    completed: int = 0


async def _report_raw_alias_integrity_progress(
    progress: _AliasIntegrityProgress,
    *,
    is_completed: bool,
) -> None:
    """Emit phase-local progress for the sharded raw-alias fence."""
    if not progress.run_id or progress.total <= 1:
        return
    if not is_completed:
        await asyncio.to_thread(
            write_live_progress,
            run_id=progress.run_id,
            importer="entity-address-unified",
            status="running",
            phase="entity-address-unified validating aliases",
            stage_id="entity-address-unified-alias-integrity",
            stage_pct=0.0,
            unit="shards",
            done=0,
            total=progress.total,
            elapsed_seconds=0.0,
            message=f"validating {progress.total} alias-integrity shards",
        )
        return
    progress.completed += 1
    elapsed_seconds = time.monotonic() - progress.started
    remaining_shards = progress.total - progress.completed
    await asyncio.to_thread(
        write_live_progress,
        run_id=progress.run_id,
        importer="entity-address-unified",
        status="running",
        phase="entity-address-unified validating aliases",
        stage_id="entity-address-unified-alias-integrity",
        stage_pct=(progress.completed / progress.total) * 100.0,
        unit="shards",
        done=progress.completed,
        total=progress.total,
        elapsed_seconds=elapsed_seconds,
        eta_seconds=remaining_shards * elapsed_seconds / progress.completed,
        message=(f"validated {progress.completed}/{progress.total} alias-integrity shards"),
    )


async def _raw_alias_integrity_violation_for_range(
    db_schema: str,
    raw_table: str,
    computed_address_key: str,
    checksum_range: tuple[int | None, int | None],
    semaphore: asyncio.Semaphore,
    progress: _AliasIntegrityProgress,
    is_address_canon_available: bool = True,
):
    """Return one range's first alias violation and report its completion."""
    checksum_min, checksum_max = checksum_range
    checksum_where = ""
    if checksum_min is not None and checksum_max is not None:
        checksum_where = f"WHERE raw.checksum >= {int(checksum_min)} AND raw.checksum < {int(checksum_max)}"
    async with semaphore:
        violation = await preparation_admission.read_first(
            db,
            _RAW_ALIAS_INTEGRITY_SQL.format(
                db_schema=db_schema,
                raw_table=raw_table,
                alias_table=address_alias_sql.ADDRESS_ALIAS_TABLE,
                archive_relation=candidate_preparation.table_name("address_archive_v2"),
                computed_address_key=address_batches.key_sql(
                    computed_address_key, "raw.address_source", is_address_canon_available
                ),
                checksum_where=checksum_where,
                source_identity_key=(
                    address_batches.identity_sql(db_schema, "raw") if is_address_canon_available else "NULL::text"
                ),
                batch_join=address_batches.join_sql("raw", checksum_shard=bool(checksum_where)),
            ),
        )
    await _report_raw_alias_integrity_progress(progress, is_completed=True)
    return violation


def _first_raw_alias_integrity_violation(shard_outcomes):
    """Propagate database failures or select the deterministic first violation."""
    for shard_outcome in shard_outcomes:
        if isinstance(shard_outcome, BaseException):
            raise shard_outcome
    return min(
        (shard_outcome for shard_outcome in shard_outcomes if shard_outcome is not None),
        key=lambda violation_row: (
            str(violation_row.violation_kind),
            str(violation_row.source_address_key),
            str(violation_row.target_address_key),
        ),
        default=None,
    )


async def _raw_alias_integrity_checksum_ranges(
    db_schema: str,
    raw_table: str,
    checksum_ranges: list[tuple[int, int]],
    *,
    is_raw_stage_reused: bool,
) -> list[tuple[int, int]]:
    """Avoid repeated heap scans when a reused stage lacks its shard index."""
    if not is_raw_stage_reused or not checksum_ranges:
        return checksum_ranges
    has_checksum_index = await _has_table(
        db_schema,
        _stage_index_name(raw_table, "checksum"),
    )
    return checksum_ranges if has_checksum_index else []


async def _validate_raw_alias_integrity(
    db_schema: str,
    raw_table: str,
    *,
    is_address_canon_available: bool,
    checksum_ranges: list[tuple[int, int]] | None = None,
    concurrency: int = 1,
    context: dict | None = None,
    run_id: str | None = None,
) -> None:
    """Fail when an active alias no longer matches enriched raw identity."""
    await post_stage_fast.validate_raw_alias_integrity(
        importlib.import_module(__name__),
        db_schema,
        raw_table,
        is_address_canon_available=is_address_canon_available,
        checksum_ranges=checksum_ranges,
        concurrency=concurrency,
        context=context,
        run_id=run_id,
    )


def _available_archive_fields_sql() -> str:
    """Return archive columns selected by raw-stage enrichment."""

    return (
        "a.address_key AS archive_address_key, "
        "COALESCE(a.address_is_aliased, false) AS address_is_aliased, "
        "a.premise_key, "
        "'v' || COALESCE(a.identity_version, 2)::text AS archive_identity_version, "
        "COALESCE(a.precision, 'unknown') AS address_precision, "
        "a.zip5 AS archive_zip5, "
        "NULLIF(upper(left(a.state_code, 2)), '') AS archive_state_code, "
        "a.city_norm AS archive_city_norm, "
        "NULL::varchar AS archive_county_fips, "
        "a.lat::numeric AS archive_lat, "
        "a.long::numeric AS archive_long, "
        "a.place_id::varchar AS archive_place_id"
    )


def _available_archive_enrichment_sql(
    db_schema: str,
    is_address_canon_available: bool = True,
    *,
    has_evidence_alias_match: bool | None = None,
) -> tuple[str, str]:
    """Return archive fields and the exact alias-aware lookup join."""

    computed_address_key = _address_key_expr(
        db_schema, is_address_canon_available, address_source="r.address_source", table_alias="r"
    )
    should_trust_source_key = archive_fill.is_stored_key_preferred()
    source_identity_key = address_batches.identity_sql(db_schema, "r") if is_address_canon_available else "NULL::text"
    computed_address_key = address_batches.key_sql(computed_address_key, "r.address_source", is_address_canon_available)
    archive_join = address_alias_sql.unified_archive_alias_join_sql(
        schema=db_schema,
        archive_table=candidate_preparation.table_name("address_archive_v2"),
        computed_address_key=computed_address_key,
        source_identity_key=source_identity_key,
        should_trust_source_key=should_trust_source_key,
        is_address_canon_available=is_address_canon_available,
        has_evidence_alias_match=has_evidence_alias_match,
    )
    return _available_archive_fields_sql(), archive_join


def _unavailable_archive_fields_sql() -> str:
    """Return archive-shaped NULL fields when the archive is unavailable."""

    return (
        "NULL::uuid AS archive_address_key, "
        "false AS address_is_aliased, "
        "NULL::uuid AS premise_key, "
        f"'{ARCHIVE_IDENTITY_VERSION}'::varchar AS archive_identity_version, "
        "CASE WHEN r.address_key IS NULL THEN 'unknown' ELSE 'street' END::varchar AS address_precision, "
        "NULL::varchar AS archive_zip5, "
        "NULL::varchar AS archive_state_code, "
        "NULL::varchar AS archive_city_norm, "
        "NULL::varchar AS archive_county_fips, "
        "NULL::numeric AS archive_lat, "
        "NULL::numeric AS archive_long, "
        "NULL::varchar AS archive_place_id"
    )


def _enriched_raw_cte_sql(
    db_schema: str,
    raw_table: str,
    archive_fields: str,
    archive_join: str,
    checksum_where: str,
) -> str:
    """Build the archive-enriched raw-row CTE."""

    return f"""
    WITH enriched AS (
        SELECT
            r.ctid AS row_id,
            r.entity_type,
            r.entity_id,
            r.first_line,
            r.city_name,
            r.state_name,
            r.postal_code,
            r.country_code,
            r.address_key AS source_address_key,
            {archive_fields},
            {address_batches.raw_normalized_sql(importlib.import_module(__name__))},
            {_source_id_expr("r.address_source")}::smallint AS source_id,
            {_source_mask_expr("r.address_source")}::bigint AS source_mask,
            {_address_role_id_expr("r.type")}::smallint AS address_role_id
          FROM {db_schema}.{raw_table} r
          {address_batches.join_sql("r", checksum_shard=bool(checksum_where))}
          {archive_join}
         {checksum_where}
    ),"""


def _enriched_raw_keyed_cte_sql(*, archive_available: bool) -> str:
    """Build normalized address keys and confidence fields."""

    return f"""
    keyed AS (
        SELECT
            row_id,
            native_fields,
            entity_type,
            entity_id,
            first_line,
            city_name,
            state_name,
            postal_code,
            country_code,
            {"archive_address_key" if archive_available else "source_address_key"} AS address_key,
            {"address_is_aliased" if archive_available else "false"} AS address_is_aliased,
            premise_key,
            archive_identity_version,
            address_precision,
            archive_lat,
            archive_long,
            archive_place_id,
            COALESCE(archive_zip5, source_zip5)::varchar AS zip5,
            COALESCE(archive_state_code, source_state_code)::varchar AS state_code,
            COALESCE(archive_city_norm, source_city_norm)::varchar AS city_norm,
            archive_county_fips::varchar AS county_fips,
            source_id,
            source_mask,
            CASE WHEN source_id IN (1, 2, 3, 4, 5, 6, 8, 9) THEN source_mask ELSE 0::bigint END AS address_source_mask,
            address_role_id,
            CASE WHEN source_id = 7 THEN 'ptg_overlay' ELSE 'base' END::varchar AS row_origin,
            CASE
                WHEN source_id = 7 THEN 4
                WHEN address_precision = 'city_zip' THEN 6
                WHEN source_id = 1 THEN 2
                WHEN source_id IN (2, 3, 4, 5, 6) THEN 1
                ELSE 0
            END::smallint AS location_confidence_id
          FROM enriched
    )"""


def _enriched_raw_update_sql(
    db_schema: str,
    raw_table: str,
    evidence_shard_set: str,
    *,
    is_address_canon_available: bool = True,
) -> str:
    """Build the raw-stage update from enriched keyed rows."""
    base_version_sql = address_alias_sql.raw_base_address_version_sql(
        db_schema, ALIAS_BASE_ADDRESS_VERSION_PREFIX, is_address_canon_available=is_address_canon_available
    )

    return f"""
    UPDATE {db_schema}.{raw_table} r
       SET address_key = k.address_key,
           address_is_aliased = k.address_is_aliased,
           premise_key = k.premise_key,
           archive_identity_version = k.archive_identity_version,
           address_precision = k.address_precision,
           zip5 = k.zip5,
           state_code = k.state_code,
           city_norm = k.city_norm,
           county_fips = k.county_fips,
           source_id = k.source_id,
           source_mask = k.source_mask,
           address_source_mask = k.address_source_mask,
           address_role_id = k.address_role_id,
           location_confidence_id = k.location_confidence_id,
           lat = COALESCE(k.archive_lat, r.lat),
           long = COALESCE(k.archive_long, r.long),
           place_id = COALESCE(k.archive_place_id, r.place_id),
           row_origin = k.row_origin,
           ptg_source_array = CASE
               WHEN k.source_id = 7 AND COALESCE(CARDINALITY(r.ptg_source_array), 0) = 0
                   THEN ARRAY[r.address_source]::varchar[]
               ELSE r.ptg_source_array
           END,
{evidence_shard_set}           base_address_version = {base_version_sql},
           location_key = {
        _location_key_expr(
            {
                "entity_type": "r.entity_type",
                "entity_id": "r.entity_id",
                "npi": "r.npi",
                "inferred_npi": "r.inferred_npi",
                "address_role_id": "k.address_role_id",
                "row_origin": "k.row_origin",
                "address_key": "k.address_key",
                "source_id": "k.source_id",
                "source_record_id": "r.source_record_id",
                "zip5": "k.zip5",
                "state_code": "k.state_code",
                "city_norm": "k.city_norm",
            }
        )
    }
      FROM keyed k
     WHERE r.ctid = k.row_id;
    """


def _enrich_raw_stage_sql(
    db_schema: str,
    raw_table: str,
    *,
    archive_available: bool = True,
    is_address_canon_available: bool = True,
    has_evidence_alias_match: bool | None = None,
    checksum_min: int | None = None,
    checksum_max: int | None = None,
    evidence_shards: int | None = None,
) -> str:
    """Build SQL that enriches raw addresses with canonical archive evidence."""

    if archive_available:
        archive_fields, archive_join = _available_archive_enrichment_sql(
            db_schema, is_address_canon_available, has_evidence_alias_match=has_evidence_alias_match
        )
    else:
        archive_fields = _unavailable_archive_fields_sql()
        archive_join = ""
    checksum_where = ""
    if checksum_min is not None and checksum_max is not None:
        checksum_where = f"WHERE r.checksum >= {int(checksum_min)} AND r.checksum < {int(checksum_max)}"
    evidence_shard_set = ""
    if evidence_shards and int(evidence_shards) > 1:
        evidence_shard_set = (
            f"           evidence_shard = {_evidence_group_hash_expr_for_alias('k', int(evidence_shards))},\n"
        )
    return "".join(
        (
            _enriched_raw_cte_sql(
                db_schema,
                raw_table,
                archive_fields,
                archive_join,
                checksum_where,
            ),
            _enriched_raw_keyed_cte_sql(archive_available=archive_available),
            _enriched_raw_update_sql(
                db_schema, raw_table, evidence_shard_set, is_address_canon_available=is_address_canon_available
            ),
        )
    )


def _coordinate_invalid_sql(alias: str) -> str:
    prefix = f"{alias}." if alias else ""
    return (
        f"({prefix}lat IS NOT NULL AND ({prefix}lat < -90 OR {prefix}lat > 90)) "
        f"OR ({prefix}long IS NOT NULL AND ({prefix}long < -180 OR {prefix}long > 180)) "
        f"OR ({prefix}lat IS NOT NULL AND {prefix}long IS NOT NULL "
        f"AND ABS({prefix}lat) < 0.0000001 AND ABS({prefix}long) < 0.0000001)"
    )


def _coordinate_missing_or_invalid_sql(alias: str) -> str:
    return (
        f"{alias}.lat IS NULL OR {alias}.long IS NULL "
        f"OR {alias}.lat < -90 OR {alias}.lat > 90 "
        f"OR {alias}.long < -180 OR {alias}.long > 180 "
        f"OR (ABS({alias}.lat) < 0.0000001 AND ABS({alias}.long) < 0.0000001)"
    )


def _materialize_geo_assurance_sql(
    db_schema: str,
    stage_table: str,
    *,
    force: bool = False,
    dependency_bindings=None,
    order_by_ctid: bool = False,
) -> str:
    """Collect the finalized stage rows whose exact evidence or spatial coherence changed.

    PostgreSQL never runs an UPDATE in parallel, so the classification is its own statement.
    """

    evidence_source_id_sql = geo_projection.evidence_source_id_case_sql(
        nppes_condition_sql="(target.address_source_mask & 1) <> 0 AND (evidence.source_bits & 1) <> 0",
        mrf_condition_sql="(evidence.source_bits & 2) <> 0",
        cms_condition_sql=(
            "(target.address_source_mask & 4) <> 0 AND (evidence.source_bits & 4) <> 0 AND anchor.npi IS NOT NULL"
        ),
    )
    targets_cte_sql = geo_rewrite.projection_targets_cte_sql(
        db_schema, stage_table, force=force, dependency_bindings=dependency_bindings
    )
    evidence_ctes_sql = geo_projection.projection_evidence_ctes_sql(
        db_schema, stage_table, dependency_bindings=dependency_bindings
    )
    select_prefix = "SELECT DISTINCT ON (stage_ctid)" if order_by_ctid else "SELECT"
    order_sql = " ORDER BY stage_ctid, geo_identity_coherent DESC, geo_point_coherent DESC" if order_by_ctid else ""
    return f"""
    CREATE TEMPORARY TABLE {GEO_ASSURANCE_CHANGES_TABLE} AS
    WITH {targets_cte_sql},{evidence_ctes_sql}
    {select_prefix} stage_ctid, location_key, geo_evidence_source_id, geo_identity_coherent, geo_point_coherent
      FROM (
            SELECT target.*, {evidence_source_id_sql} AS geo_evidence_source_id
              FROM projection_targets AS target
              LEFT JOIN projection_evidence AS evidence
                ON evidence.npi = target.npi
               AND evidence.address_key = target.address_key
              LEFT JOIN projection_nppes_anchors AS anchor
                ON anchor.npi = target.npi
               AND anchor.premise_key = target.premise_key
      ) AS classified
     WHERE (
            stored_evidence_source_id, stored_identity_coherent, stored_point_coherent, stored_assurance_version
           ) IS DISTINCT FROM (
            geo_evidence_source_id, geo_identity_coherent, geo_point_coherent, {geo_projection.GEO_ASSURANCE_VERSION}
           ){order_sql};
    """


def _apply_geo_assurance_changes_sql(db_schema: str, stage_table: str) -> str:
    """Write only the projections that changed."""

    return f"""
    UPDATE {db_schema}.{stage_table} AS target
       SET geo_evidence_source_id = projection.geo_evidence_source_id,
           geo_identity_coherent = projection.geo_identity_coherent,
           geo_point_coherent = projection.geo_point_coherent,
           geo_assurance_version = {geo_projection.GEO_ASSURANCE_VERSION}
      FROM pg_temp.{GEO_ASSURANCE_CHANGES_TABLE} AS projection
     WHERE projection.location_key = target.location_key;
    """


async def _can_rewrite_locked_geo_stage(db_schema, stage_table, context) -> bool:
    """Stabilize a fresh stage before classification, leaving managed preparations unchanged."""
    if (
        not geo_rewrite.is_fresh_stage(stage_table, context)
        or candidate_preparation.current() is not None
        or preparation_admission._ADMISSION.get() is not None
        or preparation_admission.ordinary_preparation.current() is not None
    ):
        return False
    schema = _validate_schema_name(db_schema)
    await db.status(f"LOCK TABLE {schema}.{stage_table} IN SHARE ROW EXCLUSIVE MODE NOWAIT")
    if geo_rewrite._has_real_pg_database(db) and not await geo_rewrite._is_private_ordinary_heap(
        db, schema, stage_table
    ):
        return False
    return await _stage_table_persistence(schema, stage_table) == "u" and await _is_location_primary_key_validated(
        schema, stage_table
    )


async def _apply_geo_assurance_projection(
    db_schema: str,
    stage_table: str,
    *,
    rewrite: bool,
    use_ordered_tid: bool = False,
    **options,
) -> tuple[int, str]:
    """Classify the stage in parallel and return the changed count and table to validate."""

    # The evidence CTEs have no statistics; one misread row count would pick a quadratic nested loop.
    is_standalone = (
        not (rewrite or use_ordered_tid)
        or not geo_rewrite._has_real_pg_database(db)
        or await geo_rewrite._is_private_ordinary_heap(db, db_schema, stage_table)
    )
    can_rewrite = rewrite and is_standalone
    can_use_ordered_tid = use_ordered_tid and is_standalone
    order_options = {"order_by_ctid": True} if (can_rewrite or can_use_ordered_tid) else {}
    if geo_rewrite._has_real_pg_database(db):
        async with preserve_transaction_sql_settings(db, ["enable_nestloop"], _sql_literal):
            await db.status("SET LOCAL enable_nestloop = off;")
            await db.status(_materialize_geo_assurance_sql(db_schema, stage_table, **order_options, **options))
    else:
        await db.status("SET LOCAL enable_nestloop = off;")
        await db.status(_materialize_geo_assurance_sql(db_schema, stage_table, **order_options, **options))
        await db.status("SET LOCAL enable_nestloop TO DEFAULT;")
    projected_table = stage_table
    changed_rows = None
    if can_rewrite:
        compact = _compact_stage_table_name(stage_table)
        changed_rows = await geo_rewrite.copy_if_complete(
            db, db_schema, stage_table, compact, GEO_ASSURANCE_CHANGES_TABLE
        )
        if changed_rows is not None:
            projected_table = compact
    if changed_rows is None:
        native_mod = importlib.import_module(__name__)
        can_use_tid = can_use_ordered_tid or (
            can_rewrite and await geo_rewrite.is_rewrite_fallback_tid_eligible(native_mod, db_schema, stage_table)
        )
        if (
            can_use_tid
            and geo_rewrite._has_real_pg_database(db)
            and await geo_rewrite._has_stage_ctid(db, GEO_ASSURANCE_CHANGES_TABLE)
        ):
            changed_rows = await geo_rewrite.apply_ordered_tid_geo_update(
                native_mod, db_schema, stage_table, GEO_ASSURANCE_CHANGES_TABLE
            )
        else:
            changed_rows = _coerce_rowcount(await db.status(_apply_geo_assurance_changes_sql(db_schema, stage_table)))
    await db.status(f"DROP TABLE pg_temp.{GEO_ASSURANCE_CHANGES_TABLE};")
    return int(changed_rows or 0), projected_table


def _invalid_geo_assurance_projection_sql(db_schema: str, stage_table: str) -> str:
    valid_source_ids = ", ".join(str(value) for value in geo_projection.GEO_EVIDENCE_SOURCE_IDS)
    return f"""
    SELECT COUNT(*)
      FROM {db_schema}.{stage_table}
     WHERE geo_assurance_version IS DISTINCT FROM {geo_projection.GEO_ASSURANCE_VERSION}
        OR geo_evidence_source_id IS NULL
        OR geo_evidence_source_id NOT IN ({valid_source_ids})
        OR geo_identity_coherent IS NULL
        OR geo_point_coherent IS NULL;
    """


async def _validate_geo_assurance_projection(
    db_schema: str,
    stage_table: str,
) -> int:
    invalid_rows = int(
        await preparation_admission.read_scalar(db, _invalid_geo_assurance_projection_sql(db_schema, stage_table)) or 0
    )
    if invalid_rows:
        raise RuntimeError(f"{invalid_rows} staged rows have incomplete geo assurance")
    return invalid_rows


async def _emit_geo_assurance_progress(
    run_id: str,
    stage_rows: int,
    *,
    projected_rows: int = 0,
    elapsed: float | None = None,
) -> None:
    message = f"projecting durable provider geo assurance for {stage_rows:,} staged rows"
    if elapsed is not None:
        message = f"{message}: {projected_rows:,} row(s), {_format_seconds(elapsed)}"
    await _emit_phase_progress(
        run_id,
        "entity-address-unified projecting geo assurance",
        unit="operations",
        done=int(elapsed is not None),
        total=1,
        message=message,
    )


async def _materialize_geo_assurance(
    db_schema: str,
    stage_table: str,
    *,
    force: bool,
    context: dict,
    run_id: str,
    stage_rows: int,
    dependency_bindings=None,
    record_candidate: bool = True,
) -> int:
    await _emit_geo_assurance_progress(run_id, stage_rows)
    started = time.monotonic()
    (
        projected_rows,
        invalid_rows,
        candidate_geo_version,
        should_force_projection,
    ) = await _project_geo_assurance_transaction(
        db_schema,
        stage_table,
        force=force,
        context=context,
        **({} if dependency_bindings is None else {"dependency_bindings": dependency_bindings}),
        **({} if record_candidate else {"record_candidate": False}),
    )
    if candidate_preparation.geo_dependency_options() and projected_rows != stage_rows:
        raise RuntimeError("entity_address_named_geo_projected_rows_changed")
    elapsed = time.monotonic() - started
    _record_phase_timing(
        context,
        "entity-address-unified projecting geo assurance",
        elapsed,
        projected_rows,
    )
    context["geo_assurance_candidate_relation"] = {"schema_name": db_schema, "relation_name": stage_table}
    context["geo_assurance_forced_full_projection"] = should_force_projection
    context["invalid_geo_assurance_rows"] = invalid_rows
    await _emit_geo_assurance_progress(
        run_id,
        stage_rows,
        projected_rows=projected_rows,
        elapsed=elapsed,
    )
    return projected_rows


def _record_geo_projection_context(context: dict | None, *, changed_rows: int, is_direct_logged: bool) -> None:
    if context is None:
        return
    context["geo_assurance_changed_rows"] = changed_rows
    if is_direct_logged:
        context["geo_assurance_direct_logged"] = True
    else:
        context.pop("geo_assurance_direct_logged", None)


async def _project_geo_assurance_transaction(
    db_schema: str,
    stage_table: str,
    *,
    force: bool,
    dependency_bindings=None,
    record_candidate: bool = True,
    context: dict | None = None,
) -> tuple[int, int, int, bool]:
    """Project and validate one source-stable stage; only its publisher records authority."""
    native_mod = importlib.import_module(__name__)
    named_bindings, dependency_bindings, binding_options = geo_rewrite.resolve_geo_projection_bindings(
        native_mod, db_schema, dependency_bindings, record_candidate=record_candidate
    )
    can_parallel_geo = post_stage_fast._can_use_fast_post_stage(native_mod)
    geo_cleanup = geo_rewrite.ParallelGeoRewriteCleanup()
    has_outer_transaction = (
        callable(getattr(db, "_transaction_binding", None)) and db._transaction_binding() is not None
    )
    try:
        async with geo_rewrite.borrowed_geo_settings_scope(
            native_mod, has_outer_transaction=has_outer_transaction
        ) as applied_geo_settings:
            async with preparation_admission.native_transaction():
                applied_settings = await _apply_entity_address_transaction_settings()
                if applied_settings:
                    applied_geo_settings.update(applied_settings)
                await prepared_doctors._lock_geo_projection_inputs(db_schema, dependency_bindings, named_bindings)
                rewrite = (
                    not has_outer_transaction
                    and record_candidate
                    and not force
                    and await _can_rewrite_locked_geo_stage(db_schema, stage_table, context)
                )
                req = geo_rewrite.GeoProjectionRequest(
                    db_schema,
                    stage_table,
                    rewrite,
                    can_parallel_geo,
                    True,
                    binding_options,
                    dependency_bindings,
                    allow_tid_lock=not has_outer_transaction,
                )
                projection_outcome = await geo_rewrite.execute_geo_projection_or_parallel(native_mod, req, geo_cleanup)
                candidate_geo_version = await geo_rewrite.record_geo_projection_receipt(
                    native_mod,
                    req,
                    projection_outcome,
                    record_candidate=record_candidate,
                    context=context,
                    applied_settings=applied_geo_settings,
                )
                changed_rows, projected_rows, invalid_rows, projected_table, _used_parallel = projection_outcome
        geo_cleanup.is_committed = True
    finally:
        await geo_rewrite.cleanup_parallel_geo_rewrite(db, db_schema, geo_cleanup)
    _record_geo_projection_context(context, changed_rows=changed_rows, is_direct_logged=projected_table != stage_table)
    return projected_rows, invalid_rows, candidate_geo_version, True


async def _apply_entity_address_transaction_settings() -> tuple[str, ...]:
    applied_settings = await apply_transaction_sql_settings(db, _entity_address_sql_settings(), _sql_literal, logger)
    await preparation_admission.verify_sql_settings(db)
    return applied_settings


async def _drop_stage_secondary_indexes(stage_cls, db_schema: str) -> int:
    dropped = 0
    for index in getattr(stage_cls, "__my_additional_indexes__", []) or []:
        index_name = index.get("name", "_".join(index.get("index_elements")))
        await preparation_admission.stage_status(
            f"DROP INDEX IF EXISTS {db_schema}.{_stage_index_name(stage_cls.__tablename__, index_name)};"
        )
        dropped += 1
    return dropped


async def _compact_geo_assurance_stage(
    db_schema: str,
    stage_table: str,
    *,
    mostly_unchanged: bool = False,
    allow_vacuum_full: bool = True,
    require_logged: bool = False,
) -> str:
    persistence = await _stage_table_persistence(db_schema, stage_table)
    if persistence is None:
        raise RuntimeError(f"Geo assurance stage {db_schema}.{stage_table} does not exist")
    if persistence != "p":
        if require_logged:
            raise RuntimeError(
                f"Direct-logged replacement stage {db_schema}.{stage_table} is unexpectedly unlogged "
                f"(relpersistence={persistence!r})"
            )
        await _ensure_promoted_stage_logged(db_schema, stage_table)
        return "set_logged"
    has_outer_transaction = (
        callable(getattr(db, "_transaction_binding", None)) and db._transaction_binding() is not None
    )
    if has_outer_transaction:
        await db.status(f"ANALYZE {db_schema}.{stage_table};")
        return "analyze_in_transaction"
    if mostly_unchanged or not allow_vacuum_full:
        await db.execute_ddl(f"VACUUM (ANALYZE) {db_schema}.{stage_table};")
        return "vacuum"
    await db.execute_ddl(f"VACUUM (FULL, ANALYZE) {db_schema}.{stage_table};")
    return "vacuum_full"


def _backfill_archive_coordinates_sql(
    db_schema: str,
    table_name: str,
    *,
    coordinate_scope_table: str | None = None,
) -> str:
    target_coordinate_missing = _coordinate_missing_or_invalid_sql("t")
    archive_coordinate_missing = _coordinate_missing_or_invalid_sql("a")
    if coordinate_scope_table:
        return f"""
        WITH scoped_targets AS MATERIALIZED (
            SELECT t.ctid AS target_row_id, t.address_key
              FROM {db_schema}.{coordinate_scope_table} AS scope
              JOIN {db_schema}.{table_name} AS t
                ON t.location_key = scope.location_key
             WHERE t.address_key IS NOT NULL
               AND ({target_coordinate_missing})
        )
        UPDATE {db_schema}.{table_name} AS t
           SET lat = a.lat,
               long = a.long
          FROM scoped_targets AS scoped
          JOIN {db_schema}.{candidate_preparation.table_name("address_archive_v2")} AS a
            ON a.address_key = scoped.address_key
         WHERE t.ctid = scoped.target_row_id
           AND a.merged_into IS NULL
           AND NOT ({archive_coordinate_missing})
           AND ({target_coordinate_missing});
        """
    return f"""
    UPDATE {db_schema}.{table_name} AS t
       SET lat = a.lat,
           long = a.long
      FROM {db_schema}.{candidate_preparation.table_name("address_archive_v2")} AS a
     WHERE t.address_key IS NOT NULL
       AND a.address_key = t.address_key
       AND a.merged_into IS NULL
       AND NOT ({archive_coordinate_missing})
       AND ({target_coordinate_missing});
    """


def _archive_coordinate_eligible_targets_sql(
    db_schema: str,
    table_name: str,
    target_coordinate_missing: str,
    *,
    coordinate_scope_table: str | None = None,
) -> str:
    coordinate_scope_join = ""
    if coordinate_scope_table:
        coordinate_scope_join = f"""
          JOIN {db_schema}.{coordinate_scope_table} AS scope
            ON scope.location_key = target.location_key"""
    return f"""
    eligible_targets AS MATERIALIZED (
        SELECT
            target.ctid AS target_row_id,
            current_archive.address_key AS current_address_key,
            current_archive.identity_version AS current_identity_version,
            current_archive.line1_norm,
            current_archive.city_norm,
            current_archive.state_code,
            current_archive.zip5,
            current_archive.country_code
          FROM {db_schema}.{table_name} AS target
          {coordinate_scope_join}
          JOIN {db_schema}.{candidate_preparation.table_name("address_archive_v2")} AS current_archive
            ON current_archive.address_key = target.address_key
           AND current_archive.merged_into IS NULL
         WHERE ({target_coordinate_missing})
           AND target.address_precision = 'street'
           AND current_archive.precision = 'street'
           AND current_archive.country_code = 'US'
           AND NULLIF(BTRIM(current_archive.line1_norm), '') IS NOT NULL
           AND NULLIF(BTRIM(current_archive.city_norm), '') IS NOT NULL
           AND NULLIF(BTRIM(current_archive.state_code), '') IS NOT NULL
           AND NULLIF(BTRIM(current_archive.zip5), '') IS NOT NULL
           AND NULLIF(BTRIM(current_archive.country_code), '') IS NOT NULL
    )
    """


def _archive_coordinate_candidate_groups_sql(
    db_schema: str,
    legacy_coordinate_missing: str,
) -> str:
    return f"""
    candidate_groups AS MATERIALIZED (
        SELECT
            eligible.target_row_id,
            MIN(legacy.lat) AS lat,
            MIN(legacy.long) AS long,
            COUNT(DISTINCT legacy.address_key)::bigint AS candidate_count
          FROM eligible_targets AS eligible
          JOIN {db_schema}.{candidate_preparation.table_name("address_archive_v2")} AS legacy
            ON legacy.identity_version < eligible.current_identity_version
           AND legacy.address_key <> eligible.current_address_key
           AND legacy.line1_norm = eligible.line1_norm
           AND legacy.city_norm = eligible.city_norm
           AND legacy.state_code = eligible.state_code
           AND legacy.zip5 = eligible.zip5
           AND legacy.country_code = eligible.country_code
         WHERE legacy.merged_into IS NULL
           AND legacy.precision = 'street'
           AND legacy.country_code = 'US'
           AND NOT ({legacy_coordinate_missing})
      GROUP BY eligible.target_row_id
    )
    """


def _inherit_archive_coordinates_sql(
    db_schema: str,
    table_name: str,
    *,
    coordinate_scope_table: str | None = None,
) -> str:
    """Inherit coordinates from one exact older identity without changing identity fields."""
    target_coordinate_missing = _coordinate_missing_or_invalid_sql("target")
    legacy_coordinate_missing = _coordinate_missing_or_invalid_sql("legacy")
    eligible_targets_sql = _archive_coordinate_eligible_targets_sql(
        db_schema,
        table_name,
        target_coordinate_missing,
        coordinate_scope_table=coordinate_scope_table,
    )
    candidate_groups_sql = _archive_coordinate_candidate_groups_sql(
        db_schema,
        legacy_coordinate_missing,
    )
    return f"""
    WITH {eligible_targets_sql},
    {candidate_groups_sql},
    inherited AS (
        UPDATE {db_schema}.{table_name} AS target
           SET lat = candidates.lat,
               long = candidates.long
          FROM candidate_groups AS candidates
         WHERE target.ctid = candidates.target_row_id
           AND candidates.candidate_count = 1
           AND ({target_coordinate_missing})
        RETURNING 1
    )
    SELECT
        (SELECT COUNT(*)::bigint FROM inherited) AS inherited_rows,
        (
            SELECT COUNT(*)::bigint
              FROM candidate_groups
             WHERE candidate_count > 1
        ) AS ambiguous_rows;
    """


async def _inherit_archive_coordinates(
    db_schema: str,
    table_name: str,
    *,
    coordinate_scope_table: str | None = None,
    execute: Callable[[str, str, str | None], Awaitable[dict[str, int]]] | None = None,
) -> dict[str, int]:
    if execute is not None:
        return await execute(db_schema, table_name, coordinate_scope_table)
    rows = await preparation_admission.read_all(
        db, _inherit_archive_coordinates_sql(db_schema, table_name, coordinate_scope_table=coordinate_scope_table)
    )
    if not rows:
        return {"inherited_rows": 0, "ambiguous_rows": 0}
    metrics = _row_mapping(rows[0])
    return {
        "inherited_rows": int(metrics.get("inherited_rows") or 0),
        "ambiguous_rows": int(metrics.get("ambiguous_rows") or 0),
    }


def _clear_invalid_coordinates_sql(
    db_schema: str,
    table_name: str,
    *,
    coordinate_scope_table: str | None = None,
) -> str:
    if coordinate_scope_table:
        return f"""
        UPDATE {db_schema}.{table_name} AS t
           SET lat = NULL,
               long = NULL
          FROM {db_schema}.{coordinate_scope_table} AS scope
         WHERE t.location_key = scope.location_key
           AND ({_coordinate_invalid_sql("t")});
        """
    return f"""
    UPDATE {db_schema}.{table_name} AS t
       SET lat = NULL,
           long = NULL
     WHERE {_coordinate_invalid_sql("t")};
    """


def _entity_address_provider_npi_expr(row_alias: str | None = None) -> str:
    prefix = f"{row_alias}." if row_alias else ""
    return (
        f"COALESCE({prefix}npi, {prefix}inferred_npi, CASE\n"
        f"            WHEN {prefix}entity_type = 'npi' AND {prefix}entity_id ~ '^[0-9]+$'\n"
        f"                THEN {prefix}entity_id::bigint\n"
        f"            ELSE NULL::bigint\n"
        f"        END)"
    )


def _same_provider_field_aggregate(column_name: str, sql_type: str = "varchar") -> str:
    return (
        f"(ARRAY_AGG({column_name} ORDER BY source_count DESC, updated_at DESC NULLS LAST, location_key) "
        f"FILTER (WHERE {column_name} IS NOT NULL))[1]::{sql_type} AS {column_name}"
    )


def _same_provider_coordinate_aggregate(column_name: str) -> str:
    order_clause = "ORDER BY source_count DESC, updated_at DESC NULLS LAST, location_key"
    return (
        f"COALESCE((ARRAY_AGG({column_name} {order_clause}) FILTER (WHERE lat IS NOT NULL AND long IS NOT NULL))[1], "
        f"(ARRAY_AGG({column_name} {order_clause}))[1])::numeric AS {column_name}"
    )


def _same_provider_update_needed_sql(target_coordinate_missing: str) -> str:
    return f"""
            {phone_consensus.same_provider_contact_update_needed_sql()}
         OR (({target_coordinate_missing}) AND grouped_fields.lat IS NOT NULL AND grouped_fields.long IS NOT NULL)
    """


def _same_provider_source_rows_sql(db_schema: str, table_name: str, *, is_scoped: bool) -> str:
    provider_npi_sql = _entity_address_provider_npi_expr()
    # Only scoped rows can change, so only their provider addresses need a group. An address key alone
    # would keep most rows: busy addresses are shared by many providers.
    scope_filter = (
        f" AND (address_key, {provider_npi_sql}) IN (SELECT address_key, provider_npi FROM scoped_targets)"
        if is_scoped
        else ""
    )
    return f"""
    source_rows AS MATERIALIZED (
        SELECT
            location_key,
            {provider_npi_sql} AS provider_npi,
            address_key,
            telephone_number,
            phone_number,
            phone_extension,
            fax_number,
            fax_number_digits,
            fax_extension,
            lat,
            long,
            source_count,
            updated_at
          FROM {db_schema}.{table_name}
         WHERE address_key IS NOT NULL{scope_filter}
    )
    """


def _same_provider_grouped_fields_sql() -> str:
    return f"""
    grouped_fields AS MATERIALIZED (
        SELECT
            provider_npi,
            address_key,
            {phone_consensus.same_provider_atomic_phone_grouped_sql()},
            {_same_provider_coordinate_aggregate("lat")},
            {_same_provider_coordinate_aggregate("long")}
          FROM source_rows
         WHERE provider_npi IS NOT NULL
           AND (
                telephone_number IS NOT NULL
             OR phone_number IS NOT NULL
             OR fax_number IS NOT NULL
             OR fax_number_digits IS NOT NULL
             OR (lat IS NOT NULL AND long IS NOT NULL)
           )
      GROUP BY provider_npi, address_key
    )
    """


def _same_provider_set_clause_sql(target_coordinate_missing: str) -> str:
    contact_exprs = phone_consensus.same_provider_atomic_contact_expressions()
    return f"""
           telephone_number = {contact_exprs["telephone_number"]},
           phone_number = {contact_exprs["phone_number"]},
           phone_extension = {contact_exprs["phone_extension"]},
           fax_number = {contact_exprs["fax_number"]},
           fax_number_digits = {contact_exprs["fax_number_digits"]},
           fax_extension = {contact_exprs["fax_extension"]},
           lat = CASE WHEN {target_coordinate_missing} THEN grouped_fields.lat ELSE target_row.lat END,
           long = CASE WHEN {target_coordinate_missing} THEN grouped_fields.long ELSE target_row.long END
    """


def _backfill_same_provider_address_fields_sql(
    db_schema: str,
    table_name: str,
    *,
    coordinate_scope_table: str | None = None,
) -> str:
    """Fill missing contacts and coordinates from same-provider rows at the same address key."""
    target_coordinate_missing = _coordinate_missing_or_invalid_sql("target_row")
    scoped_targets_sql = ""
    target_scope_filter = ""
    if coordinate_scope_table:
        scoped_targets_sql = f"""scoped_targets AS MATERIALIZED (
        SELECT target_row.ctid AS target_row_id, target_row.address_key,
               {_entity_address_provider_npi_expr("target_row")} AS provider_npi
          FROM {db_schema}.{coordinate_scope_table} AS scope
          JOIN {db_schema}.{table_name} AS target_row
            ON target_row.location_key = scope.location_key
    ),
    """
        target_scope_filter = "\n       AND target_row.ctid = scoped_targets.target_row_id"
    return f"""
    WITH {scoped_targets_sql}{
        _same_provider_source_rows_sql(db_schema, table_name, is_scoped=bool(coordinate_scope_table))
    },
    {_same_provider_grouped_fields_sql()}
    UPDATE {db_schema}.{table_name} AS target_row
       SET {_same_provider_set_clause_sql(target_coordinate_missing)}
      FROM grouped_fields{", scoped_targets" if coordinate_scope_table else ""}
     WHERE target_row.address_key IS NOT NULL
       AND target_row.address_key = grouped_fields.address_key
       AND {_entity_address_provider_npi_expr("target_row")} = grouped_fields.provider_npi
       {target_scope_filter}
       AND ({_same_provider_update_needed_sql(target_coordinate_missing)}
       );
    """


def _evidence_group_hash_expr(evidence_shards: int) -> str:
    shards = max(int(evidence_shards), 1)
    return f"""
        (((hashtext(CONCAT_WS(
            '|',
            COALESCE(entity_type, ''),
            COALESCE(entity_id, ''),
            COALESCE(address_key::text, ''),
            COALESCE(street_key, ''),
            COALESCE(city_key, ''),
            COALESCE(state_key, ''),
            COALESCE(zip_key, ''),
            COALESCE(country_key, '')
        )) % {shards}) + {shards}) % {shards})::int
    """


def _alias_col(alias: str, column: str) -> str:
    return f"{alias}.{column}" if alias else column


def _evidence_group_key_exprs(alias: str) -> dict[str, str]:
    return address_batches.evidence_keys(importlib.import_module(__name__), alias)


def _evidence_group_hash_expr_for_alias(alias: str, evidence_shards: int) -> str:
    shards = max(int(evidence_shards), 1)
    keys = address_batches.evidence_keys(importlib.import_module(__name__), alias, payload_alias=alias)
    return f"""
        (((hashtext(CONCAT_WS(
            '|',
            COALESCE({_alias_col(alias, "entity_type")}, ''),
            COALESCE({_alias_col(alias, "entity_id")}, ''),
            COALESCE({_alias_col(alias, "address_key")}::text, ''),
            COALESCE(({keys["street"]})::varchar, ''),
            COALESCE(({keys["city"]})::varchar, ''),
            COALESCE(({keys["state"]})::varchar, ''),
            COALESCE(({keys["zip"]})::varchar, ''),
            COALESCE(({keys["country"]})::varchar, '')
        )) % {shards}) + {shards}) % {shards})::int
    """


def _inline_source_evidence_sql(sql: str) -> str:
    marker = "\n    SELECT\n        entity_type,"
    idx = sql.rindex(marker)
    evidence_keys = _evidence_group_key_exprs("agg")
    evidence_cte = f"""
    , evidence AS (
        SELECT
            agg.entity_type AS e_entity_type,
            agg.entity_id AS e_entity_id,
            agg.address_key AS e_address_key,
            ({evidence_keys["street"]})::varchar AS e_street_key,
            ({evidence_keys["city"]})::varchar AS e_city_key,
            ({evidence_keys["state"]})::varchar AS e_state_key,
            ({evidence_keys["zip"]})::varchar AS e_zip_key,
            ({evidence_keys["country"]})::varchar AS e_country_key,
            ARRAY_REMOVE(ARRAY_AGG(DISTINCT src.src ORDER BY src.src), NULL)::varchar[] AS evidence_sources,
            ARRAY_REMOVE(ARRAY_AGG(DISTINCT rid.rid ORDER BY rid.rid), NULL)::varchar[] AS evidence_record_ids
          FROM aggregated AS agg
          {address_batches.join_sql("agg")}
          LEFT JOIN LATERAL unnest(COALESCE(agg.address_sources, ARRAY[]::varchar[])) AS src(src) ON TRUE
          LEFT JOIN LATERAL unnest(COALESCE(agg.source_record_ids, ARRAY[]::varchar[])) AS rid(rid) ON TRUE
         WHERE COALESCE(LOWER(agg.type), '') <> 'mail'
         GROUP BY 1,2,3,4,5,6,7,8
    )"""
    sql = sql[:idx] + evidence_cte + sql[idx:]
    sql = sql.replace(
        "COALESCE(CARDINALITY(address_sources), 0)::int AS source_count,\n"
        "        COALESCE(CARDINALITY(address_sources), 0)::int AS independent_source_count,\n"
        "        (COALESCE(CARDINALITY(address_sources), 0) > 1) AS multi_source_confirmed,",
        "COALESCE(CARDINALITY(COALESCE(e.evidence_sources, address_sources)), 0)::int AS source_count,\n"
        "        COALESCE(CARDINALITY(COALESCE(e.evidence_sources, address_sources)), 0)::int AS independent_source_count,\n"
        "        (COALESCE(CARDINALITY(COALESCE(e.evidence_sources, address_sources)), 0) > 1) AS multi_source_confirmed,",
    )
    sql = sql.replace(
        "COALESCE(address_sources, ARRAY[]::varchar[]) AS address_sources,\n"
        "        COALESCE(source_record_ids, ARRAY[]::varchar[]) AS source_record_ids,",
        "COALESCE(e.evidence_sources, address_sources, ARRAY[]::varchar[]) AS address_sources,\n"
        "        COALESCE(e.evidence_record_ids, source_record_ids, ARRAY[]::varchar[]) AS source_record_ids,",
    )
    joined_keys = _evidence_group_key_exprs("aggregated")
    join_sql = f"""FROM aggregated{address_batches.join_sql("aggregated")}
      LEFT JOIN evidence e
        ON COALESCE(LOWER(aggregated.type), '') <> 'mail'
       AND e.e_entity_type = aggregated.entity_type
       AND e.e_entity_id = aggregated.entity_id
       AND e.e_address_key IS NOT DISTINCT FROM aggregated.address_key
       AND e.e_street_key IS NOT DISTINCT FROM ({joined_keys["street"]})::varchar
       AND e.e_city_key IS NOT DISTINCT FROM ({joined_keys["city"]})::varchar
       AND e.e_state_key IS NOT DISTINCT FROM ({joined_keys["state"]})::varchar
       AND e.e_zip_key IS NOT DISTINCT FROM ({joined_keys["zip"]})::varchar
       AND e.e_country_key IS NOT DISTINCT FROM ({joined_keys["country"]})::varchar"""
    final_from = "\n      FROM aggregated"
    final_idx = sql.rindex(final_from)
    suffix = sql[final_idx + len(final_from) :].replace(address_batches.join_sql("aggregated"), "", 1)
    return sql[:final_idx] + "\n      " + join_sql + suffix


def _prepare_multi_source_evidence_table_sql(
    db_schema: str,
    evidence_table: str,
    *,
    unlogged: bool = True,
) -> str:
    storage_mode = "UNLOGGED " if unlogged else ""
    return f"""
    CREATE {storage_mode}TABLE {db_schema}.{evidence_table} (
        location_key varchar(64) PRIMARY KEY,
        evidence_shard int NOT NULL,
        entity_type varchar(64) NOT NULL,
        entity_id varchar(128) NOT NULL,
        address_key uuid,
        street_key varchar,
        city_key varchar,
        state_key varchar,
        zip_key varchar,
        country_key varchar,
        address_sources varchar[] NOT NULL DEFAULT '{{}}',
        source_record_ids varchar[] NOT NULL DEFAULT '{{}}',
        evidence_sources varchar[] NOT NULL DEFAULT '{{}}',
        evidence_record_ids varchar[] NOT NULL DEFAULT '{{}}'
    );
    """


def _multi_source_affected_filter(
    db_schema: str,
    affected_group_table: str | None,
    affected_scope: str,
) -> str:
    """Build the optional NPI- or group-scoped evidence filter."""
    if not affected_group_table:
        return ""
    if affected_scope == "npi":
        row_npi_expr = _entity_address_row_npi_expr("t")
        return f"""
           AND {row_npi_expr} IS NOT NULL
           AND EXISTS (
                SELECT 1
                  FROM {db_schema}.{affected_group_table} AS affected
                 WHERE affected.entity_npi IS NOT NULL
                   AND affected.entity_npi = {row_npi_expr}
           )"""
    return f"""
       AND EXISTS (
            SELECT 1
              FROM {db_schema}.{affected_group_table} AS affected
             WHERE {_entity_address_evidence_group_match_sql("affected", "t")}
       )"""


_LOAD_MULTI_SOURCE_EVIDENCE_SQL = """
    WITH normalized AS (
        SELECT
            t.location_key,
            t.entity_type,
            t.entity_id,
            t.address_key::uuid AS address_key,
            CASE WHEN t.address_key IS NULL THEN {street_norm} END::varchar AS street_key,
            CASE WHEN t.address_key IS NULL
                THEN COALESCE(NULLIF(t.city_norm, ''), {city_norm})
            END::varchar AS city_key,
            CASE WHEN t.address_key IS NULL
                THEN COALESCE(NULLIF(t.state_code, ''), {state_norm})
            END::varchar AS state_key,
            CASE WHEN t.address_key IS NULL
                THEN COALESCE(NULLIF(t.zip5, ''), {zip_norm})
            END::varchar AS zip_key,
            CASE WHEN t.address_key IS NULL THEN {country_norm} END::varchar AS country_key,
            COALESCE(t.address_sources, ARRAY[]::varchar[])::varchar[] AS address_sources,
            COALESCE(t.source_record_ids, ARRAY[]::varchar[])::varchar[] AS source_record_ids
          FROM {db_schema}.{stage_table} AS t
          {batch_join}
         WHERE t.location_key IS NOT NULL
           AND COALESCE(LOWER(t.type), '') <> 'mail'
           {affected_filter}
    )
    INSERT INTO {db_schema}.{evidence_table} (
        location_key,
        evidence_shard,
        entity_type,
        entity_id,
        address_key,
        street_key,
        city_key,
        state_key,
        zip_key,
        country_key,
        address_sources,
        source_record_ids
    )
    SELECT
        location_key,
        {group_hash_expr} AS evidence_shard,
        entity_type,
        entity_id,
        address_key,
        street_key,
        city_key,
        state_key,
        zip_key,
        country_key,
        address_sources,
        source_record_ids
      FROM normalized;
"""


def _load_multi_source_evidence_base_sql(
    db_schema: str,
    stage_table: str,
    evidence_table: str,
    *,
    evidence_shards: int,
    affected_group_table: str | None = None,
    affected_scope: str = "group",
) -> str:
    """Build SQL that seeds normalized multi-source evidence groups."""
    return _LOAD_MULTI_SOURCE_EVIDENCE_SQL.format(
        db_schema=db_schema,
        stage_table=stage_table,
        evidence_table=evidence_table,
        group_hash_expr=_evidence_group_hash_expr(evidence_shards),
        batch_join=address_batches.join_sql("t"),
        affected_filter=_multi_source_affected_filter(
            db_schema,
            affected_group_table,
            affected_scope,
        ),
        street_norm=address_batches.group_keys(importlib.import_module(__name__), "t")["street"],
        city_norm=address_batches.group_keys(importlib.import_module(__name__), "t")["city"],
        state_norm=address_batches.group_keys(importlib.import_module(__name__), "t")["state"],
        zip_norm=address_batches.group_keys(importlib.import_module(__name__), "t")["zip"],
        country_norm=address_batches.group_keys(importlib.import_module(__name__), "t")["country"],
    )


def _insert_multi_source_evidence_shard_sql(
    db_schema: str,
    stage_table: str,
    evidence_table: str,
    *,
    evidence_shards: int,
    evidence_shard: int,
) -> str:
    """Build SQL that aggregates one multi-source evidence shard."""

    del stage_table, evidence_shards
    return payer_corroboration_phase.build_evidence_shard_sql(db_schema, evidence_table, evidence_shard)


def _index_multi_source_evidence_table_sql(db_schema: str, evidence_table: str) -> str:
    index_name = _archived_identifier(f"{evidence_table}_idx_shard_location", "")
    return f"""
    CREATE INDEX IF NOT EXISTS {index_name}
        ON {db_schema}.{evidence_table} (evidence_shard, location_key);
    """


def _apply_multi_source_evidence_sql(
    db_schema: str,
    stage_table: str,
    evidence_table: str,
    *,
    evidence_shard: int,
) -> str:
    return f"""
    UPDATE {db_schema}.{stage_table} AS t
       SET address_sources = e.evidence_sources,
           source_record_ids = e.evidence_record_ids,
           source_count = COALESCE(CARDINALITY(e.evidence_sources), 0)::int,
           independent_source_count = COALESCE(CARDINALITY(e.evidence_sources), 0)::int,
           multi_source_confirmed = COALESCE(CARDINALITY(e.evidence_sources), 0) > 1
      FROM {db_schema}.{evidence_table} AS e
     WHERE e.evidence_shard = {int(evidence_shard)}
       AND t.location_key = e.location_key
       AND (
            COALESCE(t.address_sources, ARRAY[]::varchar[]) IS DISTINCT FROM e.evidence_sources
            OR COALESCE(t.source_record_ids, ARRAY[]::varchar[]) IS DISTINCT FROM e.evidence_record_ids
            OR COALESCE(t.source_count, 0) IS DISTINCT FROM COALESCE(CARDINALITY(e.evidence_sources), 0)
            OR COALESCE(t.independent_source_count, 0)
                IS DISTINCT FROM COALESCE(CARDINALITY(e.evidence_sources), 0)
            OR COALESCE(t.multi_source_confirmed, FALSE)
                IS DISTINCT FROM (COALESCE(CARDINALITY(e.evidence_sources), 0) > 1)
       );
    """


async def _run_payer_corroboration_phase(
    db_schema: str,
    stage_table: str,
    *,
    available: dict[str, bool],
    is_address_canon_available: bool,
    affected_group_table: str | None,
    context: dict,
    run_id: str | None,
) -> None:
    """Compute building-level cross-payer corroboration and inverse-fanout confidence scores."""
    request = payer_corroboration_phase.PayerCorroborationRequest(
        db_schema=db_schema,
        stage_table=stage_table,
        available_by_name=available,
        affected_group_table=affected_group_table,
        context_by_key=context,
        run_id=run_id,
    )
    callbacks = payer_corroboration_phase.PayerCorroborationCallbacks.from_native(importlib.import_module(__name__))
    await payer_corroboration_phase.run_payer_corroboration_phase(request, callbacks)


def _truncate_support_stage_sql(db_schema: str, stage_tables: dict[type, str]) -> str:
    table_names = ", ".join(f"{db_schema}.{table}" for table in stage_tables.values())
    return f"TRUNCATE TABLE {table_names};"


def _affected_stage_row_filter_sql(db_schema: str, affected_group_table: str | None, row_alias: str = "t") -> str:
    if not affected_group_table:
        return ""
    return f"""
       AND EXISTS (
            SELECT 1
              FROM {db_schema}.{affected_group_table} AS affected
             WHERE {_entity_address_evidence_group_match_sql("affected", row_alias)}
       )
    """


def _copy_unaffected_bridge_rows_sql(
    db_schema: str,
    live_bridge_table: str,
    stage_bridge_table: str,
    columns: Iterable[str],
    affected_group_table: str,
) -> str:
    column_list = ", ".join(columns)
    selected_columns = ", ".join(f"b.{column}" for column in columns)
    return f"""
    INSERT INTO {db_schema}.{stage_bridge_table} ({column_list})
    SELECT {selected_columns}
      FROM {db_schema}.{live_bridge_table} AS b
      JOIN {db_schema}.{EntityAddressUnified.__main_table__} AS live
        ON live.location_key = b.location_key
     WHERE NOT EXISTS (
           SELECT 1
             FROM {db_schema}.{affected_group_table} AS affected
            WHERE {_entity_address_evidence_group_match_sql("affected", "live")}
     );
    """


def _support_patch_models(*, build_network_bridge: bool) -> list[type]:
    models: list[type] = [
        EntityAddressEvidence,
        EntityAddressPlanBridge,
        EntityAddressProcedureBridge,
        EntityAddressMedicationBridge,
    ]
    if build_network_bridge:
        models.insert(2, EntityAddressNetworkBridge)
    return models


def _model_column_names(model: type) -> list[str]:
    return [column.name for column in model.__table__.columns]


def _delete_affected_group_support_sql(
    db_schema: str,
    live_support_table: str,
    old_entity_table: str,
    affected_group_table: str,
    *,
    replacement_stage_table: str | None = None,
) -> str:
    replacement_filter = ""
    if replacement_stage_table:
        replacement_filter = f"""
        OR EXISTS (
            SELECT 1
              FROM {db_schema}.{replacement_stage_table} AS replacement
             WHERE replacement.location_key = support.location_key
        )"""
    return f"""
    DELETE FROM {db_schema}.{live_support_table} AS support
     WHERE EXISTS (
            SELECT 1
              FROM {db_schema}.{old_entity_table} AS live
             WHERE live.location_key = support.location_key
               AND EXISTS (
                    SELECT 1
                      FROM {db_schema}.{affected_group_table} AS affected
                     WHERE {_entity_address_evidence_group_match_sql("affected", "live")}
               )
       )
       {replacement_filter};
    """


def _insert_stage_support_into_live_sql(
    db_schema: str,
    model: type,
    live_support_table: str,
    stage_support_table: str,
) -> str:
    columns = _model_column_names(model)
    column_list = ", ".join(columns)
    if model is EntityAddressEvidence:
        select_list = ", ".join(
            (
                "((SELECT COALESCE(MAX(evidence_id), 0) FROM "
                f"{db_schema}.{live_support_table}) + ROW_NUMBER() OVER ())::bigint AS evidence_id"
            )
            if column == "evidence_id"
            else f"stage.{column}"
            for column in columns
        )
    else:
        select_list = ", ".join(f"stage.{column}" for column in columns)
    return f"""
    INSERT INTO {db_schema}.{live_support_table} ({column_list})
    SELECT {select_list}
      FROM {db_schema}.{stage_support_table} AS stage;
    """


def _partial_support_patch_sql(
    db_schema: str,
    stage_classes: dict[type, type],
    *,
    old_entity_table: str,
    affected_group_table: str,
    build_network_bridge: bool,
    replacement_stage_table: str | None = None,
) -> list[tuple[str, str]]:
    statements: list[tuple[str, str]] = []
    for model in _support_patch_models(build_network_bridge=build_network_bridge):
        stage_cls = stage_classes[model]
        label = model.__main_table__.replace("entity_address_", "")
        statements.append(
            (
                f"delete affected {label}",
                _delete_affected_group_support_sql(
                    db_schema,
                    model.__main_table__,
                    old_entity_table,
                    affected_group_table,
                    replacement_stage_table=replacement_stage_table,
                ),
            )
        )
        statements.append(
            (
                f"insert affected {label}",
                _insert_stage_support_into_live_sql(
                    db_schema,
                    model,
                    model.__main_table__,
                    stage_cls.__tablename__,
                ),
            )
        )
    return statements


_EVIDENCE_FROM_RAW_SQL = """
    INSERT INTO {db_schema}.{evidence_stage_table} (
        evidence_id,
        location_key,
        address_key,
        premise_key,
        archive_identity_version,
        entity_type,
        entity_id,
        npi,
        tin,
        source_id,
        source_record_key,
        source_run_id,
        source_snapshot_id,
        node_id,
        plan_id,
        network_id,
        ptg_plan_id,
        ptg_source_key,
        ptg_snapshot_id,
        market_type,
        address_role_id,
        location_confidence_id,
        address_precision,
        observed_at,
        last_seen_at,
        retired_at
    )
    SELECT
        ROW_NUMBER() OVER ()::bigint AS evidence_id,
        location_key,
        address_key,
        premise_key,
        archive_identity_version,
        entity_type,
        entity_id,
        npi,
        NULL::varchar AS tin,
        source_id,
        source_record_id AS source_record_key,
        {source_run_literal}::varchar AS source_run_id,
        CASE WHEN address_source = 'ptg' THEN NULLIF(split_part(source_record_id, ':', 3), '') ELSE NULL END::varchar
            AS source_snapshot_id,
        {node_literal}::varchar AS node_id,
        NULL::varchar AS plan_id,
        NULL::varchar AS network_id,
        CASE WHEN CARDINALITY(ptg_plan_array) = 1 THEN ptg_plan_array[1] ELSE NULL END::varchar AS ptg_plan_id,
        CASE WHEN address_source = 'ptg' THEN NULLIF(split_part(source_record_id, ':', 2), '') ELSE NULL END::varchar
            AS ptg_source_key,
        CASE WHEN address_source = 'ptg' THEN NULLIF(split_part(source_record_id, ':', 3), '') ELSE NULL END::varchar
            AS ptg_snapshot_id,
        NULL::varchar AS market_type,
        address_role_id,
        location_confidence_id,
        address_precision,
        {observed_at} AS observed_at,
        {observed_at} AS last_seen_at,
        NULL::timestamptz AS retired_at
      FROM {db_schema}.{raw_table}
     WHERE location_key IS NOT NULL;
"""


def _evidence_from_raw_sql(
    db_schema: str,
    evidence_stage_table: str,
    raw_table: str,
    *,
    source_run_id: str,
    node_id: str | None,
) -> str:
    """Build provenance-evidence SQL from normalized raw locations."""
    return _EVIDENCE_FROM_RAW_SQL.format(
        db_schema=db_schema,
        evidence_stage_table=evidence_stage_table,
        raw_table=raw_table,
        source_run_literal=_sql_literal(source_run_id),
        node_literal=_sql_literal(node_id),
        observed_at=candidate_preparation.source_observed_at_sql("updated_at"),
    )


_EVIDENCE_FROM_STAGE_SQL = """
    INSERT INTO {db_schema}.{evidence_stage_table} (
        evidence_id,
        location_key,
        address_key,
        premise_key,
        archive_identity_version,
        entity_type,
        entity_id,
        npi,
        tin,
        source_id,
        source_record_key,
        source_run_id,
        source_snapshot_id,
        node_id,
        plan_id,
        network_id,
        ptg_plan_id,
        ptg_source_key,
        ptg_snapshot_id,
        market_type,
        address_role_id,
        location_confidence_id,
        address_precision,
        observed_at,
        last_seen_at,
        retired_at
    )
    SELECT
        ROW_NUMBER() OVER ()::bigint AS evidence_id,
        t.location_key,
        t.address_key,
        t.premise_key,
        t.archive_identity_version,
        t.entity_type,
        t.entity_id,
        t.npi,
        NULL::varchar AS tin,
        0::smallint AS source_id,
        t.location_key AS source_record_key,
        {source_run_literal}::varchar AS source_run_id,
        NULL::varchar AS source_snapshot_id,
        {node_literal}::varchar AS node_id,
        NULL::varchar AS plan_id,
        NULL::varchar AS network_id,
        CASE WHEN CARDINALITY(t.ptg_plan_array) = 1 THEN t.ptg_plan_array[1] ELSE NULL END::varchar AS ptg_plan_id,
        CASE WHEN CARDINALITY(t.ptg_source_array) = 1 THEN t.ptg_source_array[1] ELSE NULL END::varchar AS ptg_source_key,
        NULL::varchar AS ptg_snapshot_id,
        NULL::varchar AS market_type,
        NULL::smallint AS address_role_id,
        t.location_confidence_id,
        t.address_precision,
        {observed_at} AS observed_at,
        {last_seen_at} AS last_seen_at,
        NULL::timestamptz AS retired_at
      FROM {db_schema}.{stage_table} AS t
     WHERE t.location_key IS NOT NULL
       {affected_filter};
"""


def _evidence_from_stage_sql(
    db_schema: str,
    evidence_stage_table: str,
    stage_table: str,
    *,
    source_run_id: str,
    node_id: str | None,
    affected_group_table: str | None = None,
) -> str:
    """Build provenance-evidence SQL from unified staged locations."""
    affected_filter = _affected_stage_row_filter_sql(db_schema, affected_group_table)
    return _EVIDENCE_FROM_STAGE_SQL.format(
        db_schema=db_schema,
        evidence_stage_table=evidence_stage_table,
        stage_table=stage_table,
        source_run_literal=_sql_literal(source_run_id),
        node_literal=_sql_literal(node_id),
        affected_filter=affected_filter,
        observed_at=candidate_preparation.source_observed_at_sql("t.updated_at"),
        last_seen_at=candidate_preparation.source_observed_at_sql("t.last_seen_at"),
    )


def _plan_bridge_sql(
    db_schema: str,
    plan_stage_table: str,
    stage_table: str,
    *,
    affected_group_table: str | None = None,
) -> str:
    affected_filter = _affected_stage_row_filter_sql(db_schema, affected_group_table)
    return f"""
    INSERT INTO {db_schema}.{plan_stage_table} (location_key, entity_type, entity_id, plan_id, market_type)
    SELECT DISTINCT
        t.location_key,
        t.entity_type,
        t.entity_id,
        plan_id.value AS plan_id,
        NULL::varchar AS market_type
      FROM {db_schema}.{stage_table} AS t
      JOIN LATERAL unnest(COALESCE(t.aca_plan_array, ARRAY[]::varchar[])) AS plan_id(value) ON TRUE
     WHERE t.location_key IS NOT NULL
       {affected_filter}
       AND NULLIF(plan_id.value, '') IS NOT NULL;
    """


def _network_bridge_sql(
    db_schema: str,
    network_stage_table: str,
    stage_table: str,
    *,
    affected_group_table: str | None = None,
) -> str:
    affected_filter = _affected_stage_row_filter_sql(db_schema, affected_group_table)
    return f"""
    INSERT INTO {db_schema}.{network_stage_table} (location_key, entity_type, entity_id, network_id)
    SELECT DISTINCT location_key, entity_type, entity_id, network_id
      FROM (
        SELECT
            t.location_key,
            t.entity_type,
            t.entity_id,
            legacy_network.value::text AS network_id
          FROM {db_schema}.{stage_table} AS t
          JOIN LATERAL unnest(COALESCE(t.plans_network_array, ARRAY[]::int[])) AS legacy_network(value) ON TRUE
         WHERE t.location_key IS NOT NULL
           {affected_filter}
           AND legacy_network.value <> 0
        UNION ALL
        SELECT
            t.location_key,
            t.entity_type,
            t.entity_id,
            aca_network.value AS network_id
          FROM {db_schema}.{stage_table} AS t
          JOIN LATERAL unnest(COALESCE(t.aca_network_array, ARRAY[]::varchar[])) AS aca_network(value) ON TRUE
         WHERE t.location_key IS NOT NULL
           {affected_filter}
           AND NULLIF(aca_network.value, '') IS NOT NULL
      ) AS bridge_rows;
    """


def _procedure_bridge_sql(
    db_schema: str,
    procedure_stage_table: str,
    stage_table: str,
    *,
    affected_group_table: str | None = None,
    bridge_shards: int = 1,
    bridge_shard: int | None = None,
) -> str:
    affected_filter = _affected_stage_row_filter_sql(db_schema, affected_group_table)
    shard_filter = _location_key_shard_filter_sql(
        "t.location_key",
        shards=bridge_shards,
        shard=bridge_shard,
    )
    return f"""
    INSERT INTO {db_schema}.{procedure_stage_table} (location_key, npi, code_system, code)
    SELECT DISTINCT
        t.location_key,
        t.npi,
        'HP_PROCEDURE_CODE'::varchar AS code_system,
        procedure_code.value::text AS code
      FROM {db_schema}.{stage_table} AS t
      JOIN LATERAL unnest(COALESCE(t.procedures_array, ARRAY[]::int[])) AS procedure_code(value) ON TRUE
     WHERE t.location_key IS NOT NULL
       AND t.npi IS NOT NULL
       {affected_filter}
       {shard_filter}
       AND procedure_code.value <> 0;
    """


def _medication_bridge_sql(
    db_schema: str,
    medication_stage_table: str,
    stage_table: str,
    *,
    affected_group_table: str | None = None,
    bridge_shards: int = 1,
    bridge_shard: int | None = None,
) -> str:
    affected_filter = _affected_stage_row_filter_sql(db_schema, affected_group_table)
    shard_filter = _location_key_shard_filter_sql(
        "t.location_key",
        shards=bridge_shards,
        shard=bridge_shard,
    )
    return f"""
    INSERT INTO {db_schema}.{medication_stage_table} (location_key, npi, code_system, code)
    SELECT DISTINCT
        t.location_key,
        t.npi,
        'HP_RX_CODE'::varchar AS code_system,
        medication_code.value::text AS code
      FROM {db_schema}.{stage_table} AS t
      JOIN LATERAL unnest(COALESCE(t.medications_array, ARRAY[]::int[])) AS medication_code(value) ON TRUE
     WHERE t.location_key IS NOT NULL
       AND t.npi IS NOT NULL
       {affected_filter}
       {shard_filter}
       AND medication_code.value <> 0;
    """


def _facility_anchor_npi_candidate_sql(
    db_schema: str,
    candidate_stage_table: str,
    stage_table: str,
    *,
    source_run_id: str,
    candidate_options_by_name: Mapping[str, bool] | None = None,
    candidate_shards: int = 1,
    candidate_shard: int | None = None,
) -> str:
    """Build ranked facility-to-NPI candidate materialization SQL."""
    request = address_sql.FacilityCandidateSqlRequest(
        db_schema=db_schema,
        candidate_stage_table=candidate_stage_table,
        stage_table=stage_table,
        source_run_id_sql=_sql_literal(source_run_id),
        shard_filter_sql=_location_key_shard_filter_sql(
            "t.location_key",
            shards=candidate_shards,
            shard=candidate_shard,
        ),
        candidate_limit=max(1, DEFAULT_FACILITY_ANCHOR_NPI_CANDIDATE_LIMIT),
        hospital_taxonomy_codes_sql=_hospital_facility_taxonomy_codes_sql("                "),
        candidate_options=dict(candidate_options_by_name or {}),
    )
    return address_sql.build_facility_anchor_npi_candidate_sql(request)


def _support_stage_evidence_sql(context: _SupportStageContext) -> str:
    plan = context.plan
    if plan.raw_table:
        return _evidence_from_raw_sql(
            context.db_schema,
            context.stage_table_map[EntityAddressEvidence],
            plan.raw_table,
            source_run_id=plan.source_run_id,
            node_id=plan.node_id,
        )
    return _evidence_from_stage_sql(
        context.db_schema,
        context.stage_table_map[EntityAddressEvidence],
        context.stage_table,
        source_run_id=plan.source_run_id,
        node_id=plan.node_id,
        affected_group_table=(plan.affected_group_table if context.is_partial_support_patch else None),
    )


def _support_bridge_specs(context: _SupportStageContext) -> list[_SupportBridgeSpec]:
    specs = [
        _SupportBridgeSpec(
            EntityAddressPlanBridge,
            "plan bridge",
            ("location_key", "entity_type", "entity_id", "plan_id", "market_type"),
            _plan_bridge_sql,
        )
    ]
    if (
        _is_env_enabled(
            "HLTHPRT_ENTITY_ADDRESS_UNIFIED_BUILD_CODE_BRIDGES",
            DEFAULT_BUILD_CODE_BRIDGES,
        )
        or context.is_partial_bridge_reuse
    ):
        specs.extend(
            (
                _SupportBridgeSpec(
                    EntityAddressProcedureBridge,
                    "procedure bridge",
                    ("location_key", "npi", "code_system", "code"),
                    _procedure_bridge_sql,
                    True,
                    DEFAULT_PROCEDURE_BRIDGE_SHARDS,
                ),
                _SupportBridgeSpec(
                    EntityAddressMedicationBridge,
                    "medication bridge",
                    ("location_key", "npi", "code_system", "code"),
                    _medication_bridge_sql,
                    True,
                    DEFAULT_MEDICATION_BRIDGE_SHARDS,
                ),
            )
        )
    if context.plan.build_network_bridge:
        specs.insert(
            1,
            _SupportBridgeSpec(
                EntityAddressNetworkBridge,
                "network bridge",
                ("location_key", "entity_type", "entity_id", "network_id"),
                _network_bridge_sql,
            ),
        )
    return specs


def _should_build_facility_candidates(context: _SupportStageContext) -> bool:
    available = context.available
    return (
        _is_env_enabled(
            "HLTHPRT_ENTITY_ADDRESS_UNIFIED_BUILD_FACILITY_CANDIDATES",
            DEFAULT_BUILD_FACILITY_CANDIDATES,
        )
        and not context.is_partial_support_patch
        and FacilityAnchorNPICandidate in context.stage_table_map
        and available.get("facility_anchor", False)
        and available.get(
            "facility_anchor.medicare_ccn",
            available.get("facility_anchor", False),
        )
    )


def _facility_candidate_options(context: _SupportStageContext) -> dict[str, bool]:
    available = context.available
    include_nppes = DEFAULT_FACILITY_ANCHOR_NPI_CANDIDATE_INCLUDE_NPPES
    include_other_identifier = DEFAULT_FACILITY_ANCHOR_NPI_CANDIDATE_INCLUDE_OTHER_IDENTIFIER
    return {
        "include_hospital_enrollment": available.get("provider_enrollment_hospital", False),
        "include_fqhc_enrollment": available.get("provider_enrollment_fqhc", False),
        "include_npi_address_key": (
            available.get("npi", False)
            and available.get("npi_address", False)
            and available.get("npi_address.address_key", available.get("npi_address", False))
            and available.get("npi_taxonomy", False)
        ),
        "include_npi_registry": (include_nppes and available.get("npi", False) and available.get("npi_address", False)),
        "include_npi_taxonomy": available.get("npi_taxonomy", False),
        "include_nucc_taxonomy": available.get("nucc_taxonomy", False),
        "include_npi_other_identifier": (include_other_identifier and available.get("npi_other_identifier", False)),
        "include_provider_additional_npi": available.get("provider_enrollment_ffs_additional_npi", False),
        "include_facility_anchor": available.get("facility_anchor", False),
    }


def _facility_candidate_stage_statements(
    context: _SupportStageContext,
) -> list[_SupportStageStatement]:
    if not _should_build_facility_candidates(context):
        return []
    shard_count = max(1, DEFAULT_FACILITY_CANDIDATE_SHARDS)
    candidate_options_by_name = _facility_candidate_options(context)
    statements = []
    for shard in range(shard_count):
        label = "facility anchor npi candidate"
        if shard_count > 1:
            label = f"{label} shard {shard + 1}/{shard_count}"
        statements.append(
            _SupportStageStatement(
                label,
                _facility_anchor_npi_candidate_sql(
                    context.db_schema,
                    context.stage_table_map[FacilityAnchorNPICandidate],
                    context.stage_table,
                    source_run_id=context.plan.source_run_id,
                    candidate_options_by_name=candidate_options_by_name,
                    candidate_shards=shard_count,
                    candidate_shard=shard,
                ),
            )
        )
    return statements


def _support_bridge_stage_statements(
    context: _SupportStageContext,
    spec: _SupportBridgeSpec,
) -> list[_SupportStageStatement]:
    statements = []
    plan = context.plan
    if context.is_partial_bridge_reuse and plan.copy_unaffected_bridges:
        statements.append(
            _SupportStageStatement(
                f"reusing {spec.label}",
                _copy_unaffected_bridge_rows_sql(
                    context.db_schema,
                    spec.model.__main_table__,
                    context.stage_table_map[spec.model],
                    spec.columns,
                    plan.affected_group_table,
                ),
            )
        )
    shard_count = max(1, spec.default_shards) if spec.supports_sharding else 1
    for shard in range(shard_count):
        label = spec.label
        if shard_count > 1:
            label = f"{label} shard {shard + 1}/{shard_count}"
        option_map = {"affected_group_table": (plan.affected_group_table if context.is_partial_bridge_reuse else None)}
        if spec.supports_sharding:
            option_map.update({"bridge_shards": shard_count, "bridge_shard": shard})
        statements.append(
            _SupportStageStatement(
                label,
                spec.builder(
                    context.db_schema,
                    context.stage_table_map[spec.model],
                    context.stage_table,
                    **option_map,
                ),
            )
        )
    return statements


def _support_stage_statements(
    db_schema: str,
    stage_table: str,
    stage_classes: dict[type, type],
    *,
    plan: _SupportStagePlan,
) -> list[_SupportStageStatement]:
    """Build the ordered support-table population plan."""
    is_partial_bridge_reuse = bool(plan.affected_group_table)
    context = _SupportStageContext(
        db_schema=db_schema,
        stage_table=stage_table,
        stage_table_map={model: stage_cls.__tablename__ for model, stage_cls in stage_classes.items()},
        plan=plan,
        available=plan.available or {},
        is_partial_bridge_reuse=is_partial_bridge_reuse,
        is_partial_support_patch=(is_partial_bridge_reuse and not plan.copy_unaffected_bridges),
    )
    statements = [
        _SupportStageStatement(
            "support tables",
            _truncate_support_stage_sql(db_schema, context.stage_table_map),
            parallel=False,
        ),
        _SupportStageStatement("evidence", _support_stage_evidence_sql(context)),
    ]
    statements.extend(_facility_candidate_stage_statements(context))
    for spec in _support_bridge_specs(context):
        statements.extend(_support_bridge_stage_statements(context, spec))
    return statements


def _support_stage_sql(
    db_schema: str,
    stage_table: str,
    stage_classes: dict[type, type],
    *,
    plan: _SupportStagePlan,
) -> list[str]:
    return [
        stage_statement.statement
        for stage_statement in _support_stage_statements(
            db_schema,
            stage_table,
            stage_classes,
            plan=plan,
        )
    ]


@dataclass
class _SupportStageProgress:
    phase_context: dict
    run_id: str | None
    concurrency: int
    total: int
    lock: asyncio.Lock
    completed_steps: int = 0


async def _report_support_stage_progress(
    progress: _SupportStageProgress,
    index: int,
    stage_statement: _SupportStageStatement,
    *,
    is_completed: bool,
) -> None:
    async with progress.lock:
        if is_completed:
            progress.completed_steps += 1
        if not progress.run_id:
            return
        action = "built" if is_completed else "building"
        concurrency = "" if is_completed else f" (concurrency {progress.concurrency})"
        enqueue_live_progress(
            run_id=progress.run_id,
            importer="entity-address-unified",
            status="running",
            phase=f"entity-address-unified {action} {stage_statement.label}",
            unit="steps",
            done=progress.completed_steps,
            total=progress.total,
            pct=95 + (progress.completed_steps / max(progress.total, 1)) * 4,
            message=(f"{action} support table {index}/{progress.total}: {stage_statement.label}{concurrency}"),
        )


async def _run_support_stage_item(
    progress: _SupportStageProgress,
    index: int,
    stage_statement: _SupportStageStatement,
) -> None:
    await _report_support_stage_progress(progress, index, stage_statement, is_completed=False)
    await _run_sql_phase(
        stage_statement.statement,
        context=progress.phase_context,
        phase=f"entity-address-unified building {stage_statement.label}",
    )
    await _report_support_stage_progress(progress, index, stage_statement, is_completed=True)


async def _guarded_support_stage_item(
    semaphore: asyncio.Semaphore,
    progress: _SupportStageProgress,
    index: int,
    stage_statement: _SupportStageStatement,
) -> None:
    async with semaphore:
        await _run_support_stage_item(progress, index, stage_statement)


async def _run_support_stage_batch(
    progress: _SupportStageProgress,
    batch: list[tuple[int, _SupportStageStatement]],
) -> None:
    if not batch:
        return
    if progress.concurrency <= 1 or len(batch) == 1:
        for index, stage_statement in batch:
            await _run_support_stage_item(progress, index, stage_statement)
        return
    semaphore = asyncio.Semaphore(progress.concurrency)
    results = await address_batches.gather(
        *(_guarded_support_stage_item(semaphore, progress, index, stage_statement) for index, stage_statement in batch),
        return_exceptions=True,
    )
    for result in results:
        if isinstance(result, BaseException):
            raise result


async def _populate_support_stage_tables(
    db_schema: str,
    stage_table: str,
    stage_classes: dict[type, type],
    *,
    plan: _SupportStagePlan,
    run_id: str | None = None,
    context: dict | None = None,
) -> dict[str, int]:
    """Populate support stages with bounded parallel execution."""
    phase_context = context if context is not None else {}
    statements = _support_stage_statements(db_schema, stage_table, stage_classes, plan=plan)
    support_concurrency = min(
        _env_int(
            "HLTHPRT_ENTITY_ADDRESS_UNIFIED_SUPPORT_CONCURRENCY",
            DEFAULT_SUPPORT_STAGE_CONCURRENCY,
            minimum=1,
        ),
        max(1, sum(1 for statement in statements if statement.parallel)),
    )
    phase_context["support_stage_concurrency"] = support_concurrency
    progress = _SupportStageProgress(
        phase_context,
        run_id,
        support_concurrency,
        len(statements),
        asyncio.Lock(),
    )
    parallel_items: list[tuple[int, _SupportStageStatement]] = []
    for index, stage_statement in enumerate(statements, start=1):
        if stage_statement.parallel:
            parallel_items.append((index, stage_statement))
            continue
        await _run_support_stage_batch(progress, parallel_items)
        parallel_items = []
        await _run_support_stage_item(progress, index, stage_statement)
    await _run_support_stage_batch(progress, parallel_items)
    row_count_map = {}
    for model, stage_cls in stage_classes.items():
        row_count_map[model.__tablename__] = int(
            await preparation_admission.read_scalar(db, f"SELECT COUNT(*) FROM {db_schema}.{stage_cls.__tablename__};")
            or 0
        )
    return row_count_map


def _support_stage_progress_label(statement: str) -> str:
    normalized = " ".join(statement.split())
    match = re.search(
        r"\b(?:INSERT\s+INTO|TRUNCATE\s+TABLE)\s+"
        r"(?:[A-Za-z_][A-Za-z0-9_]*\.)?([A-Za-z0-9_]+)",
        normalized,
        re.IGNORECASE,
    )
    if not match:
        return "support tables"
    table = re.sub(r"_\d{8}$", "", match.group(1))
    if table.startswith("entity_address_"):
        table = table[len("entity_address_") :]
    return table.replace("_", " ")


def _inference_sql(
    db_schema: str,
    stage_table: str,
    *,
    inference_options_by_name: Mapping[str, bool],
) -> str:
    """Build deterministic facility NPI inference SQL."""
    return address_sql.build_inference_sql(
        db_schema,
        stage_table,
        inference_options=inference_options_by_name,
        hospital_taxonomy_codes_sql=_hospital_facility_taxonomy_codes_sql("                "),
    )


@address_batches.scope
@scratch_cleanup.build_scope
async def process_entity_address_unified_data(ctx, task=None):
    """Materialize and optionally publish the unified entity-address dataset."""
    task = task or {}
    ctx.setdefault("context", {})
    context = ctx["context"]
    if (resumed := await serving_recovery.resume_address(db, ctx, task)) is not None:
        return resumed
    run_id = str(context.get("control_run_id") or ctx.get("control_run_id") or "").strip()

    if "test_mode" in task:
        context["test_mode"] = bool(task.get("test_mode"))
    test_mode = bool(context.get("test_mode", False))
    should_reuse_stage = _is_task_flag_enabled(task, "reuse_stage", False)
    should_reuse_raw_stage = _is_task_flag_enabled(task, "reuse_raw_stage", False)
    should_keep_raw_stage = _should_keep_raw_stage(task, context)
    context.update(
        reuse_stage=should_reuse_stage,
        reuse_raw_stage=should_reuse_raw_stage,
        keep_raw_stage=should_keep_raw_stage,
    )
    context["publish_requested"] = _is_publish_requested(task, test_mode=test_mode)
    refresh_mode = _entity_address_refresh_mode(task)
    is_partial_provider_directory_refresh = refresh_mode == ENTITY_ADDRESS_REFRESH_MODE_PROVIDER_DIRECTORY_PARTIAL
    partial_source_refresh = is_partial_provider_directory_refresh
    provider_directory_partial_scope = (
        _entity_address_provider_directory_partial_scope(task) if is_partial_provider_directory_refresh else None
    )
    provider_directory_source_ids = (
        _entity_address_provider_directory_source_ids(task) if is_partial_provider_directory_refresh else []
    )
    provider_directory_run_id = (
        _entity_address_provider_directory_run_id(task) if is_partial_provider_directory_refresh else None
    )
    provider_directory_dataset_id = (
        _entity_address_provider_directory_dataset_id(task) if is_partial_provider_directory_refresh else None
    )
    provider_directory_source_batch_size = (
        _provider_directory_source_batch_size(task) if is_partial_provider_directory_refresh else 0
    )
    provider_directory_scope_sources: list[str] = []
    context["refresh_mode"] = refresh_mode
    context["partial_provider_directory_refresh"] = is_partial_provider_directory_refresh
    context["partial_provider_directory_scope"] = provider_directory_partial_scope
    context["partial_provider_directory_dataset_id"] = provider_directory_dataset_id
    _validate_provider_directory_dataset_fence_scope(
        dataset_id=provider_directory_dataset_id,
        source_ids=provider_directory_source_ids,
        run_id=provider_directory_run_id,
        partial_scope=provider_directory_partial_scope,
    )
    context["partial_provider_directory_publications"] = address_batch_publications(
        task, provider_directory_source_ids, provider_directory_run_id, provider_directory_partial_scope
    )
    should_aggregate_source_record_ids = _should_aggregate_source_record_ids()
    context["aggregate_source_record_ids"] = should_aggregate_source_record_ids
    serving_only_refresh = is_partial_provider_directory_refresh or (
        not partial_source_refresh and _is_task_flag_enabled(task, "serving_only_refresh", DEFAULT_SERVING_ONLY_REFRESH)
    )
    context["serving_only_refresh"] = serving_only_refresh
    context["support_stage_skipped"] = False
    if candidate_preparation.current() is None:
        from process.entity_address_native_publication import bind_controlled_address_attempt

        bind_controlled_address_attempt(ctx)
        scratch_cleanup.bind_ordinary_attempt_import_date(importlib.import_module(__name__), ctx, task)

    await ensure_database(test_mode)

    import_date = ctx["import_date"]
    live_schema = os.getenv("HLTHPRT_DB_SCHEMA") or "mrf"
    db_schema = _validate_schema_name(context.get("target_schema") or live_schema)
    stage_cls = _publish_guard.stage_model_class(make_class, EntityAddressUnified, import_date, db_schema)
    stage_table = stage_cls.__tablename__
    if partial_source_refresh and should_reuse_stage:
        raise RuntimeError(f"entity-address-unified {refresh_mode} refresh cannot be combined with reuse_stage.")
    if should_reuse_stage:
        scratch_cleanup.require_reusable_stage_target(importlib.import_module(__name__), db_schema, stage_table)

    if context["publish_requested"] and not context.get("cutover_dependency_preflight"):
        await preflight_publication_dependencies(db, db_schema, ctx)
        context["cutover_dependency_preflight"] = True

    if not ctx["context"].get("stage_prepared"):
        await _ensure_schema_exists(db_schema)
        should_use_unlogged_stage = not should_reuse_stage and _is_env_enabled(
            "HLTHPRT_ENTITY_ADDRESS_UNIFIED_UNLOGGED_STAGE",
            DEFAULT_UNLOGGED_STAGE,
        )
        context["unlogged_stage"] = should_use_unlogged_stage
        if should_reuse_stage:
            if not await _has_table(db_schema, stage_table):
                raise RuntimeError(
                    f"entity-address-unified reuse_stage requested, but {db_schema}.{stage_table} does not exist"
                )
            await _ensure_entity_address_unified_live_columns(
                db_schema,
                stage_table,
            )
        else:
            await preparation_admission.create_stage_table(db_schema, stage_cls, unlogged=should_use_unlogged_stage)
            await preparation_admission.stage_status(_disable_autovacuum_sql(db_schema, stage_table))
        ctx["context"]["stage_prepared"] = True
        ctx["context"]["stage_indexes_prepared"] = False
        ctx["context"]["support_stage_prepared"] = False
        ctx["context"]["support_stage_indexes_prepared"] = False
        ctx["context"]["support_stage_populated"] = False
        ctx["context"]["support_counts"] = {}
        ctx["context"]["hot_row_source_record_ids_compacted"] = False

    required_checks = [
        "npi",
        "npi_address",
        "npi_taxonomy",
        "nucc_taxonomy",
        "npi_other_identifier",
        "provider_enrollment_hospital",
        "provider_enrollment_fqhc",
        "provider_enrollment_ffs_additional_npi",
        "doctor_clinician_address",
        "cms_npd_address",
        "geo_zip_lookup",
        "provider_enrollment_ffs",
        "provider_enrollment_ffs_address",
        "facility_anchor",
        "facility_anchor_npi_override",
        "facility_anchor_npi_candidate",
        "mrf_address",
        "provider_directory_practitioner",
        "provider_directory_organization",
        "provider_directory_location",
        "provider_directory_practitioner_role",
        "provider_directory_insurance_plan",
        "provider_directory_network_catalog",
        "provider_directory_healthcare_service",
        "provider_directory_organization_affiliation",
        "provider_directory_source",
        "provider_directory_address_overlay",
        "provider_directory_endpoint_dataset",
        "provider_directory_dataset_resource",
        "provider_directory_cms_npd_resource_witness",
        "provider_directory_cms_candidate_coverage",
        "provider_directory_entity_source_binding",
        "address_archive_v2",
        address_alias_sql.ADDRESS_ALIAS_TABLE,
        address_alias_sql.ADDRESS_ALIAS_STATE_TABLE,
        geo_projection.GEO_ASSURANCE_STATE_TABLE,
    ]
    available_relation_map = {table: await _has_table(db_schema, table) for table in required_checks}
    if not available_relation_map.get(geo_projection.GEO_ASSURANCE_STATE_TABLE):
        raise RuntimeError("entity-address-unified requires migrated geo assurance schema")
    if not available_relation_map.get(address_alias_sql.ADDRESS_ALIAS_TABLE) or not (
        available_relation_map.get(address_alias_sql.ADDRESS_ALIAS_STATE_TABLE)
    ):
        raise RuntimeError("entity-address-unified requires migrated address alias schema")
    missing_geo_reference_relations = [
        f"{db_schema}.{table_name}"
        for table_name in (
            "npi_address",
            "mrf_address",
            "doctor_clinician_address",
            "geo_zip_lookup",
        )
        if not available_relation_map.get(table_name)
    ]
    for relation_schema, table_name in (
        ("tiger", "zip_state"),
        ("tiger", "zcta5"),
    ):
        if not await _has_table(relation_schema, table_name):
            missing_geo_reference_relations.append(f"{relation_schema}.{table_name}")
    if missing_geo_reference_relations:
        raise RuntimeError(
            f"entity-address-unified requires geo assurance relations: {', '.join(missing_geo_reference_relations)}"
        )
    alias_generation = await _address_alias_generation(db_schema)
    alias_base_address_version = f"{ALIAS_BASE_ADDRESS_VERSION_PREFIX}{alias_generation}"
    context["address_alias_generation"] = alias_generation
    context["base_address_version"] = alias_base_address_version
    if should_reuse_stage:
        context["reused_stage_rows"] = await aggregate_batches.checked_reused_stage_rows(
            importlib.import_module(__name__), db_schema, stage_table, alias_base_address_version
        )
        context["stage_reused"] = True
        await _publish_guard.propagate_reused_bounded_stage(preparation_admission, db, db_schema, stage_table, context)
    if is_partial_provider_directory_refresh and await _has_table(db_schema, EntityAddressUnified.__tablename__):
        version_table = EntityAddressUnified.__tablename__
        stale_versions = int(
            await preparation_admission.read_scalar(
                db,
                f"""
                SELECT count(*)
                FROM {db_schema}.{version_table}
                WHERE base_address_version IS DISTINCT FROM :base_address_version;
                """,
                base_address_version=alias_base_address_version,
            )
            or 0
        )
        if stale_versions:
            raise RuntimeError("address alias generation changed; a full entity-address-unified rebuild is required")
    await candidate_preparation.populate_optional_relation_columns(
        db_schema,
        available_relation_map,
        _has_table_column,
    )
    approved_candidate_promotions = 0
    if (
        candidate_preparation.current() is None
        and available_relation_map.get("facility_anchor_npi_candidate")
        and available_relation_map.get("facility_anchor_npi_override")
    ):
        approved_candidate_promotions = await _promote_approved_facility_anchor_npi_candidates(db_schema)
        context["facility_anchor_npi_candidate_promotions"] = approved_candidate_promotions
        if run_id and approved_candidate_promotions:
            enqueue_live_progress(
                run_id=run_id,
                importer="entity-address-unified",
                status="running",
                phase="entity-address-unified promoting reviewed NPI candidates",
                unit="rows",
                done=approved_candidate_promotions,
                total=approved_candidate_promotions,
                message=f"promoted {approved_candidate_promotions} approved facility-anchor NPI candidates",
            )
    test_limit_per_source = _publish_guard.resolve_limit_per_source(task, test_mode, DEFAULT_TEST_LIMIT_PER_SOURCE)
    context["limit_per_source"] = test_limit_per_source
    is_bounded_run = _publish_guard.is_bounded_sample_run(test_mode, test_limit_per_source)
    if is_bounded_run and not should_reuse_stage:
        await _publish_guard.mark_stage_bounded(preparation_admission, db_schema, stage_table)
    missing_fence_relations = _missing_provider_directory_fence_relations(available_relation_map)
    has_compatibility_data = False
    if missing_fence_relations:
        if is_partial_provider_directory_refresh:
            _validate_provider_directory_fence(
                available_relation_map,
                has_compatibility_data=False,
                partial_refresh=True,
            )
        else:
            has_compatibility_data = await _has_provider_directory_compatibility_data(
                db_schema,
                available_relation_map,
            )
    if is_partial_provider_directory_refresh:
        await _preflight_provider_directory_partial_scope_index(db_schema)
    if provider_directory_dataset_id is not None:
        await _assert_current_provider_directory_dataset(
            db_schema,
            source_id=provider_directory_source_ids[0],
            expected_dataset_id=provider_directory_dataset_id,
            expected_root_run_id=provider_directory_run_id,
        )
    await assert_address_batch_current(
        importlib.import_module(__name__), db_schema, context["partial_provider_directory_publications"]
    )
    directory = importlib.import_module("process.provider_directory_fhir")
    # Literal edition names keep scope discovery and every source select on the editions current here.
    editions = () if candidate_preparation.current() else await named_source_editions.selected_editions(directory)
    if (
        is_partial_provider_directory_refresh
        and provider_directory_partial_scope == "latest-run"
        and not provider_directory_source_ids
        and not provider_directory_run_id
    ):
        with named_source_editions.address_editions(editions):
            scope = await _latest_provider_directory_partial_scope(db_schema)
        provider_directory_run_id, provider_directory_source_ids, provider_directory_scope_sources = scope
    if is_partial_provider_directory_refresh and provider_directory_partial_scope == "latest-run":
        if not provider_directory_source_ids and not provider_directory_run_id:
            raise RuntimeError(
                "entity-address-unified provider-directory-partial refresh could not "
                "discover a completed Provider Directory FHIR source scope; pass "
                "provider_directory_source_ids/provider_directory_run_id explicitly or "
                "provider_directory_partial_scope=all to run an unscoped refresh."
            )
    context["partial_provider_directory_run_id"] = provider_directory_run_id
    context["partial_provider_directory_source_ids"] = provider_directory_source_ids
    context["partial_provider_directory_source_count"] = len(provider_directory_source_ids)
    context["partial_provider_directory_scope_sources"] = provider_directory_scope_sources
    provider_directory_source_batches = (
        _provider_directory_source_id_batches(
            provider_directory_source_ids,
            provider_directory_source_batch_size,
        )
        if is_partial_provider_directory_refresh
        else [provider_directory_source_ids]
    )
    context["partial_provider_directory_source_batch_size"] = provider_directory_source_batch_size
    context["partial_provider_directory_source_batches"] = len(provider_directory_source_batches)
    is_address_canon_available = await _is_address_canon_available(db_schema)
    base_source_selects = _source_selects(
        db_schema,
        available_relation_map,
        test_limit_per_source=test_limit_per_source,
        is_address_canon_available=is_address_canon_available,
    )
    selection_options = candidate_preparation.OverlaySourceSelectionOptions(
        editions=editions,
        directory=directory,
        test_limit_per_source=test_limit_per_source,
        has_compatibility_data=has_compatibility_data,
        is_partial=is_partial_provider_directory_refresh,
    )
    source_selects = await candidate_preparation.select_and_fence_provider_directory_sources(
        db_schema, available_relation_map, base_source_selects, context, selection_options
    )
    affected_group_table: str | None = None
    if is_partial_provider_directory_refresh:
        if not await _has_table(db_schema, EntityAddressUnified.__main_table__):
            raise RuntimeError(
                "entity-address-unified provider-directory-partial refresh requested, but the live "
                "entity_address_unified table does not exist; run refresh_mode=full first."
            )
        with named_source_editions.address_editions(editions):
            await address_batches.prepare_partial(
                importlib.import_module(__name__),
                db_schema,
                stage_table,
                available_relation_map,
                source_ids=provider_directory_source_ids,
                run_id=provider_directory_run_id,
            )
            source_selects = _current_provider_directory_source_selects(
                db_schema,
                available_relation_map,
                base_source_selects,
                source_ids=provider_directory_source_ids,
                run_id=provider_directory_run_id,
                test_limit_per_source=test_limit_per_source,
                has_compatibility_data=has_compatibility_data,
                partial_refresh=True,
            )
        affected_group_table = _partial_affected_group_table(stage_table)
        context["partial_provider_directory_affected_group_table"] = affected_group_table
        context["partial_affected_group_table"] = affected_group_table
        with named_source_editions.address_editions(editions):
            affected_groups_sql = _prepare_partial_affected_groups_sql(
                db_schema,
                affected_group_table,
                source_selects,
                source_ids=provider_directory_source_ids,
            )
        await preparation_admission.create_stage_sql(
            db_schema,
            affected_group_table,
            affected_groups_sql,
            context=context,
            run_id=run_id,
            phase="entity-address-unified preparing affected Provider Directory groups",
            unit="tables",
            done=0,
            total=1,
            message="preparing affected Provider Directory evidence groups",
            emit_start=True,
            emit_done=True,
        )
        await _run_sql_phase(
            _index_partial_affected_groups_sql(db_schema, affected_group_table),
            context=context,
            run_id=run_id,
            phase="entity-address-unified indexing affected Provider Directory groups",
            unit="indexes",
            done=0,
            total=1,
            message="indexing affected Provider Directory evidence groups",
            emit_start=True,
            emit_done=True,
        )
        await _run_sql_phase(
            f"ANALYZE {db_schema}.{affected_group_table};",
            context=context,
            run_id=run_id,
            phase="entity-address-unified analyzing affected Provider Directory groups",
            unit="tables",
            done=0,
            total=1,
            message="analyzing affected Provider Directory evidence groups",
            emit_start=True,
            emit_done=True,
        )
        affected_group_rows = int(
            await preparation_admission.read_scalar(db, f"SELECT COUNT(*) FROM {db_schema}.{affected_group_table};")
            or 0
        )
        context["partial_provider_directory_affected_groups"] = affected_group_rows
        with named_source_editions.address_editions(editions):
            await partial_projection.prepare_load(
                importlib.import_module(__name__), db_schema, available_relation_map, affected_group_table
            )
            source_selects = _provider_directory_partial_replacement_source_selects(
                db_schema,
                available_relation_map,
                base_source_selects,
                affected_group_table=affected_group_table,
                test_limit_per_source=test_limit_per_source,
                has_compatibility_data=has_compatibility_data,
            )
        if not source_selects:
            raise RuntimeError(
                "entity-address-unified provider-directory-partial refresh requires "
                "available Provider Directory source tables."
            )
        context["partial_provider_directory_source_selects"] = len(source_selects)
        context["partial_provider_directory_replacement_publish"] = True
        context["partial_provider_directory_main_patch_publish"] = False
        context["partial_main_patch_publish"] = False
    source_table_shards = _env_int(
        "HLTHPRT_ENTITY_ADDRESS_UNIFIED_SOURCE_TABLE_SHARDS",
        DEFAULT_SOURCE_TABLE_SHARDS,
        minimum=1,
    )
    context["source_table_shards"] = source_table_shards
    source_selects = await source_sharding.maybe_shard_source_selects(
        importlib.import_module(__name__),
        db_schema,
        source_selects,
        available_relation_map,
        source_table_shards=source_table_shards,
        test_limit_per_source=test_limit_per_source,
        partial_source_refresh=partial_source_refresh,
        affected_group_table=affected_group_table,
    )
    context["source_select_count"] = len(source_selects)
    if not is_address_canon_available:
        message = (
            "canonical address SQL functions are not available; "
            "entity_address_unified will stage with NULL address_key values and block publication"
        )
        if run_id:
            enqueue_live_progress(
                run_id=run_id,
                importer="entity-address-unified",
                status="warning",
                phase="entity-address-unified canonical unavailable",
                unit="address_key",
                done=0,
                total=1,
                pct=0,
                message=message,
            )
        logger.warning(
            "Canonical address SQL functions are not available in schema %s; "
            "entity_address_unified will stage with NULL address_key values and block publication.",
            db_schema,
        )
    if not source_selects:
        raise RuntimeError("No source tables are available for entity_address_unified materialization.")

    if serving_only_refresh:
        support_stage_class_map = {}
        ctx["context"]["support_stage_prepared"] = False
        ctx["context"]["support_stage_indexes_prepared"] = True
    elif not ctx["context"].get("support_stage_prepared"):
        support_stage_class_map = await _prepare_support_stage_tables(db_schema, import_date)
        ctx["context"]["support_stage_prepared"] = True
        ctx["context"]["support_stage_indexes_prepared"] = False
    else:
        support_stage_class_map = _publish_guard.support_stage_classes_for_schema(
            _support_stage_classes, EntityAddressUnified, import_date, db_schema
        )

    should_build_network_bridge = _is_env_enabled(
        "HLTHPRT_ENTITY_ADDRESS_UNIFIED_BUILD_NETWORK_BRIDGE",
        DEFAULT_BUILD_NETWORK_BRIDGE,
    )
    context["build_network_bridge"] = should_build_network_bridge
    context.setdefault("partial_support_patch_publish", False)
    context.setdefault("partial_main_patch_publish", False)

    if run_id:
        enqueue_live_progress(
            run_id=run_id,
            importer="entity-address-unified",
            status="running",
            phase="entity-address-unified sources discovered",
            unit="sources",
            done=0,
            total=len(source_selects),
            message=f"{len(source_selects)} sources discovered",
        )

    should_use_chunked_load = _is_env_enabled("HLTHPRT_ENTITY_ADDRESS_UNIFIED_CHUNKED_LOAD", True)
    context["canonical_v9_verified"] = bool(should_use_chunked_load and is_address_canon_available)
    if not should_use_chunked_load:
        active_alias_count = int(
            await preparation_admission.read_scalar(
                db,
                f"""
                SELECT count(*)
                FROM {db_schema}.{address_alias_sql.ADDRESS_ALIAS_TABLE}
                WHERE revoked_at IS NULL;
                """,
            )
            or 0
        )
        if active_alias_count:
            raise RuntimeError("active address aliases require chunked entity-address-unified enrichment")
    if partial_source_refresh and not should_use_chunked_load:
        raise RuntimeError(
            f"entity-address-unified {refresh_mode} refresh requires HLTHPRT_ENTITY_ADDRESS_UNIFIED_CHUNKED_LOAD=true."
        )
    raw_table: str | None = None
    include_inline_source_evidence = False
    if should_use_chunked_load and not should_reuse_stage:
        source_concurrency = _env_int(
            "HLTHPRT_ENTITY_ADDRESS_UNIFIED_SOURCE_CONCURRENCY",
            DEFAULT_SOURCE_CONCURRENCY,
            minimum=1,
        )
        context["source_concurrency"] = source_concurrency
        aggregate_shards = _env_int(
            "HLTHPRT_ENTITY_ADDRESS_UNIFIED_AGGREGATE_SHARDS",
            DEFAULT_AGGREGATE_SHARDS,
            minimum=1,
        )
        context["aggregate_shards"] = aggregate_shards
        context["raw_group_index_profile"] = _raw_group_index_profile()
        aggregate_concurrency = min(
            _env_int(
                "HLTHPRT_ENTITY_ADDRESS_UNIFIED_AGGREGATE_CONCURRENCY",
                DEFAULT_AGGREGATE_CONCURRENCY,
                minimum=1,
            ),
            aggregate_shards,
        )
        context["aggregate_concurrency"] = aggregate_concurrency
        include_inline_source_evidence = _is_env_enabled(
            "HLTHPRT_ENTITY_ADDRESS_UNIFIED_INLINE_SOURCE_EVIDENCE",
            DEFAULT_INLINE_SOURCE_EVIDENCE,
        )
        context["inline_source_evidence"] = include_inline_source_evidence
        if _should_require_inline_evidence() and not include_inline_source_evidence:
            raise RuntimeError(
                "HLTHPRT_ENTITY_ADDRESS_UNIFIED_REQUIRE_INLINE_SOURCE_EVIDENCE requested, "
                "but inline source evidence is inactive "
                f"(partial_source_refresh={partial_source_refresh}, reuse_stage={should_reuse_stage}, "
                f"chunked_load={should_use_chunked_load})."
            )
        should_split_array_aggregates = _is_env_enabled(
            "HLTHPRT_ENTITY_ADDRESS_UNIFIED_SPLIT_ARRAY_AGGREGATES",
            DEFAULT_SPLIT_ARRAY_AGGREGATES,
        )
        context["split_array_aggregates"] = should_split_array_aggregates
        enrich_shards = _env_int(
            "HLTHPRT_ENTITY_ADDRESS_UNIFIED_ENRICH_SHARDS",
            DEFAULT_ENRICH_SHARDS,
            minimum=1,
        )
        context["enrich_shards"] = enrich_shards
        enrich_concurrency = min(
            _env_int(
                "HLTHPRT_ENTITY_ADDRESS_UNIFIED_ENRICH_CONCURRENCY",
                DEFAULT_ENRICH_CONCURRENCY,
                minimum=1,
            ),
            enrich_shards,
        )
        context["enrich_concurrency"] = enrich_concurrency
        checksum_ranges = _integer_ranges(-(2**31), 2**31 - 1, enrich_shards) if enrich_shards > 1 else []
        raw_table = _raw_stage_table_name(stage_table)
        use_unlogged_raw = _is_env_enabled("HLTHPRT_ENTITY_ADDRESS_UNIFIED_UNLOGGED_RAW_STAGE", True)
        if should_reuse_raw_stage:
            if not await _has_table(db_schema, raw_table):
                raise RuntimeError(
                    f"entity-address-unified raw-stage reuse requested, but {db_schema}.{raw_table} does not exist"
                )
            raw_rows = int(
                await preparation_admission.read_scalar(db, f"SELECT COUNT(*) FROM {db_schema}.{raw_table};") or 0
            )
            if raw_rows <= 0:
                raise RuntimeError(
                    f"entity-address-unified raw-stage reuse requested, but {db_schema}.{raw_table} is empty"
                )
            context["raw_stage_reused"] = True
            context["raw_stage_reused_rows"] = raw_rows
            stale_raw_versions = int(
                await preparation_admission.read_scalar(
                    db,
                    f"""
                    SELECT count(*)
                    FROM {db_schema}.{raw_table}
                    WHERE base_address_version IS DISTINCT FROM :base_address_version;
                    """,
                    base_address_version=alias_base_address_version,
                )
                or 0
            )
            if stale_raw_versions:
                raise RuntimeError(
                    "reused entity-address-unified raw stage uses a stale address "
                    "alias generation; reload the raw stage"
                )
            await _publish_guard.propagate_reused_bounded_stage(
                preparation_admission,
                db,
                db_schema,
                raw_table,
                context,
                mark_target_table=None if should_reuse_stage else stage_table,
            )
            if run_id:
                enqueue_live_progress(
                    run_id=run_id,
                    importer="entity-address-unified",
                    status="running",
                    phase="entity-address-unified reusing raw stage",
                    unit="rows",
                    done=raw_rows,
                    total=raw_rows,
                    message=f"reusing {raw_rows:,} raw rows from {raw_table}",
                )
        else:
            await preparation_admission.create_stage_sql(
                db_schema, raw_table, _prepare_raw_stage_sql(db_schema, raw_table, unlogged=use_unlogged_raw)
            )
            await preparation_admission.stage_status(_disable_autovacuum_sql(db_schema, raw_table))
            if is_bounded_run:
                await _publish_guard.mark_stage_bounded(preparation_admission, db_schema, raw_table)

            sem = asyncio.Semaphore(source_concurrency)
            source_progress_lock = asyncio.Lock()
            source_progress_map = {"loaded_sources": 0}

            async def _load_source(select_sql: str) -> None:
                # Progress is held in source_progress_map to avoid nonlocal state.
                async with sem:
                    await _run_prepared_source_phase(
                        db_schema,
                        select_sql,
                        lambda prepared_select, **options: _insert_raw_from_source_sql(
                            db_schema,
                            raw_table,
                            prepared_select,
                            is_address_canon_available=is_address_canon_available,
                            **options,
                        ),
                        dict(
                            context=context,
                            run_id=run_id,
                            phase="entity-address-unified loading sources",
                            unit="sources",
                            done=source_progress_map["loaded_sources"],
                            total=len(source_selects),
                            message="loading source shard",
                            emit_start=True,
                        ),
                    )
                if run_id:
                    async with source_progress_lock:
                        source_progress_map["loaded_sources"] += 1
                        enqueue_live_progress(
                            run_id=run_id,
                            importer="entity-address-unified",
                            status="running",
                            phase="entity-address-unified loading sources",
                            unit="sources",
                            done=source_progress_map["loaded_sources"],
                            total=len(source_selects),
                            message=f"loaded {source_progress_map['loaded_sources']}/{len(source_selects)} sources",
                        )

            if source_concurrency > 1 and len(source_selects) > 1:
                await address_batches.gather(*(_load_source(select_sql) for select_sql in source_selects))
            else:
                for select_sql in source_selects:
                    await _load_source(select_sql)

            await address_batches.prepare_raw(importlib.import_module(__name__), db_schema, raw_table)
            await archive_fill.archive_missing_addresses(
                importlib.import_module(__name__), db_schema, raw_table, context=context, run_id=run_id
            )
            has_evidence_alias_match = await address_alias_sql.has_evidence_alias_match_function(
                preparation_admission.read_scalar, db, db_schema
            )
            if enrich_shards > 1:
                await _run_sql_phase(
                    f"CREATE INDEX IF NOT EXISTS {_stage_index_name(raw_table, 'checksum')} "
                    f"ON {db_schema}.{raw_table} (checksum);",
                    context=context,
                    run_id=run_id,
                    phase="entity-address-unified indexing raw checksum",
                    unit="indexes",
                    done=0,
                    total=1,
                    message="indexing raw checksum shards",
                    emit_start=True,
                    emit_done=True,
                )
                await _run_sql_phase(
                    f"ANALYZE {db_schema}.{raw_table};",
                    context=context,
                    run_id=run_id,
                    phase="entity-address-unified analyzing raw",
                    unit="tables",
                    done=0,
                    total=1,
                    message="analyzing raw stage",
                    emit_start=True,
                    emit_done=True,
                )
                if run_id:
                    enqueue_live_progress(
                        run_id=run_id,
                        importer="entity-address-unified",
                        status="running",
                        phase="entity-address-unified enriching raw",
                        unit="shards",
                        done=0,
                        total=enrich_shards,
                        message=f"enriching {enrich_shards} checksum shards",
                    )
                enrich_sem = asyncio.Semaphore(enrich_concurrency)
                enrich_progress_lock = asyncio.Lock()
                enrich_progress_map = {"enriched_shards": 0}

                async def _enrich_shard(checksum_min: int, checksum_max: int) -> None:
                    # Progress is held in enrich_progress_map to avoid nonlocal state.
                    async with enrich_sem:
                        await _run_sql_phase(
                            _enrich_raw_stage_sql(
                                db_schema,
                                raw_table,
                                archive_available=available_relation_map.get("address_archive_v2", False),
                                is_address_canon_available=is_address_canon_available,
                                has_evidence_alias_match=has_evidence_alias_match,
                                checksum_min=checksum_min,
                                checksum_max=checksum_max,
                                evidence_shards=(
                                    aggregate_shards
                                    if include_inline_source_evidence and aggregate_shards > 1
                                    else None
                                ),
                            ),
                            context=context,
                            run_id=run_id,
                            phase="entity-address-unified enriching raw",
                            unit="shards",
                            done=enrich_progress_map["enriched_shards"],
                            total=enrich_shards,
                            message=f"enriching checksum range {checksum_min}..{checksum_max}",
                            emit_start=True,
                        )
                    if run_id:
                        async with enrich_progress_lock:
                            enrich_progress_map["enriched_shards"] += 1
                            enqueue_live_progress(
                                run_id=run_id,
                                importer="entity-address-unified",
                                status="running",
                                phase="entity-address-unified enriching raw",
                                unit="shards",
                                done=enrich_progress_map["enriched_shards"],
                                total=enrich_shards,
                                message=f"enriched {enrich_progress_map['enriched_shards']}/{enrich_shards} raw shards",
                            )

                await address_batches.gather(*(_enrich_shard(low, high) for low, high in checksum_ranges))
            else:
                await _run_sql_phase(
                    _enrich_raw_stage_sql(
                        db_schema,
                        raw_table,
                        archive_available=available_relation_map.get("address_archive_v2", False),
                        is_address_canon_available=is_address_canon_available,
                        has_evidence_alias_match=has_evidence_alias_match,
                        evidence_shards=(
                            aggregate_shards if include_inline_source_evidence and aggregate_shards > 1 else None
                        ),
                    ),
                    context=context,
                    run_id=run_id,
                    phase="entity-address-unified enriching raw",
                    unit="run",
                    done=0,
                    total=1,
                    message="enriching raw stage from address archive",
                    emit_start=True,
                    emit_done=True,
                )
        if should_reuse_raw_stage:
            await address_batches.prepare_raw(importlib.import_module(__name__), db_schema, raw_table)
        alias_integrity_checksum_ranges = await _raw_alias_integrity_checksum_ranges(
            db_schema,
            raw_table,
            checksum_ranges,
            is_raw_stage_reused=should_reuse_raw_stage,
        )
        await _validate_raw_alias_integrity(
            db_schema,
            raw_table,
            is_address_canon_available=is_address_canon_available,
            checksum_ranges=alias_integrity_checksum_ranges or None,
            concurrency=enrich_concurrency,
            context=context,
            run_id=run_id,
        )
        for index_name in ("group_key", "aggregate_shard_group", "evidence_shard_group", "evidence_shard"):
            await _run_sql_phase(
                f"DROP INDEX IF EXISTS {db_schema}.{_stage_index_name(raw_table, index_name)};",
                context=context,
                phase="entity-address-unified preparing raw group index",
            )
        await _run_sql_phase(
            _raw_aggregate_group_index_sql(
                db_schema,
                raw_table,
                aggregate_shards=aggregate_shards,
                is_address_canon_available=is_address_canon_available,
                inline_source_evidence=include_inline_source_evidence,
            ),
            context=context,
            run_id=run_id,
            phase="entity-address-unified indexing raw groups",
            unit="indexes",
            done=0,
            total=2,
            message="indexing raw entity/location groups",
            emit_start=True,
            emit_done=True,
        )
        if serving_only_refresh:
            context["raw_location_key_index_skipped"] = True
        else:
            context["raw_location_key_index_skipped"] = False
            await _run_sql_phase(
                f"CREATE INDEX IF NOT EXISTS {_stage_index_name(raw_table, 'location_key')} "
                f"ON {db_schema}.{raw_table} (location_key);",
                context=context,
                run_id=run_id,
                phase="entity-address-unified indexing raw location keys",
                unit="indexes",
                done=1,
                total=2,
                message="indexing raw location keys",
                emit_start=True,
                emit_done=True,
            )
        await _run_sql_phase(
            f"ANALYZE {db_schema}.{raw_table};",
            context=context,
            run_id=run_id,
            phase="entity-address-unified analyzing raw aggregate inputs",
            unit="tables",
            done=0,
            total=1,
            message="analyzing raw aggregate inputs",
            emit_start=True,
            emit_done=True,
        )
        await preparation_admission.stage_status(f"TRUNCATE TABLE {db_schema}.{stage_table};")
        if run_id:
            enqueue_live_progress(
                run_id=run_id,
                importer="entity-address-unified",
                status="running",
                phase="entity-address-unified aggregating",
                unit="shards",
                done=0,
                total=aggregate_shards,
                message=f"aggregating {aggregate_shards} shards",
            )
        await aggregate_batches.materialize(
            importlib.import_module(__name__),
            db_schema,
            stage_table,
            raw_table,
            dict(
                aggregate_shards=aggregate_shards,
                aggregate_concurrency=aggregate_concurrency,
                is_address_canon_available=is_address_canon_available,
                inline_source_evidence=include_inline_source_evidence,
            ),
            dict(context=context, run_id=run_id),
        )

    elif should_use_chunked_load:
        raw_table = _raw_stage_table_name(stage_table)
        if not await _has_table(db_schema, raw_table):
            raw_table = None
        if run_id:
            stage_rows = context["reused_stage_rows"]
            enqueue_live_progress(
                run_id=run_id,
                importer="entity-address-unified",
                status="running",
                phase="entity-address-unified reusing materialized stage",
                unit="rows",
                done=stage_rows,
                total=stage_rows,
                message=f"reusing {stage_rows:,} staged rows from {stage_table}",
            )

    else:
        if run_id:
            enqueue_live_progress(
                run_id=run_id,
                importer="entity-address-unified",
                status="running",
                phase="entity-address-unified materializing",
                unit="sources",
                done=0,
                total=len(source_selects),
                message="materializing sources",
            )
        await preparation_admission.stage_status(f"TRUNCATE TABLE {db_schema}.{stage_table};")
        await _run_prepared_source_phase(
            db_schema,
            "\nUNION ALL\n".join(select.strip() for select in source_selects),
            lambda prepared_select, **options: _materialize_sql(
                db_schema,
                stage_table,
                [prepared_select],
                is_address_canon_available=is_address_canon_available,
                **options,
            ),
            dict(
                context=context,
                run_id=run_id,
                phase="entity-address-unified materializing",
                unit="sources",
                done=0,
                total=len(source_selects),
                message="materializing sources",
                emit_start=True,
                emit_done=True,
            ),
            include_base_address_version=False,
            stage_table=stage_table,
        )
        # Direct materialization copies stored source keys without V9 canonical verification; never stamp +canon-v9+.
        await preparation_admission.stage_status(
            f"UPDATE {db_schema}.{stage_table} SET base_address_version = NULL::varchar;"
        )
        if run_id:
            enqueue_live_progress(
                run_id=run_id,
                importer="entity-address-unified",
                status="running",
                phase="entity-address-unified materialized",
                unit="sources",
                done=len(source_selects),
                total=len(source_selects),
                message="sources materialized",
            )

    should_enable_inference = DEFAULT_ENABLE_INFERENCE
    if test_mode:
        should_enable_inference = _is_task_flag_enabled(task, "test_enable_inference", False)

    if (
        should_enable_inference
        and available_relation_map.get("npi", False)
        and available_relation_map.get("npi_address", False)
        and available_relation_map.get("npi_taxonomy", False)
        and available_relation_map.get("nucc_taxonomy", False)
    ):
        include_facility_override = False
        if available_relation_map.get("facility_anchor_npi_override", False):
            include_facility_override = bool(
                await preparation_admission.read_scalar(
                    db,
                    f"""
                    SELECT EXISTS (
                        SELECT 1
                          FROM {db_schema}.facility_anchor_npi_override
                         WHERE npi IS NOT NULL
                           AND LOWER(COALESCE(status, '')) = 'approved'
                         LIMIT 1
                    );
                    """,
                )
            )
        context["facility_anchor_npi_override_inference_enabled"] = include_facility_override
        include_npi_other_identifier = (
            available_relation_map.get("npi_other_identifier", False) and DEFAULT_ENABLE_NPI_OTHER_IDENTIFIER_INFERENCE
        )
        context["facility_anchor_npi_other_identifier_inference_enabled"] = include_npi_other_identifier
        await _prepare_inference_stage_indexes(db_schema, stage_table, context=context)
        await _run_sql_phase(
            _inference_sql(
                db_schema,
                stage_table,
                inference_options_by_name={
                    "include_hospital_enrollment": available_relation_map.get("provider_enrollment_hospital", False),
                    "include_fqhc_enrollment": available_relation_map.get("provider_enrollment_fqhc", False),
                    "include_facility_override": include_facility_override,
                    "include_npi_other_identifier": include_npi_other_identifier,
                    "include_name_fallback": DEFAULT_ENABLE_NAME_FALLBACK_INFERENCE,
                    "include_nppes_name_inference": DEFAULT_ENABLE_NPPES_NAME_INFERENCE,
                    "include_nppes_broad_inference": DEFAULT_ENABLE_NPPES_BROAD_INFERENCE,
                },
            ),
            context=context,
            run_id=run_id,
            phase="entity-address-unified inferring NPIs",
            unit="run",
            done=0,
            total=1,
            message="inferring facility-anchor NPIs",
            emit_start=True,
            emit_done=True,
        )

    if include_inline_source_evidence:
        context["source_evidence_inlined"] = True
    else:
        if _should_require_inline_evidence():
            raise RuntimeError(
                "HLTHPRT_ENTITY_ADDRESS_UNIFIED_REQUIRE_INLINE_SOURCE_EVIDENCE requested, "
                "but the import reached the separate source-evidence work-table path."
            )
        evidence_shards = _env_int(
            "HLTHPRT_ENTITY_ADDRESS_UNIFIED_EVIDENCE_SHARDS",
            DEFAULT_EVIDENCE_SHARDS,
            minimum=1,
        )
        evidence_concurrency = min(
            _env_int(
                "HLTHPRT_ENTITY_ADDRESS_UNIFIED_EVIDENCE_CONCURRENCY",
                DEFAULT_EVIDENCE_CONCURRENCY,
                minimum=1,
            ),
            evidence_shards,
        )
        use_unlogged_evidence = _is_env_enabled(
            "HLTHPRT_ENTITY_ADDRESS_UNIFIED_UNLOGGED_EVIDENCE_STAGE",
            True,
        )
        evidence_table = _evidence_stage_table_name(stage_table)
        if run_id:
            enqueue_live_progress(
                run_id=run_id,
                importer="entity-address-unified",
                status="running",
                phase="entity-address-unified preparing source evidence",
                unit="tables",
                done=0,
                total=1,
                message=f"building {evidence_shards}-shard evidence work table",
            )
        await preparation_admission.create_stage_sql(
            db_schema,
            evidence_table,
            _prepare_multi_source_evidence_table_sql(
                db_schema,
                evidence_table,
                unlogged=use_unlogged_evidence,
            ),
            context=context,
            run_id=run_id,
            phase="entity-address-unified preparing source evidence",
            unit="tables",
            done=0,
            total=1,
            message="creating source evidence work table",
            emit_start=True,
            emit_done=True,
        )
        await _run_sql_phase(
            _load_multi_source_evidence_base_sql(
                db_schema,
                stage_table,
                evidence_table,
                evidence_shards=evidence_shards,
                affected_group_table=affected_group_table,
                affected_scope="npi" if is_partial_provider_directory_refresh else "group",
            ),
            context=context,
            run_id=run_id,
            phase="entity-address-unified loading source evidence base",
            unit="rows",
            done=0,
            total=1,
            message="normalizing source evidence once",
            emit_start=True,
            emit_done=True,
        )
        await _run_sql_phase(
            _index_multi_source_evidence_table_sql(db_schema, evidence_table),
            context=context,
            run_id=run_id,
            phase="entity-address-unified indexing source evidence base",
            unit="indexes",
            done=0,
            total=1,
            message="indexing source evidence base",
            emit_start=True,
            emit_done=True,
        )
        await _run_sql_phase(
            f"ANALYZE {db_schema}.{evidence_table};",
            context=context,
            run_id=run_id,
            phase="entity-address-unified analyzing source evidence base",
            unit="tables",
            done=0,
            total=1,
            message="analyzing source evidence base",
            emit_start=True,
            emit_done=True,
        )
        evidence_build_progress_lock = asyncio.Lock()
        evidence_build_progress_map = {"evidence_build_done": 0}

        async def _build_evidence_shard(remainder: int) -> None:
            # Progress is held in evidence_build_progress_map to avoid nonlocal state.
            await _run_sql_phase(
                _insert_multi_source_evidence_shard_sql(
                    db_schema,
                    stage_table,
                    evidence_table,
                    evidence_shards=evidence_shards,
                    evidence_shard=remainder,
                ),
                context=context,
                run_id=run_id,
                phase="entity-address-unified preparing source evidence",
                unit="shards",
                done=evidence_build_progress_map["evidence_build_done"],
                total=evidence_shards,
                message=f"preparing evidence shard {remainder + 1}/{evidence_shards}",
                emit_start=True,
            )
            if run_id:
                async with evidence_build_progress_lock:
                    evidence_build_progress_map["evidence_build_done"] += 1
                    enqueue_live_progress(
                        run_id=run_id,
                        importer="entity-address-unified",
                        status="running",
                        phase="entity-address-unified preparing source evidence",
                        unit="shards",
                        done=evidence_build_progress_map["evidence_build_done"],
                        total=evidence_shards,
                        message=f"prepared {evidence_build_progress_map['evidence_build_done']}/{evidence_shards} evidence shards",
                    )

        if evidence_shards > 1:
            evidence_build_sem = asyncio.Semaphore(evidence_concurrency)

            async def _guarded_build_evidence_shard(remainder: int) -> None:
                async with evidence_build_sem:
                    await _build_evidence_shard(remainder)

            await address_batches.gather(*(_guarded_build_evidence_shard(i) for i in range(evidence_shards)))
        else:
            await _build_evidence_shard(0)
        await _run_sql_phase(
            _index_multi_source_evidence_table_sql(db_schema, evidence_table),
            context=context,
            run_id=run_id,
            phase="entity-address-unified indexing source evidence",
            unit="indexes",
            done=0,
            total=1,
            message="indexing evidence work table",
            emit_start=True,
            emit_done=True,
        )
        await _run_sql_phase(
            f"ANALYZE {db_schema}.{evidence_table};",
            context=context,
            run_id=run_id,
            phase="entity-address-unified analyzing source evidence",
            unit="tables",
            done=0,
            total=1,
            message="analyzing evidence work table",
            emit_start=True,
            emit_done=True,
        )
        if run_id:
            enqueue_live_progress(
                run_id=run_id,
                importer="entity-address-unified",
                status="running",
                phase="entity-address-unified applying source evidence",
                unit="shards",
                done=0,
                total=evidence_shards,
                message=f"applying evidence across {evidence_shards} shards",
            )
        evidence_progress_lock = asyncio.Lock()
        evidence_progress_map = {"evidence_done": 0}

        async def _apply_evidence_shard(remainder: int) -> None:
            # Progress is held in evidence_progress_map to avoid nonlocal state.
            await _run_sql_phase(
                _apply_multi_source_evidence_sql(
                    db_schema,
                    stage_table,
                    evidence_table,
                    evidence_shard=remainder,
                ),
                context=context,
                run_id=run_id,
                phase="entity-address-unified applying source evidence",
                unit="shards",
                done=evidence_progress_map["evidence_done"],
                total=evidence_shards,
                message=f"applying evidence shard {remainder + 1}/{evidence_shards}",
                emit_start=True,
            )
            if run_id:
                async with evidence_progress_lock:
                    evidence_progress_map["evidence_done"] += 1
                    enqueue_live_progress(
                        run_id=run_id,
                        importer="entity-address-unified",
                        status="running",
                        phase="entity-address-unified applying source evidence",
                        unit="shards",
                        done=evidence_progress_map["evidence_done"],
                        total=evidence_shards,
                        message=f"applied {evidence_progress_map['evidence_done']}/{evidence_shards} evidence shards",
                    )

        if evidence_shards > 1:
            evidence_sem = asyncio.Semaphore(evidence_concurrency)

            async def _guarded_evidence_shard(remainder: int) -> None:
                async with evidence_sem:
                    await _apply_evidence_shard(remainder)

            await address_batches.gather(*(_guarded_evidence_shard(i) for i in range(evidence_shards)))
        else:
            await _apply_evidence_shard(0)
        await preparation_admission.drop_stage(db_schema, evidence_table)

    with named_source_editions.address_editions(editions):
        await _run_payer_corroboration_phase(
            db_schema,
            stage_table,
            available=available_relation_map,
            is_address_canon_available=is_address_canon_available,
            affected_group_table=affected_group_table if is_partial_provider_directory_refresh else None,
            context=context,
            run_id=run_id,
        )
    await phone_consensus.reconcile_stage_cross_role_phones(
        importlib.import_module(__name__),
        db_schema,
        stage_table,
        raw_table=raw_table,
        context=context,
        run_id=run_id,
    )

    node_id = str(os.getenv("HLTHPRT_IMPORT_NODE_ID") or "").strip() or None
    cached_support_counts = context.get("support_counts")
    if serving_only_refresh:
        support_counts_by_kind = {}
        context["support_stage_populated"] = False
        context["support_stage_skipped"] = True
        context["support_counts"] = support_counts_by_kind
    elif context.get("support_stage_populated") and isinstance(cached_support_counts, dict):
        support_counts_by_kind = {str(key): int(cached_count) for key, cached_count in cached_support_counts.items()}
    else:
        support_raw_table = None if partial_source_refresh else raw_table
        support_affected_group_table = None
        should_copy_unaffected_support_bridges = True
        support_counts_by_kind = await _populate_support_stage_tables(
            db_schema,
            stage_table,
            support_stage_class_map,
            plan=_SupportStagePlan(
                source_run_id=import_date,
                node_id=node_id,
                raw_table=support_raw_table,
                build_network_bridge=should_build_network_bridge,
                available=available_relation_map,
                affected_group_table=support_affected_group_table,
                copy_unaffected_bridges=should_copy_unaffected_support_bridges,
            ),
            run_id=run_id,
            context=context,
        )
        context["support_stage_populated"] = True
        context["support_counts"] = support_counts_by_kind
    if raw_table and should_keep_raw_stage:
        context["raw_stage_kept"] = True
        context["raw_stage_table"] = raw_table
    elif raw_table:
        context["raw_stage_kept"] = False
        await preparation_admission.drop_stage(db_schema, raw_table)
    if (
        affected_group_table
        and not context.get("partial_support_patch_publish")
        and not context.get("partial_provider_directory_replacement_publish")
    ):
        await preparation_admission.drop_stage(db_schema, affected_group_table)

    if (
        _is_env_enabled(
            "HLTHPRT_ENTITY_ADDRESS_UNIFIED_COMPACT_SOURCE_RECORD_IDS",
            DEFAULT_COMPACT_SOURCE_RECORD_IDS,
        )
        and should_aggregate_source_record_ids
        and not context.get("hot_row_source_record_ids_compacted")
    ):
        if run_id:
            enqueue_live_progress(
                run_id=run_id,
                importer="entity-address-unified",
                status="running",
                phase="entity-address-unified compacting hot rows",
                unit="run",
                done=0,
                total=1,
                pct=88,
                message="rewriting hot rows without source record id arrays",
            )
        compacted_rows = await _compact_hot_row_source_record_ids(
            db_schema,
            stage_table,
            context=context,
        )
        context["hot_row_source_record_ids_compacted"] = True
        context["hot_row_source_record_ids_compacted_rows"] = compacted_rows
        if run_id:
            enqueue_live_progress(
                run_id=run_id,
                importer="entity-address-unified",
                status="running",
                phase="entity-address-unified compacting hot rows",
                unit="rows",
                done=compacted_rows,
                total=compacted_rows,
                pct=89,
                message=f"compacted {compacted_rows:,} hot rows",
            )

    if is_partial_provider_directory_refresh and context.get("partial_provider_directory_replacement_publish"):
        if not affected_group_table or not await _has_table(db_schema, affected_group_table):
            raise RuntimeError(
                "entity-address-unified provider-directory-partial replacement publish requires "
                "the affected group table while composing the replacement stage."
            )
        if not await _has_table(db_schema, EntityAddressUnified.__main_table__):
            raise RuntimeError(
                "entity-address-unified provider-directory-partial replacement publish requires "
                "the live entity_address_unified table to exist."
            )
        if candidate_preparation.current() is None:
            await _ensure_entity_address_unified_live_columns(db_schema)
        replacement_stage_table = _provider_directory_replacement_stage_table_name(stage_table)
        context["partial_provider_directory_replacement_stage_table"] = replacement_stage_table
        use_logged_replacement = _should_use_logged_replacement_stage(importlib.import_module(__name__), context)
        context["partial_replacement_logged"] = use_logged_replacement
        await preparation_admission.create_stage_sql(
            db_schema,
            replacement_stage_table,
            _create_provider_directory_replacement_stage_sql(
                db_schema,
                replacement_stage_table=replacement_stage_table,
                stage_table=stage_table,
                logged=use_logged_replacement,
            ),
            context=context,
            run_id=run_id,
            phase="entity-address-unified preparing Provider Directory replacement heap",
            unit="tables",
            done=1,
            total=1,
            pct=90,
            message="creating Provider Directory replacement heap",
            emit_done=True,
        )
        await preparation_admission.stage_status(_disable_autovacuum_sql(db_schema, replacement_stage_table))
        expected_live_generation = await _read_live_generation_token(db, db_schema)
        affected_live_location_table = _affected_live_location_table(stage_table)
        context["partial_provider_directory_affected_live_location_table"] = affected_live_location_table
        await preparation_admission.create_stage_sql(
            db_schema,
            affected_live_location_table,
            _prepare_affected_live_locations_sql(
                db_schema,
                live_table=EntityAddressUnified.__main_table__,
                affected_group_table=affected_group_table,
                replacement_lookup_table=stage_table,
                affected_location_table=affected_live_location_table,
            ),
            context=context,
            run_id=run_id,
            phase="entity-address-unified preparing Provider Directory affected locations",
            unit="tables",
            done=1,
            total=1,
            pct=90,
            message="materializing Provider Directory affected live locations",
            emit_start=True,
            emit_done=True,
        )
        await _run_sql_phase(
            _index_affected_live_locations_sql(
                db_schema,
                affected_live_location_table,
            ),
            context=context,
            run_id=run_id,
            phase="entity-address-unified indexing Provider Directory affected locations",
            unit="indexes",
            done=0,
            total=1,
            pct=90,
            message="indexing Provider Directory affected live locations",
            emit_start=True,
            emit_done=True,
        )
        await _run_sql_phase(
            f"ANALYZE {db_schema}.{affected_live_location_table};",
            context=context,
            run_id=run_id,
            phase="entity-address-unified analyzing Provider Directory affected locations",
            unit="tables",
            done=0,
            total=1,
            pct=90,
            message="analyzing Provider Directory affected live locations",
            emit_start=True,
            emit_done=True,
        )
        affected_live_locations = int(
            await preparation_admission.read_scalar(
                db, f"SELECT COUNT(*) FROM {db_schema}.{affected_live_location_table};"
            )
            or 0
        )
        context["partial_provider_directory_affected_live_locations"] = affected_live_locations
        context["partial_provider_directory_coordinate_scope_table"] = affected_live_location_table
        stage_has_logits = await _has_table_column(db_schema, stage_table, "payer_positive_logits")
        live_has_logits = await _has_table_column(
            db_schema, EntityAddressUnified.__main_table__, "payer_positive_logits"
        )
        if live_has_logits and not stage_has_logits:
            await preparation_admission.stage_status(
                f"ALTER TABLE {db_schema}.{replacement_stage_table} ADD COLUMN payer_positive_logits jsonb"
            )
        copied_rows, affected_stage_rows = await _compose_provider_directory_replacement_stage_rows(
            importlib.import_module(__name__),
            _ReplacementComposeRequest(
                db_schema=db_schema,
                live_table=EntityAddressUnified.__main_table__,
                stage_table=stage_table,
                replacement_stage_table=replacement_stage_table,
                affected_location_table=affected_live_location_table,
                affected_live_locations=affected_live_locations,
                has_live_logits=live_has_logits,
                has_stage_logits=stage_has_logits,
                expected_live_generation=expected_live_generation,
            ),
            context=context,
            run_id=run_id,
        )
        context["partial_provider_directory_unaffected_live_rows_copied"] = int(copied_rows or 0)
        context["partial_provider_directory_affected_stage_rows_copied"] = int(affected_stage_rows or 0)
        context["partial_provider_directory_replacement_rows"] = int(copied_rows or 0) + int(affected_stage_rows or 0)
        await preparation_admission.replace_compacted_stage(db_schema, stage_table, replacement_stage_table, context)
        context["stage_indexes_prepared"] = False
        context["partial_provider_directory_replacement_stage_indexes_invalidated"] = True
        await _ensure_stage_primary_key(
            stage_cls, db_schema, context=context, synchronous_commit=use_logged_replacement
        )
        if use_logged_replacement:
            await _verify_logged_replacement_stage(db_schema, stage_table, context)
        await _run_sql_phase(
            f"ANALYZE {db_schema}.{stage_table};",
            context=context,
            run_id=run_id,
            phase="entity-address-unified analyzing Provider Directory replacement stage",
            unit="tables",
            done=0,
            total=1,
            pct=90,
            message="analyzing Provider Directory replacement stage",
            emit_start=True,
            emit_done=True,
        )
        await preparation_admission.drop_stage(
            db_schema,
            affected_group_table,
            context=context,
            run_id=run_id,
            phase="entity-address-unified dropping affected Provider Directory groups",
            unit="tables",
            done=1,
            total=1,
            pct=90,
            message="dropping affected Provider Directory groups",
            emit_done=True,
        )
    if (
        not ctx["context"].get("support_stage_indexes_prepared")
        and not context.get("partial_support_patch_publish")
        and not serving_only_refresh
    ):
        await _create_support_stage_indexes(
            support_stage_class_map,
            db_schema,
            context=context,
            run_id=run_id,
        )
        context["support_stage_indexes_prepared"] = True

    should_compute_final_summary_counts = _should_compute_final_summary_counts()
    context["final_summary_counts"] = should_compute_final_summary_counts
    summary_counts = None
    if not should_compute_final_summary_counts:
        summary_counts = _fallback_summary_counts(context)
    if summary_counts is None:
        summary_counts = await _stage_summary_counts(db_schema, stage_table)
    staged_rows = summary_counts["staged_rows"]
    npi_rows = summary_counts["npi_rows"]
    inferred_rows = summary_counts["inferred_rows"]
    multi_source_rows = summary_counts["multi_source_rows"]

    context["run"] = context.get("run", 0) + 1
    context["staged_rows"] = staged_rows
    context["npi_rows"] = npi_rows
    context["inferred_rows"] = inferred_rows
    context["multi_source_rows"] = multi_source_rows
    context["support_counts"] = support_counts_by_kind
    if run_id:
        enqueue_live_progress(
            run_id=run_id,
            importer="entity-address-unified",
            status="running",
            phase="entity-address-unified staged",
            unit="rows",
            done=staged_rows,
            total=staged_rows,
            pct=95,
            message=f"staged {staged_rows} rows",
        )
    logger.info(
        "EntityAddressUnified materialization done: rows=%d npi_rows=%d inferred_rows=%d multi_source_rows=%d",
        staged_rows,
        npi_rows,
        inferred_rows,
        multi_source_rows,
    )


process_data = process_entity_address_unified_data
process_data.__name__ = "process_data"


async def startup(ctx):
    """Initialize one entity-address-unified import context."""
    await my_init_db(db)
    ctx["context"] = {}
    ctx["context"]["start"] = datetime.datetime.utcnow()
    ctx["context"]["run"] = 0
    ctx["context"]["test_mode"] = False
    ctx["context"]["stage_prepared"] = False
    ctx["context"]["stage_indexes_prepared"] = False
    ctx["context"]["support_stage_prepared"] = False
    ctx["context"]["support_stage_indexes_prepared"] = False
    await ensure_database(False)

    scratch_cleanup.initialize_startup_import_date(importlib.import_module(__name__), ctx)
    logger.info(
        "EntityAddressUnified startup ready: import_date=%s (stage will be prepared in active DB during process_data)",
        ctx["import_date"],
    )


shutdown = publish_entity_address_unified_generation
shutdown.__name__ = "shutdown"


async def run_entity_address_unified_command(
    test_mode: bool = False,
    limit_per_source: int | None = None,
    publish: bool | None = None,
    refresh_mode: str | None = None,
    serving_only_refresh: bool | None = None,
    reuse_stage: bool | None = None,
    reuse_raw_stage: bool | None = None,
    keep_raw_stage: bool | None = None,
    provider_directory_run_id: str | None = None,
    provider_directory_source_ids: list[str] | tuple[str, ...] | str | None = None,
    provider_directory_dataset_id: str | None = None,
    provider_directory_partial_scope: str | None = None,
    provider_directory_source_batch_size: int | None = None,
):
    """Run the entity-address-unified import lifecycle."""
    redis = await create_pool(
        build_redis_settings(),
        job_serializer=serialize_job,
        job_deserializer=deserialize_job,
    )
    task_payload_map = {"test_mode": bool(test_mode)}
    if limit_per_source is not None:
        task_payload_map["limit_per_source"] = max(int(limit_per_source), 0)
    if publish is not None:
        task_payload_map["publish"] = bool(publish)
    if refresh_mode:
        task_payload_map["refresh_mode"] = refresh_mode
    if serving_only_refresh is not None:
        task_payload_map["serving_only_refresh"] = bool(serving_only_refresh)
    if reuse_stage is not None:
        task_payload_map["reuse_stage"] = bool(reuse_stage)
    if reuse_raw_stage is not None:
        task_payload_map["reuse_raw_stage"] = bool(reuse_raw_stage)
    if keep_raw_stage is not None:
        task_payload_map["keep_raw_stage"] = bool(keep_raw_stage)
    if provider_directory_run_id:
        task_payload_map["provider_directory_run_id"] = provider_directory_run_id
    source_ids = _coerce_str_list(provider_directory_source_ids)
    if source_ids:
        task_payload_map["provider_directory_source_ids"] = source_ids
    if provider_directory_dataset_id:
        task_payload_map["provider_directory_dataset_id"] = provider_directory_dataset_id
    if provider_directory_partial_scope:
        task_payload_map["provider_directory_partial_scope"] = provider_directory_partial_scope
    if provider_directory_source_batch_size is not None:
        task_payload_map["provider_directory_source_batch_size"] = max(int(provider_directory_source_batch_size), 0)
    await redis.enqueue_job(
        "process_data",
        task_payload_map,
        _queue_name=ENTITY_ADDRESS_UNIFIED_QUEUE_NAME,
    )


main = run_entity_address_unified_command
main.__name__ = "main"

# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

from __future__ import annotations

import asyncio as asyncio
import datetime as datetime
import importlib
import logging
import os as os
import re as re
import time as time
from collections.abc import Awaitable, Callable, Iterable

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
from process import address_corroboration_deferred_apply as deferred_apply
from process import address_corroboration_phase as payer_corroboration_phase_mod
from process import addresses as address_sql_mod
from process import cms_npd_typed_address_source as cms_npd_source_mod
from process import entity_address_aggregation_batch as aggregate_batches_mod
from process import entity_address_archive_fill as archive_fill_mod
from process import entity_address_batch as address_batches
from process import entity_address_candidate_preparation as candidate_preparation_mod
from process import entity_address_cutover_blockers as cutover_blockers_mod
from process import entity_address_geo_rewrite as geo_rewrite_mod
from process import entity_address_partial_projection as partial_projection_mod
from process import entity_address_phone_consensus as phone_consensus_mod
from process import entity_address_post_stage_fast as post_stage_fast_mod
from process import entity_address_pre_cutover as pre_cutover_mod
from process import entity_address_preparation_admission as preparation_admission
from process import entity_address_prepared_doctors as prepared_doctors_mod
from process import entity_address_publish_validation as _publish_guard
from process import entity_address_result_generation as result_generation_mod
from process import entity_address_rows_native as row_preparation_mod
from process import entity_address_rows_preparation as prepared_rows_mod
from process import entity_address_scratch_cleanup as scratch_cleanup
from process import entity_address_source_sharding as source_sharding_mod
from process import provider_directory_named_edition as named_source_editions_mod
from process import provider_directory_profile as profile_artifact_mod
from process import provider_directory_serving_recovery as serving_recovery_mod
from process import provider_geo_search as provider_geo_search
from process.address_corroboration_rust_runner import (
    publish_context_source_stats as publish_context_source_stats,
)
from process.addresses import normalization as _addr_normalization
from process.addresses import pipeline as _addr_pipeline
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
from process.addresses.pipeline.rust_unified_pipeline import cleanup_rust_unified_on_abort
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
    validate_schema_name as _validate_schema_name_impl,
)
from process.entity_address_replacement import ReplacementComposeRequest as _ReplacementComposeRequest_impl
from process.entity_address_replacement import address_copy_columns as _entity_address_column_names_impl
from process.entity_address_replacement import (
    compose_replacement_stage_rows as _compose_provider_directory_replacement_stage_rows_impl,
)
from process.entity_address_replacement import (
    copy_stage_entity_rows_sql as _copy_stage_entity_rows_sql_impl,
)
from process.entity_address_replacement import (
    copy_unaffected_rows_by_location_sql as _copy_unaffected_rows_by_location_sql_impl,
)
from process.entity_address_replacement import (
    create_replacement_stage_sql as _create_provider_directory_replacement_stage_sql_impl,
)
from process.entity_address_replacement import read_live_generation_token as _read_live_generation_token_impl
from process.entity_address_replacement import (
    should_use_logged_replacement_stage as _should_use_logged_replacement_stage_impl,
)
from process.entity_address_search_index_sql import partial_scope_index_sql as partial_scope_index_sql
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
    validate_dataset_fence_scope as _validate_provider_directory_dataset_fence_scope_impl,
)
from process.redis_config import build_redis_settings
from process.registry.factory import lazy_module_proxy
from process.serialization import deserialize_job, serialize_job

logger = logging.getLogger(__name__)

geo_projection = lazy_module_proxy("api.ptg2_geo_projection")

# Re-exported module/helper seams preserved for runtime monkeypatching and sibling callers.
address_model = address_model_mod
address_sql = address_sql_mod
aggregate_batches = aggregate_batches_mod
archive_fill = archive_fill_mod
candidate_preparation = candidate_preparation_mod
cms_npd_source = cms_npd_source_mod
cutover_blockers = cutover_blockers_mod
geo_rewrite = geo_rewrite_mod
named_source_editions = named_source_editions_mod
partial_projection = partial_projection_mod
payer_corroboration_phase = payer_corroboration_phase_mod
phone_consensus = phone_consensus_mod
post_stage_fast = post_stage_fast_mod
pre_cutover = pre_cutover_mod
prepared_doctors = prepared_doctors_mod
prepared_rows = prepared_rows_mod
profile_artifact = profile_artifact_mod
publish_validation = _publish_guard
result_generation = result_generation_mod
row_preparation = row_preparation_mod
serving_recovery = serving_recovery_mod
source_sharding = source_sharding_mod
_ReplacementComposeRequest = _ReplacementComposeRequest_impl
_activate_named_geo_candidate = _activate_named_geo_candidate_impl
_apply_cutover_support_patches = _apply_cutover_support_patches_impl
_require_geo_candidate_stage = _require_geo_candidate_stage_impl
_activate_geo_assurance_candidate_sql = _activate_geo_assurance_candidate_sql_impl
_record_geo_assurance_candidate_sql = _record_geo_assurance_candidate_sql_impl
_compose_provider_directory_replacement_stage_rows = _compose_provider_directory_replacement_stage_rows_impl
_copy_stage_entity_rows_sql = _copy_stage_entity_rows_sql_impl
_copy_unaffected_rows_by_location_sql = _copy_unaffected_rows_by_location_sql_impl
_create_provider_directory_replacement_stage_sql = _create_provider_directory_replacement_stage_sql_impl
_emit_phase_progress = _emit_phase_progress_impl
_entity_address_column_names = _entity_address_column_names_impl
_read_live_generation_token = _read_live_generation_token_impl
_should_use_logged_replacement_stage = _should_use_logged_replacement_stage_impl
_validate_provider_directory_dataset_fence_scope = _validate_provider_directory_dataset_fence_scope_impl
_validate_schema_name = _validate_schema_name_impl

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

# Extracted pipeline scope, query builders, geo/coordinate/evidence/support phases (process/addresses/pipeline/).
_AliasIntegrityProgress = _addr_pipeline.AliasIntegrityProgress
_EVIDENCE_FROM_RAW_SQL = _addr_pipeline.EVIDENCE_FROM_RAW_SQL
_EVIDENCE_FROM_STAGE_SQL = _addr_pipeline.EVIDENCE_FROM_STAGE_SQL
_LOAD_MULTI_SOURCE_EVIDENCE_SQL = _addr_pipeline.LOAD_MULTI_SOURCE_EVIDENCE_SQL
_RAW_ALIAS_INTEGRITY_SQL = _addr_pipeline.RAW_ALIAS_INTEGRITY_SQL
_SupportStageProgress = _addr_pipeline.SupportStageProgress
_address_alias_generation = _addr_pipeline.address_alias_generation
_affected_group_source_select_sql = _addr_pipeline.affected_group_source_select_sql
_affected_live_location_table = _addr_pipeline.affected_live_location_table
_affected_npi_source_select_sql = _addr_pipeline.affected_npi_source_select_sql
_affected_stage_row_filter_sql = _addr_pipeline.affected_stage_row_filter_sql
_alias_col = _addr_pipeline.alias_col
_apply_entity_address_transaction_settings = _addr_pipeline.apply_entity_address_transaction_settings
_apply_geo_assurance_changes_sql = _addr_pipeline.apply_geo_assurance_changes_sql
_apply_geo_assurance_projection = _addr_pipeline.apply_geo_assurance_projection
_apply_multi_source_evidence_sql = _addr_pipeline.apply_multi_source_evidence_sql
_archive_coordinate_candidate_groups_sql = _addr_pipeline.archive_coordinate_candidate_groups_sql
_archive_coordinate_eligible_targets_sql = _addr_pipeline.archive_coordinate_eligible_targets_sql
_assert_current_provider_directory_dataset = _addr_pipeline.assert_current_provider_directory_dataset
_assert_provider_directory_overlay_alias_fence = _addr_pipeline.assert_overlay_alias_fence
_available_archive_enrichment_sql = _addr_pipeline.available_archive_enrichment_sql
_available_archive_fields_sql = _addr_pipeline.available_archive_fields_sql
_backfill_archive_coordinates_sql = _addr_pipeline.backfill_archive_coordinates_sql
_backfill_same_provider_address_fields_sql = _addr_pipeline.backfill_same_provider_address_fields_sql
_bounded_source_select_sql = _addr_pipeline.bounded_source_select_sql
_can_rewrite_locked_geo_stage = _addr_pipeline.can_rewrite_locked_geo_stage
_capture_provider_directory_overlay_alias_fence = _addr_pipeline.capture_overlay_alias_fence
_clear_invalid_coordinates_sql = _addr_pipeline.clear_invalid_coordinates_sql
_compact_geo_assurance_stage = _addr_pipeline.compact_geo_assurance_stage
_coordinate_invalid_sql = _addr_pipeline.coordinate_invalid_sql
_coordinate_missing_or_invalid_sql = _addr_pipeline.coordinate_missing_or_invalid_sql
_copy_unaffected_bridge_rows_sql = _addr_pipeline.copy_unaffected_bridge_rows_sql
_copy_unaffected_live_entity_rows_sql = _addr_pipeline.copy_unaffected_live_entity_rows_sql
_current_provider_directory_source_selects = _addr_pipeline.current_provider_directory_source_selects
_delete_affected_group_support_sql = _addr_pipeline.delete_affected_group_support_sql
_drop_stage_secondary_indexes = _addr_pipeline.drop_stage_secondary_indexes
_emit_geo_assurance_progress = _addr_pipeline.emit_geo_assurance_progress
_enrich_raw_stage_sql = _addr_pipeline.enrich_raw_stage_sql
_enriched_raw_cte_sql = _addr_pipeline.enriched_raw_cte_sql
_enriched_raw_keyed_cte_sql = _addr_pipeline.enriched_raw_keyed_cte_sql
_enriched_raw_update_sql = _addr_pipeline.enriched_raw_update_sql
_entity_address_column_list = _addr_pipeline.entity_address_column_list
_entity_address_evidence_group_match_sql = _addr_pipeline.evidence_group_match_sql
_entity_address_provider_directory_dataset_id = _addr_pipeline.provider_directory_dataset_id
_entity_address_provider_directory_partial_scope = _addr_pipeline.provider_directory_partial_scope
_entity_address_provider_directory_run_id = _addr_pipeline.provider_directory_run_id
_entity_address_provider_directory_source_ids = _addr_pipeline.provider_directory_source_ids
_entity_address_provider_npi_expr = _addr_pipeline.entity_address_provider_npi_expr
_entity_address_refresh_mode = _addr_pipeline.entity_address_refresh_mode
_entity_address_row_npi_expr = _addr_pipeline.entity_address_row_npi_expr
_evidence_from_raw_sql = _addr_pipeline.evidence_from_raw_sql
_evidence_from_stage_sql = _addr_pipeline.evidence_from_stage_sql
_evidence_group_hash_expr = _addr_pipeline.evidence_group_hash_expr
_evidence_group_hash_expr_for_alias = _addr_pipeline.evidence_group_hash_expr_for_alias
_evidence_group_key_exprs = _addr_pipeline.evidence_group_key_exprs
_facility_anchor_npi_candidate_sql = _addr_pipeline.facility_anchor_npi_candidate_sql
_facility_candidate_options = _addr_pipeline.facility_candidate_options
_facility_candidate_stage_statements = _addr_pipeline.facility_candidate_stage_statements
_first_raw_alias_integrity_violation = _addr_pipeline.first_raw_alias_integrity_violation
_guarded_support_stage_item = _addr_pipeline.guarded_support_stage_item
_has_provider_directory_compatibility_data = _addr_pipeline.has_provider_directory_compatibility_data
_index_affected_groups_sql = _addr_pipeline.index_affected_groups_sql
_index_affected_live_locations_sql = _addr_pipeline.index_affected_live_locations_sql
_index_multi_source_evidence_table_sql = _addr_pipeline.index_multi_source_evidence_table_sql
_index_partial_affected_groups_sql = _addr_pipeline.index_partial_affected_groups_sql
_inference_sql = _addr_pipeline.inference_sql
_inherit_archive_coordinates = _addr_pipeline.inherit_archive_coordinates
_inherit_archive_coordinates_sql = _addr_pipeline.inherit_archive_coordinates_sql
_inline_source_evidence_sql = _addr_pipeline.inline_source_evidence_sql
_insert_multi_source_evidence_shard_sql = _addr_pipeline.insert_multi_source_evidence_shard_sql
_insert_stage_support_into_live_sql = _addr_pipeline.insert_stage_support_into_live_sql
_invalid_geo_assurance_projection_sql = _addr_pipeline.invalid_geo_assurance_projection_sql
_is_provider_directory_source_select = _addr_pipeline.is_provider_directory_source_select
_latest_provider_directory_partial_scope = _addr_pipeline.latest_provider_directory_partial_scope
_latest_provider_directory_partial_scope_sql = _addr_pipeline.latest_provider_directory_partial_scope_sql
_load_multi_source_evidence_base_sql = _addr_pipeline.load_multi_source_evidence_base_sql
_materialize_geo_assurance = _addr_pipeline.materialize_geo_assurance
_materialize_geo_assurance_sql = _addr_pipeline.materialize_geo_assurance_sql
_medication_bridge_sql = _addr_pipeline.medication_bridge_sql
_missing_provider_directory_fence_relations = _addr_pipeline.missing_provider_directory_fence_relations
_model_column_names = _addr_pipeline.model_column_names
_multi_source_affected_filter = _addr_pipeline.multi_source_affected_filter
_network_bridge_sql = _addr_pipeline.network_bridge_sql
_partial_affected_group_table = _addr_pipeline.partial_affected_group_table
_partial_overlay_npi_context_sql = _addr_pipeline.partial_overlay_npi_context_sql
_partial_scope_index_preflight_sql = _addr_pipeline.partial_scope_index_preflight_sql
_partial_support_patch_sql = _addr_pipeline.partial_support_patch_sql
_plan_bridge_sql = _addr_pipeline.plan_bridge_sql
_populate_support_stage_tables = _addr_pipeline.populate_support_stage_tables
_prefilter_npi_source_select_sql = _addr_pipeline.prefilter_npi_source_select_sql
_preflight_provider_directory_partial_scope_index = _addr_pipeline.preflight_partial_scope_index
_prepare_affected_live_locations_sql = _addr_pipeline.prepare_affected_live_locations_sql
_prepare_multi_source_evidence_table_sql = _addr_pipeline.prepare_multi_source_evidence_table_sql
_prepare_partial_affected_groups_sql = _addr_pipeline.prepare_partial_affected_groups_sql
_procedure_bridge_sql = _addr_pipeline.procedure_bridge_sql
_project_geo_assurance_transaction = _addr_pipeline.project_geo_assurance_transaction
_provider_directory_current_dataset_fence_query = _addr_pipeline.provider_directory_dataset_fence_query
_provider_directory_current_group_select_sql = _addr_pipeline.current_group_select_sql
_provider_directory_current_overlay_ctes_sql = _addr_pipeline.provider_directory_current_overlay_ctes_sql
_provider_directory_live_source_filter_sql = _addr_pipeline.provider_directory_live_source_filter_sql
_provider_directory_overlay_alias_fence = _addr_pipeline.overlay_alias_fence
_provider_directory_partial_overlay_source_select = _addr_pipeline.partial_overlay_source_select
_provider_directory_partial_replacement_source_selects = _addr_pipeline.partial_replacement_source_selects
_provider_directory_partial_source_selects = _addr_pipeline.partial_source_selects
_provider_directory_plan_network_join_sql = _addr_pipeline.provider_directory_plan_network_join_sql
_provider_directory_reference_resource_id_sql = _addr_pipeline.provider_directory_reference_resource_id_sql
_provider_directory_referenced_plans_sql = _addr_pipeline.provider_directory_referenced_plans_sql
_provider_directory_resolved_networks_sql = _addr_pipeline.provider_directory_resolved_networks_sql
_provider_directory_scope_filter_sql = _addr_pipeline.provider_directory_scope_filter_sql
_raw_alias_integrity_checksum_ranges = _addr_pipeline.raw_alias_integrity_checksum_ranges
_raw_alias_integrity_violation_for_range = _addr_pipeline.raw_alias_integrity_violation_for_range
_record_geo_projection_context = _addr_pipeline.record_geo_projection_context
_report_raw_alias_integrity_progress = _addr_pipeline.report_raw_alias_integrity_progress
_report_support_stage_progress = _addr_pipeline.report_support_stage_progress
_run_payer_corroboration_phase = _addr_pipeline.run_payer_corroboration_phase
_run_support_stage_batch = _addr_pipeline.run_support_stage_batch
_run_support_stage_item = _addr_pipeline.run_support_stage_item
_same_provider_coordinate_aggregate = _addr_pipeline.same_provider_coordinate_aggregate
_same_provider_field_aggregate = _addr_pipeline.same_provider_field_aggregate
_same_provider_grouped_fields_sql = _addr_pipeline.same_provider_grouped_fields_sql
_same_provider_set_clause_sql = _addr_pipeline.same_provider_set_clause_sql
_same_provider_source_rows_sql = _addr_pipeline.same_provider_source_rows_sql
_same_provider_update_needed_sql = _addr_pipeline.same_provider_update_needed_sql
_should_build_facility_candidates = _addr_pipeline.should_build_facility_candidates
_source_selects = _addr_pipeline.source_selects
_support_bridge_specs = _addr_pipeline.support_bridge_specs
_support_bridge_stage_statements = _addr_pipeline.support_bridge_stage_statements
_support_patch_models = _addr_pipeline.support_patch_models
_support_stage_evidence_sql = _addr_pipeline.support_stage_evidence_sql
_support_stage_progress_label = _addr_pipeline.support_stage_progress_label
_support_stage_sql = _addr_pipeline.support_stage_sql
_support_stage_statements = _addr_pipeline.support_stage_statements
_truncate_support_stage_sql = _addr_pipeline.truncate_support_stage_sql
_unavailable_archive_fields_sql = _addr_pipeline.unavailable_archive_fields_sql
_uses_provider_directory_overlay = _addr_pipeline.uses_provider_directory_overlay
_validate_provider_directory_fence = _addr_pipeline.validate_provider_directory_fence
_validate_raw_alias_integrity = _addr_pipeline.validate_raw_alias_integrity


def _direct_materialize_clear_version_sql(db_schema: str, stage_table: str) -> str:
    # Direct materialization copies stored source keys without V9 canonical verification; never stamp +canon-v9+.
    return f"UPDATE {db_schema}.{stage_table} SET base_address_version = NULL::varchar;"


async def _validate_geo_assurance_projection(
    db_schema: str,
    stage_table: str,
) -> int:
    """Keep facade module/name identity for single-scan PostgreSQL geo validation."""
    return await _addr_pipeline.validate_geo_assurance_projection(db_schema, stage_table)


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


@address_batches.scope
@scratch_cleanup.build_scope
async def process_entity_address_unified_data(ctx, task=None):
    """Materialize and optionally publish the unified entity-address dataset."""
    task = task or {}
    ctx.setdefault("context", {})
    context = ctx["context"]
    if (resumed := await serving_recovery.resume_address(db, ctx, task)) is not None:
        return resumed
    state = await _addr_pipeline.initialize_pipeline_run(ctx, task)
    try:
        await _addr_pipeline.prepare_pipeline_sources(state)
        await _addr_pipeline.run_materialization_phase(state)
        await _addr_pipeline.run_post_materialize_phase(state)
        replacement_plan = await _addr_pipeline.compose_replacement_stage(state)
        if replacement_plan is not None:
            await preparation_admission.replace_compacted_stage(
                state.db_schema,
                state.stage_table,
                replacement_plan.replacement_stage_table,
                context,
            )
            context["stage_indexes_prepared"] = False
            context["partial_provider_directory_replacement_stage_indexes_invalidated"] = True
            await _addr_pipeline.finalize_replacement_stage(state, replacement_plan)
        await _addr_pipeline.finalize_pipeline_run(state)
    except BaseException:
        await cleanup_rust_unified_on_abort(context)
        await deferred_apply.cleanup_deferred_score_table(db, state.db_schema, context)
        raise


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

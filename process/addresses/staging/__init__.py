# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Staging table DDL, index builders, compaction, sharding, and materialization SQL."""

from process.addresses.staging.compaction import (
    compact_hot_row_record_ids as compact_hot_row_record_ids,
)
from process.addresses.staging.compaction import (
    compact_record_ids_metadata_reset as compact_record_ids_metadata_reset,
)
from process.addresses.staging.compaction import (
    compacted_source_record_ids_expr as compacted_source_record_ids_expr,
)
from process.addresses.staging.compaction import (
    replace_record_ids_metadata_column as replace_record_ids_metadata_column,
)
from process.addresses.staging.compaction import (
    rewrite_compacted_record_ids_stage as rewrite_compacted_record_ids_stage,
)
from process.addresses.staging.materialize_sql import (
    direct_aggregated_cte_sql as direct_aggregated_cte_sql,
)
from process.addresses.staging.materialize_sql import (
    direct_checksum_sql as direct_checksum_sql,
)
from process.addresses.staging.materialize_sql import (
    direct_header_sql as direct_header_sql,
)
from process.addresses.staging.materialize_sql import (
    direct_location_key_sql as direct_location_key_sql,
)
from process.addresses.staging.materialize_sql import (
    direct_normalized_cte_sql as direct_normalized_cte_sql,
)
from process.addresses.staging.materialize_sql import (
    direct_sanitized_cte_sql as direct_sanitized_cte_sql,
)
from process.addresses.staging.materialize_sql import (
    direct_select_sql as direct_select_sql,
)
from process.addresses.staging.materialize_sql import (
    materialize_from_raw_sql as materialize_from_raw_sql,
)
from process.addresses.staging.materialize_sql import (
    materialize_sql as materialize_sql,
)
from process.addresses.staging.materialize_sql import (
    raw_aggregate_address_sql as raw_aggregate_address_sql,
)
from process.addresses.staging.materialize_sql import (
    raw_aggregate_identity_sql as raw_aggregate_identity_sql,
)
from process.addresses.staging.materialize_sql import (
    raw_array_aggregation_sql as raw_array_aggregation_sql,
)
from process.addresses.staging.materialize_sql import (
    raw_inline_array_agg_sql as raw_inline_array_agg_sql,
)
from process.addresses.staging.materialize_sql import (
    raw_insert_header_sql as raw_insert_header_sql,
)
from process.addresses.staging.materialize_sql import (
    raw_insert_tail_sql as raw_insert_tail_sql,
)
from process.addresses.staging.materialize_sql import (
    raw_select_address_sql as raw_select_address_sql,
)
from process.addresses.staging.materialize_sql import (
    raw_select_assurance_sql as raw_select_assurance_sql,
)
from process.addresses.staging.materialize_sql import (
    raw_shard_filter_sql as raw_shard_filter_sql,
)
from process.addresses.staging.materialize_sql import (
    raw_split_array_cte_sql as raw_split_array_cte_sql,
)
from process.addresses.staging.materialize_sql import (
    raw_split_array_filter_sql as raw_split_array_filter_sql,
)
from process.addresses.staging.materialize_sql import (
    raw_split_array_join_sql as raw_split_array_join_sql,
)
from process.addresses.staging.materialize_sql import (
    raw_split_array_selects_sql as raw_split_array_selects_sql,
)
from process.addresses.staging.post_publish_indexes import (
    analyze_post_publish_table as analyze_post_publish_table,
)
from process.addresses.staging.post_publish_indexes import (
    build_post_publish_index as build_post_publish_index,
)
from process.addresses.staging.post_publish_indexes import (
    create_post_publish_indexes as create_post_publish_indexes,
)
from process.addresses.staging.post_publish_indexes import (
    drop_invalid_post_publish_index as drop_invalid_post_publish_index,
)
from process.addresses.staging.post_publish_indexes import (
    ensure_post_publish_extensions as ensure_post_publish_extensions,
)
from process.addresses.staging.post_publish_indexes import (
    guarded_post_publish_index as guarded_post_publish_index,
)
from process.addresses.staging.post_publish_indexes import (
    is_post_publish_index_invalid as is_post_publish_index_invalid,
)
from process.addresses.staging.post_publish_indexes import (
    post_publish_index_plan as post_publish_index_plan,
)
from process.addresses.staging.post_publish_indexes import (
    record_post_publish_index_result as record_post_publish_index_result,
)
from process.addresses.staging.post_publish_indexes import (
    run_post_publish_ddl as run_post_publish_ddl,
)
from process.addresses.staging.post_publish_indexes import (
    run_post_publish_indexes as run_post_publish_indexes,
)
from process.addresses.staging.profiles import (
    compact_stage_table_name as compact_stage_table_name,
)
from process.addresses.staging.profiles import (
    disable_autovacuum_sql as disable_autovacuum_sql,
)
from process.addresses.staging.profiles import (
    entity_address_unified_columns as entity_address_unified_columns,
)
from process.addresses.staging.profiles import (
    evidence_stage_table_name as evidence_stage_table_name,
)
from process.addresses.staging.profiles import (
    is_main_index_enabled as is_main_index_enabled,
)
from process.addresses.staging.profiles import (
    is_stage_index_enabled as is_stage_index_enabled,
)
from process.addresses.staging.profiles import (
    is_support_code_location_index as is_support_code_location_index,
)
from process.addresses.staging.profiles import (
    post_publish_index_profile as post_publish_index_profile,
)
from process.addresses.staging.profiles import (
    raw_aggregate_group_index_sql as raw_aggregate_group_index_sql,
)
from process.addresses.staging.profiles import (
    raw_group_index_profile as raw_group_index_profile,
)
from process.addresses.staging.profiles import (
    raw_stage_table_name as raw_stage_table_name,
)
from process.addresses.staging.profiles import (
    replacement_stage_table_name as replacement_stage_table_name,
)
from process.addresses.staging.profiles import (
    set_logged_table_sql as set_logged_table_sql,
)
from process.addresses.staging.profiles import (
    set_unlogged_table_sql as set_unlogged_table_sql,
)
from process.addresses.staging.profiles import (
    should_aggregate_source_record_ids as should_aggregate_source_record_ids,
)
from process.addresses.staging.profiles import (
    should_build_post_publish_concurrently as should_build_post_publish_concurrently,
)
from process.addresses.staging.profiles import (
    should_compute_final_summary_counts as should_compute_final_summary_counts,
)
from process.addresses.staging.profiles import (
    should_defer_publish_validation as should_defer_publish_validation,
)
from process.addresses.staging.profiles import (
    should_keep_raw_stage as should_keep_raw_stage,
)
from process.addresses.staging.profiles import (
    should_require_inline_evidence as should_require_inline_evidence,
)
from process.addresses.staging.profiles import (
    source_record_ids_select_sql as source_record_ids_select_sql,
)
from process.addresses.staging.profiles import (
    stage_index_name as stage_index_name,
)
from process.addresses.staging.profiles import (
    stage_index_profile as stage_index_profile,
)
from process.addresses.staging.profiles import (
    support_stage_classes as support_stage_classes,
)
from process.addresses.staging.raw_sql import (
    _RAW_STAGE_COLUMNS_SQL as _RAW_STAGE_COLUMNS_SQL,
)
from process.addresses.staging.raw_sql import (
    insert_raw_base_rows_sql as insert_raw_base_rows_sql,
)
from process.addresses.staging.raw_sql import (
    insert_raw_from_source_sql as insert_raw_from_source_sql,
)
from process.addresses.staging.raw_sql import (
    insert_raw_header_sql as insert_raw_header_sql,
)
from process.addresses.staging.raw_sql import (
    insert_raw_normalized_sql as insert_raw_normalized_sql,
)
from process.addresses.staging.raw_sql import (
    insert_raw_sanitized_sql as insert_raw_sanitized_sql,
)
from process.addresses.staging.raw_sql import (
    insert_raw_select_sql as insert_raw_select_sql,
)
from process.addresses.staging.raw_sql import (
    prepare_raw_stage_sql as prepare_raw_stage_sql,
)
from process.addresses.staging.sharding import (
    expand_source_shards as expand_source_shards,
)
from process.addresses.staging.sharding import (
    integer_ranges as integer_ranges,
)
from process.addresses.staging.sharding import (
    npi_table_ranges as npi_table_ranges,
)
from process.addresses.staging.sharding import (
    shard_source_selects as shard_source_selects,
)
from process.addresses.staging.sharding import (
    source_shard_specs as source_shard_specs,
)
from process.addresses.staging.stage_indexes import (
    _ENSURE_STAGE_PRIMARY_KEY_SQL as _ENSURE_STAGE_PRIMARY_KEY_SQL,
)
from process.addresses.staging.stage_indexes import (
    _StageIndexProgress as _StageIndexProgress,
)
from process.addresses.staging.stage_indexes import (
    build_guarded_stage_index as build_guarded_stage_index,
)
from process.addresses.staging.stage_indexes import (
    build_stage_index as build_stage_index,
)
from process.addresses.staging.stage_indexes import (
    create_stage_indexes as create_stage_indexes,
)
from process.addresses.staging.stage_indexes import (
    drop_stage_primary_key_sql as drop_stage_primary_key_sql,
)
from process.addresses.staging.stage_indexes import (
    ensure_stage_primary_key as ensure_stage_primary_key,
)
from process.addresses.staging.stage_indexes import (
    ensure_stage_primary_key_sql as ensure_stage_primary_key_sql,
)
from process.addresses.staging.stage_indexes import (
    is_postgis_unavailable_error as is_postgis_unavailable_error,
)
from process.addresses.staging.stage_indexes import (
    prepare_inference_stage_indexes as prepare_inference_stage_indexes,
)
from process.addresses.staging.stage_indexes import (
    report_stage_index_progress as report_stage_index_progress,
)
from process.addresses.staging.stage_indexes import (
    require_geo_taxonomy_index as require_geo_taxonomy_index,
)
from process.addresses.staging.stage_indexes import (
    required_geo_taxonomy_index_sql as required_geo_taxonomy_index_sql,
)
from process.addresses.staging.stage_indexes import (
    run_stage_index_statements as run_stage_index_statements,
)
from process.addresses.staging.stage_indexes import (
    stage_index_statements as stage_index_statements,
)
from process.addresses.staging.support_indexes import (
    _SupportIndexProgress as _SupportIndexProgress,
)
from process.addresses.staging.support_indexes import (
    create_support_stage_indexes as create_support_stage_indexes,
)
from process.addresses.staging.support_indexes import (
    index_support_stage as index_support_stage,
)
from process.addresses.staging.support_indexes import (
    prepare_support_stage_tables as prepare_support_stage_tables,
)
from process.addresses.staging.support_indexes import (
    report_support_index_progress as report_support_index_progress,
)
from process.addresses.staging.support_indexes import (
    run_concurrent_support_indexes as run_concurrent_support_indexes,
)

__all__ = (
    "_ENSURE_STAGE_PRIMARY_KEY_SQL",
    "_RAW_STAGE_COLUMNS_SQL",
    "_StageIndexProgress",
    "_SupportIndexProgress",
    "analyze_post_publish_table",
    "build_guarded_stage_index",
    "build_post_publish_index",
    "build_stage_index",
    "compact_hot_row_record_ids",
    "compact_record_ids_metadata_reset",
    "compact_stage_table_name",
    "compacted_source_record_ids_expr",
    "create_post_publish_indexes",
    "create_stage_indexes",
    "create_support_stage_indexes",
    "direct_aggregated_cte_sql",
    "direct_checksum_sql",
    "direct_header_sql",
    "direct_location_key_sql",
    "direct_normalized_cte_sql",
    "direct_sanitized_cte_sql",
    "direct_select_sql",
    "disable_autovacuum_sql",
    "drop_invalid_post_publish_index",
    "drop_stage_primary_key_sql",
    "ensure_post_publish_extensions",
    "ensure_stage_primary_key",
    "ensure_stage_primary_key_sql",
    "entity_address_unified_columns",
    "evidence_stage_table_name",
    "expand_source_shards",
    "guarded_post_publish_index",
    "index_support_stage",
    "insert_raw_base_rows_sql",
    "insert_raw_from_source_sql",
    "insert_raw_header_sql",
    "insert_raw_normalized_sql",
    "insert_raw_sanitized_sql",
    "insert_raw_select_sql",
    "integer_ranges",
    "is_main_index_enabled",
    "is_post_publish_index_invalid",
    "is_postgis_unavailable_error",
    "is_stage_index_enabled",
    "is_support_code_location_index",
    "materialize_from_raw_sql",
    "materialize_sql",
    "npi_table_ranges",
    "post_publish_index_plan",
    "post_publish_index_profile",
    "prepare_inference_stage_indexes",
    "prepare_raw_stage_sql",
    "prepare_support_stage_tables",
    "raw_aggregate_address_sql",
    "raw_aggregate_group_index_sql",
    "raw_aggregate_identity_sql",
    "raw_array_aggregation_sql",
    "raw_group_index_profile",
    "raw_inline_array_agg_sql",
    "raw_insert_header_sql",
    "raw_insert_tail_sql",
    "raw_select_address_sql",
    "raw_select_assurance_sql",
    "raw_shard_filter_sql",
    "raw_split_array_cte_sql",
    "raw_split_array_filter_sql",
    "raw_split_array_join_sql",
    "raw_split_array_selects_sql",
    "raw_stage_table_name",
    "record_post_publish_index_result",
    "replace_record_ids_metadata_column",
    "replacement_stage_table_name",
    "report_stage_index_progress",
    "report_support_index_progress",
    "require_geo_taxonomy_index",
    "required_geo_taxonomy_index_sql",
    "rewrite_compacted_record_ids_stage",
    "run_concurrent_support_indexes",
    "run_post_publish_ddl",
    "run_post_publish_indexes",
    "run_stage_index_statements",
    "set_logged_table_sql",
    "set_unlogged_table_sql",
    "shard_source_selects",
    "should_aggregate_source_record_ids",
    "should_build_post_publish_concurrently",
    "should_compute_final_summary_counts",
    "should_defer_publish_validation",
    "should_keep_raw_stage",
    "should_require_inline_evidence",
    "source_record_ids_select_sql",
    "source_shard_specs",
    "stage_index_name",
    "stage_index_profile",
    "stage_index_statements",
    "support_stage_classes",
)

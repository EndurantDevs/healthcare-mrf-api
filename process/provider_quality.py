# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Facade and ARQ worker entrypoints for the provider-quality import pipeline."""

from __future__ import annotations

import asyncio as asyncio
import csv
import datetime as datetime
import json as json
import logging
import re as re
import secrets
import shutil as shutil
import sys
import time as time
from typing import Any

from arq import Retry as Retry
from arq import create_pool

from db.connection import db as db
from db.models import Base as Base
from db.models import DoctorClinicianAddress as DoctorClinicianAddress
from db.models import EntityAddressUnified as EntityAddressUnified
from db.models import GeoZipLookup as GeoZipLookup
from db.models import NPIAddress as NPIAddress
from db.models import NPIData as NPIData
from db.models import NPIDataTaxonomy as NPIDataTaxonomy
from db.models import NUCCTaxonomy as NUCCTaxonomy
from db.models import PricingCmsPublicMeasure as PricingCmsPublicMeasure
from db.models import PricingProvider as PricingProvider
from db.models import PricingProviderEpisodeProfile as PricingProviderEpisodeProfile
from db.models import PricingProviderFacilityAffiliation as PricingProviderFacilityAffiliation
from db.models import PricingProviderPrescription as PricingProviderPrescription
from db.models import PricingProviderQualityDomain as PricingProviderQualityDomain
from db.models import PricingProviderQualityMeasure as PricingProviderQualityMeasure
from db.models import PricingProviderQualityScore as PricingProviderQualityScore
from db.models import PricingQppProvider as PricingQppProvider
from db.models import PricingQualityRun as PricingQualityRun
from db.models import PricingSviZcta as PricingSviZcta
from db.models import ProviderEnrichmentSummary as ProviderEnrichmentSummary
from process.control_lifecycle import control_run_failure_guard as control_run_failure_guard
from process.control_lifecycle import mark_control_run as mark_control_run
from process.ext.utils import download_it_and_save as download_it_and_save
from process.ext.utils import ensure_database as ensure_database
from process.ext.utils import get_http_client as get_http_client
from process.ext.utils import get_import_schema as get_import_schema
from process.ext.utils import make_class as make_class
from process.live_progress import enqueue_live_progress as enqueue_live_progress
from process.provider_quality_parts.cohort_context import (
    _build_cohort_materialization_context as _build_cohort_materialization_context_impl,
)
from process.provider_quality_parts.cohort_sql import _cohort_sql_deduplicate_qpp as _cohort_sql_deduplicate_qpp
from process.provider_quality_parts.cohort_sql import (
    _cohort_sql_phase_1_build_features as _cohort_sql_phase_1_build_features,
)
from process.provider_quality_parts.cohort_sql import _cohort_sql_phase_2_lsh_shard as _cohort_sql_phase_2_lsh_shard
from process.provider_quality_parts.cohort_sql import (
    _cohort_sql_phase_3_procedure_bucket as _cohort_sql_phase_3_procedure_bucket,
)
from process.provider_quality_parts.cohort_sql import (
    _cohort_sql_phase_4_peer_targets as _cohort_sql_phase_4_peer_targets,
)
from process.provider_quality_parts.cohort_sql import (
    _cohort_sql_phase_5_measure_shard as _cohort_sql_phase_5_measure_shard,
)
from process.provider_quality_parts.cohort_sql import (
    _cohort_sql_phase_6_domain_shard as _cohort_sql_phase_6_domain_shard,
)
from process.provider_quality_parts.cohort_sql import _cohort_sql_phase_7_score_shard as _cohort_sql_phase_7_score_shard
from process.provider_quality_parts.cohort_sql import _cohort_sql_shard_delete as _cohort_sql_shard_delete
from process.provider_quality_parts.cohort_sql import _precompute_peer_estimates_sql as _precompute_peer_estimates_sql
from process.provider_quality_parts.cohort_sql_v50 import (
    provider_quality_v50_signals_table as provider_quality_v50_signals_table,
)
from process.provider_quality_parts.cohort_sql_v50 import v50_build_admin_signals_sql as v50_build_admin_signals_sql
from process.provider_quality_parts.cohort_sql_v50 import (
    v50_materialize_episode_profiles_sql as v50_materialize_episode_profiles_sql,
)
from process.provider_quality_parts.cohort_sql_v50 import (
    v50_materialize_facility_affiliations_sql as v50_materialize_facility_affiliations_sql,
)
from process.provider_quality_parts.cohort_sql_v50 import v50_prepare_shared_temp_sql as v50_prepare_shared_temp_sql
from process.provider_quality_parts.config import COHORT_MODEL_CLASS_NAMES as COHORT_MODEL_CLASS_NAMES
from process.provider_quality_parts.config import DATASET_BY_KEY as DATASET_BY_KEY
from process.provider_quality_parts.config import DATASETS as DATASETS
from process.provider_quality_parts.config import DEFAULT_SVI_CSV_URL as DEFAULT_SVI_CSV_URL
from process.provider_quality_parts.config import DOWNLOAD_RETRIES as DOWNLOAD_RETRIES
from process.provider_quality_parts.config import IMPORT_BATCH_SIZE as IMPORT_BATCH_SIZE
from process.provider_quality_parts.config import MAT_PHASE_1_BUILD_FEATURES as MAT_PHASE_1_BUILD_FEATURES
from process.provider_quality_parts.config import MAT_PHASE_2_BUILD_LSH_SHARDED as MAT_PHASE_2_BUILD_LSH_SHARDED
from process.provider_quality_parts.config import (
    MAT_PHASE_3_UPDATE_PROCEDURE_BUCKET as MAT_PHASE_3_UPDATE_PROCEDURE_BUCKET,
)
from process.provider_quality_parts.config import MAT_PHASE_4_BUILD_PEER_TARGETS as MAT_PHASE_4_BUILD_PEER_TARGETS
from process.provider_quality_parts.config import MAT_PHASE_5_BUILD_MEASURE_SHARDED as MAT_PHASE_5_BUILD_MEASURE_SHARDED
from process.provider_quality_parts.config import MAT_PHASE_6_BUILD_DOMAIN_SHARDED as MAT_PHASE_6_BUILD_DOMAIN_SHARDED
from process.provider_quality_parts.config import MAT_PHASE_7_BUILD_SCORE_SHARDED as MAT_PHASE_7_BUILD_SCORE_SHARDED
from process.provider_quality_parts.config import MAT_PHASE_DONE as MAT_PHASE_DONE
from process.provider_quality_parts.config import MAT_PHASE_SEQUENCE as MAT_PHASE_SEQUENCE
from process.provider_quality_parts.config import MAX_NPI as MAX_NPI
from process.provider_quality_parts.config import (
    PROVIDER_QUALITY_ALLOW_DEGRADED_TEST_ONLY as PROVIDER_QUALITY_ALLOW_DEGRADED_TEST_ONLY,
)
from process.provider_quality_parts.config import PROVIDER_QUALITY_BENCHMARK_MODE as PROVIDER_QUALITY_BENCHMARK_MODE
from process.provider_quality_parts.config import PROVIDER_QUALITY_BENCHMARK_ORDER as PROVIDER_QUALITY_BENCHMARK_ORDER
from process.provider_quality_parts.config import (
    PROVIDER_QUALITY_CHUNK_TARGET_BYTES as PROVIDER_QUALITY_CHUNK_TARGET_BYTES,
)
from process.provider_quality_parts.config import PROVIDER_QUALITY_COHORT_ENABLED as PROVIDER_QUALITY_COHORT_ENABLED
from process.provider_quality_parts.config import PROVIDER_QUALITY_DEFAULT_SVI as PROVIDER_QUALITY_DEFAULT_SVI
from process.provider_quality_parts.config import (
    PROVIDER_QUALITY_DEFER_STAGE_INDEXES as PROVIDER_QUALITY_DEFER_STAGE_INDEXES,
)
from process.provider_quality_parts.config import PROVIDER_QUALITY_DOMAIN_SHARDS as PROVIDER_QUALITY_DOMAIN_SHARDS
from process.provider_quality_parts.config import (
    PROVIDER_QUALITY_DOWNLOAD_CONCURRENCY as PROVIDER_QUALITY_DOWNLOAD_CONCURRENCY,
)
from process.provider_quality_parts.config import (
    PROVIDER_QUALITY_FAIL_ON_SOURCE_ERROR as PROVIDER_QUALITY_FAIL_ON_SOURCE_ERROR,
)
from process.provider_quality_parts.config import (
    PROVIDER_QUALITY_FINALIZE_MAX_TRIES as PROVIDER_QUALITY_FINALIZE_MAX_TRIES,
)
from process.provider_quality_parts.config import (
    PROVIDER_QUALITY_FINISH_QUEUE_NAME as PROVIDER_QUALITY_FINISH_QUEUE_NAME,
)
from process.provider_quality_parts.config import (
    PROVIDER_QUALITY_FINISH_RETRY_SECONDS as PROVIDER_QUALITY_FINISH_RETRY_SECONDS,
)
from process.provider_quality_parts.config import PROVIDER_QUALITY_KEEP_WORKDIR as PROVIDER_QUALITY_KEEP_WORKDIR
from process.provider_quality_parts.config import PROVIDER_QUALITY_LSH_SHARDS as PROVIDER_QUALITY_LSH_SHARDS
from process.provider_quality_parts.config import (
    PROVIDER_QUALITY_MATERIALIZE_SHARD_MAX_TRIES as PROVIDER_QUALITY_MATERIALIZE_SHARD_MAX_TRIES,
)
from process.provider_quality_parts.config import (
    PROVIDER_QUALITY_MATERIALIZE_SHARD_QUEUE_NAME as PROVIDER_QUALITY_MATERIALIZE_SHARD_QUEUE_NAME,
)
from process.provider_quality_parts.config import (
    PROVIDER_QUALITY_MATERIALIZE_SHARDED_ENABLED as PROVIDER_QUALITY_MATERIALIZE_SHARDED_ENABLED,
)
from process.provider_quality_parts.config import PROVIDER_QUALITY_MAX_YEAR as PROVIDER_QUALITY_MAX_YEAR
from process.provider_quality_parts.config import PROVIDER_QUALITY_MEASURE_SHARDS as PROVIDER_QUALITY_MEASURE_SHARDS
from process.provider_quality_parts.config import PROVIDER_QUALITY_MIN_STATE_PEER_N as PROVIDER_QUALITY_MIN_STATE_PEER_N
from process.provider_quality_parts.config import PROVIDER_QUALITY_MIN_YEAR as PROVIDER_QUALITY_MIN_YEAR
from process.provider_quality_parts.config import PROVIDER_QUALITY_MINHASH_BANDS as PROVIDER_QUALITY_MINHASH_BANDS
from process.provider_quality_parts.config import PROVIDER_QUALITY_MINHASH_NUM_PERM as PROVIDER_QUALITY_MINHASH_NUM_PERM
from process.provider_quality_parts.config import (
    PROVIDER_QUALITY_MINHASH_ROWS_PER_BAND as PROVIDER_QUALITY_MINHASH_ROWS_PER_BAND,
)
from process.provider_quality_parts.config import PROVIDER_QUALITY_MODEL_VERSION as PROVIDER_QUALITY_MODEL_VERSION
from process.provider_quality_parts.config import (
    PROVIDER_QUALITY_NATIONAL_MIN_PEER_N as PROVIDER_QUALITY_NATIONAL_MIN_PEER_N,
)
from process.provider_quality_parts.config import (
    PROVIDER_QUALITY_PRESERVE_PRIOR_YEARS as PROVIDER_QUALITY_PRESERVE_PRIOR_YEARS,
)
from process.provider_quality_parts.config import (
    PROVIDER_QUALITY_PROCEDURE_MATCH_BANDS as PROVIDER_QUALITY_PROCEDURE_MATCH_BANDS,
)
from process.provider_quality_parts.config import (
    PROVIDER_QUALITY_PROCEDURE_MATCH_THRESHOLD as PROVIDER_QUALITY_PROCEDURE_MATCH_THRESHOLD,
)
from process.provider_quality_parts.config import PROVIDER_QUALITY_QUEUE_NAME as PROVIDER_QUALITY_QUEUE_NAME
from process.provider_quality_parts.config import (
    PROVIDER_QUALITY_REDIS_TTL_SECONDS as PROVIDER_QUALITY_REDIS_TTL_SECONDS,
)
from process.provider_quality_parts.config import PROVIDER_QUALITY_SCORE_SHARDS as PROVIDER_QUALITY_SCORE_SHARDS
from process.provider_quality_parts.config import (
    PROVIDER_QUALITY_SHARD_PARALLELISM as PROVIDER_QUALITY_SHARD_PARALLELISM,
)
from process.provider_quality_parts.config import PROVIDER_QUALITY_SHRINKAGE_ALPHA as PROVIDER_QUALITY_SHRINKAGE_ALPHA
from process.provider_quality_parts.config import PROVIDER_QUALITY_TEST_QPP_ROWS as PROVIDER_QUALITY_TEST_QPP_ROWS
from process.provider_quality_parts.config import PROVIDER_QUALITY_TEST_SVI_ROWS as PROVIDER_QUALITY_TEST_SVI_ROWS
from process.provider_quality_parts.config import PROVIDER_QUALITY_WORKDIR as PROVIDER_QUALITY_WORKDIR
from process.provider_quality_parts.config import PROVIDER_QUALITY_YEAR_WINDOW as PROVIDER_QUALITY_YEAR_WINDOW
from process.provider_quality_parts.config import (
    PROVIDER_QUALITY_ZIP_MAX_RADIUS_MILES as PROVIDER_QUALITY_ZIP_MAX_RADIUS_MILES,
)
from process.provider_quality_parts.config import PROVIDER_QUALITY_ZIP_MAX_RING as PROVIDER_QUALITY_ZIP_MAX_RING
from process.provider_quality_parts.config import PROVIDER_QUALITY_ZIP_MIN_PEER_N as PROVIDER_QUALITY_ZIP_MIN_PEER_N
from process.provider_quality_parts.config import (
    PROVIDER_QUALITY_ZIP_RADIUS_STEP_MILES as PROVIDER_QUALITY_ZIP_RADIUS_STEP_MILES,
)
from process.provider_quality_parts.config import QPP_CSV_URL_TEMPLATE as QPP_CSV_URL_TEMPLATE
from process.provider_quality_parts.config import QPP_CSV_URLS_JSON as QPP_CSV_URLS_JSON
from process.provider_quality_parts.config import QPP_DATASET_ID as QPP_DATASET_ID
from process.provider_quality_parts.config import QPP_METASTORE_DATASET_URL as QPP_METASTORE_DATASET_URL
from process.provider_quality_parts.config import ROW_PROGRESS_INTERVAL_SECONDS as ROW_PROGRESS_INTERVAL_SECONDS
from process.provider_quality_parts.config import SVI_CSV_URL_TEMPLATE as SVI_CSV_URL_TEMPLATE
from process.provider_quality_parts.config import SVI_RELEASE_YEAR as SVI_RELEASE_YEAR
from process.provider_quality_parts.config import TEST_MAX_DOWNLOAD_BYTES as TEST_MAX_DOWNLOAD_BYTES
from process.provider_quality_parts.config import (
    _benchmark_modes_for_materialization as _benchmark_modes_for_materialization,
)
from process.provider_quality_parts.config import _is_environment_enabled as _is_environment_enabled
from process.provider_quality_parts.execution_helpers import _count_shard_rows as _count_shard_rows
from process.provider_quality_parts.execution_helpers import _execute_shard_sql as _execute_shard_sql
from process.provider_quality_parts.execution_helpers import _is_deadlock_error as _is_deadlock_error
from process.provider_quality_parts.execution_helpers import _is_row_allowed_for_test as _is_row_allowed_for_test
from process.provider_quality_parts.execution_helpers import _print_row_progress as _print_row_progress
from process.provider_quality_parts.execution_helpers import _push_objects_with_retry as _push_objects_with_retry
from process.provider_quality_parts.execution_helpers import _step_end as _step_end
from process.provider_quality_parts.execution_helpers import _step_start as _step_start
from process.provider_quality_parts.lifecycle import _archived_identifier as _archived_identifier
from process.provider_quality_parts.lifecycle import _format_duration_compact as _format_duration_compact
from process.provider_quality_parts.lifecycle import _manifest_path as _manifest_path
from process.provider_quality_parts.lifecycle import _materialize_shard_job_id as _materialize_shard_job_id
from process.provider_quality_parts.lifecycle import _normalize_import_id as _normalize_import_id
from process.provider_quality_parts.lifecycle import _normalize_run_id as _normalize_run_id
from process.provider_quality_parts.lifecycle import _npi_shard_predicate as _npi_shard_predicate
from process.provider_quality_parts.lifecycle import _read_manifest as _read_manifest
from process.provider_quality_parts.lifecycle import _run_dir as _run_dir
from process.provider_quality_parts.lifecycle import _write_manifest as _write_manifest
from process.provider_quality_parts.materialization.csv_loaders import _QPP_NPI_FIELDS as _QPP_NPI_FIELDS
from process.provider_quality_parts.materialization.csv_loaders import _QPP_ORG_PAC_FIELDS as _QPP_ORG_PAC_FIELDS
from process.provider_quality_parts.materialization.csv_loaders import _QPP_SCORE_FIELDS as _QPP_SCORE_FIELDS
from process.provider_quality_parts.materialization.csv_loaders import (
    _QPP_SOURCE_TRACK_FIELDS as _QPP_SOURCE_TRACK_FIELDS,
)
from process.provider_quality_parts.materialization.csv_loaders import _QPP_YEAR_FIELDS as _QPP_YEAR_FIELDS
from process.provider_quality_parts.materialization.csv_loaders import _extract_qpp_score as _extract_qpp_score
from process.provider_quality_parts.materialization.csv_loaders import _flush_qpp_entries as _flush_qpp_entries
from process.provider_quality_parts.materialization.csv_loaders import _flush_svi_entries as _flush_svi_entries
from process.provider_quality_parts.materialization.csv_loaders import _load_qpp_rows as _load_qpp_rows
from process.provider_quality_parts.materialization.csv_loaders import _load_svi_rows as _load_svi_rows
from process.provider_quality_parts.materialization.csv_loaders import (
    _log_svi_ingest_summary as _log_svi_ingest_summary,
)
from process.provider_quality_parts.materialization.csv_loaders import (
    _missing_svi_zcta_example as _missing_svi_zcta_example,
)
from process.provider_quality_parts.materialization.csv_loaders import (
    _normalize_qpp_source_track as _normalize_qpp_source_track,
)
from process.provider_quality_parts.materialization.csv_loaders import _qpp_entry as _qpp_entry
from process.provider_quality_parts.materialization.csv_loaders import (
    _qpp_raw_entry_projection as _qpp_raw_entry_projection,
)
from process.provider_quality_parts.materialization.csv_loaders import _svi_entry as _svi_entry
from process.provider_quality_parts.materialization.finalize_pipeline import (
    _acquire_finalize_locks_or_retry as _acquire_finalize_locks_or_retry,
)
from process.provider_quality_parts.materialization.finalize_pipeline import (
    _assert_stage_table_covers_years as _assert_stage_table_covers_years,
)
from process.provider_quality_parts.materialization.finalize_pipeline import (
    _execute_finalize_body as _execute_finalize_body,
)
from process.provider_quality_parts.materialization.finalize_pipeline import (
    _FinalizeExecutionContext as _FinalizeExecutionContext,
)
from process.provider_quality_parts.materialization.finalize_pipeline import _FinalizeOutcome as _FinalizeOutcome
from process.provider_quality_parts.materialization.finalize_pipeline import (
    _load_published_stage_counts as _load_published_stage_counts,
)
from process.provider_quality_parts.materialization.finalize_pipeline import (
    _materialize_and_prepare_finalize_stage as _materialize_and_prepare_finalize_stage,
)
from process.provider_quality_parts.materialization.finalize_pipeline import (
    _materialize_and_publish_stage as _materialize_and_publish_stage,
)
from process.provider_quality_parts.materialization.finalize_pipeline import (
    _record_published_state as _record_published_state,
)
from process.provider_quality_parts.materialization.finalize_pipeline import (
    _validate_finalize_manifest_or_fail as _validate_finalize_manifest_or_fail,
)
from process.provider_quality_parts.materialization.finalize_pipeline import (
    _validate_manifest_identity as _validate_manifest_identity,
)
from process.provider_quality_parts.materialization.finalize_pipeline import (
    _validate_optional_manifest_identity as _validate_optional_manifest_identity,
)
from process.provider_quality_parts.materialization.finalize_pipeline import (
    _validate_sharded_finalize_preconditions as _validate_sharded_finalize_preconditions,
)
from process.provider_quality_parts.materialization.finalize_pipeline import (
    _validate_stage_ready_for_publish as _validate_stage_ready_for_publish,
)
from process.provider_quality_parts.materialization.finalize_pipeline import (
    _validate_stage_source_coverage as _validate_stage_source_coverage,
)
from process.provider_quality_parts.materialization.finalize_pipeline import (
    provider_quality_finalize as provider_quality_finalize,
)
from process.provider_quality_parts.materialization.legacy_sql import (
    _materialize_quality_rows as _materialize_quality_rows,
)
from process.provider_quality_parts.materialization.legacy_sql import (
    _materialize_quality_rows_cohort as _materialize_quality_rows_cohort,
)
from process.provider_quality_parts.materialization.sharded_runner import (
    _analyze_or_index_stage_model as _analyze_or_index_stage_model,
)
from process.provider_quality_parts.materialization.sharded_runner import (
    _build_materialize_shard_tasks as _build_materialize_shard_tasks,
)
from process.provider_quality_parts.materialization.sharded_runner import (
    _compute_npi_shard_ranges as _compute_npi_shard_ranges,
)
from process.provider_quality_parts.materialization.sharded_runner import (
    _dispatch_materialize_shard_tasks as _dispatch_materialize_shard_tasks,
)
from process.provider_quality_parts.materialization.sharded_runner import (
    _enqueue_materialize_phase_shards as _enqueue_materialize_phase_shards,
)
from process.provider_quality_parts.materialization.sharded_runner import (
    _enqueue_next_sharded_phase as _enqueue_next_sharded_phase,
)
from process.provider_quality_parts.materialization.sharded_runner import (
    _materialize_quality_rows_sharded as _materialize_quality_rows_sharded,
)
from process.provider_quality_parts.materialization.sharded_runner import (
    _parse_persisted_phase_plan as _parse_persisted_phase_plan,
)
from process.provider_quality_parts.materialization.sharded_runner import (
    _resolve_persisted_phase_npi_ranges as _resolve_persisted_phase_npi_ranges,
)
from process.provider_quality_parts.materialization.sharded_runner import (
    _resolve_persisted_phase_plan as _resolve_persisted_phase_plan,
)
from process.provider_quality_parts.materialization.sharded_runner import _ShardEnqueueSpec as _ShardEnqueueSpec
from process.provider_quality_parts.materialization.sharded_runner import (
    _wait_for_materialize_phase_completion as _wait_for_materialize_phase_completion,
)
from process.provider_quality_parts.materialization.source_discovery import _PY_YEAR_RE as _PY_YEAR_RE
from process.provider_quality_parts.materialization.source_discovery import (
    _SOURCE_OVERRIDE_ALLOWED_FIELDS as _SOURCE_OVERRIDE_ALLOWED_FIELDS,
)
from process.provider_quality_parts.materialization.source_discovery import _SVI_YEAR_RE as _SVI_YEAR_RE
from process.provider_quality_parts.materialization.source_discovery import (
    _create_empty_source_file as _create_empty_source_file,
)
from process.provider_quality_parts.materialization.source_discovery import _download_csv_head as _download_csv_head
from process.provider_quality_parts.materialization.source_discovery import (
    _download_source_file as _download_source_file,
)
from process.provider_quality_parts.materialization.source_discovery import (
    _explicit_task_qpp_url as _explicit_task_qpp_url,
)
from process.provider_quality_parts.materialization.source_discovery import (
    _extract_metastore_py_year as _extract_metastore_py_year,
)
from process.provider_quality_parts.materialization.source_discovery import (
    _extract_svi_release_year as _extract_svi_release_year,
)
from process.provider_quality_parts.materialization.source_discovery import (
    _fetch_qpp_metastore_url as _fetch_qpp_metastore_url,
)
from process.provider_quality_parts.materialization.source_discovery import _metastore_csv_urls as _metastore_csv_urls
from process.provider_quality_parts.materialization.source_discovery import (
    _normalize_source_override_entry as _normalize_source_override_entry,
)
from process.provider_quality_parts.materialization.source_discovery import (
    _parse_positive_test_cap as _parse_positive_test_cap,
)
from process.provider_quality_parts.materialization.source_discovery import (
    _parse_provider_quality_source_overrides as _parse_provider_quality_source_overrides,
)
from process.provider_quality_parts.materialization.source_discovery import (
    _parse_provider_quality_test_overrides as _parse_provider_quality_test_overrides,
)
from process.provider_quality_parts.materialization.source_discovery import (
    _provider_quality_chunk_descriptor as _provider_quality_chunk_descriptor,
)
from process.provider_quality_parts.materialization.source_discovery import _qpp_url_for_year as _qpp_url_for_year
from process.provider_quality_parts.materialization.source_discovery import (
    _qpp_urls_by_year_map as _qpp_urls_by_year_map,
)
from process.provider_quality_parts.materialization.source_discovery import (
    _resolve_qpp_year_spec as _resolve_qpp_year_spec,
)
from process.provider_quality_parts.materialization.source_discovery import _resolve_sources as _resolve_sources
from process.provider_quality_parts.materialization.source_discovery import (
    _resolve_sources_async as _resolve_sources_async,
)
from process.provider_quality_parts.materialization.source_discovery import (
    _split_source_into_chunks as _split_source_into_chunks,
)
from process.provider_quality_parts.materialization.source_discovery import _svi_url_for_year as _svi_url_for_year
from process.provider_quality_parts.materialization.source_discovery import (
    _write_bounded_csv_response as _write_bounded_csv_response,
)
from process.provider_quality_parts.materialization.source_discovery import (
    _write_provider_quality_chunk as _write_provider_quality_chunk,
)
from process.provider_quality_parts.materialization.stage_tables import _cleanup_temp_tables as _cleanup_temp_tables
from process.provider_quality_parts.materialization.stage_tables import (
    _deduplicate_qpp_stage_if_present as _deduplicate_qpp_stage_if_present,
)
from process.provider_quality_parts.materialization.stage_tables import (
    _ensure_materialize_indexes as _ensure_materialize_indexes,
)
from process.provider_quality_parts.materialization.stage_tables import (
    _ensure_provider_quality_rx_agg_table as _ensure_provider_quality_rx_agg_table,
)
from process.provider_quality_parts.materialization.stage_tables import _ensure_qpp_raw_table as _ensure_qpp_raw_table
from process.provider_quality_parts.materialization.stage_tables import (
    _mark_provider_quality_finalize_failed as _mark_provider_quality_finalize_failed,
)
from process.provider_quality_parts.materialization.stage_tables import (
    _materialize_v50_enrichment as _materialize_v50_enrichment,
)
from process.provider_quality_parts.materialization.stage_tables import _prepare_tables as _prepare_tables
from process.provider_quality_parts.materialization.stage_tables import (
    _provider_quality_qpp_raw_table as _provider_quality_qpp_raw_table,
)
from process.provider_quality_parts.materialization.stage_tables import (
    _provider_quality_rx_agg_table as _provider_quality_rx_agg_table,
)
from process.provider_quality_parts.materialization.stage_tables import (
    _provider_quality_zip_ring_table as _provider_quality_zip_ring_table,
)
from process.provider_quality_parts.materialization.stage_tables import _qpp_raw_stage_model as _qpp_raw_stage_model
from process.provider_quality_parts.materialization.stage_tables import (
    _should_fail_on_source_error as _should_fail_on_source_error,
)
from process.provider_quality_parts.materialization.start_and_chunks import (
    _enqueue_split_chunks_for_source as _enqueue_split_chunks_for_source,
)
from process.provider_quality_parts.materialization.start_and_chunks import (
    _load_quality_chunk_into_stage as _load_quality_chunk_into_stage,
)
from process.provider_quality_parts.materialization.start_and_chunks import (
    _load_raw_qpp_chunk_attempt as _load_raw_qpp_chunk_attempt,
)
from process.provider_quality_parts.materialization.start_and_chunks import (
    _QualityChunkLoadRequest as _QualityChunkLoadRequest,
)
from process.provider_quality_parts.materialization.start_and_chunks import (
    _record_start_source_failure as _record_start_source_failure,
)
from process.provider_quality_parts.materialization.start_and_chunks import (
    _validated_removable_work_dir as _validated_removable_work_dir,
)
from process.provider_quality_parts.materialization.start_and_chunks import (
    provider_quality_process_chunk as provider_quality_process_chunk,
)
from process.provider_quality_parts.materialization.start_and_chunks import (
    provider_quality_start as provider_quality_start,
)
from process.provider_quality_parts.materialize_shards import (
    _materialize_shard_task_values as _materialize_shard_task_values,
)
from process.provider_quality_parts.materialize_shards import _run_materialize_shard_job as _run_materialize_shard_job
from process.provider_quality_parts.materialize_shards import (
    provider_quality_materialize_domain_shard as provider_quality_materialize_domain_shard,
)
from process.provider_quality_parts.materialize_shards import (
    provider_quality_materialize_lsh_shard as provider_quality_materialize_lsh_shard,
)
from process.provider_quality_parts.materialize_shards import (
    provider_quality_materialize_measure_shard as provider_quality_materialize_measure_shard,
)
from process.provider_quality_parts.materialize_shards import (
    provider_quality_materialize_score_shard as provider_quality_materialize_score_shard,
)
from process.provider_quality_parts.model_helpers import PricingProviderQualityFeature as PricingProviderQualityFeature
from process.provider_quality_parts.model_helpers import (
    PricingProviderQualityPeerTarget as PricingProviderQualityPeerTarget,
)
from process.provider_quality_parts.model_helpers import (
    PricingProviderQualityProcedureLSH as PricingProviderQualityProcedureLSH,
)
from process.provider_quality_parts.model_helpers import _build_stage_suffix as _build_stage_suffix
from process.provider_quality_parts.model_helpers import _chunk_job_id as _chunk_job_id
from process.provider_quality_parts.model_helpers import _cohort_model_classes as _cohort_model_classes
from process.provider_quality_parts.model_helpers import _cohort_models_present as _cohort_models_present
from process.provider_quality_parts.model_helpers import _first_existing_column as _first_existing_column
from process.provider_quality_parts.model_helpers import _materialize_reporting_years as _materialize_reporting_years
from process.provider_quality_parts.model_helpers import _model_columns as _model_columns
from process.provider_quality_parts.model_helpers import _optional_column_pairs as _optional_column_pairs
from process.provider_quality_parts.model_helpers import _resolve_optional_model as _resolve_optional_model
from process.provider_quality_parts.model_helpers import _serving_model_classes as _serving_model_classes
from process.provider_quality_parts.model_helpers import _staging_classes as _staging_classes
from process.provider_quality_parts.normalize import _normalize_zcta as _normalize_zcta
from process.provider_quality_parts.normalize import _pick_first as _pick_first
from process.provider_quality_parts.normalize import _pick_first_ci as _pick_first_ci
from process.provider_quality_parts.normalize import _to_float as _to_float
from process.provider_quality_parts.normalize import _to_int as _to_int
from process.provider_quality_parts.normalize import _to_npi as _to_npi
from process.provider_quality_parts.normalize import _to_svi_float as _to_svi_float
from process.provider_quality_parts.publish_helpers import _collect_stage_row_counts as _collect_stage_row_counts
from process.provider_quality_parts.publish_helpers import _insert_run_metadata as _insert_run_metadata
from process.provider_quality_parts.publish_helpers import (
    _preserve_prior_years_in_stage as _preserve_prior_years_in_stage,
)
from process.provider_quality_parts.publish_helpers import _publish_by_table_rename as _publish_by_table_rename
from process.provider_quality_parts.sql_helpers import _provider_class_case_sql as _provider_class_case_sql
from process.provider_quality_parts.sql_helpers import _state_code_sql as _state_code_sql
from process.provider_quality_parts.state import _decode_redis_str as _decode_redis_str
from process.provider_quality_parts.state import _get_materialize_phase as _get_materialize_phase
from process.provider_quality_parts.state import (
    _get_materialize_phase_elapsed_seconds as _get_materialize_phase_elapsed_seconds,
)
from process.provider_quality_parts.state import _get_materialize_progress as _get_materialize_progress
from process.provider_quality_parts.state import _get_run_progress as _get_run_progress
from process.provider_quality_parts.state import _has_finalize_lock as _has_finalize_lock
from process.provider_quality_parts.state import _has_global_finalize_lock as _has_global_finalize_lock
from process.provider_quality_parts.state import _increment_total_chunks as _increment_total_chunks
from process.provider_quality_parts.state import _init_run_state as _init_run_state
from process.provider_quality_parts.state import _log_materialize_phase_summary as _log_materialize_phase_summary
from process.provider_quality_parts.state import _maintain_global_finalize_lock as _maintain_global_finalize_lock
from process.provider_quality_parts.state import _mark_chunk_done as _mark_chunk_done
from process.provider_quality_parts.state import _mark_chunk_done_with_retry as _mark_chunk_done_with_retry
from process.provider_quality_parts.state import _mark_materialize_done as _mark_materialize_done
from process.provider_quality_parts.state import _mark_materialize_failed as _mark_materialize_failed
from process.provider_quality_parts.state import _mat_done_key as _mat_done_key
from process.provider_quality_parts.state import _mat_failed_key as _mat_failed_key
from process.provider_quality_parts.state import _mat_phase_done_set_key as _mat_phase_done_set_key
from process.provider_quality_parts.state import _mat_phase_duration_key as _mat_phase_duration_key
from process.provider_quality_parts.state import _mat_phase_key as _mat_phase_key
from process.provider_quality_parts.state import _mat_phase_plan_key as _mat_phase_plan_key
from process.provider_quality_parts.state import _mat_total_key as _mat_total_key
from process.provider_quality_parts.state import (
    _record_materialize_phase_duration as _record_materialize_phase_duration,
)
from process.provider_quality_parts.state import (
    _release_global_finalize_lock_safely as _release_global_finalize_lock_safely,
)
from process.provider_quality_parts.state import _reset_materialize_state as _reset_materialize_state
from process.provider_quality_parts.state import _safe_int as _safe_int
from process.provider_quality_parts.state import _set_materialize_phase as _set_materialize_phase
from process.provider_quality_parts.state import _state_key as _state_key
from process.provider_quality_parts.table_helpers import _build_staging_indexes as _build_staging_indexes
from process.provider_quality_parts.table_helpers import _ensure_indexes as _ensure_indexes
from process.provider_quality_parts.table_helpers import _index_name_for_table as _index_name_for_table
from process.provider_quality_parts.table_helpers import _is_table_available as _is_table_available
from process.provider_quality_parts.table_helpers import _row_value as _row_value
from process.provider_quality_parts.table_helpers import _table_columns as _table_columns
from process.provider_quality_parts.table_helpers import _zip_ring_table_name as _zip_ring_table_name
from process.provider_quality_parts.v50_ingest import V50_DATASET_KEYS as V50_DATASET_KEYS
from process.provider_quality_parts.v50_ingest import (
    _provider_quality_facility_affil_raw_table as _provider_quality_facility_affil_raw_table,
)
from process.provider_quality_parts.v50_ingest import ensure_facility_affil_raw_table as ensure_facility_affil_raw_table
from process.provider_quality_parts.v50_ingest import load_v50_chunk_into_stage as load_v50_chunk_into_stage
from process.provider_quality_parts.v50_ingest import resolve_v50_cms_sources as resolve_v50_cms_sources
from process.redis_config import build_redis_settings
from process.serialization import deserialize_job, serialize_job

logger = logging.getLogger(__name__)

# CSV rows can exceed Python's default field limit.
_csv_limit = sys.maxsize
while True:
    try:
        csv.field_size_limit(_csv_limit)
        break
    except OverflowError:
        _csv_limit = _csv_limit // 10


async def _build_cohort_materialization_context(classes: dict[str, Any], schema: str) -> dict[str, Any]:
    return await _build_cohort_materialization_context_impl(
        classes,
        schema,
        table_exists=_is_table_available,
        table_columns=_table_columns,
    )


async def main(test_mode: bool = False, import_id: str | None = None) -> dict[str, Any]:
    """Queue a provider-quality import and return its run identity."""
    redis = await create_pool(build_redis_settings(), job_serializer=serialize_job, job_deserializer=deserialize_job)
    run_id = _normalize_run_id(None)
    start_task_map = {
        "test_mode": bool(test_mode),
        "import_id": import_id,
        "run_id": run_id,
    }
    await redis.enqueue_job(
        "provider_quality_start",
        start_task_map,
        _queue_name=PROVIDER_QUALITY_QUEUE_NAME,
        _job_id=f"provider_quality_start_{run_id}",
    )
    stage_suffix = _build_stage_suffix(_normalize_import_id(import_id), run_id)
    print(
        f"Queued provider-quality run: import_id={_normalize_import_id(import_id)} run_id={run_id} "
        f"stage={stage_suffix} test_mode={bool(test_mode)}",
        flush=True,
    )
    return {
        "ok": True,
        "queued": True,
        "run_id": run_id,
        "stage_suffix": stage_suffix,
        "import_id": _normalize_import_id(import_id),
        "test_mode": bool(test_mode),
    }


async def finish_main(
    import_id: str,
    run_id: str,
    test_mode: bool = False,
    manifest_path: str | None = None,
) -> dict[str, Any]:
    """Queue finalization for an existing provider-quality run."""
    redis = await create_pool(build_redis_settings(), job_serializer=serialize_job, job_deserializer=deserialize_job)
    stage_suffix = _build_stage_suffix(_normalize_import_id(import_id), run_id)
    finalize_task_map = {
        "import_id": import_id,
        "run_id": run_id,
        "stage_suffix": stage_suffix,
        "test_mode": bool(test_mode),
    }
    resolved_manifest_path = str(manifest_path or "").strip()
    if not resolved_manifest_path and hasattr(redis, "get"):
        resolved_manifest_path = _decode_redis_str(await redis.get(_state_key(run_id, "manifest_path"))).strip()
    if resolved_manifest_path:
        finalize_task_map["manifest_path"] = resolved_manifest_path
    await redis.enqueue_job(
        "provider_quality_finalize",
        finalize_task_map,
        _queue_name=PROVIDER_QUALITY_FINISH_QUEUE_NAME,
        _job_id=f"provider_quality_finalize_{run_id}_{secrets.token_hex(4)}",
    )
    print(
        f"Queued provider-quality finalize: import_id={_normalize_import_id(import_id)} run_id={run_id} stage={stage_suffix}",
        flush=True,
    )
    return {
        "ok": True,
        "queued": True,
        "run_id": run_id,
        "stage_suffix": stage_suffix,
        "import_id": _normalize_import_id(import_id),
    }


__all__ = [
    "main",
    "provider_quality_start",
    "provider_quality_process_chunk",
    "provider_quality_materialize_lsh_shard",
    "provider_quality_materialize_measure_shard",
    "provider_quality_materialize_domain_shard",
    "provider_quality_materialize_score_shard",
    "provider_quality_finalize",
    "finish_main",
]

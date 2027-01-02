# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Facade and ARQ worker entry points for the initial CMS MRF importer."""

import datetime
import functools
import glob as glob
import json as json
import logging
import os
import re

import ijson as ijson
from arq import Retry, create_pool
from asyncpg import CannotConnectNowError, TooManyConnectionsError

from db.models import (
    ImportHistory as ImportHistory,
)
from db.models import (
    ImportLog as ImportLog,
)
from db.models import (
    Issuer as Issuer,
)
from db.models import (
    MRFAddress as MRFAddress,
)
from db.models import (
    MRFAddressEvidence as MRFAddressEvidence,
)
from db.models import (
    NPIAddress as NPIAddress,
)
from db.models import (
    NPIDataOtherIdentifier as NPIDataOtherIdentifier,
)
from db.models import (
    NPIDataTaxonomyGroup as NPIDataTaxonomyGroup,
)
from db.models import (
    Plan as Plan,
)
from db.models import (
    PlanBenefitsMarketplace as PlanBenefitsMarketplace,
)
from db.models import (
    PlanDrugRaw as PlanDrugRaw,
)
from db.models import (
    PlanDrugStats as PlanDrugStats,
)
from db.models import (
    PlanDrugTierStats as PlanDrugTierStats,
)
from db.models import (
    PlanFormulary as PlanFormulary,
)
from db.models import (
    PlanNetworkTierRaw as PlanNetworkTierRaw,
)
from db.models import (
    PlanNPIRaw as PlanNPIRaw,
)
from db.models import (
    PlanTransparency as PlanTransparency,
)
from db.models import (
    db,
)
from process.cms_puf_catalog import cms_puf_entries as cms_puf_entries
from process.cms_puf_catalog import cms_puf_mrf_urls as cms_puf_mrf_urls
from process.control_lifecycle import mark_control_run
from process.ext.address_canon import address_key_v1 as address_key_v1
from process.ext.address_canon import propagate_child_address_keys as propagate_child_address_keys
from process.ext.address_canon import resolve_into_archive as resolve_into_archive
from process.ext.address_canon import source_enabled as source_enabled
from process.ext.address_canon import stamp_address_keys as stamp_address_keys
from process.ext.archive import unzip as unzip
from process.ext.archive import unzip_plan_csv as unzip_plan_csv
from process.ext.utils import (
    download_it_and_save as download_it_and_save,
)
from process.ext.utils import (
    ensure_database as ensure_database,
)
from process.ext.utils import (
    flush_error_log as flush_error_log,
)
from process.ext.utils import (
    get_import_schema as get_import_schema,
)
from process.ext.utils import (
    log_error as log_error,
)
from process.ext.utils import (
    make_class,
    my_init_db,
)
from process.ext.utils import (
    print_time_info as print_time_info,
)
from process.ext.utils import (
    push_objects as push_objects,
)
from process.ext.utils import (
    return_checksum as return_checksum,
)
from process.importers.mrf_initial.addresses_and_benefits import (
    _apply_marketplace_contact_fields as _apply_marketplace_contact_fields,
)
from process.importers.mrf_initial.addresses_and_benefits import (
    _benefit_label_from_key as _benefit_label_from_key,
)
from process.importers.mrf_initial.addresses_and_benefits import (
    _build_mrf_address_rows as _build_mrf_address_rows,
)
from process.importers.mrf_initial.addresses_and_benefits import (
    _canonicalize_mrf_address_keys as _canonicalize_mrf_address_keys,
)
from process.importers.mrf_initial.addresses_and_benefits import (
    _fill_mrf_address_keys as _fill_mrf_address_keys,
)
from process.importers.mrf_initial.addresses_and_benefits import (
    _iter_marketplace_benefit_entries as _iter_marketplace_benefit_entries,
)
from process.importers.mrf_initial.addresses_and_benefits import (
    _marketplace_contact_row as _marketplace_contact_row,
)
from process.importers.mrf_initial.addresses_and_benefits import (
    _mrf_address_evidence_row as _mrf_address_evidence_row,
)
from process.importers.mrf_initial.addresses_and_benefits import (
    _mrf_address_input as _mrf_address_input,
)
from process.importers.mrf_initial.addresses_and_benefits import (
    _mrf_aggregate_address_row as _mrf_aggregate_address_row,
)
from process.importers.mrf_initial.addresses_and_benefits import (
    _mrf_rows_for_normalized_address as _mrf_rows_for_normalized_address,
)
from process.importers.mrf_initial.addresses_and_benefits import (
    _normalize_benefit_value as _normalize_benefit_value,
)
from process.importers.mrf_initial.addresses_and_benefits import (
    _normalize_marketplace_address_entry as _normalize_marketplace_address_entry,
)
from process.importers.mrf_initial.addresses_and_benefits import (
    _normalize_marketplace_address_entry_base as _normalize_marketplace_address_entry_base,
)
from process.importers.mrf_initial.addresses_and_benefits import (
    _normalize_marketplace_benefits as _normalize_marketplace_benefits,
)
from process.importers.mrf_initial.addresses_and_benefits import (
    _prepare_mrf_addresses as _prepare_mrf_addresses,
)
from process.importers.mrf_initial.addresses_and_benefits import (
    _serialize_jsonable as _serialize_jsonable,
)
from process.importers.mrf_initial.addresses_and_benefits import (
    canonicalize_address_batch as canonicalize_address_batch,
)
from process.importers.mrf_initial.addresses_and_benefits import (
    canonicalize_contact_batch as canonicalize_contact_batch,
)
from process.importers.mrf_initial.bootstrap_init import run_init_file as _run_init_file
from process.importers.mrf_initial.catalog_archives import (
    _STATE_ATTRIBUTE_FIELD_LABELS as _STATE_ATTRIBUTE_FIELD_LABELS,
)
from process.importers.mrf_initial.catalog_archives import (
    _read_rate_review_issuer_names as _read_rate_review_issuer_names,
)
from process.importers.mrf_initial.catalog_archives import (
    _read_unknown_federal_attribute_file as _read_unknown_federal_attribute_file,
)
from process.importers.mrf_initial.catalog_archives import (
    _read_unknown_state_attribute_file as _read_unknown_state_attribute_file,
)
from process.importers.mrf_initial.catalog_archives import (
    _state_attribute_field_name_map as _state_attribute_field_name_map,
)
from process.importers.mrf_initial.catalog_archives import (
    _transparency_zip_path as _transparency_zip_path,
)
from process.importers.mrf_initial.catalog_archives import (
    _unknown_federal_issuer_row as _unknown_federal_issuer_row,
)
from process.importers.mrf_initial.catalog_archives import (
    _unknown_federal_plan_row as _unknown_federal_plan_row,
)
from process.importers.mrf_initial.catalog_archives import (
    _unknown_state_issuer_row as _unknown_state_issuer_row,
)
from process.importers.mrf_initial.catalog_archives import (
    _unknown_state_plan_row as _unknown_state_plan_row,
)
from process.importers.mrf_initial.catalog_archives import (
    import_unknown_state_issuers_data as import_unknown_state_issuers_data,
)
from process.importers.mrf_initial.catalog_archives import (
    update_issuer_names_data as update_issuer_names_data,
)
from process.importers.mrf_initial.chunking import (
    _cleanup_mrf_chunk_file as _cleanup_mrf_chunk_file,
)
from process.importers.mrf_initial.chunking import (
    _cleanup_mrf_run_chunks as _cleanup_mrf_run_chunks,
)
from process.importers.mrf_initial.chunking import (
    _file_bytes as _file_bytes,
)
from process.importers.mrf_initial.chunking import (
    _has_enqueued_mrf_file_chunks as _has_enqueued_mrf_file_chunks,
)
from process.importers.mrf_initial.chunking import (
    _is_mrf_file_chunking_enabled as _is_mrf_file_chunking_enabled,
)
from process.importers.mrf_initial.chunking import (
    _json_array_records as _json_array_records,
)
from process.importers.mrf_initial.chunking import (
    _mark_mrf_task_terminal as _mark_mrf_task_terminal,
)
from process.importers.mrf_initial.chunking import (
    _mrf_chunk_base_dir as _mrf_chunk_base_dir,
)
from process.importers.mrf_initial.chunking import (
    _mrf_chunk_dir as _mrf_chunk_dir,
)
from process.importers.mrf_initial.chunking import (
    _split_json_array_file_to_chunks as _split_json_array_file_to_chunks,
)
from process.importers.mrf_initial.chunking import (
    _write_mrf_chunk as _write_mrf_chunk,
)
from process.importers.mrf_initial.constants import (
    _MRF_ADDRESS_SUMMARY_DEFERRED_INDEX_NAMES as _MRF_ADDRESS_SUMMARY_DEFERRED_INDEX_NAMES,
)
from process.importers.mrf_initial.constants import (
    _MRF_PUBLICATION_MODELS as _MRF_PUBLICATION_MODELS,
)
from process.importers.mrf_initial.constants import (
    _POSTGRES_SETTING_RE as _POSTGRES_SETTING_RE,
)
from process.importers.mrf_initial.constants import (
    DEFAULT_MRF_ADDRESS_SUMMARY_DEFER_SOURCE_INDEXES as DEFAULT_MRF_ADDRESS_SUMMARY_DEFER_SOURCE_INDEXES,
)
from process.importers.mrf_initial.constants import (
    DEFAULT_MRF_KEEP_CHUNKS as DEFAULT_MRF_KEEP_CHUNKS,
)
from process.importers.mrf_initial.constants import (
    DEFAULT_MRF_OPENADDRESSES_BACKFILL as DEFAULT_MRF_OPENADDRESSES_BACKFILL,
)
from process.importers.mrf_initial.constants import (
    DEFAULT_MRF_RECOVERY_BATCH_SIZE as DEFAULT_MRF_RECOVERY_BATCH_SIZE,
)
from process.importers.mrf_initial.constants import (
    DEFAULT_MRF_RECOVERY_FAILURE_WAITS as DEFAULT_MRF_RECOVERY_FAILURE_WAITS,
)
from process.importers.mrf_initial.constants import (
    DEFAULT_MRF_RECOVERY_MAX_ATTEMPTS as DEFAULT_MRF_RECOVERY_MAX_ATTEMPTS,
)
from process.importers.mrf_initial.constants import (
    DEFAULT_MRF_RUN_STATE_TTL_SECONDS as DEFAULT_MRF_RUN_STATE_TTL_SECONDS,
)
from process.importers.mrf_initial.constants import (
    DEFAULT_MRF_TRANSIENT_MAX_TRIES as DEFAULT_MRF_TRANSIENT_MAX_TRIES,
)
from process.importers.mrf_initial.constants import (
    MRF_FINISH_QUEUE_NAME as MRF_FINISH_QUEUE_NAME,
)
from process.importers.mrf_initial.constants import (
    MRF_QUEUE_NAME as MRF_QUEUE_NAME,
)
from process.importers.mrf_initial.constants import (
    MRF_RECOVERABLE_FUNCTIONS as MRF_RECOVERABLE_FUNCTIONS,
)
from process.importers.mrf_initial.constants import (
    MRF_RUN_STATE_NAMES as MRF_RUN_STATE_NAMES,
)
from process.importers.mrf_initial.constants import (
    PLAN_ID_MAX_LENGTH as PLAN_ID_MAX_LENGTH,
)
from process.importers.mrf_initial.constants import (
    TEST_DRUG_RECORDS as TEST_DRUG_RECORDS,
)
from process.importers.mrf_initial.constants import (
    TEST_FORMULARY_URLS as TEST_FORMULARY_URLS,
)
from process.importers.mrf_initial.constants import (
    TEST_MIN_PLAN_COUNT as TEST_MIN_PLAN_COUNT,
)
from process.importers.mrf_initial.constants import (
    TEST_PLAN_RECORDS as TEST_PLAN_RECORDS,
)
from process.importers.mrf_initial.constants import (
    TEST_PLAN_TRANSPARENCY_ROWS as TEST_PLAN_TRANSPARENCY_ROWS,
)
from process.importers.mrf_initial.constants import (
    TEST_PLAN_URLS as TEST_PLAN_URLS,
)
from process.importers.mrf_initial.constants import (
    TEST_PROVIDER_RECORDS as TEST_PROVIDER_RECORDS,
)
from process.importers.mrf_initial.constants import (
    TEST_PROVIDER_URLS as TEST_PROVIDER_URLS,
)
from process.importers.mrf_initial.constants import (
    TEST_UNKNOWN_STATE_ROWS as TEST_UNKNOWN_STATE_ROWS,
)
from process.importers.mrf_initial.constants import (
    _clean_name_part as _clean_name_part,
)
from process.importers.mrf_initial.constants import (
    _coerce_plan_year as _coerce_plan_year,
)
from process.importers.mrf_initial.constants import (
    _coerce_text as _coerce_text,
)
from process.importers.mrf_initial.constants import (
    _env_int as _env_int,
)
from process.importers.mrf_initial.constants import (
    _extract_plan_years as _extract_plan_years,
)
from process.importers.mrf_initial.constants import (
    _has_valid_mrf_label as _has_valid_mrf_label,
)
from process.importers.mrf_initial.constants import (
    _is_truthy as _is_truthy,
)
from process.importers.mrf_initial.constants import (
    _issuer_display_name as _issuer_display_name,
)
from process.importers.mrf_initial.constants import (
    _mrf_formulary_flush_rows as _mrf_formulary_flush_rows,
)
from process.importers.mrf_initial.constants import (
    _mrf_plan_flush_rows as _mrf_plan_flush_rows,
)
from process.importers.mrf_initial.constants import (
    _mrf_provider_flush_rows as _mrf_provider_flush_rows,
)
from process.importers.mrf_initial.constants import (
    _normalize_upper as _normalize_upper,
)
from process.importers.mrf_initial.constants import (
    _parse_optional_bool as _parse_optional_bool,
)
from process.importers.mrf_initial.constants import (
    _parse_timestamp as _parse_timestamp,
)
from process.importers.mrf_initial.constants import (
    _postgres_setting_value as _postgres_setting_value,
)
from process.importers.mrf_initial.constants import (
    _safe_int as _safe_int,
)
from process.importers.mrf_initial.constants import (
    is_test_mode as is_test_mode,
)
from process.importers.mrf_initial.formulary_and_index import (
    _MRF_INDEX_STREAM_SPECS as _MRF_INDEX_STREAM_SPECS,
)
from process.importers.mrf_initial.formulary_and_index import (
    _PLAN_DRUG_STATS_COLUMNS as _PLAN_DRUG_STATS_COLUMNS,
)
from process.importers.mrf_initial.formulary_and_index import (
    _append_formulary_record_rows as _append_formulary_record_rows,
)
from process.importers.mrf_initial.formulary_and_index import (
    _chunked as _chunked,
)
from process.importers.mrf_initial.formulary_and_index import (
    _enqueue_mrf_index_stream_items as _enqueue_mrf_index_stream_items,
)
from process.importers.mrf_initial.formulary_and_index import (
    _formulary_plan_row as _formulary_plan_row,
)
from process.importers.mrf_initial.formulary_and_index import (
    _formulary_record_identity as _formulary_record_identity,
)
from process.importers.mrf_initial.formulary_and_index import (
    _has_enqueued_mrf_index_file as _has_enqueued_mrf_index_file,
)
from process.importers.mrf_initial.formulary_and_index import (
    _is_formulary_file_imported as _is_formulary_file_imported,
)
from process.importers.mrf_initial.formulary_and_index import (
    _is_formulary_file_staged as _is_formulary_file_staged,
)
from process.importers.mrf_initial.formulary_and_index import (
    _log_formulary_row_error as _log_formulary_row_error,
)
from process.importers.mrf_initial.formulary_and_index import (
    _plan_drug_stats_select as _plan_drug_stats_select,
)
from process.importers.mrf_initial.formulary_and_index import (
    _plan_drug_stats_upsert as _plan_drug_stats_upsert,
)
from process.importers.mrf_initial.formulary_and_index import (
    _plan_drug_tier_upsert as _plan_drug_tier_upsert,
)
from process.importers.mrf_initial.formulary_and_index import (
    _plan_summary_dependencies_ready as _plan_summary_dependencies_ready,
)
from process.importers.mrf_initial.formulary_and_index import (
    _read_formulary_file as _read_formulary_file,
)
from process.importers.mrf_initial.formulary_and_index import (
    _refresh_all_plan_drug_statistics as _refresh_all_plan_drug_statistics,
)
from process.importers.mrf_initial.formulary_and_index import (
    _refresh_plan_drug_statistics as _refresh_plan_drug_statistics,
)
from process.importers.mrf_initial.formulary_and_index import (
    run_process_formulary as _run_process_formulary,
)
from process.importers.mrf_initial.formulary_and_index import (
    run_process_json_index as _run_process_json_index,
)
from process.importers.mrf_initial.formulary_and_index import (
    run_save_mrf_data as _run_save_mrf_data,
)
from process.importers.mrf_initial.plan_import import run_process_plan as _run_process_plan
from process.importers.mrf_initial.provider_import import (
    _mrf_provider_plan_scope as _mrf_provider_plan_scope,
)
from process.importers.mrf_initial.provider_import import (
    run_process_provider as _run_process_provider,
)
from process.importers.mrf_initial.publication import (
    _vacuum_analyze_mrf_staging_tables as _vacuum_analyze_mrf_staging_tables,
)
from process.importers.mrf_initial.publication import (
    run_publish_initial_generation as _run_publish_initial_generation,
)
from process.importers.mrf_initial.run_state import (
    _cleanup_mrf_finalize_jobs as _cleanup_mrf_finalize_jobs,
)
from process.importers.mrf_initial.run_state import (
    _decode_redis_text as _decode_redis_text,
)
from process.importers.mrf_initial.run_state import (
    _get_mrf_run_progress as _get_mrf_run_progress,
)
from process.importers.mrf_initial.run_state import (
    _has_claimed_mrf_finalize_lock as _has_claimed_mrf_finalize_lock,
)
from process.importers.mrf_initial.run_state import (
    _has_registered_mrf_work as _has_registered_mrf_work,
)
from process.importers.mrf_initial.run_state import (
    _increment_mrf_total_work as _increment_mrf_total_work,
)
from process.importers.mrf_initial.run_state import (
    _init_mrf_run_state as _init_mrf_run_state,
)
from process.importers.mrf_initial.run_state import (
    _is_mrf_arq_job_active as _is_mrf_arq_job_active,
)
from process.importers.mrf_initial.run_state import (
    _is_mrf_finalize_job_id as _is_mrf_finalize_job_id,
)
from process.importers.mrf_initial.run_state import (
    _mark_mrf_provider_file_progress as _mark_mrf_provider_file_progress,
)
from process.importers.mrf_initial.run_state import (
    _mark_mrf_work_done as _mark_mrf_work_done,
)
from process.importers.mrf_initial.run_state import (
    _mrf_job_scope as _mrf_job_scope,
)
from process.importers.mrf_initial.run_state import (
    _mrf_run_state_id as _mrf_run_state_id,
)
from process.importers.mrf_initial.run_state import (
    _mrf_run_state_ttl_seconds as _mrf_run_state_ttl_seconds,
)
from process.importers.mrf_initial.run_state import (
    _mrf_state_key as _mrf_state_key,
)
from process.importers.mrf_initial.run_state import (
    _mrf_task_work_id as _mrf_task_work_id,
)
from process.importers.mrf_initial.run_state import (
    _mrf_url_job_id as _mrf_url_job_id,
)
from process.importers.mrf_initial.run_state import (
    _purge_other_mrf_runs as _purge_other_mrf_runs,
)
from process.importers.mrf_initial.run_state import (
    _purge_stale_mrf_run as _purge_stale_mrf_run,
)
from process.importers.mrf_initial.run_state import (
    _recover_missing_mrf_work as _recover_missing_mrf_work,
)
from process.importers.mrf_initial.staging_tables import (
    _MRF_ADDRESS_INSERT_COLUMNS as _MRF_ADDRESS_INSERT_COLUMNS,
)
from process.importers.mrf_initial.staging_tables import (
    _MRF_ADDRESS_SUMMARY_UPSERT_SQL as _MRF_ADDRESS_SUMMARY_UPSERT_SQL,
)
from process.importers.mrf_initial.staging_tables import (
    _create_index_sql as _create_index_sql,
)
from process.importers.mrf_initial.staging_tables import (
    _create_named_indexes as _create_named_indexes,
)
from process.importers.mrf_initial.staging_tables import (
    _drop_index_sql as _drop_index_sql,
)
from process.importers.mrf_initial.staging_tables import (
    _ensure_staging_primary_index as _ensure_staging_primary_index,
)
from process.importers.mrf_initial.staging_tables import (
    _index_name as _index_name,
)
from process.importers.mrf_initial.staging_tables import (
    _mrf_address_summary_deferred_indexes as _mrf_address_summary_deferred_indexes,
)
from process.importers.mrf_initial.staging_tables import (
    _prepare_import_tables as _prepare_import_tables,
)
from process.importers.mrf_initial.staging_tables import (
    _push_mrf_address_rows as _push_mrf_address_rows,
)
from process.importers.mrf_initial.staging_tables import (
    _push_mrf_duplicate_tolerant_rows as _push_mrf_duplicate_tolerant_rows,
)
from process.importers.mrf_initial.staging_tables import (
    _refresh_mrf_address_summary as _refresh_mrf_address_summary,
)
from process.live_progress import enqueue_live_progress as enqueue_live_progress
from process.mrf_network_identity import publish_network_identities as publish_network_identities
from process.mrf_network_identity import record_fragments as record_fragments
from process.mrf_publication_receipt import begin_publication as begin_publication
from process.mrf_publication_receipt import retry_mrf_publication_lock as retry_mrf_publication_lock
from process.mrf_workbook import read_mrf_workbook as read_mrf_workbook
from process.openaddresses import (
    refresh_archive_geocodes_from_openaddresses as refresh_archive_geocodes_from_openaddresses,
)
from process.plan_summary import rebuild_plan_search_summary as rebuild_plan_search_summary
from process.provider_directory_cms_native_inputs import (
    finish_local_native_input_publication,
    prepare_local_native_input_publication,
)
from process.ptg_parts.copy_load import _copy_ignore_objects as _copy_ignore_objects
from process.redis_config import build_redis_settings
from process.reference_family_result_generation import publish_local_reference_family_generation
from process.serialization import deserialize_job, serialize_job

logger = logging.getLogger(__name__)


def _mrf_size_bytes(name: str, default_bytes: int) -> int:
    raw_value = os.environ.get(name)
    if raw_value is None and name.endswith("_BYTES"):
        raw_value = os.environ.get(f"{name[:-6]}_MB")
    if raw_value is None or str(raw_value).strip() == "":
        return default_bytes
    cleaned = str(raw_value).strip().lower()
    if cleaned.isdigit():
        parsed = int(cleaned)
        return parsed * 1024 * 1024 if parsed < 1024 else parsed
    match = re.fullmatch(r"(\d+)\s*([kmgt]?i?b?)", cleaned)
    if not match:
        logger.warning("Ignoring invalid byte-size env %s=%r; using %s", name, raw_value, default_bytes)
        return default_bytes
    number = int(match.group(1))
    suffix = match.group(2).replace("ib", "").replace("b", "")
    multiplier = {
        "": 1,
        "k": 1024,
        "m": 1024 * 1024,
        "g": 1024 * 1024 * 1024,
        "t": 1024 * 1024 * 1024 * 1024,
    }.get(suffix, 1)
    return number * multiplier


async def _run_mrf_job_with_transient_retry(job, ctx, task, *args, **kwargs):
    """Retry a parser job whose database connection timed out while its worker can still run it."""
    try:
        return await job(ctx, task, *args, **kwargs)
    except (TimeoutError, CannotConnectNowError, TooManyConnectionsError) as error:
        job_try = _safe_int(ctx.get("job_try"), 1)
        if job.__name__ not in MRF_RECOVERABLE_FUNCTIONS or job_try >= DEFAULT_MRF_TRANSIENT_MAX_TRIES:
            raise
        logger.warning("Retrying MRF %s after transient %s (try %s)", job.__name__, type(error).__name__, job_try)
        raise Retry(defer=60 * job_try) from error


def _current_mrf_run_job(job):
    """Skip MRF jobs left behind by another control run instead of re-running its work."""

    @functools.wraps(job)
    async def run_current_job(ctx, task, *args, **kwargs):
        """Run the job when it belongs to this worker's control run, or has no run to compare."""
        worker_run_id = os.environ.get("HLTHPRT_CONTROL_RUN_ID", "").strip()
        task_context = task.get("context") if isinstance(task, dict) else None
        task_run_id = str((task_context or {}).get("control_run_id") or "").strip()
        if not worker_run_id or not task_run_id or task_run_id == worker_run_id:
            return await _run_mrf_job_with_transient_retry(job, ctx, task, *args, **kwargs)
        purged_run_ids = ctx.setdefault("mrf_purged_run_ids", set())
        if task_run_id not in purged_run_ids and ctx.get("redis"):
            await _purge_stale_mrf_run(ctx["redis"], task_run_id)
            purged_run_ids.add(task_run_id)
            logger.warning("Dropped queued work of superseded MRF run %s (worker run %s)", task_run_id, worker_run_id)
        return None

    return run_current_job


async def mrf_worker_shutdown(ctx: dict) -> None:
    """Move a drained parser run into the finalizer lane."""
    redis = ctx.get("redis")
    run_id = _mrf_run_state_id(ctx)
    if not redis or not run_id:
        return
    if await redis.zcard(MRF_QUEUE_NAME):
        return
    total_work, done_work = await _get_mrf_run_progress(redis, run_id)
    if not total_work:
        return
    message = f"parser queue drained at {done_work}/{total_work} work item(s)"
    await mark_control_run(
        run_id,
        status="running",
        phase_detail="mrf finalizing parser queue drained",
        progress_message=message,
        progress={
            "unit": "work_items",
            "total": total_work,
            "done": done_work,
            "pct": min(90, int((done_work / max(total_work, 1)) * 90)),
            "message": message,
            "phase": "mrf finalizing parser queue drained",
        },
    )


@_current_mrf_run_job
async def process_plan(ctx, task):
    """Download, parse, and stage plan, marketplace benefit, and formulary data."""
    return await _run_process_plan(ctx, task)


@_current_mrf_run_job
async def process_provider(ctx, task):
    """Download, parse, and stage provider, network fragment, and address evidence data."""
    return await _run_process_provider(ctx, task)


@_current_mrf_run_job
async def process_formulary(ctx, task):
    """Download and store formulary (drugs.json) data for an issuer."""
    return await _run_process_formulary(ctx, task)


@_current_mrf_run_job
async def save_mrf_data(ctx, task):
    """Persist one queued batch of normalized MRF records."""
    return await _run_save_mrf_data(ctx, task)


@_current_mrf_run_job
async def process_json_index(ctx, task):
    """Download an MRF JSON index and enqueue its plan, formulary, and provider URLs."""
    return await _run_process_json_index(ctx, task)


async def init_file(ctx, task=None):
    """Download CMS PUF workbooks, stage issuers and plans, and enqueue index jobs."""
    return await _run_init_file(ctx, task)


async def startup(ctx):
    """Initialize database and control metadata for the initial import worker."""
    await my_init_db(db)
    ctx["context"] = {}
    ctx["context"]["start"] = datetime.datetime.utcnow()
    ctx["context"]["run"] = 0
    control_run_id = os.environ.get("HLTHPRT_CONTROL_RUN_ID")
    if control_run_id:
        ctx["context"]["control_run_id"] = control_run_id
    override_import_id = os.environ.get("HLTHPRT_IMPORT_ID_OVERRIDE")
    if override_import_id:
        ctx["context"]["import_date"] = override_import_id
    else:
        ctx["context"]["import_date"] = datetime.datetime.utcnow().strftime("%Y%m%d")


async def _publish_mrf_table_generation(import_date: str, db_schema: str):
    """Rotate the closed MRF family and record its generation atomically."""

    staging_tables_by_main_name = {
        cls.__main_table__: make_class(cls, import_date, schema_override=db_schema) for cls in _MRF_PUBLICATION_MODELS
    }
    async with db.transaction() as session:
        native_input_publication = await prepare_local_native_input_publication(
            session,
            ledger_schema=db_schema,
            relations=tuple((name, stage.__tablename__) for name, stage in staging_tables_by_main_name.items()),
        )
        await db.status("SET LOCAL lock_timeout = '100ms'")
        for cls in _MRF_PUBLICATION_MODELS:
            staging_cls = staging_tables_by_main_name[cls.__main_table__]
            table = staging_cls.__main_table__
            await db.status(f"DROP TABLE IF EXISTS {db_schema}.{table}_old;")
            await db.status(f"ALTER TABLE IF EXISTS {db_schema}.{table} RENAME TO {table}_old;")
            await db.status(f"ALTER TABLE IF EXISTS {db_schema}.{staging_cls.__tablename__} RENAME TO {table};")

            await db.status(f"ALTER INDEX IF EXISTS {db_schema}.{table}_idx_primary RENAME TO {table}_idx_primary_old;")
            await db.status(
                f"ALTER INDEX IF EXISTS "
                f"{db_schema}.{staging_cls.__tablename__}_idx_primary RENAME TO "
                f"{table}_idx_primary;"
            )

            if cls in {PlanBenefitsMarketplace, MRFAddress, MRFAddressEvidence, PlanNPIRaw}:
                move_indexes = []
                if hasattr(cls, "__my_initial_indexes__") and cls.__my_initial_indexes__:
                    move_indexes += list(cls.__my_initial_indexes__)
                if hasattr(cls, "__my_additional_indexes__") and cls.__my_additional_indexes__:
                    move_indexes += list(cls.__my_additional_indexes__)
                for index in move_indexes:
                    index_name = index.get("name", "_".join(index.get("index_elements")))
                    await db.status(
                        f"ALTER INDEX IF EXISTS "
                        f"{db_schema}.{table}_idx_{index_name} RENAME TO "
                        f"{table}_idx_{index_name}_old;"
                    )
                    await db.status(
                        f"ALTER INDEX IF EXISTS "
                        f"{db_schema}.{staging_cls.__tablename__}_idx_{index_name} RENAME TO "
                        f"{table}_idx_{index_name};"
                    )
        await finish_local_native_input_publication(session, prepared=native_input_publication)
        publication_generation = await publish_local_reference_family_generation(
            db,
            importer_id="mrf",
            schema_name=db_schema,
        )
        await publish_local_reference_family_generation(
            db,
            importer_id="mrf-address",
            schema_name=db_schema,
        )
        return publication_generation


@_current_mrf_run_job
async def publish_initial_generation(ctx, task):
    """Finalize staged MRF tables, rotate live tables, and publish the new generation."""
    return await _run_publish_initial_generation(ctx, task)


shutdown = publish_initial_generation
shutdown.__name__ = "shutdown"


async def main(test_mode: bool = False):
    """Enqueue initial MRF bootstrap work on the MRF queue."""
    redis = await create_pool(build_redis_settings(), job_serializer=serialize_job, job_deserializer=deserialize_job)
    await redis.enqueue_job("init_file", {"test_mode": test_mode}, _queue_name=MRF_QUEUE_NAME)


async def finish_main(test_mode: bool = False, import_id: str | None = None):
    """Queue finalization for one MRF import run."""
    redis = await create_pool(build_redis_settings(), job_serializer=serialize_job, job_deserializer=deserialize_job)
    resolved_import_id = (
        import_id or os.environ.get("HLTHPRT_IMPORT_ID_OVERRIDE") or datetime.datetime.utcnow().strftime("%Y%m%d")
    )
    finish_context_dict = {
        "import_date": resolved_import_id,
        "test_mode": bool(test_mode),
    }
    await redis.enqueue_job(
        "shutdown",
        {"context": finish_context_dict, "test_mode": bool(test_mode)},
        _queue_name=MRF_FINISH_QUEUE_NAME,
        _job_id=f"shutdown_mrf_{resolved_import_id}",
    )

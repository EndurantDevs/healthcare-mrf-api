# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

from __future__ import annotations

import asyncio
import csv
import datetime
import io
import json
import logging
import re
import secrets
import shutil
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping

import aiohttp
from aiocsv import AsyncDictReader
from aiofile import async_open
from aiofiles import open as async_text_open
from arq import Retry, create_pool
from sqlalchemy import TEXT, BigInteger, Column, Float, Integer, String

from db.connection import db
from db.models import (
    Base,
    DoctorClinicianAddress,
    EntityAddressUnified,
    GeoZipLookup,
    NPIAddress,
    NPIData,
    NPIDataTaxonomy,
    NUCCTaxonomy,
    PricingCmsPublicMeasure,
    PricingProvider,
    PricingProviderEpisodeProfile,
    PricingProviderFacilityAffiliation,
    PricingProviderPrescription,
    PricingProviderQualityDomain,
    PricingProviderQualityMeasure,
    PricingProviderQualityScore,
    PricingQppProvider,
    PricingQualityRun,
    PricingSviZcta,
    ProviderEnrichmentSummary,
)
from process.control_lifecycle import control_run_failure_guard, mark_control_run
from process.ext.utils import (
    download_it_and_save,
    ensure_database,
    get_http_client,
    get_import_schema,
    make_class,
)
from process.live_progress import enqueue_live_progress
from process.provider_quality_parts.cohort_context import (
    _build_cohort_materialization_context as _build_cohort_materialization_context_impl,
)
from process.provider_quality_parts.cohort_sql import (
    _cohort_sql_deduplicate_qpp,
    _cohort_sql_phase_1_build_features,
    _cohort_sql_phase_2_lsh_shard,
    _cohort_sql_phase_3_procedure_bucket,
    _cohort_sql_phase_4_peer_targets,
    _cohort_sql_phase_5_measure_shard,
    _cohort_sql_phase_6_domain_shard,
    _cohort_sql_phase_7_score_shard,
    _cohort_sql_shard_delete,
    _precompute_peer_estimates_sql,
)
from process.provider_quality_parts.cohort_sql_v50 import (
    provider_quality_v50_signals_table,
    v50_build_admin_signals_sql,
    v50_materialize_episode_profiles_sql,
    v50_materialize_facility_affiliations_sql,
    v50_prepare_shared_temp_sql,
)
from process.provider_quality_parts.config import (
    COHORT_MODEL_CLASS_NAMES,
    DATASET_BY_KEY,
    DATASETS,
    DEFAULT_SVI_CSV_URL,
    DOWNLOAD_RETRIES,
    IMPORT_BATCH_SIZE,
    MAT_PHASE_1_BUILD_FEATURES,
    MAT_PHASE_2_BUILD_LSH_SHARDED,
    MAT_PHASE_3_UPDATE_PROCEDURE_BUCKET,
    MAT_PHASE_4_BUILD_PEER_TARGETS,
    MAT_PHASE_5_BUILD_MEASURE_SHARDED,
    MAT_PHASE_6_BUILD_DOMAIN_SHARDED,
    MAT_PHASE_7_BUILD_SCORE_SHARDED,
    MAT_PHASE_DONE,
    MAT_PHASE_SEQUENCE,
    MAX_NPI,
    PROVIDER_QUALITY_ALLOW_DEGRADED_TEST_ONLY,
    PROVIDER_QUALITY_BENCHMARK_MODE,
    PROVIDER_QUALITY_BENCHMARK_ORDER,
    PROVIDER_QUALITY_CHUNK_TARGET_BYTES,
    PROVIDER_QUALITY_COHORT_ENABLED,
    PROVIDER_QUALITY_DEFAULT_SVI,
    PROVIDER_QUALITY_DEFER_STAGE_INDEXES,
    PROVIDER_QUALITY_DOMAIN_SHARDS,
    PROVIDER_QUALITY_DOWNLOAD_CONCURRENCY,
    PROVIDER_QUALITY_FAIL_ON_SOURCE_ERROR,
    PROVIDER_QUALITY_FINALIZE_MAX_TRIES,
    PROVIDER_QUALITY_FINISH_QUEUE_NAME,
    PROVIDER_QUALITY_FINISH_RETRY_SECONDS,
    PROVIDER_QUALITY_KEEP_WORKDIR,
    PROVIDER_QUALITY_LSH_SHARDS,
    PROVIDER_QUALITY_MATERIALIZE_SHARD_MAX_TRIES,
    PROVIDER_QUALITY_MATERIALIZE_SHARD_QUEUE_NAME,
    PROVIDER_QUALITY_MATERIALIZE_SHARDED_ENABLED,
    PROVIDER_QUALITY_MAX_YEAR,
    PROVIDER_QUALITY_MEASURE_SHARDS,
    PROVIDER_QUALITY_MIN_STATE_PEER_N,
    PROVIDER_QUALITY_MIN_YEAR,
    PROVIDER_QUALITY_MINHASH_BANDS,
    PROVIDER_QUALITY_MINHASH_NUM_PERM,
    PROVIDER_QUALITY_MINHASH_ROWS_PER_BAND,
    PROVIDER_QUALITY_MODEL_VERSION,
    PROVIDER_QUALITY_NATIONAL_MIN_PEER_N,
    PROVIDER_QUALITY_PRESERVE_PRIOR_YEARS,
    PROVIDER_QUALITY_PROCEDURE_MATCH_BANDS,
    PROVIDER_QUALITY_PROCEDURE_MATCH_THRESHOLD,
    PROVIDER_QUALITY_QUEUE_NAME,
    PROVIDER_QUALITY_REDIS_TTL_SECONDS,
    PROVIDER_QUALITY_SCORE_SHARDS,
    PROVIDER_QUALITY_SHARD_PARALLELISM,
    PROVIDER_QUALITY_SHRINKAGE_ALPHA,
    PROVIDER_QUALITY_TEST_QPP_ROWS,
    PROVIDER_QUALITY_TEST_SVI_ROWS,
    PROVIDER_QUALITY_WORKDIR,
    PROVIDER_QUALITY_YEAR_WINDOW,
    PROVIDER_QUALITY_ZIP_MAX_RADIUS_MILES,
    PROVIDER_QUALITY_ZIP_MAX_RING,
    PROVIDER_QUALITY_ZIP_MIN_PEER_N,
    PROVIDER_QUALITY_ZIP_RADIUS_STEP_MILES,
    QPP_CSV_URL_TEMPLATE,
    QPP_CSV_URLS_JSON,
    QPP_DATASET_ID,
    QPP_METASTORE_DATASET_URL,
    ROW_PROGRESS_INTERVAL_SECONDS,
    SVI_CSV_URL_TEMPLATE,
    SVI_RELEASE_YEAR,
    TEST_MAX_DOWNLOAD_BYTES,
    _benchmark_modes_for_materialization,
    _is_environment_enabled,
)
from process.provider_quality_parts.execution_helpers import (
    _count_shard_rows,
    _execute_shard_sql,
    _is_deadlock_error,
    _is_row_allowed_for_test,
    _print_row_progress,
    _push_objects_with_retry,
    _step_end,
    _step_start,
)
from process.provider_quality_parts.lifecycle import (
    _archived_identifier,
    _format_duration_compact,
    _manifest_path,
    _materialize_shard_job_id,
    _normalize_import_id,
    _normalize_run_id,
    _npi_shard_predicate,
    _read_manifest,
    _run_dir,
    _write_manifest,
)
from process.provider_quality_parts.materialize_shards import (
    _materialize_shard_task_values,
    _run_materialize_shard_job,
    provider_quality_materialize_domain_shard,
    provider_quality_materialize_lsh_shard,
    provider_quality_materialize_measure_shard,
    provider_quality_materialize_score_shard,
)
from process.provider_quality_parts.model_helpers import (
    PricingProviderQualityFeature,
    PricingProviderQualityPeerTarget,
    PricingProviderQualityProcedureLSH,
    _build_stage_suffix,
    _chunk_job_id,
    _cohort_model_classes,
    _cohort_models_present,
    _first_existing_column,
    _materialize_reporting_years,
    _model_columns,
    _optional_column_pairs,
    _resolve_optional_model,
    _serving_model_classes,
    _staging_classes,
)
from process.provider_quality_parts.normalize import (
    _normalize_zcta,
    _pick_first,
    _pick_first_ci,
    _to_float,
    _to_int,
    _to_npi,
    _to_svi_float,
)
from process.provider_quality_parts.publish_helpers import (
    _collect_stage_row_counts,
    _insert_run_metadata,
    _preserve_prior_years_in_stage,
    _publish_by_table_rename,
)
from process.provider_quality_parts.sql_helpers import (
    _provider_class_case_sql,
    _state_code_sql,
)
from process.provider_quality_parts.state import (
    _decode_redis_str,
    _get_materialize_phase,
    _get_materialize_phase_elapsed_seconds,
    _get_materialize_progress,
    _get_run_progress,
    _has_finalize_lock,
    _has_global_finalize_lock,
    _increment_total_chunks,
    _init_run_state,
    _log_materialize_phase_summary,
    _maintain_global_finalize_lock,
    _mark_chunk_done,
    _mark_chunk_done_with_retry,
    _mark_materialize_done,
    _mark_materialize_failed,
    _mat_done_key,
    _mat_failed_key,
    _mat_phase_done_set_key,
    _mat_phase_duration_key,
    _mat_phase_key,
    _mat_phase_plan_key,
    _mat_total_key,
    _record_materialize_phase_duration,
    _release_global_finalize_lock_safely,
    _reset_materialize_state,
    _safe_int,
    _set_materialize_phase,
    _state_key,
)
from process.provider_quality_parts.table_helpers import (
    _build_staging_indexes,
    _ensure_indexes,
    _index_name_for_table,
    _is_table_available,
    _row_value,
    _table_columns,
    _zip_ring_table_name,
)
from process.provider_quality_parts.v50_ingest import (
    V50_DATASET_KEYS,
    _provider_quality_facility_affil_raw_table,
    ensure_facility_affil_raw_table,
    load_v50_chunk_into_stage,
    resolve_v50_cms_sources,
)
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

_PY_YEAR_RE = re.compile(r"\b(?:PY|performance\s+year)\s*(20\d{2})\b", re.IGNORECASE)
_SVI_YEAR_RE = re.compile(r"SVI[_-]?(20\d{2})", re.IGNORECASE)


def _should_fail_on_source_error(test_mode: bool) -> bool:
    if test_mode and PROVIDER_QUALITY_ALLOW_DEGRADED_TEST_ONLY:
        return False
    return PROVIDER_QUALITY_FAIL_ON_SOURCE_ERROR


async def _mark_provider_quality_finalize_failed(run_id: str, exc: BaseException) -> None:
    if not run_id:
        return
    await mark_control_run(
        run_id,
        status="failed",
        phase_detail="provider-quality finalization failed",
        progress_message="failed",
        error={
            "code": "provider_quality_finalize_failed",
            "message": str(exc),
        },
        progress={
            "unit": "run",
            "total": 1,
            "done": 1,
            "pct": 100,
            "message": "failed",
            "phase": "provider-quality finalization failed",
        },
    )


async def _ensure_materialize_indexes(classes: dict[str, type], schema: str, *model_names: str) -> None:
    for model_name in model_names:
        model = classes.get(model_name)
        if model is None:
            continue
        await _ensure_indexes(model, schema)
        await db.status(f"ANALYZE {schema}.{model.__tablename__};")


def _provider_quality_rx_agg_table(classes: dict[str, type]) -> str:
    qpp_model = classes.get("PricingQppProvider")
    qpp_table = str(getattr(qpp_model, "__tablename__", "") or "")
    if qpp_table.startswith("pricing_qpp_provider_"):
        return qpp_table.replace("pricing_qpp_provider_", "pricing_provider_quality_rx_agg_", 1)
    return "pricing_provider_quality_rx_agg"


def _provider_quality_qpp_raw_table(classes: dict[str, type]) -> str:
    qpp_model = classes.get("PricingQppProvider")
    qpp_table = str(getattr(qpp_model, "__tablename__", "") or "")
    if qpp_table.startswith("pricing_qpp_provider_"):
        return qpp_table.replace("pricing_qpp_provider_", "pricing_qpp_provider_raw_", 1)
    return "pricing_qpp_provider_raw"


def _provider_quality_zip_ring_table(classes: dict[str, type]) -> str:
    peer_model = classes.get("PricingProviderQualityPeerTarget")
    peer_table = str(getattr(peer_model, "__tablename__", "") or "")
    if peer_table.startswith("pricing_provider_quality_peer_target_"):
        return _zip_ring_table_name(peer_table)
    return ""


def _qpp_raw_stage_model(table_name: str, schema: str) -> type:
    """Return a lightweight ORM table class for append-only raw QPP chunk staging."""
    class_name = f"PricingQppRawStage_{abs(hash((schema, table_name))) % 1000000}"
    column_by_name = {
        "__tablename__": table_name,
        "__table_args__": {"schema": schema, "extend_existing": True},
        "npi": Column(BigInteger, primary_key=True),
        "year": Column(Integer, primary_key=True),
        "chunk_id": Column(String(128)),
        "org_pac_id": Column(String(32)),
        "source_track": Column(String(32)),
        "quality_score": Column(Float),
        "cost_score": Column(Float),
        "final_score": Column(Float),
        "source": Column(String(128)),
        "raw_json_text": Column(TEXT),
    }
    return type(class_name, (Base,), column_by_name)


async def _ensure_qpp_raw_table(classes: dict[str, type], schema: str) -> str:
    raw_table = _provider_quality_qpp_raw_table(classes)
    await db.status(
        f"""
        CREATE TABLE IF NOT EXISTS {schema}.{raw_table} (
            npi BIGINT NOT NULL,
            year INTEGER NOT NULL,
            chunk_id VARCHAR(128),
            org_pac_id VARCHAR(32),
            source_track VARCHAR(32),
            quality_score DOUBLE PRECISION,
            cost_score DOUBLE PRECISION,
            final_score DOUBLE PRECISION,
            source VARCHAR(128),
            raw_json_text TEXT
        );
        """
    )
    chunk_index_name = _index_name_for_table(raw_table, f"{raw_table}_chunk_id_idx")
    await db.status(f"CREATE INDEX IF NOT EXISTS {chunk_index_name} ON {schema}.{raw_table} (chunk_id);")
    return raw_table


async def _deduplicate_qpp_stage_if_present(classes: dict[str, type], schema: str) -> None:
    """Deterministically collapse raw QPP staging rows into canonical (npi, year)."""
    qpp_model = classes.get("PricingQppProvider")
    if qpp_model is None:
        return
    raw_table = _provider_quality_qpp_raw_table(classes)
    if not await _is_table_available(schema, raw_table):
        return
    raw_count = _safe_int(await db.scalar(f"SELECT COUNT(*) FROM {schema}.{raw_table};"), 0)
    if raw_count <= 0:
        return
    from db.models.provider_profile import CMSDoctorGroupSite

    qpp_table_name = str(getattr(qpp_model, "__tablename__"))
    qpp_cols = await _table_columns(schema, qpp_table_name)
    include_org_cols = {"org_pac_id", "org_member_count"}.issubset(qpp_cols)
    dac_group_site_exists = (
        await _is_table_available(schema, CMSDoctorGroupSite.__tablename__) if include_org_cols else False
    )
    dedup_statements = _cohort_sql_deduplicate_qpp(
        schema,
        raw_table,
        qpp_table_name,
        include_org_cols=include_org_cols,
        dac_group_site_exists=dac_group_site_exists,
    )
    await _execute_shard_sql(dedup_statements)
    await db.status(f"ANALYZE {schema}.{qpp_model.__tablename__};")


async def _cleanup_temp_tables(classes: dict[str, type], schema: str) -> None:
    """Drop run-scoped temporary helper tables so zero orphan tables remain."""
    for helper_table in (
        _provider_quality_rx_agg_table(classes),
        _provider_quality_qpp_raw_table(classes),
        _provider_quality_zip_ring_table(classes),
        _provider_quality_facility_affil_raw_table(classes),
        provider_quality_v50_signals_table(classes),
    ):
        if helper_table and helper_table not in {
            "pricing_provider_quality_rx_agg",
            "pricing_qpp_provider_raw",
            "pricing_facility_affil_raw",
            "pricing_pq_v50_signals",
        }:
            try:
                await db.status(f"DROP TABLE IF EXISTS {schema}.{helper_table};")
            except Exception as exc:
                logger.warning("Failed to drop temporary table %s.%s: %r", schema, helper_table, exc)


async def _materialize_v50_enrichment(
    classes: dict[str, type],
    schema: str,
    ctx: dict[str, Any],
) -> None:
    """Materialize v5.0 facility affiliations, CMS ADMIN composite signals, and 20-episode profiles."""
    if not ctx.get("schema") or not any(
        ctx.get(key) for key in ("cms_public_measure_table", "facility_affiliation_table", "episode_profile_table")
    ):
        return
    await _analyze_or_index_stage_model(classes, schema, "PricingCmsPublicMeasure")
    raw_affil_table = ctx.get("facility_affil_raw_table") if ctx.get("facility_affil_raw_table_exists") else None
    affil_stmts = v50_materialize_facility_affiliations_sql(ctx, raw_affil_table)
    if affil_stmts:
        await _execute_shard_sql(affil_stmts)
        await _analyze_or_index_stage_model(classes, schema, "PricingProviderFacilityAffiliation")
    signals_table = provider_quality_v50_signals_table(classes)
    prep_stmts = v50_prepare_shared_temp_sql(ctx)
    sig_stmts = v50_build_admin_signals_sql(ctx, signals_table, shared_temp_ready=bool(prep_stmts))
    ep_stmts = v50_materialize_episode_profiles_sql(ctx, shared_temp_ready=bool(prep_stmts))
    combined_stmts = (*prep_stmts, *sig_stmts, *ep_stmts)
    if combined_stmts:
        await _execute_shard_sql(combined_stmts)
        if sig_stmts:
            ctx["v50_signals_table"] = signals_table
            ctx["v50_signals_table_exists"] = True
        if ep_stmts:
            await _analyze_or_index_stage_model(classes, schema, "PricingProviderEpisodeProfile")


async def _ensure_provider_quality_rx_agg_table(classes: dict[str, type], schema: str, years: tuple[int, ...]) -> None:
    if not years:
        return
    if not await _is_table_available(schema, PricingProviderPrescription.__tablename__):
        return
    table = _provider_quality_rx_agg_table(classes)
    year_values = ", ".join(str(int(year)) for year in years)
    await db.status(
        f"""
        CREATE TABLE IF NOT EXISTS {schema}.{table} (
            npi BIGINT NOT NULL,
            year INTEGER NOT NULL,
            total_rx_claims DOUBLE PRECISION NOT NULL DEFAULT 0,
            total_rx_beneficiaries DOUBLE PRECISION NOT NULL DEFAULT 0
        );
        """
    )
    existing_rows = await db.scalar(f"SELECT COUNT(*) FROM {schema}.{table};")
    if _safe_int(existing_rows) > 0:
        await db.status(f"ANALYZE {schema}.{table};")
        return
    await db.status(
        f"""
        INSERT INTO {schema}.{table} (
            npi,
            year,
            total_rx_claims,
            total_rx_beneficiaries
        )
        SELECT
            r.npi,
            r.year,
            COALESCE(SUM(COALESCE(r.total_claims, 0.0)), 0.0)::float8 AS total_rx_claims,
            COALESCE(SUM(COALESCE(r.total_benes, 0.0)), 0.0)::float8 AS total_rx_beneficiaries
        FROM {schema}.{PricingProviderPrescription.__tablename__} r
        WHERE r.year IN ({year_values})
        GROUP BY r.npi, r.year;
        """
    )
    index_name = _index_name_for_table(table, f"{table}_npi_year_idx")
    await db.status(f"CREATE UNIQUE INDEX IF NOT EXISTS {index_name} ON {schema}.{table} (npi, year);")
    await db.status(f"ANALYZE {schema}.{table};")


async def _prepare_tables(stage_suffix: str, test_mode: bool) -> tuple[dict[str, type], str]:
    db_schema = get_import_schema("HLTHPRT_DB_SCHEMA", "mrf", test_mode)
    await db.status(f"CREATE SCHEMA IF NOT EXISTS {db_schema};")
    staging_model_by_name: dict[str, type] = {}
    staging_models = _serving_model_classes()

    for model_class in staging_models:
        staged_model = make_class(model_class, stage_suffix, schema_override=db_schema)
        staging_model_by_name[model_class.__name__] = staged_model
        await db.status(f"DROP TABLE IF EXISTS {db_schema}.{staged_model.__tablename__};")
        await db.status(f"DROP TYPE IF EXISTS {db_schema}.{staged_model.__tablename__} CASCADE;")
        await db.create_table(staged_model.__table__, checkfirst=True)
        if not PROVIDER_QUALITY_DEFER_STAGE_INDEXES:
            await _ensure_indexes(staged_model, db_schema)

    raw_qpp_table = _provider_quality_qpp_raw_table(staging_model_by_name)
    await db.status(f"DROP TABLE IF EXISTS {db_schema}.{raw_qpp_table};")
    await _ensure_qpp_raw_table(staging_model_by_name, db_schema)

    raw_affil_table = _provider_quality_facility_affil_raw_table(staging_model_by_name)
    await db.status(f"DROP TABLE IF EXISTS {db_schema}.{raw_affil_table};")
    await ensure_facility_affil_raw_table(staging_model_by_name, db_schema)

    for model_class in (*staging_models, PricingQualityRun):
        await db.create_table(model_class.__table__, checkfirst=True)

    return staging_model_by_name, db_schema


async def _write_bounded_csv_response(response, path: str, max_bytes: int) -> None:
    downloaded = 0
    async with async_open(path, "wb+") as afp:
        async for chunk in response.content.iter_chunked(1024 * 1024):
            if not chunk:
                break
            remaining = max_bytes - downloaded
            if remaining <= 0:
                break
            chunk = chunk if len(chunk) <= remaining else chunk[:remaining]
            await afp.write(chunk)
            downloaded += len(chunk)
            if downloaded >= max_bytes:
                break


async def _download_csv_head(url: str, path: str, max_bytes: int) -> None:
    client = await get_http_client()
    async with client:
        async with client.get(
            url,
            timeout=aiohttp.ClientTimeout(total=600, connect=60, sock_read=600),
        ) as response:
            response.raise_for_status()
            await _write_bounded_csv_response(response, path, max_bytes)


_SOURCE_OVERRIDE_ALLOWED_FIELDS = frozenset({"url", "urls_by_year", "dataset_id", "year"})


def _parse_positive_test_cap(raw_cap: Any, *, field_name: str, minimum: int) -> int:
    if isinstance(raw_cap, bool) or not isinstance(raw_cap, int) or raw_cap < minimum:
        raise ValueError(f"{field_name} must be an integer >= {minimum}, got {raw_cap!r}")
    return raw_cap


def _parse_provider_quality_test_overrides(
    task: Mapping[str, Any],
    *,
    test_mode: bool,
) -> dict[str, int | None]:
    """Validate optional per-run provider-quality test caps and reject them outside test mode."""
    caps_by_name: dict[str, int | None] = {
        "test_qpp_rows": None,
        "test_svi_rows": None,
        "test_max_download_bytes": None,
    }
    specs = (
        ("test_qpp_rows", 10),
        ("test_svi_rows", 10),
        ("test_max_download_bytes", 1),
    )
    for field_name, minimum in specs:
        raw_cap = task.get(field_name)
        if raw_cap is None:
            continue
        if not test_mode:
            raise ValueError(f"Provider quality task override {field_name!r} requires test_mode=True.")
        caps_by_name[field_name] = _parse_positive_test_cap(raw_cap, field_name=field_name, minimum=minimum)
    return caps_by_name


def _normalize_source_override_entry(dataset_key: str, raw_entry: Any) -> dict[str, Any]:
    if isinstance(raw_entry, str):
        return {"url": raw_entry.strip()}
    if not isinstance(raw_entry, Mapping):
        raise ValueError(f"source_overrides[{dataset_key!r}] must be a URL string or mapping.")
    unknown_keys = sorted(set(raw_entry) - _SOURCE_OVERRIDE_ALLOWED_FIELDS)
    if unknown_keys:
        raise ValueError(f"source_overrides[{dataset_key!r}] has unknown field(s): {', '.join(unknown_keys)}")
    return dict(raw_entry)


def _parse_provider_quality_source_overrides(task: Mapping[str, Any]) -> dict[str, dict[str, Any]]:
    """Validate optional per-run source overrides keyed by provider-quality dataset key."""
    raw_overrides = task.get("source_overrides")
    if raw_overrides is None:
        return {}
    if not isinstance(raw_overrides, Mapping):
        raise ValueError("Provider quality task 'source_overrides' must be a mapping.")
    overrides_by_dataset: dict[str, dict[str, Any]] = {}
    for dataset_key, raw_entry in raw_overrides.items():
        if dataset_key not in DATASET_BY_KEY:
            raise ValueError(f"Unknown provider quality source_overrides dataset key: {dataset_key!r}")
        overrides_by_dataset[dataset_key] = _normalize_source_override_entry(dataset_key, raw_entry)
    return overrides_by_dataset


def _qpp_urls_by_year_map(qpp_override: Mapping[str, Any] | None = None) -> dict[int, str]:
    override_map = qpp_override.get("urls_by_year") if qpp_override else None
    if isinstance(override_map, Mapping):
        parsed_map: Any = override_map
    else:
        raw_json = str(QPP_CSV_URLS_JSON or "").strip()
        if not raw_json:
            return {}
        try:
            parsed_map = json.loads(raw_json)
        except json.JSONDecodeError:
            logger.warning("Invalid QPP CSV URLs map; ignoring map")
            return {}
    if not isinstance(parsed_map, Mapping):
        return {}
    url_by_year: dict[int, str] = {}
    for raw_year, raw_url in parsed_map.items():
        year_int = _to_int(raw_year)
        url_text = str(raw_url or "").strip()
        if year_int is not None and url_text:
            url_by_year[year_int] = url_text
    return url_by_year


def _qpp_url_for_year(year: int, qpp_override: Mapping[str, Any] | None = None) -> str:
    explicit_by_year = _qpp_urls_by_year_map(qpp_override)
    if year in explicit_by_year:
        return explicit_by_year[year]
    template = str((qpp_override or {}).get("url") or QPP_CSV_URL_TEMPLATE).strip()
    if not template:
        return ""
    if "{year}" in template:
        return template.format(year=year)
    if len(PROVIDER_QUALITY_YEAR_WINDOW) > 1 and year != max(PROVIDER_QUALITY_YEAR_WINDOW):
        return ""
    return template


def _svi_url_for_year(year: int, svi_override: Mapping[str, Any] | None = None) -> str:
    override_map = (svi_override or {}).get("urls_by_year")
    if isinstance(override_map, Mapping):
        for raw_year, raw_url in override_map.items():
            url_text = str(raw_url or "").strip()
            if _to_int(raw_year) == year and url_text:
                return url_text
    template = str((svi_override or {}).get("url") or SVI_CSV_URL_TEMPLATE).strip()
    if not template:
        return ""
    if "{year}" in template:
        return template.format(year=year)
    return template


def _extract_svi_release_year(url: str) -> int | None:
    """Return the 4-digit SVI vintage embedded in a source URL, or None when unspecified."""
    match = _SVI_YEAR_RE.search(url or "")
    return int(match.group(1)) if match else None


def _extract_metastore_py_year(dataset: Mapping[str, Any]) -> int | None:
    for field_name in ("title", "description"):
        text_val = str(dataset.get(field_name) or "")
        match = _PY_YEAR_RE.search(text_val)
        if match:
            return int(match.group(1))
    return None


def _metastore_csv_urls(dataset: Mapping[str, Any]) -> list[str]:
    distributions = dataset.get("distribution")
    if not isinstance(distributions, list):
        return []
    candidate_urls: list[str] = []
    for distribution in distributions:
        if not isinstance(distribution, Mapping):
            continue
        url = str(distribution.get("downloadURL") or "").strip()
        if not url:
            continue
        media_type = str(distribution.get("mediaType") or "").lower()
        if "csv" in media_type or url.lower().endswith(".csv"):
            candidate_urls.append(url)
    return candidate_urls


async def _fetch_qpp_metastore_url(
    year: int,
    *,
    dataset_id_override: str | None = None,
) -> tuple[str | None, int | None]:
    """Resolve the current CMS QPP CSV URL from Provider Data metastore with PY validation."""
    dataset_id = str(dataset_id_override or QPP_DATASET_ID or "").strip()
    if not dataset_id:
        return None, None
    metastore_url = QPP_METASTORE_DATASET_URL.format(dataset_id=dataset_id)
    try:
        client = await get_http_client()
        async with client:
            async with client.get(metastore_url, timeout=aiohttp.ClientTimeout(total=60)) as response:
                response.raise_for_status()
                dataset = await response.json(content_type=None)
    except Exception as exc:
        logger.warning("QPP CMS metastore lookup failed for dataset=%s: %r", dataset_id, exc)
        return None, None
    if not isinstance(dataset, Mapping):
        return None, None
    detected_py = _extract_metastore_py_year(dataset)
    if detected_py is None and len(PROVIDER_QUALITY_YEAR_WINDOW) > 1:
        logger.warning(
            "QPP CMS metastore dataset=%s omits performance year for multi-year window; skipping year=%s",
            dataset_id,
            year,
        )
        return None, None
    if detected_py is not None and detected_py != year:
        logger.warning(
            "QPP CMS metastore dataset=%s reports PY %s which does not match target year=%s; skipping",
            dataset_id,
            detected_py,
            year,
        )
        return None, detected_py
    candidate_urls = _metastore_csv_urls(dataset)
    if not candidate_urls:
        return None, detected_py
    return candidate_urls[0], detected_py


def _resolve_sources(
    test_mode: bool = False,
    *,
    source_overrides: Mapping[str, Mapping[str, Any]] | None = None,
) -> dict[str, list[dict[str, Any]]]:
    years = list(PROVIDER_QUALITY_YEAR_WINDOW)
    if test_mode and years:
        years = [max(years)]
    overrides_by_dataset = source_overrides or {}

    source_specs_by_dataset: dict[str, list[dict[str, Any]]] = {"qpp_provider": [], "svi_zcta": []}
    for year in years:
        qpp_url = _qpp_url_for_year(year, overrides_by_dataset.get("qpp_provider"))
        if qpp_url:
            source_specs_by_dataset["qpp_provider"].append(
                {
                    "url": qpp_url,
                    "reporting_year": year,
                    "dataset_title": "QPP Provider Performance",
                }
            )
        svi_url = _svi_url_for_year(year, overrides_by_dataset.get("svi_zcta"))
        if svi_url:
            source_specs_by_dataset["svi_zcta"].append(
                {
                    "url": svi_url,
                    "reporting_year": year,
                    "release_year": _extract_svi_release_year(svi_url),
                    "dataset_title": "CDC SVI ZCTA",
                }
            )
    return source_specs_by_dataset


def _explicit_task_qpp_url(year: int, qpp_override: Mapping[str, Any] | None) -> str:
    template = str((qpp_override or {}).get("url") or "").strip()
    if not template:
        return ""
    if "{year}" in template:
        return template.format(year=year)
    if len(PROVIDER_QUALITY_YEAR_WINDOW) > 1 and year != max(PROVIDER_QUALITY_YEAR_WINDOW):
        return ""
    return template


async def _resolve_qpp_year_spec(
    year: int,
    explicit_by_year: dict[int, str],
    seen_qpp_urls: set[str],
    qpp_override: Mapping[str, Any] | None = None,
) -> dict[str, Any] | None:
    if year in explicit_by_year:
        explicit_url = explicit_by_year[year]
        if explicit_url and explicit_url not in seen_qpp_urls:
            seen_qpp_urls.add(explicit_url)
            return {
                "url": explicit_url,
                "reporting_year": year,
                "dataset_title": "QPP Provider Performance",
                "resolution": "per_year_override",
            }
        return None
    task_url = _explicit_task_qpp_url(year, qpp_override)
    if task_url:
        if task_url in seen_qpp_urls:
            return None
        seen_qpp_urls.add(task_url)
        return {
            "url": task_url,
            "reporting_year": year,
            "dataset_title": "QPP Provider Performance",
            "resolution": "task_url_override",
        }
    dataset_id_override = str((qpp_override or {}).get("dataset_id") or "").strip() or None
    metastore_url, detected_py = (
        await _fetch_qpp_metastore_url(year, dataset_id_override=dataset_id_override)
        if dataset_id_override
        else await _fetch_qpp_metastore_url(year)
    )
    if metastore_url and metastore_url not in seen_qpp_urls:
        seen_qpp_urls.add(metastore_url)
        return {
            "url": metastore_url,
            "reporting_year": year,
            "performance_year": detected_py or year,
            "dataset_id": dataset_id_override or QPP_DATASET_ID,
            "dataset_title": "QPP Provider Performance",
            "resolution": "cms_metastore",
        }
    fallback_url = _qpp_url_for_year(year, qpp_override)
    if fallback_url and fallback_url not in seen_qpp_urls:
        seen_qpp_urls.add(fallback_url)
        return {
            "url": fallback_url,
            "reporting_year": year,
            "dataset_title": "QPP Provider Performance",
            "resolution": "template_fallback",
        }
    return None


async def _resolve_sources_async(
    test_mode: bool = False,
    *,
    source_overrides: Mapping[str, Mapping[str, Any]] | None = None,
) -> dict[str, list[dict[str, Any]]]:
    """Resolve QPP (preferring per-year overrides, then live CMS metastore, then template) and SVI."""
    overrides_by_dataset = source_overrides or {}
    qpp_override = overrides_by_dataset.get("qpp_provider")
    source_specs_by_dataset = _resolve_sources(test_mode=test_mode, source_overrides=overrides_by_dataset)
    explicit_by_year = _qpp_urls_by_year_map(qpp_override)
    years = (
        [max(PROVIDER_QUALITY_YEAR_WINDOW)]
        if (test_mode and PROVIDER_QUALITY_YEAR_WINDOW)
        else list(PROVIDER_QUALITY_YEAR_WINDOW)
    )

    resolved_qpp_specs: list[dict[str, Any]] = []
    seen_qpp_urls: set[str] = set()
    missing_qpp_years: list[int] = []
    for year in years:
        qpp_spec = await _resolve_qpp_year_spec(year, explicit_by_year, seen_qpp_urls, qpp_override)
        if qpp_spec is not None:
            resolved_qpp_specs.append(qpp_spec)
        else:
            missing_qpp_years.append(year)
    if missing_qpp_years and _should_fail_on_source_error(test_mode):
        raise RuntimeError(f"Failed to resolve distinct QPP source URLs for reporting year(s) {missing_qpp_years}.")
    source_specs_by_dataset["qpp_provider"] = resolved_qpp_specs
    v50_options_by_name: dict[str, Any] = {
        "py_extractor": _extract_metastore_py_year,
        "fail_on_source_error": _should_fail_on_source_error(test_mode),
    }
    if overrides_by_dataset:
        v50_options_by_name["source_overrides"] = overrides_by_dataset
    source_specs_by_dataset.update(await resolve_v50_cms_sources(years, **v50_options_by_name))
    return source_specs_by_dataset


async def _create_empty_source_file(dataset_key: str, temp_dir: str, reporting_year: int) -> str:
    Path(temp_dir).mkdir(parents=True, exist_ok=True)
    filename = f"{dataset_key}_{reporting_year}_empty.csv"
    path = str(Path(temp_dir) / filename)
    dataset = DATASET_BY_KEY[dataset_key]
    with open(path, "w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(dataset.header)
    return path


async def _download_source_file(
    dataset_key: str,
    source_spec: dict[str, Any],
    temp_dir: str,
    test_mode: bool,
    *,
    max_download_bytes: int | None = None,
) -> tuple[str, bool]:
    reporting_year = max(_safe_int(source_spec.get("reporting_year"), PROVIDER_QUALITY_MIN_YEAR), 2013)
    Path(temp_dir).mkdir(parents=True, exist_ok=True)
    filename = f"{dataset_key}_{reporting_year}.csv"
    path = str(Path(temp_dir) / filename)

    url = str(source_spec.get("url") or "").strip()
    if not url:
        msg = f"provider-quality source URL is missing: dataset={dataset_key} year={reporting_year}"
        if _should_fail_on_source_error(test_mode):
            raise RuntimeError(msg)
        logger.warning("%s; using empty fallback in degraded test mode", msg)
        return await _create_empty_source_file(dataset_key, temp_dir, reporting_year), True

    effective_max_bytes = max_download_bytes if max_download_bytes is not None else TEST_MAX_DOWNLOAD_BYTES
    for attempt in range(1, DOWNLOAD_RETRIES + 1):
        try:
            if test_mode:
                await _download_csv_head(url, path, effective_max_bytes)
            else:
                await download_it_and_save(url, path)
            return path, False
        except Retry:
            if attempt >= DOWNLOAD_RETRIES:
                break
            await asyncio.sleep(min(5 * attempt, 20))
        except Exception as exc:
            logger.warning(
                "provider-quality download failed (%s/%s) for %s: %r",
                attempt,
                DOWNLOAD_RETRIES,
                url,
                exc,
            )
            if attempt >= DOWNLOAD_RETRIES:
                break
            await asyncio.sleep(min(5 * attempt, 20))

    msg = (
        f"provider-quality source download failed after retries: dataset={dataset_key} year={reporting_year} url={url}"
    )
    if _should_fail_on_source_error(test_mode):
        raise RuntimeError(msg)
    logger.warning("%s; using empty fallback in degraded test mode", msg)
    return await _create_empty_source_file(dataset_key, temp_dir, reporting_year), True


def _provider_quality_chunk_descriptor(
    dataset_key: str,
    chunk_index: int,
    chunk_path: Path,
) -> dict[str, Any]:
    return {
        "dataset_key": dataset_key,
        "chunk_index": chunk_index,
        "chunk_path": str(chunk_path),
    }


def _write_provider_quality_chunk(
    dataset_key: str,
    chunks_dir: Path,
    header_fields: list[str],
    chunk_records: list[list[str]],
    chunk_index: int,
) -> dict[str, Any]:
    """Write one CSV-record-safe provider-quality chunk and return its descriptor."""
    chunk_path = chunks_dir / f"chunk_{chunk_index:05d}.csv"
    with open(chunk_path, "w", encoding="utf-8", newline="") as out_handle:
        writer = csv.writer(out_handle)
        writer.writerow(header_fields)
        writer.writerows(chunk_records)
    return _provider_quality_chunk_descriptor(dataset_key, chunk_index, chunk_path)


async def _split_source_into_chunks(
    dataset_key: str,
    source_path: str,
    chunks_dir: Path,
    test_mode: bool,
    *,
    row_limit_override: int | None = None,
) -> list[dict[str, Any]]:
    """Split a provider-quality CSV into bounded record-safe import chunks."""
    chunks_dir.mkdir(parents=True, exist_ok=True)
    dataset = DATASET_BY_KEY.get(dataset_key)
    row_limit = row_limit_override if row_limit_override is not None else (dataset.row_limit_test if dataset else 5000)

    chunks: list[dict[str, Any]] = []
    chunk_records: list[list[str]] = []
    chunk_bytes = 0
    chunk_index = 0

    with open(source_path, "r", encoding="utf-8-sig", newline="") as src_handle:
        reader = csv.reader(src_handle)
        header_fields = next(reader, None)
        if not header_fields:
            return []
        row_number = 0
        accepted = 0

        for csv_fields in reader:
            row_number += 1
            if test_mode:
                if not _is_row_allowed_for_test(row_number):
                    continue
                if accepted >= row_limit:
                    break

            chunk_records.append(csv_fields)
            chunk_bytes += sum(len(field.encode("utf-8", errors="ignore")) + 1 for field in csv_fields) + 1
            accepted += 1
            if chunk_bytes >= PROVIDER_QUALITY_CHUNK_TARGET_BYTES:
                chunks.append(
                    _write_provider_quality_chunk(dataset_key, chunks_dir, header_fields, chunk_records, chunk_index)
                )
                chunk_records = []
                chunk_bytes = 0
                chunk_index += 1
        if chunk_records:
            chunks.append(
                _write_provider_quality_chunk(dataset_key, chunks_dir, header_fields, chunk_records, chunk_index)
            )
    return chunks


def _extract_qpp_score(csv_row: dict[str, Any], *keys: str) -> float | None:
    raw_val = _pick_first_ci(csv_row, *keys)
    if isinstance(raw_val, str):
        cleaned = raw_val.strip()
        if cleaned.endswith("%"):
            cleaned = cleaned[:-1]
        raw_val = cleaned
    score_val = _to_float(raw_val)
    if score_val is not None and (score_val < 0.0 or score_val > 100.0):
        return None
    return score_val


_QPP_NPI_FIELDS = (
    "npi",
    "clinician_npi",
    "clinician npi",
    "organization_npi",
    "group_practice_npi",
)
_QPP_YEAR_FIELDS = (
    "year",
    "performance_year",
    "performance year",
    "reporting_year",
    "reporting year",
)
_QPP_ORG_PAC_FIELDS = (
    "org_pac_id",
    "org pac id",
    "facility_affiliations_certification_number",
    "group_pac_id",
)
_QPP_SOURCE_TRACK_FIELDS = (
    "source",
    "attribution_type",
    "reporting_source",
    "submission_type",
)
_QPP_SCORE_FIELDS = {
    "quality_score": (
        "quality_score",
        "quality score",
        "quality",
        "quality_percent",
        "quality_category_score",
        "quality category score",
        "quality_performance_category_score",
        "quality performance category score",
    ),
    "cost_score": (
        "cost_score",
        "cost score",
        "cost",
        "cost_percent",
        "cost_category_score",
        "cost category score",
        "cost_performance_category_score",
        "cost performance category score",
    ),
    "final_score": (
        "final_score",
        "final score",
        "final",
        "final_percent",
        "final_mips_score",
        "final mips score",
        "finalscore",
        "final score performance year",
    ),
}


def _normalize_qpp_source_track(raw_source: Any) -> str:
    normalized = str(raw_source or "").strip().lower()
    if not normalized:
        return "unknown"
    if "apm" in normalized:
        return "apm"
    if "individual" in normalized:
        return "individual"
    if "virtual" in normalized:
        return "virtual_group"
    if "subgroup" in normalized:
        return "subgroup"
    if "group" in normalized:
        return "group"
    return "unknown"


def _qpp_entry(
    qpp_csv_fields: dict[str, Any],
    reporting_year: int,
) -> dict[str, Any] | None:
    npi = _to_npi(_pick_first_ci(qpp_csv_fields, *_QPP_NPI_FIELDS))
    if npi is None:
        return None
    year = _to_int(_pick_first_ci(qpp_csv_fields, *_QPP_YEAR_FIELDS))
    if year is not None and year != reporting_year:
        return None
    raw_org_pac = _pick_first_ci(qpp_csv_fields, *_QPP_ORG_PAC_FIELDS)
    org_pac_id = str(raw_org_pac).strip()[:32] if raw_org_pac not in (None, "") else None
    source_track = _normalize_qpp_source_track(_pick_first_ci(qpp_csv_fields, *_QPP_SOURCE_TRACK_FIELDS))
    return {
        "npi": npi,
        "year": max(year or reporting_year, 2013),
        "org_pac_id": org_pac_id,
        "source_track": source_track,
        **{
            score_name: _extract_qpp_score(qpp_csv_fields, *source_fields)
            for score_name, source_fields in _QPP_SCORE_FIELDS.items()
        },
        "raw_json_text": json.dumps(
            {str(key): value for key, value in qpp_csv_fields.items()},
            ensure_ascii=True,
            sort_keys=True,
        ),
        "updated_at": datetime.datetime.utcnow(),
    }


def _qpp_raw_entry_projection(
    qpp_entry: Mapping[str, Any],
    *,
    chunk_id: str | None = None,
) -> dict[str, Any]:
    return {
        "npi": qpp_entry["npi"],
        "year": qpp_entry["year"],
        "chunk_id": chunk_id,
        "org_pac_id": qpp_entry.get("org_pac_id"),
        "source_track": qpp_entry.get("source_track"),
        "quality_score": qpp_entry.get("quality_score"),
        "cost_score": qpp_entry.get("cost_score"),
        "final_score": qpp_entry.get("final_score"),
        "source": qpp_entry.get("source") or "cms_qpp_ec_score",
        "raw_json_text": qpp_entry.get("raw_json_text"),
    }


async def _flush_qpp_entries(
    qpp_entries: list[dict[str, Any]],
    qpp_cls: type,
    *,
    is_raw_append: bool = False,
    chunk_id: str | None = None,
) -> None:
    if not qpp_entries:
        return
    if is_raw_append:
        raw_qpp_entries = [_qpp_raw_entry_projection(entry, chunk_id=chunk_id) for entry in qpp_entries]
        await _push_objects_with_retry(raw_qpp_entries, qpp_cls, rewrite=False, use_copy=True)
    else:
        entry_by_identity = {(entry.get("npi"), entry.get("year")): entry for entry in qpp_entries}
        await _push_objects_with_retry(list(entry_by_identity.values()), qpp_cls)
    qpp_entries.clear()


def _missing_svi_zcta_example(svi_csv_fields: dict[str, Any]) -> str:
    zcta_field_by_name = {
        "FIPS": svi_csv_fields.get("FIPS"),
        "LOCATION": svi_csv_fields.get("LOCATION"),
        "ZCTA": svi_csv_fields.get("ZCTA"),
        "ZCTA5": svi_csv_fields.get("ZCTA5"),
        "ZIP": svi_csv_fields.get("ZIP"),
    }
    present_zcta_field_by_name = {
        key: field_value for key, field_value in zcta_field_by_name.items() if field_value not in (None, "")
    }
    if not present_zcta_field_by_name:
        present_zcta_field_by_name = {"keys": list(svi_csv_fields.keys())[:6]}
    return json.dumps(present_zcta_field_by_name, ensure_ascii=True)[:220]


async def _load_qpp_rows(
    path: str,
    qpp_cls: type,
    reporting_year: int,
    test_mode: bool,
    *,
    is_raw_append: bool = False,
    chunk_id: str | None = None,
    test_row_limit: int | None = None,
) -> None:
    """Load normalized QPP provider rows from one source artifact."""
    qpp_entries: list[dict[str, Any]] = []
    accepted = 0
    effective_row_limit = test_row_limit if test_row_limit is not None else PROVIDER_QUALITY_TEST_QPP_ROWS
    progress_start = time.monotonic()
    progress_last = progress_start

    async with async_text_open(path, "r", encoding="utf-8-sig", newline="") as handle:
        reader = AsyncDictReader(handle)
        row_number = 0
        async for qpp_csv_fields in reader:
            row_number += 1
            now = time.monotonic()
            if now - progress_last >= ROW_PROGRESS_INTERVAL_SECONDS:
                _print_row_progress("qpp_provider", row_number, accepted, progress_start)
                progress_last = now

            qpp_entry = _qpp_entry(qpp_csv_fields, reporting_year)
            if qpp_entry is None:
                continue
            qpp_entries.append(qpp_entry)
            accepted += 1
            if len(qpp_entries) >= IMPORT_BATCH_SIZE:
                await _flush_qpp_entries(qpp_entries, qpp_cls, is_raw_append=is_raw_append, chunk_id=chunk_id)

            if test_mode and accepted >= effective_row_limit:
                break

    await _flush_qpp_entries(qpp_entries, qpp_cls, is_raw_append=is_raw_append, chunk_id=chunk_id)
    _print_row_progress("qpp_provider", row_number, accepted, progress_start, final=True)


def _svi_entry(
    svi_csv_fields: Mapping[str, Any],
    reporting_year: int,
    *,
    release_year: int | None = None,
) -> dict[str, Any] | None:
    zcta = _normalize_zcta(
        _pick_first(
            svi_csv_fields,
            "zcta",
            "ZCTA",
            "ZCTA5",
            "ZIP",
            "zip",
            "FIPS",
            "fips",
            "LOCATION",
            "location",
        )
    )
    if not zcta:
        return None
    csv_vintage_year = _to_int(_pick_first(svi_csv_fields, "year", "Year"))
    resolved_release_year = release_year if release_year is not None else (csv_vintage_year or SVI_RELEASE_YEAR)
    return {
        "zcta": zcta,
        "year": max(int(reporting_year), 2013),
        "release_year": resolved_release_year,
        "svi_overall": _to_svi_float(_pick_first(svi_csv_fields, "svi_overall", "RPL_THEMES", "SVI Overall")),
        "svi_socioeconomic": _to_svi_float(
            _pick_first(svi_csv_fields, "svi_socioeconomic", "RPL_THEME1", "SVI Theme 1")
        ),
        "svi_household": _to_svi_float(_pick_first(svi_csv_fields, "svi_household", "RPL_THEME2", "SVI Theme 2")),
        "svi_minority": _to_svi_float(_pick_first(svi_csv_fields, "svi_minority", "RPL_THEME3", "SVI Theme 3")),
        "svi_housing": _to_svi_float(_pick_first(svi_csv_fields, "svi_housing", "RPL_THEME4", "SVI Theme 4")),
        "updated_at": datetime.datetime.utcnow(),
    }


async def _flush_svi_entries(svi_entries: list[dict[str, Any]], svi_cls: type) -> None:
    if not svi_entries:
        return
    svi_entry_by_identity = {(svi_entry.get("zcta"), svi_entry.get("year")): svi_entry for svi_entry in svi_entries}
    await _push_objects_with_retry(list(svi_entry_by_identity.values()), svi_cls)
    svi_entries.clear()


def _log_svi_ingest_summary(
    path: str,
    reporting_year: int,
    row_number: int,
    accepted: int,
    skipped_missing_zcta: int,
    header_keys: tuple[str, ...],
    missing_zcta_examples: list[str],
) -> None:
    logger.info(
        "SVI ingest summary: path=%s year=%s parsed=%s accepted=%s skipped_missing_zcta=%s",
        path,
        reporting_year,
        row_number,
        accepted,
        skipped_missing_zcta,
    )
    if accepted == 0:
        logger.warning(
            "SVI ingest accepted=0: path=%s year=%s header_keys=%s missing_zcta_examples=%s",
            path,
            reporting_year,
            ",".join(header_keys[:12]),
            " | ".join(missing_zcta_examples) if missing_zcta_examples else "none",
        )


async def _load_svi_rows(
    path: str,
    svi_cls: type,
    reporting_year: int,
    test_mode: bool,
    *,
    release_year: int | None = None,
    test_row_limit: int | None = None,
) -> None:
    """Load sanitized social-vulnerability rows from one source artifact."""
    svi_entries: list[dict[str, Any]] = []
    accepted = 0
    effective_row_limit = test_row_limit if test_row_limit is not None else PROVIDER_QUALITY_TEST_SVI_ROWS
    skipped_missing_zcta = 0
    header_keys: tuple[str, ...] = ()
    missing_zcta_examples: list[str] = []
    progress_start = time.monotonic()
    progress_last = progress_start
    row_number = 0
    async with async_text_open(path, "r", encoding="utf-8-sig", newline="") as handle:
        async for svi_csv_fields in AsyncDictReader(handle):
            row_number += 1
            if row_number == 1:
                header_keys = tuple(str(key) for key in svi_csv_fields.keys())
            if time.monotonic() - progress_last >= ROW_PROGRESS_INTERVAL_SECONDS:
                _print_row_progress("svi_zcta", row_number, accepted, progress_start)
                progress_last = time.monotonic()
            svi_entry_by_field = _svi_entry(svi_csv_fields, reporting_year, release_year=release_year)
            if svi_entry_by_field is None:
                skipped_missing_zcta += 1
                if len(missing_zcta_examples) < 3:
                    missing_zcta_examples.append(_missing_svi_zcta_example(svi_csv_fields))
                continue
            svi_entries.append(svi_entry_by_field)
            accepted += 1
            if len(svi_entries) >= IMPORT_BATCH_SIZE:
                await _flush_svi_entries(svi_entries, svi_cls)
            if test_mode and accepted >= effective_row_limit:
                break
    await _flush_svi_entries(svi_entries, svi_cls)
    _print_row_progress("svi_zcta", row_number, accepted, progress_start, final=True)
    _log_svi_ingest_summary(
        path, reporting_year, row_number, accepted, skipped_missing_zcta, header_keys, missing_zcta_examples
    )


async def _build_cohort_materialization_context(classes: dict[str, type], schema: str) -> dict[str, Any]:
    return await _build_cohort_materialization_context_impl(
        classes,
        schema,
        table_exists=_is_table_available,
        table_columns=_table_columns,
    )


async def _materialize_quality_rows_cohort(
    classes: dict[str, type],
    schema: str,
    run_id: str,
    *,
    reporting_years: tuple[int, ...] | None = None,
) -> None:
    years = tuple(reporting_years) if reporting_years else tuple(PROVIDER_QUALITY_YEAR_WINDOW)
    await _ensure_provider_quality_rx_agg_table(classes, schema, years)
    await _deduplicate_qpp_stage_if_present(classes, schema)
    ctx = await _build_cohort_materialization_context(classes, schema)
    ctx["reporting_years"] = years

    for table_key in (
        "feature_table",
        "lsh_table",
        "peer_target_table",
        "measure_table",
        "domain_table",
        "score_table",
    ):
        await db.status(f"TRUNCATE TABLE {schema}.{ctx[table_key]};")

    await _execute_shard_sql(_cohort_sql_phase_1_build_features(ctx))
    await db.status(f"ANALYZE {schema}.{ctx['feature_table']};")
    await _execute_shard_sql(_cohort_sql_phase_4_peer_targets(ctx))
    await db.status(f"ANALYZE {schema}.{ctx['peer_target_table']};")
    await _materialize_v50_enrichment(classes, schema, ctx)

    for year in years:
        shard_parameter_map = {"year": year, "shard_id": 0, "shard_count": 1}
        await _execute_shard_sql(
            (_cohort_sql_shard_delete(schema, ctx["measure_table"]), _cohort_sql_phase_5_measure_shard(ctx)),
            **shard_parameter_map,
        )
        await _execute_shard_sql(
            (_cohort_sql_shard_delete(schema, ctx["domain_table"]), _cohort_sql_phase_6_domain_shard(ctx)),
            **shard_parameter_map,
        )
        await _execute_shard_sql(
            (_cohort_sql_shard_delete(schema, ctx["score_table"]), _cohort_sql_phase_7_score_shard(ctx)),
            run_id=run_id,
            **shard_parameter_map,
        )

    precompute_est_sql = _precompute_peer_estimates_sql(ctx)
    if precompute_est_sql:
        await _execute_shard_sql(precompute_est_sql)
        await db.status(f"ANALYZE {schema}.{ctx['peer_target_table']};")


async def _materialize_quality_rows(
    classes: dict[str, type],
    schema: str,
    run_id: str,
    *,
    reporting_years: tuple[int, ...] | None = None,
) -> None:
    """Materialize provider-quality rows using the configured cohort mode."""
    target_years = tuple(reporting_years) if reporting_years else tuple(PROVIDER_QUALITY_YEAR_WINDOW)
    if PROVIDER_QUALITY_COHORT_ENABLED and _cohort_models_present(classes):
        await _materialize_quality_rows_cohort(classes, schema, run_id, reporting_years=target_years)
        return
    await _deduplicate_qpp_stage_if_present(classes, schema)
    if PROVIDER_QUALITY_COHORT_ENABLED and not _cohort_models_present(classes):
        logger.warning(
            "Provider-quality cohort mode requested, but cohort models are unavailable; using legacy geo-only materialization",
        )

    year_list_sql = ", ".join(str(int(year)) for year in target_years)
    qpp_table = classes["PricingQppProvider"].__tablename__
    svi_table = classes["PricingSviZcta"].__tablename__
    rx_table = PricingProviderPrescription.__tablename__
    geo_zip_table = GeoZipLookup.__tablename__
    measure_table = classes["PricingProviderQualityMeasure"].__tablename__
    domain_table = classes["PricingProviderQualityDomain"].__tablename__
    score_table = classes["PricingProviderQualityScore"].__tablename__
    rx_table_exists = await _is_table_available(schema, rx_table)
    geo_zip_table_exists = await _is_table_available(schema, geo_zip_table)
    if rx_table_exists:
        provider_rx_cte = f"""
        provider_rx AS (
            SELECT
                r.npi,
                r.year,
                COALESCE(SUM(COALESCE(r.total_claims, 0.0)), 0.0)::float8 AS total_rx_claims,
                COALESCE(SUM(COALESCE(r.total_benes, 0.0)), 0.0)::float8 AS total_rx_beneficiaries
            FROM {schema}.{rx_table} r
            WHERE r.year IN ({year_list_sql})
            GROUP BY r.npi, r.year
        ),
        """
    else:
        provider_rx_cte = """
        provider_rx AS (
            SELECT
                NULL::bigint AS npi,
                NULL::int AS year,
                0.0::float8 AS total_rx_claims,
                0.0::float8 AS total_rx_beneficiaries
            WHERE FALSE
        ),
        """
    if geo_zip_table_exists:
        geo_zip_cte = f"""
        geo_zip_coords AS (
            SELECT
                z.zip_code::varchar AS zip5,
                z.latitude::float8 AS latitude,
                z.longitude::float8 AS longitude
            FROM {schema}.{geo_zip_table} z
            WHERE z.latitude IS NOT NULL
              AND z.longitude IS NOT NULL
        ),
        """
    else:
        geo_zip_cte = """
        geo_zip_coords AS (
            SELECT
                NULL::varchar AS zip5,
                NULL::float8 AS latitude,
                NULL::float8 AS longitude
            WHERE FALSE
        ),
        """
    benchmark_modes = _benchmark_modes_for_materialization(PROVIDER_QUALITY_BENCHMARK_MODE)
    benchmark_mode_values = ",\n                ".join(f"('{mode}'::varchar)" for mode in benchmark_modes)

    await db.status(f"TRUNCATE TABLE {schema}.{measure_table};")
    await db.status(f"TRUNCATE TABLE {schema}.{domain_table};")
    await db.status(f"TRUNCATE TABLE {schema}.{score_table};")

    await db.status(
        f"""
        INSERT INTO {schema}.{measure_table}
        (
            npi,
            year,
            benchmark_mode,
            measure_id,
            domain,
            observed,
            target,
            risk_ratio,
            ci75_low,
            ci75_high,
            ci90_low,
            ci90_high,
            evidence_n,
            peer_group,
            direction,
            source,
            updated_at
        )
        WITH provider_base AS (
            SELECT
                p.npi,
                p.year,
                p.zip5,
                UPPER(NULLIF(TRIM(COALESCE(p.state, '')), ''))::varchar AS state_key,
                COALESCE(p.total_services, 0.0)::float8 AS total_services,
                COALESCE(p.total_beneficiaries, 0.0)::float8 AS total_beneficiaries,
                COALESCE(p.total_allowed_amount, 0.0)::float8 AS total_allowed_amount,
                CASE
                    WHEN COALESCE(p.total_beneficiaries, 0.0) > 0
                    THEN COALESCE(p.total_services, 0.0)::float8 / NULLIF(COALESCE(p.total_beneficiaries, 0.0), 0.0)
                    ELSE NULL
                END AS utilization_rate
            FROM {schema}.{PricingProvider.__tablename__} p
            WHERE p.year IN ({year_list_sql})
        ),
        {provider_rx_cte}
        {geo_zip_cte}
        provider_plus AS (
            SELECT
                b.npi,
                b.year,
                NULLIF(TRIM(COALESCE(b.zip5, '')), '')::varchar AS zip5,
                b.state_key,
                b.total_services,
                b.total_beneficiaries,
                b.total_allowed_amount,
                b.utilization_rate,
                COALESCE(q.quality_score, NULL) AS qpp_quality_score,
                COALESCE(q.cost_score, NULL) AS qpp_cost_score,
                COALESCE(rx.total_rx_claims, 0.0)::float8 AS total_rx_claims,
                COALESCE(rx.total_rx_beneficiaries, 0.0)::float8 AS total_rx_beneficiaries,
                CASE
                    WHEN s.svi_overall BETWEEN 0.0 AND 1.0 THEN s.svi_overall
                    ELSE {PROVIDER_QUALITY_DEFAULT_SVI}
                END AS svi_overall,
                b.utilization_rate AS utilization_adjusted,
                CASE
                    WHEN b.total_beneficiaries > 0
                    THEN b.total_allowed_amount / NULLIF(b.total_beneficiaries, 0.0)
                    ELSE NULL
                END AS cost_adjusted,
                CASE
                    WHEN COALESCE(rx.total_rx_beneficiaries, 0.0) > 0
                    THEN COALESCE(rx.total_rx_claims, 0.0)::float8 / NULLIF(COALESCE(rx.total_rx_beneficiaries, 0.0), 0.0)
                    ELSE NULL
                END AS rx_claim_rate
            FROM provider_base b
            LEFT JOIN {schema}.{qpp_table} q
              ON q.npi = b.npi
             AND q.year = b.year
            LEFT JOIN provider_rx rx
              ON rx.npi = b.npi
             AND rx.year = b.year
            LEFT JOIN {schema}.{svi_table} s
              ON s.zcta = b.zip5
             AND s.year = b.year
        ),
        peers_national AS (
            SELECT
                year,
                COUNT(*)::int AS peer_n,
                AVG(NULLIF(utilization_adjusted, 0.0)) AS target_appropriateness,
                AVG(NULLIF(cost_adjusted, 0.0)) AS target_cost,
                AVG(NULLIF(qpp_quality_score, 0.0)) AS target_effectiveness,
                AVG(NULLIF(qpp_cost_score, 0.0)) AS target_qpp_cost,
                AVG(NULLIF(rx_claim_rate, 0.0)) AS target_rx_appropriateness
            FROM provider_plus
            GROUP BY year
        ),
        peers_state AS (
            SELECT
                year,
                state_key,
                COUNT(*)::int AS peer_n,
                AVG(NULLIF(utilization_adjusted, 0.0)) AS target_appropriateness,
                AVG(NULLIF(cost_adjusted, 0.0)) AS target_cost,
                AVG(NULLIF(qpp_quality_score, 0.0)) AS target_effectiveness,
                AVG(NULLIF(qpp_cost_score, 0.0)) AS target_qpp_cost,
                AVG(NULLIF(rx_claim_rate, 0.0)) AS target_rx_appropriateness
            FROM provider_plus
            WHERE state_key IS NOT NULL
            GROUP BY year, state_key
        ),
        peers_zip_exact AS (
            SELECT
                year,
                zip5,
                state_key,
                COUNT(*)::int AS peer_n,
                AVG(NULLIF(utilization_adjusted, 0.0)) AS target_appropriateness,
                AVG(NULLIF(cost_adjusted, 0.0)) AS target_cost,
                AVG(NULLIF(qpp_quality_score, 0.0)) AS target_effectiveness,
                AVG(NULLIF(qpp_cost_score, 0.0)) AS target_qpp_cost,
                AVG(NULLIF(rx_claim_rate, 0.0)) AS target_rx_appropriateness
            FROM provider_plus
            WHERE zip5 IS NOT NULL
              AND state_key IS NOT NULL
            GROUP BY year, zip5, state_key
        ),
        zip_neighbor_candidates AS (
            SELECT
                a.year,
                a.zip5 AS anchor_zip5,
                a.state_key AS anchor_state_key,
                b.zip5 AS neighbor_zip5,
                b.peer_n,
                b.target_appropriateness,
                b.target_cost,
                b.target_effectiveness,
                b.target_qpp_cost,
                b.target_rx_appropriateness,
                (
                    69.0 * SQRT(
                        POWER(za.latitude - zb.latitude, 2)
                        + POWER(
                            (za.longitude - zb.longitude) * COS(RADIANS((za.latitude + zb.latitude) / 2.0)),
                            2
                        )
                    )
                )::float8 AS distance_miles
            FROM peers_zip_exact a
            JOIN peers_zip_exact b
              ON b.year = a.year
             AND b.state_key = a.state_key
            JOIN geo_zip_coords za
              ON za.zip5 = a.zip5
            JOIN geo_zip_coords zb
              ON zb.zip5 = b.zip5
             AND ABS(za.latitude - zb.latitude) <= ({PROVIDER_QUALITY_ZIP_MAX_RADIUS_MILES} / 69.0)
        ),
        zip_neighbor_filtered AS (
            SELECT
                year,
                anchor_zip5,
                anchor_state_key,
                neighbor_zip5,
                peer_n,
                target_appropriateness,
                target_cost,
                target_effectiveness,
                target_qpp_cost,
                target_rx_appropriateness,
                CASE
                    WHEN anchor_zip5 = neighbor_zip5 THEN 0
                    ELSE LEAST(
                        {PROVIDER_QUALITY_ZIP_MAX_RING},
                        GREATEST(
                            1,
                            CEIL(distance_miles / {PROVIDER_QUALITY_ZIP_RADIUS_STEP_MILES})::int
                        )
                    )
                END AS ring
            FROM zip_neighbor_candidates
            WHERE distance_miles <= {PROVIDER_QUALITY_ZIP_MAX_RADIUS_MILES}
        ),
        zip_ring_rollup AS (
            SELECT
                year,
                anchor_zip5,
                anchor_state_key,
                ring,
                SUM(peer_n)::int AS ring_peer_n,
                SUM(COALESCE(target_appropriateness, 1.0) * peer_n)::float8 AS ring_appropr_weighted,
                SUM(COALESCE(target_cost, 1.0) * peer_n)::float8 AS ring_cost_weighted,
                SUM(COALESCE(target_effectiveness, 1.0) * peer_n)::float8 AS ring_effect_weighted,
                SUM(COALESCE(target_qpp_cost, 1.0) * peer_n)::float8 AS ring_qpp_cost_weighted,
                SUM(COALESCE(target_rx_appropriateness, 1.0) * peer_n)::float8 AS ring_rx_appropr_weighted
            FROM zip_neighbor_filtered
            GROUP BY year, anchor_zip5, anchor_state_key, ring
        ),
        zip_cumulative AS (
            SELECT
                year,
                anchor_zip5,
                anchor_state_key,
                ring,
                SUM(ring_peer_n) OVER w::int AS cum_peer_n,
                SUM(ring_appropr_weighted) OVER w::float8 AS cum_appropr_weighted,
                SUM(ring_cost_weighted) OVER w::float8 AS cum_cost_weighted,
                SUM(ring_effect_weighted) OVER w::float8 AS cum_effect_weighted,
                SUM(ring_qpp_cost_weighted) OVER w::float8 AS cum_qpp_cost_weighted,
                SUM(ring_rx_appropr_weighted) OVER w::float8 AS cum_rx_appropr_weighted
            FROM zip_ring_rollup
            WINDOW w AS (
                PARTITION BY year, anchor_zip5
                ORDER BY ring
                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
            )
        ),
        zip_choice AS (
            SELECT DISTINCT ON (year, anchor_zip5)
                year,
                anchor_zip5 AS zip5,
                anchor_state_key AS state_key,
                ring AS selected_ring,
                cum_peer_n AS peer_n,
                (cum_appropr_weighted / NULLIF(cum_peer_n, 0))::float8 AS target_appropriateness,
                (cum_cost_weighted / NULLIF(cum_peer_n, 0))::float8 AS target_cost,
                (cum_effect_weighted / NULLIF(cum_peer_n, 0))::float8 AS target_effectiveness,
                (cum_qpp_cost_weighted / NULLIF(cum_peer_n, 0))::float8 AS target_qpp_cost,
                (cum_rx_appropr_weighted / NULLIF(cum_peer_n, 0))::float8 AS target_rx_appropriateness
            FROM zip_cumulative
            WHERE cum_peer_n >= {PROVIDER_QUALITY_ZIP_MIN_PEER_N}
            ORDER BY year, anchor_zip5, ring
        ),
        benchmark_modes AS (
            SELECT v.benchmark_mode
            FROM (
                VALUES
                {benchmark_mode_values}
            ) AS v(benchmark_mode)
        ),
        measure_inputs AS (
            SELECT
                p.npi,
                p.year,
                bm.benchmark_mode,
                p.total_services,
                p.total_beneficiaries,
                p.utilization_adjusted,
                p.cost_adjusted,
                p.qpp_quality_score,
                p.qpp_cost_score,
                p.rx_claim_rate,
                CASE
                    WHEN bm.benchmark_mode = 'zip' AND COALESCE(zc.peer_n, 0) >= {PROVIDER_QUALITY_ZIP_MIN_PEER_N}
                    THEN zc.target_appropriateness
                    WHEN bm.benchmark_mode IN ('state', 'zip') AND COALESCE(ps.peer_n, 0) >= {PROVIDER_QUALITY_MIN_STATE_PEER_N}
                    THEN ps.target_appropriateness
                    ELSE pn.target_appropriateness
                END AS target_appropriateness,
                CASE
                    WHEN bm.benchmark_mode = 'zip' AND COALESCE(zc.peer_n, 0) >= {PROVIDER_QUALITY_ZIP_MIN_PEER_N}
                    THEN zc.target_cost
                    WHEN bm.benchmark_mode IN ('state', 'zip') AND COALESCE(ps.peer_n, 0) >= {PROVIDER_QUALITY_MIN_STATE_PEER_N}
                    THEN ps.target_cost
                    ELSE pn.target_cost
                END AS target_cost,
                CASE
                    WHEN bm.benchmark_mode = 'zip' AND COALESCE(zc.peer_n, 0) >= {PROVIDER_QUALITY_ZIP_MIN_PEER_N}
                    THEN zc.target_effectiveness
                    WHEN bm.benchmark_mode IN ('state', 'zip') AND COALESCE(ps.peer_n, 0) >= {PROVIDER_QUALITY_MIN_STATE_PEER_N}
                    THEN ps.target_effectiveness
                    ELSE pn.target_effectiveness
                END AS target_effectiveness,
                CASE
                    WHEN bm.benchmark_mode = 'zip' AND COALESCE(zc.peer_n, 0) >= {PROVIDER_QUALITY_ZIP_MIN_PEER_N}
                    THEN zc.target_qpp_cost
                    WHEN bm.benchmark_mode IN ('state', 'zip') AND COALESCE(ps.peer_n, 0) >= {PROVIDER_QUALITY_MIN_STATE_PEER_N}
                    THEN ps.target_qpp_cost
                    ELSE pn.target_qpp_cost
                END AS target_qpp_cost,
                CASE
                    WHEN bm.benchmark_mode = 'zip' AND COALESCE(zc.peer_n, 0) >= {PROVIDER_QUALITY_ZIP_MIN_PEER_N}
                    THEN zc.target_rx_appropriateness
                    WHEN bm.benchmark_mode IN ('state', 'zip') AND COALESCE(ps.peer_n, 0) >= {PROVIDER_QUALITY_MIN_STATE_PEER_N}
                    THEN ps.target_rx_appropriateness
                    ELSE pn.target_rx_appropriateness
                END AS target_rx_appropriateness,
                CASE
                    WHEN bm.benchmark_mode = 'zip'
                         AND COALESCE(zc.peer_n, 0) >= {PROVIDER_QUALITY_ZIP_MIN_PEER_N}
                         AND p.zip5 IS NOT NULL
                         AND COALESCE(zc.selected_ring, 0) = 0
                    THEN ('zip:' || p.zip5)
                    WHEN bm.benchmark_mode = 'zip'
                         AND COALESCE(zc.peer_n, 0) >= {PROVIDER_QUALITY_ZIP_MIN_PEER_N}
                         AND p.zip5 IS NOT NULL
                    THEN ('zip_ring:' || p.zip5 || ':' || 'r' || zc.selected_ring::varchar)
                    WHEN bm.benchmark_mode IN ('state', 'zip')
                         AND COALESCE(ps.peer_n, 0) >= {PROVIDER_QUALITY_MIN_STATE_PEER_N}
                         AND p.state_key IS NOT NULL
                    THEN ('state:' || p.state_key)
                    ELSE 'national'
                END::varchar AS peer_group,
                GREATEST(COALESCE(p.total_beneficiaries, 0.0), 1.0) AS evidence_n_claims,
                GREATEST(COALESCE(p.total_rx_beneficiaries, 0.0), 1.0) AS evidence_n_rx
            FROM provider_plus p
            CROSS JOIN benchmark_modes bm
            JOIN peers_national pn ON pn.year = p.year
            LEFT JOIN peers_state ps ON ps.year = p.year AND ps.state_key = p.state_key
            LEFT JOIN zip_choice zc ON zc.year = p.year AND zc.zip5 = p.zip5
        ),
        expanded AS (
            SELECT
                npi, year, benchmark_mode,
                'appropriateness_utilization'::varchar AS measure_id,
                'appropriateness'::varchar AS domain,
                utilization_adjusted::float8 AS observed_value,
                target_appropriateness::float8 AS target_value,
                CASE
                    WHEN target_appropriateness IS NULL OR target_appropriateness <= 0 THEN 1.0
                    WHEN utilization_adjusted IS NULL OR utilization_adjusted <= 0 THEN 1.0
                    ELSE utilization_adjusted / target_appropriateness
                END AS rr_raw,
                evidence_n_claims AS evidence_n,
                peer_group,
                'higher_worse'::varchar AS direction,
                'claims_pricing'::varchar AS source
            FROM measure_inputs
            UNION ALL
            SELECT
                npi, year, benchmark_mode,
                'appropriateness_drug_proxy'::varchar AS measure_id,
                'appropriateness'::varchar AS domain,
                rx_claim_rate::float8 AS observed_value,
                target_rx_appropriateness::float8 AS target_value,
                CASE
                    WHEN target_rx_appropriateness IS NULL OR target_rx_appropriateness <= 0 THEN 1.0
                    WHEN rx_claim_rate IS NULL OR rx_claim_rate <= 0 THEN 1.0
                    ELSE rx_claim_rate / target_rx_appropriateness
                END AS rr_raw,
                evidence_n_rx AS evidence_n,
                peer_group,
                'higher_worse'::varchar AS direction,
                'drug_claims'::varchar AS source
            FROM measure_inputs
            UNION ALL
            SELECT
                npi, year, benchmark_mode,
                'effectiveness_qpp_quality'::varchar AS measure_id,
                'effectiveness'::varchar AS domain,
                qpp_quality_score::float8 AS observed_value,
                target_effectiveness::float8 AS target_value,
                CASE
                    WHEN qpp_quality_score IS NULL OR qpp_quality_score <= 0 THEN 1.0
                    WHEN target_effectiveness IS NULL OR target_effectiveness <= 0 THEN 1.0
                    ELSE target_effectiveness / qpp_quality_score
                END AS rr_raw,
                evidence_n_claims AS evidence_n,
                peer_group,
                'lower_worse'::varchar AS direction,
                'qpp'::varchar AS source
            FROM measure_inputs
            UNION ALL
            SELECT
                npi, year, benchmark_mode,
                'cost_qpp_component'::varchar AS measure_id,
                'cost'::varchar AS domain,
                qpp_cost_score::float8 AS observed_value,
                target_qpp_cost::float8 AS target_value,
                CASE
                    WHEN qpp_cost_score IS NULL OR qpp_cost_score <= 0 THEN 1.0
                    WHEN target_qpp_cost IS NULL OR target_qpp_cost <= 0 THEN 1.0
                    ELSE target_qpp_cost / qpp_cost_score
                END AS rr_raw,
                evidence_n_claims AS evidence_n,
                peer_group,
                'lower_worse'::varchar AS direction,
                'qpp'::varchar AS source
            FROM measure_inputs
            UNION ALL
            SELECT
                npi, year, benchmark_mode,
                'cost_allowed_amount'::varchar AS measure_id,
                'cost'::varchar AS domain,
                cost_adjusted::float8 AS observed_value,
                target_cost::float8 AS target_value,
                CASE
                    WHEN target_cost IS NULL OR target_cost <= 0 THEN 1.0
                    WHEN cost_adjusted IS NULL OR cost_adjusted <= 0 THEN 1.0
                    ELSE cost_adjusted / target_cost
                END AS rr_raw,
                evidence_n_claims AS evidence_n,
                peer_group,
                'higher_worse'::varchar AS direction,
                'claims_pricing'::varchar AS source
            FROM measure_inputs
        ),
        shrunk AS (
            SELECT
                e.*,
                LEAST(1.0, GREATEST(0.0, e.evidence_n / NULLIF(e.evidence_n + {PROVIDER_QUALITY_SHRINKAGE_ALPHA}, 0.0))) AS shrink_weight,
                GREATEST(0.0001, SQRT(1.0 / NULLIF(e.evidence_n + 1.0, 0.0))) AS stderr
            FROM expanded e
        )
        SELECT
            s.npi, s.year, s.benchmark_mode, s.measure_id, s.domain,
            s.observed_value, s.target_value,
            (1.0 + (s.rr_raw - 1.0) * s.shrink_weight)::float8 AS risk_ratio,
            GREATEST(0.01, (1.0 + (s.rr_raw - 1.0) * s.shrink_weight) - 1.15 * s.stderr)::float8 AS ci75_low,
            ((1.0 + (s.rr_raw - 1.0) * s.shrink_weight) + 1.15 * s.stderr)::float8 AS ci75_high,
            GREATEST(0.01, (1.0 + (s.rr_raw - 1.0) * s.shrink_weight) - 1.64 * s.stderr)::float8 AS ci90_low,
            ((1.0 + (s.rr_raw - 1.0) * s.shrink_weight) + 1.64 * s.stderr)::float8 AS ci90_high,
            ROUND(s.evidence_n)::int,
            s.peer_group, s.direction, s.source, NOW() AS updated_at
        FROM shrunk s;
        """
    )

    await db.status(
        f"""
        INSERT INTO {schema}.{domain_table}
        (
            npi, year, benchmark_mode, domain, risk_ratio, score_0_100,
            ci75_low, ci75_high, ci90_low, ci90_high, evidence_n, measure_count, updated_at
        )
        SELECT
            m.npi, m.year, m.benchmark_mode, m.domain,
            EXP(AVG(LN(GREATEST(m.risk_ratio, 0.0001))))::float8 AS risk_ratio,
            ROUND((100.0 / (1.0 + POWER(EXP(AVG(LN(GREATEST(m.risk_ratio, 0.0001)))), 3.75)))::numeric, 2)::float8 AS score_0_100,
            EXP(AVG(LN(GREATEST(m.ci75_low, 0.0001))))::float8 AS ci75_low,
            EXP(AVG(LN(GREATEST(m.ci75_high, 0.0001))))::float8 AS ci75_high,
            EXP(AVG(LN(GREATEST(m.ci90_low, 0.0001))))::float8 AS ci90_low,
            EXP(AVG(LN(GREATEST(m.ci90_high, 0.0001))))::float8 AS ci90_high,
            SUM(COALESCE(m.evidence_n, 0))::int AS evidence_n,
            COUNT(*)::int AS measure_count,
            NOW() AS updated_at
        FROM {schema}.{measure_table} m
        GROUP BY m.npi, m.year, m.benchmark_mode, m.domain;
        """
    )

    await db.status(
        f"""
        INSERT INTO {schema}.{score_table}
        (
            npi, year, model_version, benchmark_mode, risk_ratio_point,
            ci75_low, ci75_high, ci90_low, ci90_high, score_0_100, tier,
            borderline_status, low_score_threshold_failed, low_confidence_threshold_failed,
            high_score_threshold_passed, high_confidence_threshold_passed,
            estimated_cost_level, run_id, updated_at
        )
        WITH domain_pivot AS (
            SELECT
                d.npi, d.year, d.benchmark_mode,
                MAX(CASE WHEN d.domain = 'appropriateness' THEN d.risk_ratio END) AS rr_appropr,
                MAX(CASE WHEN d.domain = 'effectiveness' THEN d.risk_ratio END) AS rr_effect,
                MAX(CASE WHEN d.domain = 'cost' THEN d.risk_ratio END) AS rr_cost,
                MAX(CASE WHEN d.domain = 'appropriateness' THEN d.ci75_low END) AS ci75_appropr_low,
                MAX(CASE WHEN d.domain = 'effectiveness' THEN d.ci75_low END) AS ci75_effect_low,
                MAX(CASE WHEN d.domain = 'cost' THEN d.ci75_low END) AS ci75_cost_low,
                MAX(CASE WHEN d.domain = 'appropriateness' THEN d.ci75_high END) AS ci75_appropr_high,
                MAX(CASE WHEN d.domain = 'effectiveness' THEN d.ci75_high END) AS ci75_effect_high,
                MAX(CASE WHEN d.domain = 'cost' THEN d.ci75_high END) AS ci75_cost_high,
                MAX(CASE WHEN d.domain = 'appropriateness' THEN d.ci90_low END) AS ci90_appropr_low,
                MAX(CASE WHEN d.domain = 'effectiveness' THEN d.ci90_low END) AS ci90_effect_low,
                MAX(CASE WHEN d.domain = 'cost' THEN d.ci90_low END) AS ci90_cost_low,
                MAX(CASE WHEN d.domain = 'appropriateness' THEN d.ci90_high END) AS ci90_appropr_high,
                MAX(CASE WHEN d.domain = 'effectiveness' THEN d.ci90_high END) AS ci90_effect_high,
                MAX(CASE WHEN d.domain = 'cost' THEN d.ci90_high END) AS ci90_cost_high
            FROM {schema}.{domain_table} d
            GROUP BY d.npi, d.year, d.benchmark_mode
        ),
        blended AS (
            SELECT
                p.npi, p.year, p.benchmark_mode,
                COALESCE(p.rr_cost, 1.0) AS rr_cost,
                EXP(
                    0.30 * LN(GREATEST(COALESCE(p.rr_appropr, 1.0), 0.0001))
                    + 0.40 * LN(GREATEST(COALESCE(p.rr_effect, 1.0), 0.0001))
                    + 0.30 * LN(GREATEST(COALESCE(p.rr_cost, 1.0), 0.0001))
                ) AS rr_overall,
                EXP(
                    0.30 * LN(GREATEST(COALESCE(p.ci75_appropr_low, 1.0), 0.0001))
                    + 0.40 * LN(GREATEST(COALESCE(p.ci75_effect_low, 1.0), 0.0001))
                    + 0.30 * LN(GREATEST(COALESCE(p.ci75_cost_low, 1.0), 0.0001))
                ) AS ci75_low,
                EXP(
                    0.30 * LN(GREATEST(COALESCE(p.ci75_appropr_high, 1.0), 0.0001))
                    + 0.40 * LN(GREATEST(COALESCE(p.ci75_effect_high, 1.0), 0.0001))
                    + 0.30 * LN(GREATEST(COALESCE(p.ci75_cost_high, 1.0), 0.0001))
                ) AS ci75_high,
                EXP(
                    0.30 * LN(GREATEST(COALESCE(p.ci90_appropr_low, 1.0), 0.0001))
                    + 0.40 * LN(GREATEST(COALESCE(p.ci90_effect_low, 1.0), 0.0001))
                    + 0.30 * LN(GREATEST(COALESCE(p.ci90_cost_low, 1.0), 0.0001))
                ) AS ci90_low,
                EXP(
                    0.30 * LN(GREATEST(COALESCE(p.ci90_appropr_high, 1.0), 0.0001))
                    + 0.40 * LN(GREATEST(COALESCE(p.ci90_effect_high, 1.0), 0.0001))
                    + 0.30 * LN(GREATEST(COALESCE(p.ci90_cost_high, 1.0), 0.0001))
                ) AS ci90_high
            FROM domain_pivot p
        ),
        checks AS (
            SELECT
                b.*,
                (b.rr_overall >= 1.15)::boolean AS low_score_check,
                (b.ci90_low > 1.0)::boolean AS low_confidence_check,
                (b.rr_overall <= (1.0 / 1.15))::boolean AS high_score_check,
                (b.ci90_high < 1.0)::boolean AS high_confidence_check
            FROM blended b
        )
        SELECT
            c.npi, c.year,
            'v2.0_legacy'::varchar AS model_version,
            c.benchmark_mode::varchar AS benchmark_mode,
            c.rr_overall::float8 AS risk_ratio_point,
            c.ci75_low::float8, c.ci75_high::float8, c.ci90_low::float8, c.ci90_high::float8,
            ROUND((100.0 / (1.0 + POWER(c.rr_overall, 3.75)))::numeric, 2)::float8 AS score_0_100,
            CASE
                WHEN c.low_score_check AND c.low_confidence_check THEN 'low'
                WHEN c.high_score_check AND c.high_confidence_check THEN 'high'
                ELSE 'acceptable'
            END::varchar AS tier,
            (
                ((c.low_score_check::int + c.low_confidence_check::int) = 1)
                OR ((c.high_score_check::int + c.high_confidence_check::int) = 1)
            )::boolean AS borderline_status,
            c.low_score_check, c.low_confidence_check, c.high_score_check, c.high_confidence_check,
            CASE
                WHEN c.rr_cost < 0.80 THEN '$'
                WHEN c.rr_cost < (1.0 / 1.10) THEN '$$'
                WHEN c.rr_cost <= 1.10 THEN '$$$'
                WHEN c.rr_cost <= 1.25 THEN '$$$$'
                ELSE '$$$$$'
            END::varchar AS estimated_cost_level,
            CAST(:run_id AS varchar) AS run_id,
            NOW() AS updated_at
        FROM checks c;
        """,
        run_id=run_id,
    )


async def _compute_npi_shard_ranges(
    schema: str,
    feature_table: str,
    years: tuple[int, ...],
    shard_count: int,
) -> dict[int, list[tuple[int, int]]]:
    """Compute disjoint contiguous NPI ranges per year for O(N/K) PK range scans."""
    if shard_count <= 1 or not await _is_table_available(schema, feature_table):
        return {}
    ranges_by_year: dict[int, list[tuple[int, int]]] = {}
    fractions_sql = ", ".join(f"{idx / shard_count:.8f}" for idx in range(1, shard_count))
    for year in years:
        try:
            bounds_row = await db.all(
                f"""
                SELECT
                    MIN(npi)::bigint AS min_npi,
                    MAX(npi)::bigint AS max_npi,
                    PERCENTILE_DISC(ARRAY[{fractions_sql}]::float8[]) WITHIN GROUP (ORDER BY npi) AS cuts
                FROM {schema}.{feature_table}
                WHERE year = :year
                """,
                year=year,
            )
        except Exception:
            continue
        if not bounds_row:
            continue
        first = bounds_row[0]
        min_npi = _row_value(first, "min_npi")
        max_npi = _row_value(first, "max_npi")
        if min_npi is None or max_npi is None:
            continue
        raw_cuts = list(_row_value(first, "cuts") or [])
        boundaries = [int(min_npi)]
        for cut in raw_cuts:
            if cut is not None:
                boundaries.append(max(int(cut), boundaries[-1]))
        while len(boundaries) < shard_count:
            boundaries.append(int(max_npi) + 1)
        boundaries.append(int(max_npi) + 1)
        ranges_by_year[year] = [(boundaries[idx], boundaries[idx + 1]) for idx in range(shard_count)]
    return ranges_by_year


@dataclass(frozen=True)
class _ShardEnqueueSpec:
    """Parameters for scheduling sharded materialization jobs with optional NPI bounds."""

    run_id: str
    phase: str
    years: tuple[int, ...]
    shard_count: int
    stage_suffix: str
    schema: str
    is_test_mode: bool
    npi_ranges_by_year: dict[int, list[tuple[int, int]]] | None = None


def _parse_persisted_phase_plan(
    raw_plan: Any, fallback_shard_count: int
) -> tuple[int, dict[int, list[tuple[int, int]]] | None]:
    """Decode a persisted Redis shard plan into (shard_count, year->ranges or None)."""
    plan_text = _decode_redis_str(raw_plan).strip()
    if not plan_text:
        return fallback_shard_count, None
    payload_by_key = json.loads(plan_text)
    persisted_count = max(_safe_int(payload_by_key.get("shard_count"), fallback_shard_count), 1)
    if payload_by_key.get("mode") != "range":
        return persisted_count, None
    raw_ranges_by_year = payload_by_key.get("ranges") or {}
    ranges_by_year = {
        int(year_key): [(int(bounds[0]), int(bounds[1])) for bounds in year_bounds]
        for year_key, year_bounds in raw_ranges_by_year.items()
    }
    return persisted_count, ranges_by_year


async def _resolve_persisted_phase_plan(
    redis,
    spec: _ShardEnqueueSpec,
) -> tuple[int, dict[int, list[tuple[int, int]]] | None]:
    """Persist shard_count and partition mode once per phase so retries stay identical."""
    plan_key = _mat_phase_plan_key(spec.run_id, spec.phase)
    has_complete_ranges = bool(
        spec.npi_ranges_by_year
        and all(
            year in spec.npi_ranges_by_year and len(spec.npi_ranges_by_year[year]) == spec.shard_count
            for year in spec.years
        )
    )
    desired_plan = (
        {
            "mode": "range",
            "shard_count": spec.shard_count,
            "ranges": {str(year): [list(bounds) for bounds in spec.npi_ranges_by_year[year]] for year in spec.years},
        }
        if has_complete_ranges and spec.npi_ranges_by_year is not None
        else {"mode": "modulo", "shard_count": spec.shard_count}
    )
    if hasattr(redis, "get") and hasattr(redis, "set"):
        existing_raw = await redis.get(plan_key)
        if existing_raw:
            return _parse_persisted_phase_plan(existing_raw, spec.shard_count)
        try:
            await redis.set(plan_key, json.dumps(desired_plan), ex=PROVIDER_QUALITY_REDIS_TTL_SECONDS, nx=True)
        except TypeError:
            await redis.set(plan_key, json.dumps(desired_plan), ex=PROVIDER_QUALITY_REDIS_TTL_SECONDS)
        stored_raw = await redis.get(plan_key)
        if stored_raw:
            return _parse_persisted_phase_plan(stored_raw, spec.shard_count)
    return spec.shard_count, (spec.npi_ranges_by_year if has_complete_ranges else None)


async def _resolve_persisted_phase_npi_ranges(
    redis,
    spec: _ShardEnqueueSpec,
) -> dict[int, list[tuple[int, int]]] | None:
    """Return only the persisted NPI ranges from a phase partition plan."""
    _shard_count, ranges_by_year = await _resolve_persisted_phase_plan(redis, spec)
    return ranges_by_year


def _build_materialize_shard_tasks(
    spec: _ShardEnqueueSpec,
    effective_shard_count: int,
    persisted_ranges_by_year: dict[int, list[tuple[int, int]]] | None,
) -> list[dict[str, Any]]:
    """Construct the ordered shard task payloads for one sharded materialization phase."""
    shard_tasks: list[dict[str, Any]] = []
    for year in spec.years:
        year_ranges = (persisted_ranges_by_year or {}).get(year)
        for shard_id in range(effective_shard_count):
            shard_task_map: dict[str, Any] = {
                "run_id": spec.run_id,
                "stage_suffix": spec.stage_suffix,
                "schema": spec.schema,
                "test_mode": bool(spec.is_test_mode),
                "year": year,
                "shard_id": shard_id,
                "shard_count": effective_shard_count,
            }
            if year_ranges and shard_id < len(year_ranges):
                shard_task_map["npi_lower"] = year_ranges[shard_id][0]
                shard_task_map["npi_upper"] = year_ranges[shard_id][1]
            shard_tasks.append(shard_task_map)
    return shard_tasks


async def _dispatch_materialize_shard_tasks(
    redis,
    spec: _ShardEnqueueSpec,
) -> int:
    """Persist the phase plan, initialize once, enqueue all shards, and publish phase metadata."""
    job_name = {
        MAT_PHASE_2_BUILD_LSH_SHARDED: "provider_quality_materialize_lsh_shard",
        MAT_PHASE_5_BUILD_MEASURE_SHARDED: "provider_quality_materialize_measure_shard",
        MAT_PHASE_6_BUILD_DOMAIN_SHARDED: "provider_quality_materialize_domain_shard",
        MAT_PHASE_7_BUILD_SCORE_SHARDED: "provider_quality_materialize_score_shard",
    }[spec.phase]
    effective_shard_count, persisted_ranges_by_year = await _resolve_persisted_phase_plan(redis, spec)
    shard_tasks = _build_materialize_shard_tasks(spec, effective_shard_count, persisted_ranges_by_year)
    logger.info(
        "provider quality materialize enqueue run_id=%s phase=%s shards=%s years=%s job=%s",
        spec.run_id,
        spec.phase,
        len(shard_tasks),
        ",".join(str(y) for y in spec.years),
        job_name,
    )
    init_key = _state_key(spec.run_id, f"mat_init:{spec.phase}")
    is_first_init = True
    if hasattr(redis, "set"):
        try:
            is_first_init = bool(await redis.set(init_key, "1", ex=PROVIDER_QUALITY_REDIS_TTL_SECONDS, nx=True))
        except TypeError:
            is_first_init = True
    if is_first_init:
        await redis.delete(
            _mat_phase_duration_key(spec.run_id, spec.phase), _mat_phase_done_set_key(spec.run_id, spec.phase)
        )
        await redis.set(_mat_done_key(spec.run_id), 0, ex=PROVIDER_QUALITY_REDIS_TTL_SECONDS)
        await redis.set(_mat_failed_key(spec.run_id), 0, ex=PROVIDER_QUALITY_REDIS_TTL_SECONDS)
    for shard_task_map in shard_tasks:
        year = _safe_int(shard_task_map.get("year"), PROVIDER_QUALITY_MIN_YEAR)
        shard_id = _safe_int(shard_task_map.get("shard_id"), 0)
        await redis.enqueue_job(
            job_name,
            shard_task_map,
            _queue_name=PROVIDER_QUALITY_MATERIALIZE_SHARD_QUEUE_NAME,
            _job_id=_materialize_shard_job_id(spec.run_id, spec.phase, year, shard_id),
        )
    await _set_materialize_phase(redis, spec.run_id, spec.phase, total=len(shard_tasks), clear_done_set=False)
    return len(shard_tasks)


async def _enqueue_materialize_phase_shards(
    redis,
    *,
    run_id: str,
    phase: str,
    years: tuple[int, ...],
    shard_count: int,
    stage_suffix: str,
    schema: str,
    test_mode: bool,
) -> int:
    return await _dispatch_materialize_shard_tasks(
        redis,
        _ShardEnqueueSpec(
            run_id=run_id,
            phase=phase,
            years=years,
            shard_count=shard_count,
            stage_suffix=stage_suffix,
            schema=schema,
            is_test_mode=test_mode,
        ),
    )


async def _enqueue_next_sharded_phase(
    redis,
    spec: _ShardEnqueueSpec,
) -> None:
    if spec.npi_ranges_by_year:
        await _dispatch_materialize_shard_tasks(redis, spec)
    else:
        await _enqueue_materialize_phase_shards(
            redis,
            run_id=spec.run_id,
            phase=spec.phase,
            years=spec.years,
            shard_count=spec.shard_count,
            stage_suffix=spec.stage_suffix,
            schema=spec.schema,
            test_mode=spec.is_test_mode,
        )


async def _wait_for_materialize_phase_completion(
    redis,
    run_id: str,
    phase: str,
    *,
    expected_total: int | None = None,
    year_count: int | None = None,
) -> None:
    """Block until every expected shard in the active phase finishes or fails."""
    total, done, failed = await _get_materialize_progress(redis, run_id)
    persisted_total = 0
    if total <= 0 and year_count and year_count > 0 and hasattr(redis, "get"):
        plan_raw = await redis.get(_mat_phase_plan_key(run_id, phase))
        if plan_raw:
            persisted_shards, _ = _parse_persisted_phase_plan(plan_raw, 0)
            if persisted_shards > 0:
                persisted_total = int(year_count) * persisted_shards
    effective_total = total if total > 0 else (persisted_total if persisted_total > 0 else int(expected_total or 0))
    elapsed_sec = await _get_materialize_phase_elapsed_seconds(redis, run_id)
    pending = max(effective_total - done - failed, 0)
    progress_pct = (float(done) * 100.0 / float(effective_total)) if effective_total > 0 else 0.0
    shards_per_sec = (float(done) / elapsed_sec) if elapsed_sec > 0.0 else 0.0
    eta_sec = (float(pending) / shards_per_sec) if shards_per_sec > 0.0 else 0.0
    eta_text = _format_duration_compact(eta_sec) if shards_per_sec > 0.0 else "n/a"
    elapsed_text = _format_duration_compact(elapsed_sec)
    if failed > 0:
        raise RuntimeError(
            "Provider quality materialization failed in "
            f"{phase}: failed_shards={failed} total={effective_total} done={done} "
            f"elapsed={elapsed_text}"
        )
    if effective_total <= 0:
        raise RuntimeError(f"Provider quality materialization in {phase} has zero total shards; refusing completion.")
    if done < effective_total:
        enqueue_live_progress(
            run_id=run_id,
            importer="provider-quality",
            status="finalizing",
            phase=f"provider-quality materialize {phase}",
            unit="shards",
            done=done,
            total=effective_total,
            eta_seconds=eta_sec if shards_per_sec > 0.0 else None,
            message=f"materializing {phase} {done}/{effective_total} shards",
        )
        print(
            f"[finalize] materialize progress phase={phase} done={done}/{effective_total} "
            f"pending={pending} failed={failed} pct={progress_pct:.1f}% "
            f"elapsed={elapsed_text} rate={shards_per_sec:.4f}/s eta={eta_text} run_id={run_id}",
            flush=True,
        )
        raise Retry(defer=PROVIDER_QUALITY_FINISH_RETRY_SECONDS)
    await _log_materialize_phase_summary(redis, run_id, phase, total=effective_total, done=done, failed=failed)


async def _analyze_or_index_stage_model(classes: dict[str, type], schema: str, model_name: str) -> None:
    if PROVIDER_QUALITY_DEFER_STAGE_INDEXES and classes.get(model_name) is not None:
        await db.status(f"ANALYZE {schema}.{classes[model_name].__tablename__};")
        return
    await _ensure_materialize_indexes(classes, schema, model_name)


async def _materialize_quality_rows_sharded(
    redis,
    *,
    classes: dict[str, type],
    schema: str,
    run_id: str,
    stage_suffix: str,
    test_mode: bool,
    manifest: dict[str, Any],
) -> None:
    """Materialize provider-quality rows through resumable shard phases."""
    years = _materialize_reporting_years(manifest)
    await _ensure_provider_quality_rx_agg_table(classes, schema, years)
    context = await _build_cohort_materialization_context(classes, schema)
    context["reporting_years"] = years
    phase = await _get_materialize_phase(redis, run_id)
    if phase and phase not in MAT_PHASE_SEQUENCE:
        await _reset_materialize_state(redis, run_id)
        phase = ""

    if not phase:
        await _set_materialize_phase(redis, run_id, MAT_PHASE_1_BUILD_FEATURES, total=0)
        phase = MAT_PHASE_1_BUILD_FEATURES

    if phase == MAT_PHASE_1_BUILD_FEATURES:
        logger.info("provider quality materialize phase start run_id=%s phase=%s", run_id, phase)
        await _deduplicate_qpp_stage_if_present(classes, schema)
        for table_key in (
            "feature_table",
            "lsh_table",
            "peer_target_table",
            "measure_table",
            "domain_table",
            "score_table",
        ):
            await db.status(f"TRUNCATE TABLE {schema}.{context[table_key]};")
        await _execute_shard_sql(_cohort_sql_phase_1_build_features(context))
        await _analyze_or_index_stage_model(classes, schema, "PricingProviderQualityFeature")
        await _set_materialize_phase(redis, run_id, MAT_PHASE_4_BUILD_PEER_TARGETS, total=0)
        phase = MAT_PHASE_4_BUILD_PEER_TARGETS

    if phase in {MAT_PHASE_2_BUILD_LSH_SHARDED, MAT_PHASE_3_UPDATE_PROCEDURE_BUCKET}:
        await _set_materialize_phase(redis, run_id, MAT_PHASE_4_BUILD_PEER_TARGETS, total=0)
        phase = MAT_PHASE_4_BUILD_PEER_TARGETS

    if phase == MAT_PHASE_4_BUILD_PEER_TARGETS:
        logger.info("provider quality materialize phase start run_id=%s phase=%s", run_id, phase)
        await _execute_shard_sql(_cohort_sql_phase_4_peer_targets(context))
        await _analyze_or_index_stage_model(classes, schema, "PricingProviderQualityPeerTarget")
        await _materialize_v50_enrichment(classes, schema, context)
        npi_ranges_by_year = await _compute_npi_shard_ranges(
            schema, context["feature_table"], years, PROVIDER_QUALITY_MEASURE_SHARDS
        )
        await _enqueue_next_sharded_phase(
            redis,
            _ShardEnqueueSpec(
                run_id,
                MAT_PHASE_5_BUILD_MEASURE_SHARDED,
                years,
                PROVIDER_QUALITY_MEASURE_SHARDS,
                stage_suffix,
                schema,
                test_mode,
                npi_ranges_by_year or None,
            ),
        )
        raise Retry(defer=PROVIDER_QUALITY_FINISH_RETRY_SECONDS)

    if phase == MAT_PHASE_5_BUILD_MEASURE_SHARDED:
        logger.info("provider quality materialize phase wait run_id=%s phase=%s", run_id, phase)
        await _wait_for_materialize_phase_completion(
            redis,
            run_id,
            phase,
            expected_total=len(years) * PROVIDER_QUALITY_MEASURE_SHARDS,
            year_count=len(years),
        )
        await _analyze_or_index_stage_model(classes, schema, "PricingProviderQualityMeasure")
        npi_ranges_by_year = await _compute_npi_shard_ranges(
            schema, context["feature_table"], years, PROVIDER_QUALITY_DOMAIN_SHARDS
        )
        await _enqueue_next_sharded_phase(
            redis,
            _ShardEnqueueSpec(
                run_id,
                MAT_PHASE_6_BUILD_DOMAIN_SHARDED,
                years,
                PROVIDER_QUALITY_DOMAIN_SHARDS,
                stage_suffix,
                schema,
                test_mode,
                npi_ranges_by_year or None,
            ),
        )
        raise Retry(defer=PROVIDER_QUALITY_FINISH_RETRY_SECONDS)

    if phase == MAT_PHASE_6_BUILD_DOMAIN_SHARDED:
        logger.info("provider quality materialize phase wait run_id=%s phase=%s", run_id, phase)
        await _wait_for_materialize_phase_completion(
            redis,
            run_id,
            phase,
            expected_total=len(years) * PROVIDER_QUALITY_DOMAIN_SHARDS,
            year_count=len(years),
        )
        await _analyze_or_index_stage_model(classes, schema, "PricingProviderQualityDomain")
        npi_ranges_by_year = await _compute_npi_shard_ranges(
            schema, context["feature_table"], years, PROVIDER_QUALITY_SCORE_SHARDS
        )
        await _enqueue_next_sharded_phase(
            redis,
            _ShardEnqueueSpec(
                run_id,
                MAT_PHASE_7_BUILD_SCORE_SHARDED,
                years,
                PROVIDER_QUALITY_SCORE_SHARDS,
                stage_suffix,
                schema,
                test_mode,
                npi_ranges_by_year or None,
            ),
        )
        raise Retry(defer=PROVIDER_QUALITY_FINISH_RETRY_SECONDS)

    if phase == MAT_PHASE_7_BUILD_SCORE_SHARDED:
        logger.info("provider quality materialize phase wait run_id=%s phase=%s", run_id, phase)
        await _wait_for_materialize_phase_completion(
            redis,
            run_id,
            phase,
            expected_total=len(years) * PROVIDER_QUALITY_SCORE_SHARDS,
            year_count=len(years),
        )
        await _analyze_or_index_stage_model(classes, schema, "PricingProviderQualityScore")
        precompute_est_sql = _precompute_peer_estimates_sql(context)
        if precompute_est_sql:
            await _execute_shard_sql(precompute_est_sql)
            await db.status(f"ANALYZE {schema}.{context['peer_target_table']};")
        await _set_materialize_phase(redis, run_id, MAT_PHASE_DONE, total=0)
        return

    if phase != MAT_PHASE_DONE:
        raise Retry(defer=PROVIDER_QUALITY_FINISH_RETRY_SECONDS)


def _validated_removable_work_dir(raw_work_dir: Any) -> Path | None:
    """Return a validated run work_dir strictly inside PROVIDER_QUALITY_WORKDIR."""
    text_dir = str(raw_work_dir or "").strip()
    if not text_dir:
        return None
    candidate = Path(text_dir).resolve()
    base_dir = Path(PROVIDER_QUALITY_WORKDIR).resolve()
    cwd = Path.cwd().resolve()
    if candidate in {cwd, Path("/"), base_dir}:
        return None
    if not candidate.is_relative_to(base_dir):
        return None
    return candidate if candidate.exists() and candidate.is_dir() else None


async def _enqueue_split_chunks_for_source(
    redis,
    *,
    split_chunks: list[dict[str, Any]],
    import_id_val: str,
    run_id: str,
    stage_suffix: str,
    schema: str,
    test_mode: bool,
) -> None:
    for chunk in split_chunks:
        reporting_year = max(_safe_int(chunk.get("reporting_year"), PROVIDER_QUALITY_MIN_YEAR), 2013)
        source_index = max(_safe_int(chunk.get("source_index"), 0), 0)
        chunk_index = max(_safe_int(chunk.get("chunk_index"), 0), 0)
        unique_chunk_id = f"{chunk['dataset_key']}:{reporting_year}:{source_index}:{chunk_index}"
        chunk_task_map: dict[str, Any] = {
            "import_id": import_id_val,
            "run_id": run_id,
            "stage_suffix": stage_suffix,
            "schema": schema,
            "test_mode": test_mode,
            "dataset_key": chunk["dataset_key"],
            "chunk_id": unique_chunk_id,
            "chunk_path": chunk["chunk_path"],
            "reporting_year": reporting_year,
        }
        if chunk.get("release_year") is not None:
            chunk_task_map["release_year"] = int(chunk["release_year"])
        if chunk.get("test_row_limit") is not None:
            chunk_task_map["test_row_limit"] = int(chunk["test_row_limit"])
        await redis.enqueue_job(
            "provider_quality_process_chunk",
            chunk_task_map,
            _queue_name=PROVIDER_QUALITY_QUEUE_NAME,
            _job_id=_chunk_job_id(run_id, chunk["dataset_key"], source_index, reporting_year, chunk_index),
        )


async def _record_start_source_failure(
    schema: str,
    run_id: str,
    import_id_val: str,
    source_specs_by_dataset: dict[str, list[dict[str, Any]]],
) -> None:
    failure_manifest_map = {
        "year": max(PROVIDER_QUALITY_YEAR_WINDOW) if PROVIDER_QUALITY_YEAR_WINDOW else PROVIDER_QUALITY_MIN_YEAR,
        "model_version": PROVIDER_QUALITY_MODEL_VERSION,
        "sources": source_specs_by_dataset,
    }
    try:
        await _insert_run_metadata(
            schema,
            run_id,
            import_id_val,
            failure_manifest_map,
            status="failed_source",
        )
    except Exception as metadata_exc:
        logger.warning("Failed to write provider-quality failed_source metadata: %r", metadata_exc)


async def provider_quality_start(ctx, task: dict[str, Any] | None = None, **_kwargs: Any) -> dict[str, Any]:
    """Prepare a provider-quality run and enqueue its source chunks."""
    task = task or {}
    test_mode = bool(task.get("test_mode", False))
    test_caps_by_name = _parse_provider_quality_test_overrides(task, test_mode=test_mode)
    source_overrides_by_dataset = _parse_provider_quality_source_overrides(task)
    import_id_val = _normalize_import_id(task.get("import_id"))
    run_id = _normalize_run_id(task.get("run_id"))
    stage_suffix = _build_stage_suffix(import_id_val, run_id)
    redis = ctx.get("redis")
    if redis is None:
        raise RuntimeError("ARQ redis context is unavailable for provider quality start job.")

    total_start = _step_start(
        "provider-quality enqueue+split "
        f"(test_mode={test_mode}, import_id={import_id_val}, run_id={run_id}, stage={stage_suffix})"
    )
    await mark_control_run(
        run_id,
        status="running",
        phase_detail="provider-quality split running",
        progress_message="splitting source files",
    )

    async with control_run_failure_guard(run_id, "provider-quality start failed"):
        await ensure_database(test_mode)
        step_started_at = _step_start("prepare staging tables")
        _classes, schema = await _prepare_tables(stage_suffix, test_mode)
        _step_end("prepare staging tables", step_started_at)

        step_started_at = _step_start("resolve provider quality sources")
        source_specs_by_dataset = (
            await _resolve_sources_async(test_mode=test_mode, source_overrides=source_overrides_by_dataset)
            if source_overrides_by_dataset
            else await _resolve_sources_async(test_mode=test_mode)
        )
        _step_end("resolve provider quality sources", step_started_at)

        work_dir = _run_dir(import_id_val, run_id)
        downloads_dir = work_dir / "downloads"
        chunks_root = work_dir / "chunks"
        chunks_root.mkdir(parents=True, exist_ok=True)
        chunks: list[dict[str, Any]] = []
        local_paths_by_dataset: dict[str, list[str]] = {}
        degraded_sources: list[dict[str, Any]] = []
        await _init_run_state(redis, run_id, 0)
        semaphore = asyncio.Semaphore(PROVIDER_QUALITY_DOWNLOAD_CONCURRENCY)

        async def _download_split_source(dataset_key: str, source_spec: dict[str, Any], source_index: int):
            async with semaphore:
                reporting_year = max(_safe_int(source_spec.get("reporting_year"), PROVIDER_QUALITY_MIN_YEAR), 2013)
                step = _step_start(f"download+split {dataset_key} year={reporting_year}")
                row_limit_override = (
                    test_caps_by_name["test_svi_rows"]
                    if dataset_key == "svi_zcta"
                    else test_caps_by_name["test_qpp_rows"]
                )
                download_kwargs = (
                    {"max_download_bytes": test_caps_by_name["test_max_download_bytes"]}
                    if test_caps_by_name["test_max_download_bytes"] is not None
                    else {}
                )
                split_kwargs = {"row_limit_override": row_limit_override} if row_limit_override is not None else {}
                try:
                    local_path, degraded = await _download_source_file(
                        dataset_key, source_spec, str(downloads_dir), test_mode, **download_kwargs
                    )
                    split_chunks = await _split_source_into_chunks(
                        dataset_key=dataset_key,
                        source_path=local_path,
                        chunks_dir=chunks_root / dataset_key / f"{reporting_year}_{source_index:04d}",
                        test_mode=test_mode,
                        **split_kwargs,
                    )
                    for chunk in split_chunks:
                        chunk["reporting_year"] = reporting_year
                        chunk["source_index"] = source_index
                        if source_spec.get("release_year") is not None:
                            chunk["release_year"] = int(source_spec["release_year"])
                        if row_limit_override is not None:
                            chunk["test_row_limit"] = row_limit_override
                    return dataset_key, local_path, split_chunks, degraded, reporting_year
                finally:
                    _step_end(f"download+split {dataset_key} year={reporting_year}", step)

        dataset_tasks = [
            asyncio.create_task(_download_split_source(dataset.key, source_spec, idx))
            for dataset in DATASETS
            for idx, source_spec in enumerate(source_specs_by_dataset.get(dataset.key, []))
        ]
        step_started_at = _step_start("download+split+enqueue chunks (streaming)")
        try:
            for completed in asyncio.as_completed(dataset_tasks):
                dataset_key, local_path, split_chunks, is_degraded, reporting_year = await completed
                local_paths_by_dataset.setdefault(dataset_key, []).append(local_path)
                if is_degraded:
                    degraded_sources.append({"dataset_key": dataset_key, "reporting_year": reporting_year})
                await _enqueue_split_chunks_for_source(
                    redis,
                    split_chunks=split_chunks,
                    import_id_val=import_id_val,
                    run_id=run_id,
                    stage_suffix=stage_suffix,
                    schema=schema,
                    test_mode=test_mode,
                )
                if split_chunks:
                    await _increment_total_chunks(redis, run_id, len(split_chunks))
                    chunks.extend(split_chunks)
        except Exception:
            await _record_start_source_failure(schema, run_id, import_id_val, source_specs_by_dataset)
            raise
        finally:
            for task_ref in dataset_tasks:
                if not task_ref.done():
                    task_ref.cancel()
        _step_end("download+split+enqueue chunks (streaming)", step_started_at)

        run_manifest_map = {
            "import_id": import_id_val,
            "run_id": run_id,
            "stage_suffix": stage_suffix,
            "schema": schema,
            "test_mode": test_mode,
            "model_version": PROVIDER_QUALITY_MODEL_VERSION,
            "sources": source_specs_by_dataset,
            "local_paths": local_paths_by_dataset,
            "degraded_sources": degraded_sources,
            "chunks": chunks,
            "total_chunks": len(chunks),
            "total_rows": 0,
            "year": max(PROVIDER_QUALITY_YEAR_WINDOW) if PROVIDER_QUALITY_YEAR_WINDOW else PROVIDER_QUALITY_MIN_YEAR,
            "published_years": (
                [max(PROVIDER_QUALITY_YEAR_WINDOW)]
                if test_mode and PROVIDER_QUALITY_YEAR_WINDOW
                else list(PROVIDER_QUALITY_YEAR_WINDOW)
            ),
            "created_at": datetime.datetime.utcnow().isoformat(),
            "work_dir": str(work_dir),
        }
        manifest_path = _manifest_path(work_dir)
        _write_manifest(manifest_path, run_manifest_map)
        if hasattr(redis, "set"):
            await redis.set(
                _state_key(run_id, "manifest_path"), str(manifest_path), ex=PROVIDER_QUALITY_REDIS_TTL_SECONDS
            )
        await redis.enqueue_job(
            "provider_quality_finalize",
            {
                "import_id": import_id_val,
                "run_id": run_id,
                "stage_suffix": stage_suffix,
                "schema": schema,
                "manifest_path": str(manifest_path),
                "test_mode": test_mode,
            },
            _queue_name=PROVIDER_QUALITY_FINISH_QUEUE_NAME,
            _job_id=f"provider_quality_finalize_{run_id}",
        )

    _step_end(
        "provider-quality enqueue+split "
        f"(test_mode={test_mode}, import_id={import_id_val}, run_id={run_id}, stage={stage_suffix})",
        total_start,
    )
    await mark_control_run(
        run_id,
        status="running",
        phase_detail="provider-quality chunks queued",
        progress_message="chunks queued",
        metrics={"total_chunks": len(chunks), "stage_suffix": stage_suffix},
        progress={
            "unit": "chunks",
            "total": len(chunks),
            "done": 0,
            "pct": 0,
            "message": "chunks queued",
            "phase": "provider-quality chunks queued",
        },
    )
    return {
        "ok": True,
        "queued": True,
        "import_id": import_id_val,
        "run_id": run_id,
        "stage_suffix": stage_suffix,
        "total_chunks": len(chunks),
        "manifest_path": str(manifest_path),
    }


async def _load_raw_qpp_chunk_attempt(
    chunk_path: str,
    chunk_id: str,
    raw_table: str,
    schema: str,
    year: int,
    test_mode: bool,
    *,
    test_row_limit: int | None = None,
) -> None:
    attempt_chunk_id = f"__attempt:{secrets.token_hex(8)}:{chunk_id}"[:128]
    stale_attempt_pattern = f"__attempt:%:{chunk_id}"
    raw_cls = _qpp_raw_stage_model(raw_table, schema)
    row_limit_kwargs = {"test_row_limit": test_row_limit} if test_row_limit is not None else {}
    try:
        await _load_qpp_rows(
            chunk_path,
            raw_cls,
            year,
            test_mode=test_mode,
            is_raw_append=True,
            chunk_id=attempt_chunk_id,
            **row_limit_kwargs,
        )
        async with db.transaction():
            await db.status(
                f"DELETE FROM {schema}.{raw_table} "
                f"WHERE chunk_id = :chunk_id "
                f"OR (chunk_id LIKE :stale_pattern AND chunk_id <> :attempt_id)",
                chunk_id=chunk_id,
                stale_pattern=stale_attempt_pattern,
                attempt_id=attempt_chunk_id,
            )
            await db.status(
                f"UPDATE {schema}.{raw_table} SET chunk_id = :chunk_id WHERE chunk_id = :attempt_id",
                chunk_id=chunk_id,
                attempt_id=attempt_chunk_id,
            )
    except Exception:
        await db.status(f"DELETE FROM {schema}.{raw_table} WHERE chunk_id = :attempt_id", attempt_id=attempt_chunk_id)
        raise


@dataclass(frozen=True)
class _QualityChunkLoadRequest:
    """Validated parameters for loading one provider-quality source chunk into staging."""

    dataset_key: str
    chunk_id: str
    chunk_path: str
    classes: dict[str, type]
    schema: str
    year: int
    test_mode: bool
    release_year: int | None
    test_row_limit: int | None = None


async def _load_quality_chunk_into_stage(request: _QualityChunkLoadRequest) -> None:
    """Dispatch one provider-quality source chunk into its target staging table."""
    row_limit_by_name = {"test_row_limit": request.test_row_limit} if request.test_row_limit is not None else {}
    if request.dataset_key == "qpp_provider":
        qpp_stage_model = request.classes["PricingQppProvider"]
        raw_table = _provider_quality_qpp_raw_table(request.classes)
        is_staged_qpp = getattr(qpp_stage_model, "__tablename__", "").startswith("pricing_qpp_provider_")
        if is_staged_qpp and await _is_table_available(request.schema, raw_table):
            await _load_raw_qpp_chunk_attempt(
                request.chunk_path,
                request.chunk_id,
                raw_table,
                request.schema,
                request.year,
                request.test_mode,
                **row_limit_by_name,
            )
        else:
            await _load_qpp_rows(
                request.chunk_path,
                qpp_stage_model,
                request.year,
                test_mode=request.test_mode,
                **row_limit_by_name,
            )
    elif request.dataset_key == "svi_zcta":
        if request.release_year is not None:
            await _load_svi_rows(
                request.chunk_path,
                request.classes["PricingSviZcta"],
                request.year,
                test_mode=request.test_mode,
                release_year=request.release_year,
                **row_limit_by_name,
            )
        else:
            await _load_svi_rows(
                request.chunk_path,
                request.classes["PricingSviZcta"],
                request.year,
                test_mode=request.test_mode,
                **row_limit_by_name,
            )
    elif request.dataset_key in V50_DATASET_KEYS:
        await load_v50_chunk_into_stage(
            dataset_key=request.dataset_key,
            chunk_id=request.chunk_id,
            chunk_path=request.chunk_path,
            classes=request.classes,
            schema=request.schema,
            year=request.year,
            test_mode=request.test_mode,
            **row_limit_by_name,
        )
    else:
        raise RuntimeError(f"Unsupported dataset_key for chunk processing: {request.dataset_key}")


async def provider_quality_process_chunk(ctx, task: dict[str, Any] | None = None, **_kwargs: Any) -> dict[str, Any]:
    """Load one provider-quality source chunk into staging tables."""
    task = task or {}
    dataset_key = str(task.get("dataset_key") or "")
    chunk_id = str(task.get("chunk_id") or "")
    chunk_path = str(task.get("chunk_path") or "")
    if not dataset_key or not chunk_id or not chunk_path:
        raise RuntimeError("Chunk payload is missing required fields: dataset_key/chunk_id/chunk_path.")
    if not Path(chunk_path).exists():
        raise RuntimeError(f"Chunk file does not exist: {chunk_path}")

    import_id_val = _normalize_import_id(task.get("import_id"))
    run_id = str(task.get("run_id") or "")
    test_mode = bool(task.get("test_mode", False))
    raw_test_row_limit = task.get("test_row_limit")
    if raw_test_row_limit is not None and not test_mode:
        raise ValueError("Provider quality chunk override 'test_row_limit' requires test_mode=True.")
    test_row_limit = (
        _parse_positive_test_cap(raw_test_row_limit, field_name="test_row_limit", minimum=10)
        if raw_test_row_limit is not None
        else None
    )
    stage_suffix = str(task.get("stage_suffix") or _build_stage_suffix(import_id_val, run_id))
    schema = str(task.get("schema") or get_import_schema("HLTHPRT_DB_SCHEMA", "mrf", test_mode))
    year = max(_safe_int(task.get("reporting_year"), PROVIDER_QUALITY_MIN_YEAR), 2013)

    await ensure_database(test_mode)
    classes = _staging_classes(stage_suffix, schema)
    await _load_quality_chunk_into_stage(
        _QualityChunkLoadRequest(
            dataset_key=dataset_key,
            chunk_id=chunk_id,
            chunk_path=chunk_path,
            classes=classes,
            schema=schema,
            year=year,
            test_mode=test_mode,
            release_year=_to_int(task.get("release_year")),
            test_row_limit=test_row_limit,
        )
    )
    redis = ctx.get("redis")
    if redis is not None and run_id:
        await _mark_chunk_done_with_retry(redis, run_id, chunk_id)
        total_chunks, done_chunks = await _get_run_progress(redis, run_id, 0)
        enqueue_live_progress(
            run_id=run_id,
            importer="provider-quality",
            status="running",
            phase="provider-quality chunks running",
            unit="chunks",
            done=done_chunks,
            total=total_chunks,
            message=f"processed {done_chunks}/{total_chunks} chunks",
        )
    return {"ok": True, "chunk_id": chunk_id, "dataset_key": dataset_key}


async def _acquire_finalize_locks_or_retry(
    redis,
    run_id: str,
    expected_chunks: int,
    global_lock_owner: str,
) -> tuple[bool, int, int, float | None]:
    if redis is None or not run_id:
        return False, expected_chunks, expected_chunks, None
    if await redis.get(_state_key(run_id, "finalized")):
        return True, 0, 0, None
    total_chunks, done_chunks = await _get_run_progress(redis, run_id, expected_chunks)
    if done_chunks < total_chunks:
        enqueue_live_progress(
            run_id=run_id,
            importer="provider-quality",
            status="running",
            phase="provider-quality chunks running",
            unit="chunks",
            done=done_chunks,
            total=total_chunks,
            message=f"waiting for chunks {done_chunks}/{total_chunks}",
        )
        print(f"[finalize] waiting for chunks: done={done_chunks}/{total_chunks} run_id={run_id}", flush=True)
        raise Retry(defer=PROVIDER_QUALITY_FINISH_RETRY_SECONDS)
    if not await _has_finalize_lock(redis, run_id):
        raise Retry(defer=PROVIDER_QUALITY_FINISH_RETRY_SECONDS)
    lock_started_at = asyncio.get_running_loop().time()
    if not await _has_global_finalize_lock(redis, global_lock_owner):
        raise Retry(defer=PROVIDER_QUALITY_FINISH_RETRY_SECONDS)
    return False, total_chunks, done_chunks, lock_started_at


@dataclass(frozen=True)
class _FinalizeExecutionContext:
    """Immutable run parameters passed into finalize materialization and publication."""

    classes: dict[str, type]
    schema: str
    run_id: str
    import_id_val: str
    stage_suffix: str
    is_test_mode: bool
    manifest: dict[str, Any]
    is_degraded_run: bool
    is_test_or_degraded: bool
    total_chunks: int
    done_chunks: int


def _validate_manifest_identity(
    manifest: dict[str, Any],
    *,
    run_id: str,
    stage_suffix: str,
    context: str,
) -> None:
    """Require manifest run_id and stage_suffix to be non-empty exact matches without padding."""
    expected_stage = stage_suffix if isinstance(stage_suffix, str) else ""
    manifest_stage_raw = manifest.get("stage_suffix")
    manifest_stage = manifest_stage_raw if isinstance(manifest_stage_raw, str) else ""
    if (
        not manifest_stage.strip()
        or not expected_stage.strip()
        or manifest_stage != manifest_stage.strip()
        or manifest_stage != expected_stage
    ):
        raise RuntimeError(f"Manifest stage_suffix {manifest_stage!r} does not match {expected_stage!r} {context}.")
    expected_run_id = run_id if isinstance(run_id, str) else ""
    manifest_run_id_raw = manifest.get("run_id")
    manifest_run_id = manifest_run_id_raw if isinstance(manifest_run_id_raw, str) else ""
    if (
        not manifest_run_id.strip()
        or not expected_run_id.strip()
        or manifest_run_id != manifest_run_id.strip()
        or manifest_run_id != expected_run_id
    ):
        raise RuntimeError(f"Manifest run_id {manifest_run_id!r} does not match {expected_run_id!r} {context}.")


def _validate_optional_manifest_identity(exec_ctx: _FinalizeExecutionContext, context: str) -> None:
    """Validate manifest identity when present, even on test or degraded runs."""
    if exec_ctx.manifest:
        _validate_manifest_identity(
            exec_ctx.manifest,
            run_id=exec_ctx.run_id,
            stage_suffix=exec_ctx.stage_suffix,
            context=context,
        )


def _validate_sharded_finalize_preconditions(exec_ctx: _FinalizeExecutionContext) -> None:
    """Validate finalized manifest identity and chunk completion before sharded phase checkpoints."""
    _validate_optional_manifest_identity(exec_ctx, "before sharded materialization")
    if exec_ctx.is_test_or_degraded:
        return
    if not exec_ctx.manifest:
        raise RuntimeError(
            "Missing finalized provider-quality run manifest before sharded materialization; "
            "refusing to checkpoint incomplete stage."
        )
    manifest_chunks = _safe_int(exec_ctx.manifest.get("total_chunks"), 0)
    required_chunks = max(exec_ctx.total_chunks, manifest_chunks)
    if required_chunks > 0 and exec_ctx.done_chunks < required_chunks:
        raise Retry(defer=PROVIDER_QUALITY_FINISH_RETRY_SECONDS)


async def _materialize_and_prepare_finalize_stage(redis, exec_ctx: _FinalizeExecutionContext) -> tuple[int, ...]:
    """Materialize staged provider-quality tables, preserve prior years if enabled, and build indexes."""
    _validate_optional_manifest_identity(exec_ctx, "before materialization")
    staged_years = _materialize_reporting_years(exec_ctx.manifest)
    if redis is not None and exec_ctx.run_id:
        await mark_control_run(
            exec_ctx.run_id,
            status="finalizing",
            phase_detail="provider-quality finalizing",
            progress_message="finalizing",
            progress={
                "unit": "chunks",
                "total": exec_ctx.total_chunks,
                "done": exec_ctx.done_chunks,
                "pct": 99,
                "message": "finalizing",
                "phase": "provider-quality finalizing",
            },
        )
    step_started_at = _step_start("materialize provider quality rows")
    use_sharded = (
        PROVIDER_QUALITY_COHORT_ENABLED
        and PROVIDER_QUALITY_MATERIALIZE_SHARDED_ENABLED
        and _cohort_models_present(exec_ctx.classes)
    )
    if use_sharded:
        if redis is None or not exec_ctx.run_id:
            raise RuntimeError("Sharded provider-quality materialization requires redis and run_id.")
        _validate_sharded_finalize_preconditions(exec_ctx)
        await _materialize_quality_rows_sharded(
            redis,
            classes=exec_ctx.classes,
            schema=exec_ctx.schema,
            run_id=exec_ctx.run_id,
            stage_suffix=exec_ctx.stage_suffix,
            test_mode=exec_ctx.is_test_mode,
            manifest=exec_ctx.manifest,
        )
    else:
        await _materialize_quality_rows(
            exec_ctx.classes, exec_ctx.schema, exec_ctx.run_id, reporting_years=staged_years
        )
    _step_end("materialize provider quality rows", step_started_at)
    if PROVIDER_QUALITY_PRESERVE_PRIOR_YEARS and not exec_ctx.is_test_or_degraded and exec_ctx.classes:
        step_started_at = _step_start("preserve prior serving years in staging")
        is_cohort_run = bool(PROVIDER_QUALITY_COHORT_ENABLED and _cohort_models_present(exec_ctx.classes))
        await _preserve_prior_years_in_stage(
            exec_ctx.classes,
            exec_ctx.schema,
            staged_years,
            target_model_version=PROVIDER_QUALITY_MODEL_VERSION if is_cohort_run else "v2.0_legacy",
        )
        _step_end("preserve prior serving years in staging", step_started_at)
    if PROVIDER_QUALITY_DEFER_STAGE_INDEXES:
        step_started_at = _step_start("build provider quality staging indexes")
        await _build_staging_indexes(exec_ctx.classes, exec_ctx.schema)
        _step_end("build provider quality staging indexes", step_started_at)
    return staged_years


@dataclass(frozen=True)
class _FinalizeOutcome:
    """Result of executing finalize materialization and optional live publication."""

    is_published: bool


async def _assert_stage_table_covers_years(
    schema: str,
    model_cls: type | None,
    staged_years: tuple[int, ...],
    label: str,
) -> None:
    """Require at least one staged row per target reporting year in a source table."""
    if model_cls is None or not staged_years:
        return
    year_list_sql = ", ".join(str(int(year)) for year in staged_years)
    year_rows = await db.all(
        f"SELECT year, COUNT(*) AS cnt FROM {schema}.{model_cls.__tablename__} "
        f"WHERE year IN ({year_list_sql}) GROUP BY year"
    )
    covered_years = {
        int(year_val)
        for row_entry in year_rows
        if (year_val := _row_value(row_entry, "year")) is not None and _safe_int(_row_value(row_entry, "cnt"), 0) > 0
    }
    missing_years = [year for year in staged_years if year not in covered_years]
    if missing_years:
        raise RuntimeError(f"Staged {label} source rows missing target years {missing_years}; refusing publish.")


async def _validate_stage_source_coverage(
    exec_ctx: _FinalizeExecutionContext,
    stage_counts_by_metric: dict[str, int],
    staged_years: tuple[int, ...],
) -> None:
    """Verify QPP and SVI staging tables cover every target reporting year before live swap."""
    sources_by_key = exec_ctx.manifest.get("sources") if isinstance(exec_ctx.manifest.get("sources"), dict) else {}
    qpp_specs = sources_by_key.get("qpp_provider")
    if not isinstance(qpp_specs, list) or not qpp_specs or int(stage_counts_by_metric.get("qpp_rows") or 0) <= 0:
        raise RuntimeError("Staged QPP source table or manifest QPP provenance is empty; refusing publish.")
    svi_specs = sources_by_key.get("svi_zcta")
    if not isinstance(svi_specs, list) or not svi_specs or int(stage_counts_by_metric.get("svi_rows") or 0) <= 0:
        raise RuntimeError("Staged SVI source table or manifest SVI provenance is empty; refusing publish.")
    await _assert_stage_table_covers_years(
        exec_ctx.schema, exec_ctx.classes.get("PricingQppProvider"), staged_years, "QPP"
    )
    await _assert_stage_table_covers_years(exec_ctx.schema, exec_ctx.classes.get("PricingSviZcta"), staged_years, "SVI")


async def _validate_stage_ready_for_publish(
    exec_ctx: _FinalizeExecutionContext,
    stage_counts_by_metric: dict[str, int] | None,
    staged_years: tuple[int, ...],
) -> None:
    """Reject missing manifests, empty/unavailable candidates, or incomplete chunks before swap."""
    live_schema = get_import_schema("HLTHPRT_DB_SCHEMA", "mrf", False)
    if (exec_ctx.is_test_mode or bool(exec_ctx.manifest.get("test_mode"))) and exec_ctx.schema == live_schema:
        raise RuntimeError(f"Refusing to publish test-mode provider-quality run into live schema {live_schema!r}.")
    if not exec_ctx.manifest:
        raise RuntimeError("Missing provider-quality run manifest; refusing to publish without provenance.")
    _validate_manifest_identity(
        exec_ctx.manifest,
        run_id=exec_ctx.run_id,
        stage_suffix=exec_ctx.stage_suffix,
        context="before publish",
    )
    manifest_chunks = _safe_int(exec_ctx.manifest.get("total_chunks"), 0)
    required_chunks = max(exec_ctx.total_chunks, manifest_chunks)
    if required_chunks > 0 and exec_ctx.done_chunks < required_chunks:
        raise RuntimeError(
            f"Incomplete provider-quality chunks ({exec_ctx.done_chunks}/{required_chunks}); refusing publish."
        )
    if stage_counts_by_metric is None:
        return
    if not staged_years:
        raise RuntimeError("Provider-quality run manifest has no target years; refusing publish.")
    for metric_key in ("score_rows", "measure_rows", "domain_rows"):
        if int(stage_counts_by_metric.get(metric_key) or 0) <= 0:
            raise RuntimeError(f"Staged provider quality {metric_key} is empty; refusing to replace live tables.")
    await _validate_stage_source_coverage(exec_ctx, stage_counts_by_metric, staged_years)
    score_model = exec_ctx.classes.get("PricingProviderQualityScore")
    if score_model is None:
        return
    year_list_sql = ", ".join(str(int(year)) for year in staged_years)
    year_rows = await db.all(
        f"SELECT year, COUNT(*) AS cnt FROM {exec_ctx.schema}.{score_model.__tablename__} "
        f"WHERE year IN ({year_list_sql}) AND score_0_100 IS NOT NULL "
        f"AND COALESCE(score_method, 'direct') <> 'unavailable' GROUP BY year"
    )
    covered_years = {
        int(year_val)
        for row_entry in year_rows
        if (year_val := _row_value(row_entry, "year")) is not None and _safe_int(_row_value(row_entry, "cnt"), 0) > 0
    }
    missing_years = [year for year in staged_years if year not in covered_years]
    if missing_years:
        raise RuntimeError(f"Staged provider quality scores missing target years {missing_years}; refusing publish.")


async def _load_published_stage_counts(redis, run_id: str) -> tuple[bool, dict[str, int] | None]:
    """Return whether this run already committed its table swap plus cached stage row counts."""
    if redis is None or not run_id or not hasattr(redis, "get"):
        return False, None
    if not await redis.get(_state_key(run_id, "published")):
        return False, None
    raw_counts = _decode_redis_str(await redis.get(_state_key(run_id, "published_counts"))).strip()
    if not raw_counts:
        return True, None
    try:
        parsed_counts = json.loads(raw_counts)
    except Exception:
        return True, None
    if not isinstance(parsed_counts, dict):
        return True, None
    return True, {str(metric_key): _safe_int(metric_val, 0) for metric_key, metric_val in parsed_counts.items()}


async def _record_published_state(
    redis,
    run_id: str,
    stage_counts_by_metric: dict[str, int] | None,
) -> None:
    """Persist post-swap marker so retries after a metadata write failure skip re-swapping."""
    if redis is None or not run_id or not hasattr(redis, "set"):
        return
    await redis.set(_state_key(run_id, "published"), "1", ex=PROVIDER_QUALITY_REDIS_TTL_SECONDS)
    if stage_counts_by_metric is not None:
        await redis.set(
            _state_key(run_id, "published_counts"),
            json.dumps(stage_counts_by_metric, sort_keys=True),
            ex=PROVIDER_QUALITY_REDIS_TTL_SECONDS,
        )


async def _materialize_and_publish_stage(
    redis,
    exec_ctx: _FinalizeExecutionContext,
) -> tuple[bool, str, dict[str, int] | None]:
    """Materialize staged tables and atomically swap them unless already published on an earlier attempt."""
    is_already_published, recovered_counts = await _load_published_stage_counts(redis, exec_ctx.run_id)
    if is_already_published:
        logger.info("Recovering post-swap metadata finalization for already-published run_id=%s", exec_ctx.run_id)
        return True, "published", recovered_counts
    staged_years = await _materialize_and_prepare_finalize_stage(redis, exec_ctx)
    stage_counts_by_metric = (
        await _collect_stage_row_counts(exec_ctx.classes, exec_ctx.schema, staged_years)
        if exec_ctx.classes and "PricingQppProvider" in exec_ctx.classes
        else None
    )
    if exec_ctx.is_test_or_degraded:
        logger.warning(
            "Skipping live table publish for test/degraded run run_id=%s test_mode=%s degraded=%s",
            exec_ctx.run_id,
            exec_ctx.is_test_mode,
            exec_ctx.is_degraded_run,
        )
        run_status = "degraded_test" if exec_ctx.is_degraded_run else "test_staged"
        return False, run_status, stage_counts_by_metric
    await _validate_stage_ready_for_publish(exec_ctx, stage_counts_by_metric, staged_years)
    step_started_at = _step_start("publish provider quality staging -> final")
    await _publish_by_table_rename(exec_ctx.classes, exec_ctx.schema)
    _step_end("publish provider quality staging -> final", step_started_at)
    await _record_published_state(redis, exec_ctx.run_id, stage_counts_by_metric)
    return True, "published", stage_counts_by_metric


async def _execute_finalize_body(redis, exec_ctx: _FinalizeExecutionContext) -> _FinalizeOutcome:
    """Materialize staged tables, publish non-degraded runs, and record run metadata."""
    is_published, run_status, stage_counts_by_metric = await _materialize_and_publish_stage(redis, exec_ctx)

    is_cohort_run = bool(PROVIDER_QUALITY_COHORT_ENABLED and _cohort_models_present(exec_ctx.classes))
    effective_manifest = (
        exec_ctx.manifest
        if is_cohort_run or not exec_ctx.manifest
        else {**exec_ctx.manifest, "model_version": "v2.0_legacy"}
    )
    step_started_at = _step_start("write provider quality run metadata")
    if stage_counts_by_metric is not None:
        await _insert_run_metadata(
            exec_ctx.schema,
            exec_ctx.run_id,
            exec_ctx.import_id_val,
            effective_manifest,
            status=run_status,
            row_counts_by_metric=stage_counts_by_metric,
        )
    else:
        await _insert_run_metadata(
            exec_ctx.schema, exec_ctx.run_id, exec_ctx.import_id_val, effective_manifest, status=run_status
        )
    _step_end("write provider quality run metadata", step_started_at)
    await _cleanup_temp_tables(exec_ctx.classes, exec_ctx.schema)
    if redis is not None and exec_ctx.run_id:
        await redis.set(_state_key(exec_ctx.run_id, "finalized"), "1", ex=PROVIDER_QUALITY_REDIS_TTL_SECONDS)
        await redis.expire(_state_key(exec_ctx.run_id, "finalized"), PROVIDER_QUALITY_REDIS_TTL_SECONDS)
    return _FinalizeOutcome(is_published=is_published)


async def _validate_finalize_manifest_or_fail(
    manifest: dict[str, Any],
    *,
    run_id: str,
    import_id_val: str,
    stage_suffix: str,
) -> None:
    """Validate manifest identity before honoring manifest flags or locks; mark run failed on mismatch."""
    if not manifest:
        return
    try:
        _validate_manifest_identity(
            manifest,
            run_id=run_id,
            stage_suffix=stage_suffix,
            context="before finalization",
        )
    except Exception as exc:
        logger.exception("provider quality finalize manifest rejected run_id=%s import_id=%s", run_id, import_id_val)
        await _mark_provider_quality_finalize_failed(run_id, exc)
        raise


async def provider_quality_finalize(ctx, task: dict[str, Any] | None = None, **_kwargs: Any) -> dict[str, Any]:
    """Finalize, validate, and publish a provider-quality run."""
    task = task or {}
    import_id_val = _normalize_import_id(task.get("import_id"))
    run_id = str(task.get("run_id") or "")
    test_mode = bool(task.get("test_mode", False))
    manifest_path = str(task.get("manifest_path") or "")
    schema = str(task.get("schema") or get_import_schema("HLTHPRT_DB_SCHEMA", "mrf", test_mode))
    stage_suffix = str(task.get("stage_suffix") or "")
    redis = ctx.get("redis")

    await ensure_database(test_mode)
    if redis is not None and run_id and hasattr(redis, "get") and await redis.get(_state_key(run_id, "finalized")):
        return {"ok": True, "already_finalized": True, "run_id": run_id, "import_id": import_id_val}
    if not manifest_path and redis is not None and run_id and hasattr(redis, "get"):
        manifest_path = _decode_redis_str(await redis.get(_state_key(run_id, "manifest_path"))).strip()
    manifest = _read_manifest(manifest_path) if manifest_path else {}
    if not run_id:
        run_id = str(manifest.get("run_id") or "")
    if not stage_suffix:
        stage_suffix = str(manifest.get("stage_suffix") or _build_stage_suffix(import_id_val, run_id))
    await _validate_finalize_manifest_or_fail(
        manifest,
        run_id=run_id,
        import_id_val=import_id_val,
        stage_suffix=stage_suffix,
    )
    expected_chunks = _safe_int(manifest.get("total_chunks"), _safe_int(task.get("total_chunks"), 0))
    is_degraded_run = bool(manifest.get("degraded_sources"))
    is_test_or_degraded = bool(test_mode or manifest.get("test_mode") or is_degraded_run)

    global_lock_owner = f"provider_quality:{run_id}:{secrets.token_hex(16)}"
    is_already_finalized, total_chunks, done_chunks, lock_started_at = await _acquire_finalize_locks_or_retry(
        redis, run_id, expected_chunks, global_lock_owner
    )
    if is_already_finalized:
        return {"ok": True, "already_finalized": True, "run_id": run_id, "import_id": import_id_val}
    has_global_lock = lock_started_at is not None

    is_published = False
    try:
        classes = _staging_classes(stage_suffix, schema)
        async with _maintain_global_finalize_lock(redis, global_lock_owner, lease_started_at=lock_started_at):
            finalize_outcome = await _execute_finalize_body(
                redis,
                _FinalizeExecutionContext(
                    classes=classes,
                    schema=schema,
                    run_id=run_id,
                    import_id_val=import_id_val,
                    stage_suffix=stage_suffix,
                    is_test_mode=test_mode,
                    manifest=manifest,
                    is_degraded_run=is_degraded_run,
                    is_test_or_degraded=is_test_or_degraded,
                    total_chunks=total_chunks,
                    done_chunks=done_chunks,
                ),
            )
            is_published = finalize_outcome.is_published
    except Retry:
        raise
    except Exception as exc:
        logger.exception("provider quality finalize failed run_id=%s import_id=%s", run_id, import_id_val)
        await _mark_provider_quality_finalize_failed(run_id, exc)
        raise
    finally:
        if redis is not None and run_id and has_global_lock:
            await _release_global_finalize_lock_safely(redis, global_lock_owner)

    if manifest and not PROVIDER_QUALITY_KEEP_WORKDIR:
        removable_work_dir = _validated_removable_work_dir(manifest.get("work_dir"))
        if removable_work_dir is not None:
            shutil.rmtree(removable_work_dir, ignore_errors=True)

    logger.info(
        "provider quality import finalized: test_mode=%s published=%s import_id=%s run_id=%s",
        test_mode,
        is_published,
        import_id_val,
        run_id,
    )
    await mark_control_run(
        run_id,
        status="succeeded",
        phase_detail="provider-quality finalized",
        progress_message="succeeded",
        metrics={"stage_suffix": stage_suffix, "schema": schema, "published": is_published},
    )
    return {
        "ok": True,
        "published": is_published,
        "import_id": import_id_val,
        "run_id": run_id,
        "stage_suffix": stage_suffix,
        "schema": schema,
    }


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

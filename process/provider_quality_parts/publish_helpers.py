# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Publish, prior-year preservation, and run-metadata helpers for provider-quality imports."""

from __future__ import annotations

import asyncio
import datetime
import json
import logging
import random
from typing import Any

from db.connection import db
from db.models import (
    PricingCmsPublicMeasure,
    PricingProviderEpisodeProfile,
    PricingProviderFacilityAffiliation,
    PricingProviderQualityDomain,
    PricingProviderQualityFeature,
    PricingProviderQualityMeasure,
    PricingProviderQualityScore,
    PricingQppProvider,
    PricingQualityRun,
    PricingSviZcta,
)
from process.procedure_taxonomy_signals import mark_procedure_taxonomy_inputs_changed
from process.provider_quality_parts.config import (
    PROVIDER_QUALITY_MAX_YEAR,
    PROVIDER_QUALITY_MODEL_VERSION,
    PROVIDER_QUALITY_PUBLISH_LOCK_RETRIES,
    PROVIDER_QUALITY_PUBLISH_LOCK_RETRY_BASE_SECONDS,
    PROVIDER_QUALITY_PUBLISH_LOCK_RETRY_MAX_SECONDS,
    PROVIDER_QUALITY_PUBLISH_LOCK_TIMEOUT,
)
from process.provider_quality_parts.execution_helpers import _push_objects_with_retry
from process.provider_quality_parts.lifecycle import _archived_identifier
from process.provider_quality_parts.model_helpers import _cohort_model_classes
from process.provider_quality_parts.state import _safe_int
from process.provider_quality_parts.table_helpers import (
    _index_name_for_table,
    _is_table_available,
    _row_value,
    _table_columns,
)
from process.reference_family_result_generation import publish_local_reference_family_generation
from process.stage_grant_helpers import mirror_stage_table_grants, verify_published_table_select_grants

logger = logging.getLogger("process.provider_quality")


def _published_models() -> tuple[type, ...]:
    return (
        PricingQppProvider,
        PricingSviZcta,
        PricingCmsPublicMeasure,
        PricingProviderQualityMeasure,
        PricingProviderQualityDomain,
        PricingProviderQualityScore,
        *_cohort_model_classes(),
        PricingProviderEpisodeProfile,
        PricingProviderFacilityAffiliation,
    )


def _is_lock_timeout_error(error: BaseException) -> bool:
    visited_ids: set[int] = set()
    current: BaseException | None = error
    while current is not None and id(current) not in visited_ids:
        visited_ids.add(id(current))
        pgcode = getattr(current, "pgcode", None) or getattr(current, "sqlstate", None)
        if pgcode in {"55P03", "40P01", "40001"}:
            return True
        message = str(current).lower()
        if any(marker in message for marker in ("55p03", "lock timeout", "could not obtain lock", "deadlock detected")):
            return True
        current = getattr(current, "orig", None) or current.__cause__ or current.__context__
    return False


async def _compatible_prior_years(
    schema: str,
    staged_years: tuple[int, ...],
    *,
    target_model_version: str = PROVIDER_QUALITY_MODEL_VERSION,
) -> tuple[int, ...]:
    """Return live years eligible for preservation only when their model_version matches."""
    if not await _is_table_available(schema, PricingProviderQualityScore.__main_table__):
        return ()
    score_cols = await _table_columns(schema, PricingProviderQualityScore.__main_table__)
    if "year" not in score_cols or "model_version" not in score_cols:
        return ()
    excluded_sql = ", ".join(str(int(year)) for year in staged_years)
    rows = await db.all(
        f"""
        SELECT DISTINCT year
        FROM {schema}.{PricingProviderQualityScore.__main_table__}
        WHERE year NOT IN ({excluded_sql})
          AND model_version = :model_version
        ORDER BY year ASC
        """,
        model_version=target_model_version,
    )
    return tuple(int(year_val) for row_entry in rows if (year_val := _row_value(row_entry, "year")) is not None)


async def _preserve_prior_years_in_stage(
    classes: dict[str, type],
    schema: str,
    staged_years: tuple[int, ...],
    *,
    target_model_version: str = PROVIDER_QUALITY_MODEL_VERSION,
) -> tuple[int, ...]:
    """Copy compatible non-target years from live tables into staging under ACCESS SHARE only."""
    if not staged_years:
        return ()
    preserved_years = await _compatible_prior_years(schema, staged_years, target_model_version=target_model_version)
    if not preserved_years:
        return ()
    preserved_list_sql = ", ".join(str(int(year)) for year in preserved_years)
    for model_class in _published_models():
        stage_model = classes.get(model_class.__name__)
        if stage_model is None:
            continue
        live_table = model_class.__main_table__
        stage_table = stage_model.__tablename__
        if not await _is_table_available(schema, live_table):
            continue
        live_columns = await _table_columns(schema, live_table)
        stage_columns = await _table_columns(schema, stage_table)
        shared_columns = sorted(live_columns.intersection(stage_columns))
        if "year" not in shared_columns:
            continue
        columns_sql = ", ".join(f'"{column_name}"' for column_name in shared_columns)
        async with db.transaction():
            await db.status(f"DELETE FROM {schema}.{stage_table} WHERE year IN ({preserved_list_sql});")
            await db.status(
                f"""
                INSERT INTO {schema}.{stage_table} ({columns_sql})
                SELECT {columns_sql}
                FROM {schema}.{live_table}
                WHERE year IN ({preserved_list_sql});
                """
            )
    return preserved_years


async def _collect_stage_row_counts(
    classes: dict[str, type],
    schema: str,
    staged_years: tuple[int, ...],
) -> dict[str, int]:
    """Count rows in staging tables before atomic rename to avoid post-publish scans."""
    count_spec_by_key = {
        "qpp_rows": classes.get("PricingQppProvider"),
        "svi_rows": classes.get("PricingSviZcta"),
        "measure_rows": classes.get("PricingProviderQualityMeasure"),
        "domain_rows": classes.get("PricingProviderQualityDomain"),
        "score_rows": classes.get("PricingProviderQualityScore"),
    }
    counts_by_metric: dict[str, int] = {}
    year_list_sql = ", ".join(str(int(year)) for year in staged_years) if staged_years else ""
    for metric_key, stage_model in count_spec_by_key.items():
        if stage_model is None:
            counts_by_metric[metric_key] = 0
            continue
        stage_cols = await _table_columns(schema, stage_model.__tablename__)
        where_clause = f" WHERE year IN ({year_list_sql})" if year_list_sql and "year" in stage_cols else ""
        counts_by_metric[metric_key] = _safe_int(
            await db.scalar(f"SELECT COUNT(*) FROM {schema}.{stage_model.__tablename__}{where_clause}"),
            0,
        )
    return counts_by_metric


async def _ensure_stage_tables_present(
    final_classes: tuple[type, ...],
    classes: dict[str, type],
    schema: str,
) -> None:
    for model_class in final_classes:
        staged_model = classes[model_class.__name__]
        if not await _is_table_available(schema, staged_model.__tablename__):
            raise RuntimeError(
                f"Staging table missing for publish: {schema}.{staged_model.__tablename__}. "
                "Aborting publish to protect live tables."
            )


async def _archive_live_index(schema: str, index_name: str) -> None:
    archived_name = _archived_identifier(index_name)
    await db.status(f"DROP INDEX IF EXISTS {schema}.{archived_name};")
    await db.status(f"ALTER INDEX IF EXISTS {schema}.{index_name} RENAME TO {archived_name};")


def _model_secondary_indexes(model_class: type) -> list[dict[str, Any]]:
    indexes: list[dict[str, Any]] = []
    if hasattr(model_class, "__my_initial_indexes__") and model_class.__my_initial_indexes__:
        indexes.extend(model_class.__my_initial_indexes__)
    if hasattr(model_class, "__my_additional_indexes__") and model_class.__my_additional_indexes__:
        indexes.extend(model_class.__my_additional_indexes__)
    return indexes


async def _swap_single_model_table(
    model_class: type,
    staged_model: type,
    schema: str,
) -> None:
    stage = staged_model.__tablename__
    table = model_class.__main_table__
    await db.status(f"DROP TABLE IF EXISTS {schema}.{table}_old;")
    await db.status(f"ALTER TABLE IF EXISTS {schema}.{table} RENAME TO {table}_old;")
    await db.status(f"ALTER TABLE {schema}.{stage} RENAME TO {table};")

    await _archive_live_index(schema, f"{table}_idx_primary")
    primary_name = _index_name_for_table(stage, f"{stage}_idx_primary")
    await db.status(f"ALTER INDEX IF EXISTS {schema}.{primary_name} RENAME TO {table}_idx_primary;")

    for index_spec in _model_secondary_indexes(model_class):
        elements = index_spec.get("index_elements")
        if not elements:
            continue
        base_name = index_spec.get("name") or f"{table}_{'_'.join(elements)}_idx"
        await _archive_live_index(schema, base_name)
        staging_name = index_spec.get("staging_name") or base_name
        staged_index_name = _index_name_for_table(stage, f"{stage}_{staging_name}")
        await db.status(f"ALTER INDEX IF EXISTS {schema}.{staged_index_name} RENAME TO {base_name};")


async def _publish_swap_once(
    final_classes: tuple[type, ...],
    classes: dict[str, type],
    schema: str,
) -> None:
    async with db.transaction():
        await db.status(f"SET LOCAL lock_timeout = '{PROVIDER_QUALITY_PUBLISH_LOCK_TIMEOUT}';")
        for model_class in final_classes:
            await _swap_single_model_table(model_class, classes[model_class.__name__], schema)
        await publish_local_reference_family_generation(db, importer_id="provider-quality", schema_name=schema)
        await mark_procedure_taxonomy_inputs_changed(schema, db.status, PricingProviderQualityFeature.__main_table__)


async def _publish_by_table_rename(classes: dict[str, type], schema: str) -> None:
    """Atomically replace all quality serving tables under bounded sub-second lock_timeout + retry."""
    final_classes = _published_models()
    await _ensure_stage_tables_present(final_classes, classes, schema)
    table_pairs = tuple(
        (str(getattr(model_class, "__main_table__")), str(getattr(classes[model_class.__name__], "__tablename__")))
        for model_class in final_classes
    )
    expected_select_by_table = await mirror_stage_table_grants(db, schema, table_pairs)
    for attempt in range(1, PROVIDER_QUALITY_PUBLISH_LOCK_RETRIES + 1):
        try:
            await _publish_swap_once(final_classes, classes, schema)
            break
        except Exception as error:
            if not _is_lock_timeout_error(error) or attempt >= PROVIDER_QUALITY_PUBLISH_LOCK_RETRIES:
                raise
            base_delay = PROVIDER_QUALITY_PUBLISH_LOCK_RETRY_BASE_SECONDS * (1.5 ** (attempt - 1))
            delay = min(base_delay + random.uniform(0.0, 0.05), PROVIDER_QUALITY_PUBLISH_LOCK_RETRY_MAX_SECONDS)
            logger.warning(
                "provider-quality publish lock_timeout on attempt %s/%s; retrying in %.2fs",
                attempt,
                PROVIDER_QUALITY_PUBLISH_LOCK_RETRIES,
                delay,
            )
            await asyncio.sleep(delay)
    await verify_published_table_select_grants(db, schema, expected_select_by_table)


async def _collect_live_row_counts(schema: str) -> dict[str, int]:
    table_by_metric = {
        "qpp_rows": PricingQppProvider.__tablename__,
        "svi_rows": PricingSviZcta.__tablename__,
        "measure_rows": PricingProviderQualityMeasure.__tablename__,
        "domain_rows": PricingProviderQualityDomain.__tablename__,
        "score_rows": PricingProviderQualityScore.__tablename__,
    }
    return {
        metric_key: _safe_int(await db.scalar(f"SELECT COUNT(*) FROM {schema}.{table_name}"), 0)
        for metric_key, table_name in table_by_metric.items()
    }


def _parse_manifest_timestamp(raw_timestamp: Any, fallback: datetime.datetime) -> datetime.datetime:
    if isinstance(raw_timestamp, datetime.datetime):
        return raw_timestamp
    if isinstance(raw_timestamp, str) and raw_timestamp.strip():
        try:
            return datetime.datetime.fromisoformat(raw_timestamp.strip().replace("Z", "+00:00")).replace(tzinfo=None)
        except ValueError:
            return fallback
    return fallback


async def _insert_run_metadata(
    schema: str,
    run_id: str,
    import_id: str,
    manifest: dict[str, Any],
    *,
    status: str = "published",
    row_counts_by_metric: dict[str, int] | None = None,
) -> None:
    """Persist one PricingQualityRun summary row for a finalized quality build."""
    counts_by_metric = (
        row_counts_by_metric if row_counts_by_metric is not None else await _collect_live_row_counts(schema)
    )
    published_years = manifest.get("published_years")
    published_years_text = (
        ",".join(str(int(year)) for year in published_years)
        if isinstance(published_years, (list, tuple)) and published_years
        else str(_safe_int(manifest.get("year"), PROVIDER_QUALITY_MAX_YEAR))
    )
    now_utc = datetime.datetime.utcnow()
    started_at = _parse_manifest_timestamp(manifest.get("created_at"), now_utc)
    sources_by_dataset = manifest.get("sources", {}) or {}
    run_record_by_field = {
        "run_id": run_id,
        "import_id": import_id,
        "year": _safe_int(manifest.get("year"), PROVIDER_QUALITY_MAX_YEAR),
        "model_version": str(manifest.get("model_version") or PROVIDER_QUALITY_MODEL_VERSION)[:32],
        "published_years": published_years_text[:64],
        "qpp_source_version": json.dumps(sources_by_dataset.get("qpp_provider", []), ensure_ascii=True)[:128],
        "svi_source_version": json.dumps(sources_by_dataset.get("svi_zcta", []), ensure_ascii=True)[:128],
        "status": status,
        "qpp_rows": _safe_int(counts_by_metric.get("qpp_rows"), 0),
        "svi_rows": _safe_int(counts_by_metric.get("svi_rows"), 0),
        "measure_rows": _safe_int(counts_by_metric.get("measure_rows"), 0),
        "domain_rows": _safe_int(counts_by_metric.get("domain_rows"), 0),
        "score_rows": _safe_int(counts_by_metric.get("score_rows"), 0),
        "started_at": started_at,
        "finished_at": now_utc,
        "created_at": now_utc,
        "updated_at": now_utc,
    }
    await _push_objects_with_retry([run_record_by_field], PricingQualityRun, rewrite=False)

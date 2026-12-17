# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""ARQ shard jobs for provider-quality materialization."""

from __future__ import annotations

import logging
import time
from typing import Any

from process.ext.utils import ensure_database, get_import_schema
from process.provider_quality_parts.cohort_context import _build_cohort_materialization_context
from process.provider_quality_parts.cohort_sql import (
    _cohort_sql_phase_2_lsh_shard,
    _cohort_sql_phase_5_measure_shard,
    _cohort_sql_phase_6_domain_shard,
    _cohort_sql_phase_7_score_shard,
    _cohort_sql_shard_delete,
)
from process.provider_quality_parts.config import (
    MAT_PHASE_2_BUILD_LSH_SHARDED,
    MAT_PHASE_5_BUILD_MEASURE_SHARDED,
    MAT_PHASE_6_BUILD_DOMAIN_SHARDED,
    MAT_PHASE_7_BUILD_SCORE_SHARDED,
    PROVIDER_QUALITY_MIN_YEAR,
)
from process.provider_quality_parts.execution_helpers import (
    _count_shard_rows,
    _execute_shard_sql,
)
from process.provider_quality_parts.model_helpers import _staging_classes
from process.provider_quality_parts.state import (
    _get_materialize_phase,
    _is_new_materialize_shard_completion,
    _mark_materialize_done,
    _mark_materialize_failed,
    _record_materialize_phase_duration,
    _safe_int,
)

logger = logging.getLogger("process.provider_quality")


def _materialize_shard_task_values(task: dict[str, Any] | None) -> tuple[str, str, str, bool, int, int, int]:
    task_map = task or {}
    run_id = str(task_map.get("run_id") or "")
    stage_suffix = str(task_map.get("stage_suffix") or "")
    schema = str(
        task_map.get("schema") or get_import_schema("HLTHPRT_DB_SCHEMA", "mrf", bool(task_map.get("test_mode")))
    )
    test_mode = bool(task_map.get("test_mode", False))
    year = max(_safe_int(task_map.get("year"), PROVIDER_QUALITY_MIN_YEAR), 2013)
    shard_count = max(_safe_int(task_map.get("shard_count"), 1), 1)
    shard_id = _safe_int(task_map.get("shard_id"), 0)
    if shard_id < 0 or shard_id >= shard_count:
        raise RuntimeError(f"Invalid shard payload: shard_id={shard_id} shard_count={shard_count}")
    if not run_id or not stage_suffix:
        raise RuntimeError("Shard payload is missing required fields: run_id/stage_suffix.")
    return run_id, stage_suffix, schema, test_mode, year, shard_id, shard_count


async def _count_materialize_shard_rows(
    schema: str,
    target_table: str,
    *,
    run_id: str,
    phase: str,
    year: int,
    shard_id: int,
    shard_count: int,
    checkpoint: str,
) -> int | None:
    try:
        return await _count_shard_rows(
            schema,
            target_table,
            year=year,
            shard_id=shard_id,
            shard_count=shard_count,
        )
    except Exception as exc:
        logger.warning(
            "provider quality materialize shard %s-count failed run_id=%s phase=%s year=%s shard_id=%s/%s table=%s error=%s",
            checkpoint,
            run_id,
            phase,
            year,
            shard_id,
            shard_count,
            target_table,
            exc,
        )
        return None


async def _materialize_shard_rows(
    task_values: tuple[str, str, str, bool, int, int, int],
    *,
    sql_builder,
    phase: str,
    target_table_key: str,
    include_run_id: bool,
    npi_bounds: tuple[int | None, int | None] = (None, None),
) -> tuple[int | None, int | None]:
    run_id, stage_suffix, schema, test_mode, year, shard_id, shard_count = task_values
    await ensure_database(test_mode)
    classes = _staging_classes(stage_suffix, schema)
    cohort_context = await _build_cohort_materialization_context(classes, schema)
    npi_lower, npi_upper = npi_bounds
    parameter_by_name: dict[str, Any] = {
        "year": year,
        "shard_id": shard_id,
        "shard_count": shard_count,
    }
    if npi_lower is not None and npi_upper is not None:
        cohort_context["use_npi_range_shard"] = True
        parameter_by_name["npi_lower"] = int(npi_lower)
        parameter_by_name["npi_upper"] = int(npi_upper)
    if include_run_id:
        parameter_by_name["run_id"] = run_id
    built_sql = sql_builder(cohort_context)
    row_counts = await _execute_shard_sql(built_sql, **parameter_by_name)
    if isinstance(row_counts, list) and len(row_counts) >= 2:
        return row_counts[0], row_counts[-1]
    if isinstance(row_counts, list) and len(row_counts) == 1:
        return None, row_counts[0]
    return None, None


def _parse_shard_npi_bounds(task: dict[str, Any] | None) -> tuple[int | None, int | None]:
    task_by_field = task or {}
    raw_lower = task_by_field.get("npi_lower")
    raw_upper = task_by_field.get("npi_upper")
    if raw_lower is not None and raw_upper is not None:
        return int(raw_lower), int(raw_upper)
    return None, None


async def _record_shard_completion(
    redis,
    run_id: str,
    phase: str,
    shard_key: str,
    duration_sec: float,
) -> None:
    if redis is None:
        return
    is_new_completion = await _is_new_materialize_shard_completion(redis, run_id, shard_key, phase=phase)
    if is_new_completion and (not hasattr(redis, "sadd") or await _get_materialize_phase(redis, run_id) == phase):
        await _mark_materialize_done(redis, run_id)
    await _record_materialize_phase_duration(redis, run_id, phase, duration_sec)


async def _run_materialize_shard_job(
    ctx,
    task: dict[str, Any] | None,
    *,
    sql_builder,
    phase: str,
    target_table_key: str,
    include_run_id: bool = False,
) -> dict[str, Any]:
    """Run one provider-quality materialization shard."""
    task_values = _materialize_shard_task_values(task)
    run_id, _stage_suffix, _schema, _test_mode, year, shard_id, shard_count = task_values
    redis = ctx.get("redis")
    started_at = time.monotonic()
    npi_bounds = _parse_shard_npi_bounds(task)
    try:
        rows_before, rows_after = await _materialize_shard_rows(
            task_values,
            sql_builder=sql_builder,
            phase=phase,
            target_table_key=target_table_key,
            include_run_id=include_run_id,
            npi_bounds=npi_bounds,
        )
        duration_sec = max(time.monotonic() - started_at, 0.0)
        logger.info(
            "provider quality materialize shard done run_id=%s phase=%s year=%s shard_id=%s shard_count=%s duration_sec=%.3f rows_deleted=%s rows_inserted=%s rows_final=%s",
            run_id,
            phase,
            year,
            shard_id,
            shard_count,
            duration_sec,
            rows_before,
            rows_after,
            rows_after,
        )
        await _record_shard_completion(redis, run_id, phase, f"{phase}:{year}:{shard_id}", duration_sec)
    except Exception:
        if redis is not None:
            await _mark_materialize_failed(redis, run_id)
        logger.exception(
            "provider quality materialize shard failed run_id=%s phase=%s year=%s shard_id=%s shard_count=%s",
            run_id,
            phase,
            year,
            shard_id,
            shard_count,
        )
        raise
    return {
        "ok": True,
        "run_id": run_id,
        "phase": phase,
        "year": year,
        "shard_id": shard_id,
        "shard_count": shard_count,
    }


def _shard_statements_for_table(table_key: str, insert_sql_builder):
    """Build explicit (DELETE, INSERT) statement pair avoiding sibling CTE races."""

    def _build_pair(cohort_context: dict[str, Any]) -> tuple[str, str]:
        delete_sql = _cohort_sql_shard_delete(
            cohort_context["schema"],
            cohort_context[table_key],
            use_npi_range=bool(cohort_context.get("use_npi_range_shard")),
        )
        insert_sql = insert_sql_builder(cohort_context)
        return (delete_sql, insert_sql)

    return _build_pair


async def provider_quality_materialize_lsh_shard(
    ctx, task: dict[str, Any] | None = None, **_kwargs: Any
) -> dict[str, Any]:
    """Materialize one provider-quality LSH shard."""
    return await _run_materialize_shard_job(
        ctx,
        task,
        sql_builder=_shard_statements_for_table("lsh_table", _cohort_sql_phase_2_lsh_shard),
        phase=MAT_PHASE_2_BUILD_LSH_SHARDED,
        target_table_key="lsh_table",
    )


async def provider_quality_materialize_measure_shard(
    ctx, task: dict[str, Any] | None = None, **_kwargs: Any
) -> dict[str, Any]:
    """Materialize one provider-quality measure shard."""
    return await _run_materialize_shard_job(
        ctx,
        task,
        sql_builder=_shard_statements_for_table("measure_table", _cohort_sql_phase_5_measure_shard),
        phase=MAT_PHASE_5_BUILD_MEASURE_SHARDED,
        target_table_key="measure_table",
    )


async def provider_quality_materialize_domain_shard(
    ctx, task: dict[str, Any] | None = None, **_kwargs: Any
) -> dict[str, Any]:
    """Materialize one provider-quality domain shard."""
    return await _run_materialize_shard_job(
        ctx,
        task,
        sql_builder=_shard_statements_for_table("domain_table", _cohort_sql_phase_6_domain_shard),
        phase=MAT_PHASE_6_BUILD_DOMAIN_SHARDED,
        target_table_key="domain_table",
    )


async def provider_quality_materialize_score_shard(
    ctx, task: dict[str, Any] | None = None, **_kwargs: Any
) -> dict[str, Any]:
    """Materialize one provider-quality score shard."""
    return await _run_materialize_shard_job(
        ctx,
        task,
        sql_builder=_shard_statements_for_table("score_table", _cohort_sql_phase_7_score_shard),
        phase=MAT_PHASE_7_BUILD_SCORE_SHARDED,
        target_table_key="score_table",
        include_run_id=True,
    )

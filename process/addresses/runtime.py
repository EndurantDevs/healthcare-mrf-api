# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Runtime option parsing, phase timing, progress, and schema helpers for entity-address jobs."""

from __future__ import annotations

import datetime
import hashlib
import os
import time
from collections.abc import Awaitable, Callable, Iterable, Mapping
from dataclasses import dataclass
from typing import Any

from db.models import db
from process import entity_address_preparation_admission as preparation_admission
from process import entity_address_rows_preparation as prepared_rows
from process.addresses.compat import unified_logger, unified_module, unified_override
from process.addresses.constants import (
    DEFAULT_AGGREGATE_SOURCE_RECORD_IDS,
    DEFAULT_FINAL_SUMMARY_COUNTS,
    DEFAULT_POST_PUBLISH_INDEX_CONCURRENTLY,
    DEFAULT_POST_PUBLISH_INDEX_PROFILE,
    DEFAULT_PROVIDER_DIRECTORY_SOURCE_BATCH_SIZE,
    DEFAULT_RAW_GROUP_INDEX_PROFILE,
    DEFAULT_STAGE_INDEX_PROFILE,
    HOSPITAL_FACILITY_TAXONOMY_CODES,
    POSTGRES_IDENTIFIER_MAX_LENGTH,
)
from process.entity_address_dependency_bindings import validate_schema_name as _validate_schema_name
from process.live_progress import enqueue_live_progress
from process.live_progress import write_phase_progress as _emit_phase_progress

__all__ = (
    "SqlPhaseProgress",
    "archived_identifier",
    "clean_optional",
    "coerce_rowcount",
    "coerce_str_list",
    "emit_sql_progress",
    "ensure_schema_exists",
    "entity_address_sql_settings",
    "env_int",
    "env_sql_setting",
    "execute_sql_phase",
    "fallback_summary_counts",
    "format_seconds",
    "has_positive_source_limit",
    "hospital_facility_taxonomy_codes_sql",
    "int_context_metric",
    "invoke_sql_phase",
    "is_env_enabled",
    "is_publish_requested",
    "is_task_flag_enabled",
    "is_truthy",
    "location_key_shard_filter_sql",
    "normalize_import_id",
    "phase_timing_rows",
    "provider_directory_source_batch_size",
    "provider_directory_source_id_batches",
    "record_phase_timing",
    "row_mapping",
    "run_prepared_source_phase",
    "runtime_config_metrics",
    "sql_literal",
    "stage_summary_counts",
    "status_with_entity_address_tuning",
    "string_array_literal",
)


@dataclass(frozen=True)
class SqlPhaseProgress:
    """Optional progress parameters for one timed SQL phase execution."""

    run_id: str | None = None
    unit: str = "run"
    done: int | None = None
    total: int | None = None
    pct: float | None = None
    message: str | None = None
    emit_start: bool = False
    emit_done: bool = False


def normalize_import_id(raw: str | None) -> str:
    """Normalize an optional import identifier to alphanumeric characters or today's date."""
    if raw:
        cleaned = "".join(ch for ch in str(raw) if ch.isalnum())
        if cleaned:
            return cleaned[:32]
    return datetime.datetime.now().strftime("%Y%m%d")


def archived_identifier(name: str, suffix: str = "_old") -> str:
    """Build a PostgreSQL-safe suffixed identifier within the 63-byte limit."""
    max_len = unified_override("POSTGRES_IDENTIFIER_MAX_LENGTH", POSTGRES_IDENTIFIER_MAX_LENGTH)
    candidate = f"{name}{suffix}"
    if len(candidate) <= max_len:
        return candidate
    digest = hashlib.sha1(name.encode("utf-8")).hexdigest()[:8]
    trim_to = max(1, max_len - len(suffix) - len(digest) - 1)
    return f"{name[:trim_to]}_{digest}{suffix}"


def is_env_enabled(name: str, default: bool) -> bool:
    """Parse one boolean environment flag with a typed default."""
    raw = os.getenv(name)
    if raw is None:
        return default
    return str(raw).strip().lower() in {"1", "true", "yes", "on"}


def is_truthy(value: Any) -> bool:
    """Interpret booleans and common string truthy tokens."""
    if isinstance(value, bool):
        return value
    if value is None:
        return False
    return str(value).strip().lower() in {"1", "true", "yes", "on"}


def clean_optional(value: Any) -> str | None:
    """Strip an optional text value and convert blank strings to None."""
    cleaned = str(value or "").strip()
    return cleaned or None


def coerce_str_list(value: Any) -> list[str]:
    """Coerce a comma-separated string or iterable into unique non-empty strings."""
    if value is None:
        return []
    if isinstance(value, str):
        candidates: list[Any] = value.split(",")
    elif isinstance(value, (list, tuple, set)):
        candidates = list(value)
    else:
        candidates = [value]
    cleaned_values: list[str] = []
    seen_values: set[str] = set()
    for raw_entry in candidates:
        text_entry = clean_optional(raw_entry)
        if not text_entry or text_entry in seen_values:
            continue
        seen_values.add(text_entry)
        cleaned_values.append(text_entry)
    return cleaned_values


def provider_directory_source_batch_size(task: Mapping[str, Any]) -> int:
    """Resolve the Provider Directory source batch size from task options."""
    raw = task.get("provider_directory_source_batch_size")
    if raw in (None, ""):
        raw = task.get("provider_directory_batch_size")
    if raw in (None, ""):
        return unified_override(
            "DEFAULT_PROVIDER_DIRECTORY_SOURCE_BATCH_SIZE",
            DEFAULT_PROVIDER_DIRECTORY_SOURCE_BATCH_SIZE,
        )
    return max(int(raw), 0)


def provider_directory_source_id_batches(
    source_ids: list[str] | tuple[str, ...] | None,
    batch_size: int,
) -> list[list[str]]:
    """Partition provider-directory source identifiers into bounded batches."""
    ids = list(source_ids or [])
    if not ids or batch_size <= 0 or len(ids) <= batch_size:
        return [ids]
    return [ids[index : index + batch_size] for index in range(0, len(ids), batch_size)]


def has_positive_source_limit(
    task: Mapping[str, Any] | None = None,
    limit_per_source: int | None = None,
) -> bool:
    """Return whether a positive per-source row limit is active."""
    raw_limit: Any = limit_per_source
    if raw_limit is None and task:
        raw_limit = task.get("limit_per_source")
        if raw_limit in (None, ""):
            raw_limit = task.get("source_limit")
    return raw_limit not in (None, "") and int(raw_limit) > 0


def is_task_flag_enabled(
    task: Mapping[str, Any] | None,
    key: str,
    default: bool = False,
) -> bool:
    """Read one boolean flag from a task mapping with a default."""
    if task and task.get(key) not in (None, ""):
        return is_truthy(task.get(key))
    return default


def is_publish_requested(
    task: Mapping[str, Any],
    *,
    test_mode: bool,
    limit_per_source: int | None = None,
) -> bool:
    """Return whether this run should publish staged entity-address tables.

    Bounded/test pilots are stage-only by default so they can prove runtime
    behavior without replacing the live serving table with a small sample.
    """
    if task.get("skip_publish") not in (None, ""):
        return not is_truthy(task.get("skip_publish"))
    if task.get("publish") not in (None, ""):
        return is_truthy(task.get("publish"))
    return not (test_mode or has_positive_source_limit(task, limit_per_source))


def env_int(name: str, default: int, minimum: int = 0) -> int:
    """Parse an integer environment variable bounded below by minimum."""
    raw = os.getenv(name)
    if raw is None or str(raw).strip() == "":
        return default
    return max(int(raw), minimum)


def env_sql_setting(name: str, default: str | None) -> str | None:
    """Read an optional SQL session setting from the environment."""
    raw = os.getenv(name)
    if raw is None:
        return default
    cleaned = str(raw).strip()
    return cleaned or None


def sql_literal(value: str | None) -> str:
    """Quote a Python string as a PostgreSQL string literal or NULL."""
    if value is None:
        return "NULL"
    return "'" + str(value).replace("'", "''") + "'"


def string_array_literal(values: Iterable[str]) -> str:
    """Format a non-empty sequence of strings as a PostgreSQL varchar[] literal."""
    entry_list = list(values)
    if not entry_list:
        raise ValueError("values must be non-empty")
    items_sql = ", ".join(sql_literal(entry) for entry in entry_list)
    return f"ARRAY[{items_sql}]::varchar[]"


def location_key_shard_filter_sql(
    expression: str,
    *,
    shards: int = 1,
    shard: int | None = None,
) -> str:
    """Build an optional hashtext shard predicate for a location-key expression."""
    shard_count = max(int(shards or 1), 1)
    if shard_count <= 1:
        return ""
    shard_index = 0 if shard is None else int(shard)
    return f"""
       AND (((hashtext({expression}) % {shard_count}) + {shard_count}) % {shard_count}) = {shard_index}
    """


def hospital_facility_taxonomy_codes_sql(indent: str = "                ") -> str:
    """Format hospital facility taxonomy codes as a SQL literal list."""
    return (",\n" + indent).join(sql_literal(code) for code in HOSPITAL_FACILITY_TAXONOMY_CODES)


def entity_address_sql_settings() -> list[tuple[str, str]]:
    """Postgres settings for each heavy entity-address SQL statement.

    These are intentionally scoped with SET LOCAL inside the statement
    transaction so the importer can use PTG-style tuned bulk execution without
    leaking settings into unrelated DB work.
    """
    admission = unified_override("preparation_admission", preparation_admission)
    return admission.native_sql_settings()


def format_seconds(seconds: float) -> str:
    """Format an elapsed duration in compact human-readable units."""
    if seconds >= 3600:
        return f"{seconds / 3600:.1f}h"
    if seconds >= 60:
        return f"{seconds / 60:.1f}m"
    return f"{seconds:.1f}s"


def record_phase_timing(
    context: dict[str, Any],
    phase: str,
    elapsed_seconds: float,
    rowcount: int | None,
) -> None:
    """Accumulate timing, wall span, and rowcount telemetry for one phase."""
    timings = context.setdefault("phase_timings", {})
    entry = timings.setdefault(
        phase,
        {
            "count": 0,
            "seconds": 0.0,
            "max_seconds": 0.0,
            "first_started_at": None,
            "last_finished_at": None,
            "wall_seconds": 0.0,
            "rows": 0,
        },
    )
    finished_at = time.time()
    started_at = finished_at - float(elapsed_seconds or 0.0)
    entry["count"] = int(entry.get("count") or 0) + 1
    entry["seconds"] = round(float(entry.get("seconds") or 0.0) + elapsed_seconds, 3)
    entry["max_seconds"] = round(max(float(entry.get("max_seconds") or 0.0), elapsed_seconds), 3)
    first_started_at = entry.get("first_started_at")
    last_finished_at = entry.get("last_finished_at")
    if first_started_at is None or started_at < float(first_started_at):
        entry["first_started_at"] = round(started_at, 6)
    if last_finished_at is None or finished_at > float(last_finished_at):
        entry["last_finished_at"] = round(finished_at, 6)
    if entry.get("first_started_at") is not None and entry.get("last_finished_at") is not None:
        entry["wall_seconds"] = round(
            float(entry["last_finished_at"]) - float(entry["first_started_at"]),
            3,
        )
    if rowcount is not None and rowcount >= 0:
        entry["rows"] = int(entry.get("rows") or 0) + int(rowcount)


def coerce_rowcount(value: Any) -> int | None:
    """Convert an optional database status count into an integer or None."""
    if isinstance(value, int):
        return value
    if value is None:
        return None
    try:
        return int(value)
    except TypeError, ValueError:
        return None


def int_context_metric(context: Mapping[str, Any], name: str) -> int:
    """Read an integer metric from a context dictionary, defaulting to zero."""
    try:
        return int(context.get(name) or 0)
    except TypeError, ValueError:
        return 0


def runtime_config_metrics(context: Mapping[str, Any]) -> dict[str, Any]:
    """Build the runtime configuration metrics snapshot for control-run reporting."""
    published_elapsed = context.get("published_elapsed_seconds")
    return {
        "inline_source_evidence": bool(context.get("inline_source_evidence")),
        "split_array_aggregates": bool(context.get("split_array_aggregates")),
        "source_table_shards": int_context_metric(context, "source_table_shards"),
        "source_select_count": int_context_metric(context, "source_select_count"),
        "source_concurrency": int_context_metric(context, "source_concurrency"),
        "raw_location_key_index_skipped": bool(context.get("raw_location_key_index_skipped")),
        "enrich_shards": int_context_metric(context, "enrich_shards"),
        "enrich_concurrency": int_context_metric(context, "enrich_concurrency"),
        "aggregate_shards": int_context_metric(context, "aggregate_shards"),
        "aggregate_concurrency": int_context_metric(context, "aggregate_concurrency"),
        "stage_index_concurrency": int_context_metric(context, "stage_index_concurrency"),
        "stage_index_profile": str(context.get("stage_index_profile") or DEFAULT_STAGE_INDEX_PROFILE),
        "post_publish_index_profile": str(
            context.get("post_publish_index_profile") or DEFAULT_POST_PUBLISH_INDEX_PROFILE
        ),
        "post_publish_index_concurrency": int_context_metric(context, "post_publish_index_concurrency"),
        "post_publish_index_concurrently": bool(
            context.get("post_publish_index_concurrently", DEFAULT_POST_PUBLISH_INDEX_CONCURRENTLY)
        ),
        "post_publish_index_pending": bool(context.get("post_publish_index_pending")),
        "post_publish_index_total": int_context_metric(context, "post_publish_index_total"),
        "post_publish_index_completed": int_context_metric(context, "post_publish_index_completed"),
        "post_publish_index_timings": list(context.get("post_publish_index_timings") or []),
        "post_publish_index_error": context.get("post_publish_index_error"),
        "post_publish_skipped_indexes": list(context.get("post_publish_skipped_indexes") or []),
        "raw_group_index_profile": str(context.get("raw_group_index_profile") or DEFAULT_RAW_GROUP_INDEX_PROFILE),
        "stage_index_timings": list(context.get("stage_index_timings") or []),
        "aggregate_source_record_ids": bool(
            context.get("aggregate_source_record_ids", DEFAULT_AGGREGATE_SOURCE_RECORD_IDS)
        ),
        "final_summary_counts": bool(context.get("final_summary_counts", DEFAULT_FINAL_SUMMARY_COUNTS)),
        "raw_stage_kept": bool(context.get("raw_stage_kept")),
        "unlogged_stage": bool(context.get("unlogged_stage")),
        "partial_replacement_logged": bool(context.get("partial_replacement_logged")),
        "geo_assurance_compaction": context.get("geo_assurance_compaction"),
        "stage_persistence": context.get("stage_persistence"),
        "cutover_attempts": int_context_metric(context, "cutover_attempts"),
        "published_elapsed_seconds": (round(float(published_elapsed), 3) if published_elapsed is not None else None),
    }


async def status_with_entity_address_tuning(statement: str) -> int | None:
    """Execute one SQL statement with entity-address session tuning."""
    admission = unified_override("preparation_admission", preparation_admission)
    return await admission.tuned_status(statement)


async def emit_sql_progress(context: Mapping[str, Any], **progress_fields: Any) -> None:
    """Route SQL progress updates to finalizing phase progress or live progress."""
    if context.get("finalizing_phase_progress"):
        emit_phase = unified_override("_emit_phase_progress", _emit_phase_progress)
        await emit_phase(
            progress_fields["run_id"],
            progress_fields["phase"],
            unit="operations",
            done=int(progress_fields["done"] or 0),
            total=int(progress_fields["total"] or 1),
            message=progress_fields["message"],
        )
    else:
        enqueue = unified_override("enqueue_live_progress", enqueue_live_progress)
        enqueue(**progress_fields)


async def execute_sql_phase(
    statement: str,
    *,
    context: dict[str, Any],
    phase: str,
    progress: SqlPhaseProgress | None = None,
    execute: Callable[[str], Awaitable[int | None]] | None = None,
) -> int | None:
    """Execute one timed SQL phase with optional start and completion progress events."""
    phase_progress = progress or SqlPhaseProgress()
    started = time.monotonic()
    progress_by_field: dict[str, Any] = {
        "run_id": phase_progress.run_id,
        "importer": "entity-address-unified",
        "status": "running",
        "phase": phase,
        "unit": phase_progress.unit,
        "done": phase_progress.done,
        "total": phase_progress.total,
        "pct": phase_progress.pct,
        "message": phase_progress.message or phase,
        "source": "entity-address-unified-sql-progress",
    }
    emit_progress_fn = unified_override("_emit_sql_progress", emit_sql_progress)
    record_timing_fn = unified_override("_record_phase_timing", record_phase_timing)
    if phase_progress.run_id and phase_progress.emit_start:
        await emit_progress_fn(context, **progress_by_field)
    status_fn = unified_override("_status_with_entity_address_tuning", status_with_entity_address_tuning)
    rowcount = await (execute or status_fn)(statement)
    elapsed = time.monotonic() - started
    record_timing_fn(context, phase, elapsed, rowcount)
    if phase_progress.run_id and phase_progress.emit_done:
        count_message = f"{rowcount:,} row(s), " if rowcount is not None and rowcount >= 0 else ""
        progress_by_field["message"] = f"{phase_progress.message or phase}: {count_message}{format_seconds(elapsed)}"
        if context.get("finalizing_phase_progress"):
            progress_by_field["done"] = phase_progress.total or 1
        await emit_progress_fn(context, **progress_by_field)
    return rowcount


async def invoke_sql_phase(
    statement: str,
    *,
    context: dict[str, Any] | None,
    phase: str,
    progress: SqlPhaseProgress | None = None,
    execute: Callable[[str], Awaitable[int | None]] | None = None,
) -> int | None:
    """Invoke ``_run_sql_phase`` via the facade override when loaded, else execute directly."""
    override = unified_override("_run_sql_phase", None)
    if override is not None:
        call_kwargs: dict[str, Any] = {"context": context, "phase": phase}
        if progress is not None:
            if progress.run_id is not None:
                call_kwargs["run_id"] = progress.run_id
            if progress.unit != "run" or progress.run_id is not None:
                call_kwargs["unit"] = progress.unit
            if progress.done is not None:
                call_kwargs["done"] = progress.done
            if progress.total is not None:
                call_kwargs["total"] = progress.total
            if progress.pct is not None:
                call_kwargs["pct"] = progress.pct
            if progress.message is not None:
                call_kwargs["message"] = progress.message
            if progress.emit_start:
                call_kwargs["emit_start"] = True
            if progress.emit_done:
                call_kwargs["emit_done"] = True
        if execute is not None:
            call_kwargs["execute"] = execute
        return await override(statement, **call_kwargs)
    return await execute_sql_phase(
        statement,
        context=context if context is not None else {},
        phase=phase,
        progress=progress,
        execute=execute,
    )


async def run_prepared_source_phase(
    db_schema: str,
    source_select: Any,
    build_sql: Any,
    phase_options: Any,
    *,
    include_base_address_version: bool = True,
    stage_table: str | None = None,
) -> Any:
    """Share the preparation transaction and progress adapter across both SQL builders."""
    rows_mod = unified_override("prepared_rows", prepared_rows)
    return await rows_mod.run_prepared_source_phase(
        unified_module(),
        db_schema,
        source_select,
        build_sql,
        phase_options,
        include_base_address_version=include_base_address_version,
        **({} if stage_table is None else {"stage_table": stage_table}),
    )


def row_mapping(row: Any) -> dict[str, Any]:
    """Convert a SQLAlchemy row or mapping object into a plain dictionary."""
    mapping = getattr(row, "_mapping", None)
    if mapping is not None:
        return dict(mapping)
    if isinstance(row, dict):
        return row
    return dict(row)


async def stage_summary_counts(db_schema: str, stage_table: str) -> dict[str, int]:
    """Query aggregate staged, NPI, inferred, and multi-source row counts."""
    admission = unified_override("preparation_admission", preparation_admission)
    active_db = unified_override("db", db)
    summary_rows = await admission.read_all(
        active_db,
        f"""
        SELECT
            COUNT(*)::bigint AS staged_rows,
            COUNT(*) FILTER (WHERE entity_type = 'npi')::bigint AS npi_rows,
            COUNT(*) FILTER (WHERE inferred_npi IS NOT NULL)::bigint AS inferred_rows,
            COUNT(*) FILTER (WHERE multi_source_confirmed IS TRUE)::bigint AS multi_source_rows
          FROM {db_schema}.{stage_table};
        """,
    )
    if not summary_rows:
        return {
            "staged_rows": 0,
            "npi_rows": 0,
            "inferred_rows": 0,
            "multi_source_rows": 0,
        }
    summary_row = row_mapping(summary_rows[0])
    return {
        "staged_rows": int(summary_row.get("staged_rows") or 0),
        "npi_rows": int(summary_row.get("npi_rows") or 0),
        "inferred_rows": int(summary_row.get("inferred_rows") or 0),
        "multi_source_rows": int(summary_row.get("multi_source_rows") or 0),
    }


def phase_timing_rows(context: Mapping[str, Any] | Any, phase: str) -> int:
    """Return the recorded row count for one named phase timing entry."""
    timings = context.get("phase_timings") if isinstance(context, Mapping) else None
    if not isinstance(timings, dict):
        return 0
    timing = timings.get(phase)
    if not isinstance(timing, dict):
        return 0
    try:
        return int(timing.get("rows") or 0)
    except TypeError, ValueError:
        return 0


def fallback_summary_counts(context: Mapping[str, Any]) -> dict[str, int] | None:
    """Derive fallback summary counts from replacement or aggregation metrics."""
    replacement_rows = int_context_metric(context, "partial_provider_directory_replacement_rows")
    if replacement_rows > 0:
        return {
            "staged_rows": replacement_rows,
            "npi_rows": 0,
            "inferred_rows": 0,
            "multi_source_rows": 0,
        }
    aggregated_rows = phase_timing_rows(context, "entity-address-unified aggregating") or phase_timing_rows(
        context, "entity-address-unified rust streaming materialize"
    )
    if aggregated_rows > 0:
        return {
            "staged_rows": aggregated_rows,
            "npi_rows": 0,
            "inferred_rows": 0,
            "multi_source_rows": 0,
        }
    return None


async def ensure_schema_exists(db_schema: str) -> None:
    """Ensure the validated target PostgreSQL schema exists before DDL."""
    validated_schema = _validate_schema_name(db_schema)
    active_db = unified_override("db", db)
    admission = unified_override("preparation_admission", preparation_admission)
    try:
        await active_db.status(f"CREATE SCHEMA IF NOT EXISTS {validated_schema};")
    except Exception as exc:
        exists = bool(
            await admission.read_scalar(active_db, f"SELECT to_regnamespace('{validated_schema}') IS NOT NULL;")
        )
        if exists:
            unified_logger().warning(
                "Schema %s already exists but CREATE SCHEMA failed (%s); continuing",
                validated_schema,
                exc,
            )
            return
        raise

# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PostgreSQL COPY upserts, run-scope claiming, and failure-status persistence."""

from __future__ import annotations

import asyncio
import json
import logging
import uuid
from collections.abc import Iterable, Iterator, Mapping
from datetime import UTC, date, datetime
from typing import Any

from sqlalchemy import ARRAY, Date, DateTime, func, select, text
from sqlalchemy import JSON as SQLAlchemyJSON

from db.models import (
    ProviderProfileArtifact,
    ProviderProfileFact,
    ProviderProfileImportRun,
    ProviderProfileProjection,
    ProviderProfileSourceRecord,
    db,
)

from .compat import florida_override
from .constants import (
    _COPY_UPSERT_TABLES,
    _POSTGRES_IDENTIFIER,
    _POSTGRES_IDENTIFIER_MAX_BYTES,
    _RUN_ID_RE,
    _TRANSIENT_DATABASE_ERROR_NAMES,
    DEFAULT_COPY_UPSERT_BATCH_ROWS,
    DEFAULT_COPY_UPSERT_ENABLED,
    DEFAULT_COPY_UPSERT_MIN_ROWS,
    DEFAULT_FAILURE_STATUS_ATTEMPTS,
    DEFAULT_FAILURE_STATUS_TIMEOUT_SECONDS,
    DEFAULT_FAILURE_STATUS_WINDOW_SECONDS,
    MAX_FAILURE_STATUS_RETRY_DELAY_SECONDS,
    _CopyUpsertUnavailable,
)
from .parsing import _utcnow

logger = logging.getLogger(__name__)


async def _ensure_tables() -> None:
    database = florida_override("db", db)
    for model in (
        florida_override("ProviderProfileImportRun", ProviderProfileImportRun),
        florida_override("ProviderProfileArtifact", ProviderProfileArtifact),
        florida_override("ProviderProfileSourceRecord", ProviderProfileSourceRecord),
        florida_override("ProviderProfileFact", ProviderProfileFact),
        florida_override("ProviderProfileProjection", ProviderProfileProjection),
    ):
        table = model.__table__
        relation = f'"{table.schema or "mrf"}"."{table.name}"'
        if (
            await database.scalar(
                text("SELECT to_regclass(:relation)"),
                relation=relation,
            )
            is None
        ):
            await database.create_table(table, checkfirst=True)


def _is_copy_upsert_enabled() -> bool:
    return bool(florida_override("DEFAULT_COPY_UPSERT_ENABLED", DEFAULT_COPY_UPSERT_ENABLED))


def _copy_upsert_min_rows() -> int:
    return max(int(florida_override("DEFAULT_COPY_UPSERT_MIN_ROWS", DEFAULT_COPY_UPSERT_MIN_ROWS)), 1)


def _copy_upsert_batch_rows() -> int:
    return max(int(florida_override("DEFAULT_COPY_UPSERT_BATCH_ROWS", DEFAULT_COPY_UPSERT_BATCH_ROWS)), 1)


def _validated_identifier(identifier: Any) -> str:
    value = str(identifier or "")
    if not _POSTGRES_IDENTIFIER.fullmatch(value) or len(value.encode("utf-8")) > _POSTGRES_IDENTIFIER_MAX_BYTES:
        raise ValueError(f"unsafe PostgreSQL identifier: {value!r}")
    return value


def _quoted_identifier(identifier: Any) -> str:
    return f'"{_validated_identifier(identifier)}"'


def _copy_stage_table_name(table_name: str) -> str:
    identifier = f"fl_pp_{_validated_identifier(table_name)}_{uuid.uuid4().hex[:12]}"
    return _validated_identifier(identifier)


def _strip_postgres_nuls(value: Any) -> Any:
    if isinstance(value, str):
        return value.replace("\x00", "")
    if isinstance(value, list):
        return [_strip_postgres_nuls(item) for item in value]
    if isinstance(value, tuple):
        return tuple(_strip_postgres_nuls(item) for item in value)
    if isinstance(value, dict):
        return {_strip_postgres_nuls(key): _strip_postgres_nuls(item) for key, item in value.items()}
    return value


def _copy_json_default(value: Any) -> Any:
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    return str(value)


def _copy_value_for_type(column_type: Any, field_value: Any) -> Any:
    field_value = _strip_postgres_nuls(field_value)
    if field_value is None:
        return None
    if isinstance(column_type, SQLAlchemyJSON):
        return json.dumps(
            field_value,
            sort_keys=True,
            separators=(",", ":"),
            default=_copy_json_default,
        )
    if isinstance(column_type, ARRAY):
        if isinstance(field_value, str):
            try:
                field_value = json.loads(field_value)
            except json.JSONDecodeError as exc:
                raise ValueError("COPY array value must be a JSON array or sequence") from exc
        if not isinstance(field_value, (list, tuple)):
            raise ValueError("COPY array value must be a sequence")
        return [_copy_value_for_type(column_type.item_type, profile_item) for profile_item in field_value]
    if isinstance(column_type, DateTime):
        if isinstance(field_value, str):
            field_value = datetime.fromisoformat(field_value.strip().replace("Z", "+00:00"))
        if not isinstance(field_value, datetime):
            raise ValueError("COPY timestamp value must be datetime or ISO-8601 text")
        if not getattr(column_type, "timezone", False) and field_value.tzinfo is not None:
            field_value = field_value.astimezone(UTC).replace(tzinfo=None)
        return field_value
    if isinstance(column_type, Date):
        if isinstance(field_value, datetime):
            return field_value.date()
        if isinstance(field_value, str):
            return date.fromisoformat(field_value.strip())
        if not isinstance(field_value, date):
            raise ValueError("COPY date value must be date or ISO-8601 text")
    return field_value


def _copy_records(
    table: Any,
    rows: list[dict[str, Any]],
) -> tuple[list[str], list[tuple[Any, ...]]]:
    columns = list(table.columns)
    column_names = [_validated_identifier(column.name) for column in columns]
    return (
        column_names,
        [tuple(_copy_value_for_type(column.type, row.get(column.name)) for column in columns) for row in rows],
    )


def _copy_upsert_statement_parts(
    table_name: str,
    schema_name: str,
    key: str,
    column_names: list[str],
) -> tuple[str, str, str, str, str]:
    """Build validated identifiers and conflict SQL for one COPY merge."""
    stage_table = _copy_stage_table_name(table_name)
    quoted_stage = _quoted_identifier(stage_table)
    target_ref = f"{_quoted_identifier(schema_name)}.{_quoted_identifier(table_name)}"
    quoted_columns = ", ".join(_quoted_identifier(column_name) for column_name in column_names)
    update_columns = [column_name for column_name in column_names if column_name != key]
    conflict_action = (
        "DO UPDATE SET "
        + ", ".join(
            f"{_quoted_identifier(column_name)} = EXCLUDED.{_quoted_identifier(column_name)}"
            for column_name in update_columns
        )
        if update_columns
        else "DO NOTHING"
    )
    return stage_table, quoted_stage, target_ref, quoted_columns, conflict_action


def _copy_records_to_table_driver(connection: Any) -> Any:
    """Return the active driver's COPY callable or reject the fast path."""
    raw_connection = connection.raw_connection
    driver_connection = getattr(
        raw_connection,
        "driver_connection",
        raw_connection,
    )
    copy_records_to_table = getattr(
        driver_connection,
        "copy_records_to_table",
        None,
    )
    if copy_records_to_table is None:
        unavailable_error = florida_override("_CopyUpsertUnavailable", _CopyUpsertUnavailable)
        raise unavailable_error("active database driver lacks copy_records_to_table")
    return copy_records_to_table


async def _copy_upsert_chunk_on_connection(
    connection: Any,
    model: Any,
    source_rows: list[dict[str, Any]],
    key: str,
) -> None:
    """COPY one bounded chunk and merge it in the same short transaction."""
    table = model.__table__
    table_name = _validated_identifier(table.name)
    schema_name = _validated_identifier(table.schema or "mrf")
    key = _validated_identifier(key)
    table_columns = {_validated_identifier(column.name) for column in table.columns}
    if key not in table_columns:
        raise ValueError(f"conflict key {key!r} is not a column of {table_name!r}")

    copy_records_to_table = florida_override("_copy_records_to_table_driver", _copy_records_to_table_driver)(connection)
    column_names, copy_rows = florida_override("_copy_records", _copy_records)(table, source_rows)
    (
        stage_table,
        quoted_stage,
        target_ref,
        quoted_columns,
        conflict_action,
    ) = florida_override("_copy_upsert_statement_parts", _copy_upsert_statement_parts)(
        table_name,
        schema_name,
        key,
        column_names,
    )

    await connection.status(
        f"""
        CREATE TEMP TABLE {quoted_stage}
        (LIKE {target_ref} INCLUDING DEFAULTS) ON COMMIT DROP;
        """
    )
    await copy_records_to_table(
        stage_table,
        columns=column_names,
        records=copy_rows,
    )
    await connection.status(
        f"""
        INSERT INTO {target_ref} ({quoted_columns})
        SELECT {quoted_columns}
          FROM {quoted_stage}
        ON CONFLICT ({_quoted_identifier(key)}) {conflict_action};
        """
    )


async def _copy_upsert_chunk(model: Any, rows: list[dict[str, Any]], key: str) -> None:
    from process.provider_profile_copy_upsert import copy_upsert_chunk

    database = florida_override("db", db)
    copy_on_connection = florida_override("_copy_upsert_chunk_on_connection", _copy_upsert_chunk_on_connection)
    unavailable_error = florida_override("_CopyUpsertUnavailable", _CopyUpsertUnavailable)
    await copy_upsert_chunk(
        database,
        model,
        rows,
        key,
        copy_on_connection=copy_on_connection,
        unavailable_error=unavailable_error,
    )


async def _upsert_rows_values(
    model: Any,
    rows: list[dict[str, Any]],
    key: str,
) -> None:
    """Preserve the original SQLAlchemy chunked-upsert compatibility path."""
    database = florida_override("db", db)
    for offset in range(0, len(rows), 1_000):
        chunk = rows[offset : offset + 1_000]
        statement = database.insert(model.__table__).values(chunk)
        update_fields_by_key = {
            column.name: getattr(statement.excluded, column.name)
            for column in model.__table__.columns
            if column.name != key
        }
        await statement.on_conflict_do_update(
            index_elements=[key],
            set_=update_fields_by_key,
        ).status()


def _coalesced_upsert_rows(
    rows: Iterable[dict[str, Any]],
    key: str,
) -> list[dict[str, Any]]:
    """Keep the final payload for each conflict key in one bounded batch."""
    row_by_conflict_key: dict[Any, dict[str, Any]] = {}
    for row in rows:
        row_by_conflict_key[row[key]] = row
    return list(row_by_conflict_key.values())


async def _upsert_rows(model: Any, rows: list[dict[str, Any]], key: str) -> None:
    if not rows:
        return
    rows = florida_override("_coalesced_upsert_rows", _coalesced_upsert_rows)(rows, key)
    table_name = _validated_identifier(model.__table__.name)
    copy_tables = florida_override("_COPY_UPSERT_TABLES", _COPY_UPSERT_TABLES)
    is_copy_enabled = florida_override("_is_copy_upsert_enabled", _is_copy_upsert_enabled)
    min_rows = florida_override("_copy_upsert_min_rows", _copy_upsert_min_rows)
    upsert_values = florida_override("_upsert_rows_values", _upsert_rows_values)
    if table_name not in copy_tables or not is_copy_enabled() or len(rows) < min_rows():
        await upsert_values(model, rows, key)
        return

    batch_rows = florida_override("_copy_upsert_batch_rows", _copy_upsert_batch_rows)()
    copy_chunk = florida_override("_copy_upsert_chunk", _copy_upsert_chunk)
    unavailable_error = florida_override("_CopyUpsertUnavailable", _CopyUpsertUnavailable)
    is_copy_available = True
    for offset in range(0, len(rows), batch_rows):
        chunk = rows[offset : offset + batch_rows]
        if is_copy_available:
            try:
                await copy_chunk(model, chunk, key)
                continue
            except unavailable_error:
                is_copy_available = False
        await upsert_values(model, chunk, key)


async def _retained_import_counts(run_id: str) -> dict[str, int]:
    """Count unique rows retained after content-key conflict resolution."""
    database = florida_override("db", db)
    source_record_model = florida_override("ProviderProfileSourceRecord", ProviderProfileSourceRecord)
    fact_model = florida_override("ProviderProfileFact", ProviderProfileFact)
    retained_counts = await database.first(
        select(
            func.count().label("source_records"),
            func.count().filter(source_record_model.match_status == "deterministic").label("matched_records"),
            func.count()
            .filter(
                source_record_model.match_status == "deterministic",
                source_record_model.matched_npi.is_not(None),
            )
            .label("projectable_records"),
            (select(func.count()).select_from(fact_model).where(fact_model.run_id == run_id).scalar_subquery()).label(
                "facts"
            ),
        )
        .select_from(source_record_model)
        .where(source_record_model.run_id == run_id)
    )
    if retained_counts is None:
        raise RuntimeError("provider_profile_retained_counts_missing")
    retained_counts_by_key = retained_counts._mapping
    retained_source_records = int(retained_counts_by_key["source_records"] or 0)
    return {
        "retained_source_records": retained_source_records,
        "retained_facts": int(retained_counts_by_key["facts"] or 0),
        "retained_matched_records": int(retained_counts_by_key["matched_records"] or 0),
        "retained_non_projectable_records": retained_source_records
        - int(retained_counts_by_key["projectable_records"] or 0),
    }


async def _claim_import_run(run_row: Mapping[str, Any]) -> None:
    """Atomically claim one run scope; completed or partial replay fails closed."""
    database = florida_override("db", db)
    import_run_model = florida_override("ProviderProfileImportRun", ProviderProfileImportRun)
    run_id = str(run_row.get("run_id") or "")
    if not _RUN_ID_RE.fullmatch(run_id):
        raise ValueError("provider_profile_run_id_invalid")
    statement = (
        database.insert(import_run_model.__table__)
        .values(dict(run_row))
        .on_conflict_do_nothing(index_elements=["run_id"])
        .returning(import_run_model.run_id)
    )
    claimed_run_id = await statement.scalar()
    if claimed_run_id == run_id:
        return
    existing_status = await database.scalar(select(import_run_model.status).where(import_run_model.run_id == run_id))
    if existing_status == "completed":
        raise RuntimeError(f"provider_profile_run_already_completed:{run_id}")
    raise RuntimeError(f"provider_profile_run_scope_exists:{run_id}:{existing_status or 'unknown'}")


def _failure_status_attempts() -> int:
    return max(int(florida_override("DEFAULT_FAILURE_STATUS_ATTEMPTS", DEFAULT_FAILURE_STATUS_ATTEMPTS)), 1)


def _failure_status_timeout_seconds() -> float:
    return max(
        float(florida_override("DEFAULT_FAILURE_STATUS_TIMEOUT_SECONDS", DEFAULT_FAILURE_STATUS_TIMEOUT_SECONDS)),
        0.1,
    )


def _failure_status_window_seconds() -> float:
    return max(
        float(florida_override("DEFAULT_FAILURE_STATUS_WINDOW_SECONDS", DEFAULT_FAILURE_STATUS_WINDOW_SECONDS)),
        0.1,
    )


def _exception_chain(exc: BaseException) -> Iterator[BaseException]:
    seen_items: set[int] = set()
    current: BaseException | None = exc
    while current is not None and id(current) not in seen_items:
        seen_items.add(id(current))
        yield current
        current = getattr(current, "orig", None) or current.__cause__ or current.__context__


def _is_transient_database_error(exc: BaseException) -> bool:
    return any(
        isinstance(item, (ConnectionError, TimeoutError)) or type(item).__name__ in _TRANSIENT_DATABASE_ERROR_NAMES
        for item in _exception_chain(exc)
    )


async def _dispose_failed_database_pool(timeout_seconds: float) -> None:
    """Drop stale pooled sockets without changing the configured DB engine."""
    database = florida_override("db", db)
    async_module = florida_override("asyncio", asyncio)
    engine = getattr(database, "engine", None)
    dispose = getattr(engine, "dispose", None)
    if not callable(dispose):
        return
    try:
        await async_module.wait_for(
            dispose(),
            timeout=max(min(timeout_seconds, 5.0), 0.1),
        )
    except Exception:
        # The next status attempt is authoritative; pool disposal is only a
        # bounded aid for PostgreSQL restart/recovery.
        logger.debug("Failed to dispose database pool before failure-status retry", exc_info=True)
        return


def _failed_status_values(
    run_row: Mapping[str, Any],
    original_error: BaseException,
    cleanup_error: str | None,
) -> dict[str, Any]:
    """Build the stable terminal-failure update for one import attempt."""
    utcnow_fn = florida_override("_utcnow", _utcnow)
    error_payload_by_key = {
        "type": type(original_error).__name__,
        "message": str(original_error),
    }
    if cleanup_error:
        error_payload_by_key["stage_cleanup_error"] = cleanup_error
    return {
        "status": "failed",
        "metrics": run_row.get("metrics") or {},
        "error": error_payload_by_key,
        "finished_at": utcnow_fn(),
    }


async def _persist_failed_run_attempt(
    run_id: str,
    status_values_by_key: dict[str, Any],
    timeout_seconds: float,
) -> Any:
    database = florida_override("db", db)
    import_run_model = florida_override("ProviderProfileImportRun", ProviderProfileImportRun)
    async_module = florida_override("asyncio", asyncio)
    statement = (
        database.update(import_run_model.__table__)
        .where(
            import_run_model.run_id == run_id,
            import_run_model.status != "completed",
        )
        .values(**status_values_by_key)
    )
    return await async_module.wait_for(statement.status(), timeout=timeout_seconds)


async def _mark_failed_run_status(
    *,
    run_id: str,
    run_row: dict[str, Any],
    original_error: BaseException,
    cleanup_error: str | None,
) -> str | None:
    """Best-effort failure status that never overwrites an atomic completion."""
    async_module = florida_override("asyncio", asyncio)
    dispose_pool = florida_override("_dispose_failed_database_pool", _dispose_failed_database_pool)
    status_values_by_key = florida_override("_failed_status_values", _failed_status_values)(
        run_row, original_error, cleanup_error
    )
    attempts = florida_override("_failure_status_attempts", _failure_status_attempts)()
    timeout_seconds = florida_override("_failure_status_timeout_seconds", _failure_status_timeout_seconds)()
    loop = async_module.get_running_loop()
    deadline = loop.time() + florida_override("_failure_status_window_seconds", _failure_status_window_seconds)()
    last_error: Exception | None = None
    for attempt in range(attempts):
        remaining_seconds = deadline - loop.time()
        if remaining_seconds <= 0:
            break
        try:
            affected_rows = await _persist_failed_run_attempt(
                run_id,
                status_values_by_key,
                min(timeout_seconds, remaining_seconds),
            )
            if affected_rows:
                run_row.update(status_values_by_key)
            return None
        except Exception as exc:
            last_error = exc
            is_transient = florida_override("_is_transient_database_error", _is_transient_database_error)
            if attempt + 1 >= attempts or not is_transient(exc):
                break
            remaining_seconds = deadline - loop.time()
            if remaining_seconds <= 0:
                break
            await dispose_pool(remaining_seconds)
            max_retry_delay = florida_override(
                "MAX_FAILURE_STATUS_RETRY_DELAY_SECONDS", MAX_FAILURE_STATUS_RETRY_DELAY_SECONDS
            )
            retry_delay = min(
                2.0 * (2**attempt),
                max_retry_delay,
                max(deadline - loop.time(), 0.0),
            )
            if retry_delay <= 0:
                break
            await async_module.sleep(retry_delay)
    if last_error is None:
        return "unknown failure while recording failed import status"
    return f"{type(last_error).__name__}: {last_error}"

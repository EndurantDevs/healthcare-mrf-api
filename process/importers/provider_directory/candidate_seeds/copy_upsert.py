# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Provider-directory bounded COPY and VALUES upsert execution and dataset mutation locks."""

from __future__ import annotations

import contextlib
import hashlib
import json
import os
import re
import time
from collections.abc import AsyncGenerator, Iterable
from typing import Any

from sqlalchemy import or_
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.sql.sqltypes import JSON as SQLAlchemyJSON

from db.connection import ConnectionProxy
from db.models import ProviderDirectoryDatasetResource, ProviderDirectoryEndpointDataset, ProviderDirectoryLocation, db
from process.importers.provider_directory.candidate_seeds.upsert_expressions import (
    PROVIDER_DIRECTORY_RUN_METADATA_COLUMNS,
    _effective_update_expression,
    _effective_update_sql,
)
from process.importers.provider_directory.compat import monolith_attr, monolith_override
from process.importers.provider_directory.publication import _json_default
from process.provider_directory_generic_source_policy import source_native_executor as _require_source_native_connection

__all__ = (
    "_bound_upsert_session",
    "_clear_resource_rows_seen",
    "_copy_record",
    "_copy_stage_changed_where_sql",
    "_copy_stage_primary_key_join_sql",
    "_copy_upsert_changed_where_sql",
    "_copy_upsert_conflict_sql",
    "_copy_upsert_connection",
    "_copy_upsert_min_rows",
    "_copy_upsert_rows",
    "_copy_upsert_select_sql",
    "_dedupe_rows_by_primary_key",
    "_endpoint_dataset_statuses_by_id",
    "_import_seen_stage_table_name",
    "_is_copy_upsert_enabled",
    "_is_seen_stage_enabled",
    "_json_columns",
    "_location_address_key_batch_size",
    "_location_coordinate_batch_size",
    "_lock_mutable_endpoint_dataset_resource_parents",
    "_max_rows_per_statement",
    "_mutable_endpoint_dataset_resource_mutation",
    "_normalized_endpoint_dataset_ids",
    "_short_error",
    "_stage_table_name",
    "_status_row_count",
    "_strip_postgres_nuls",
    "_transaction_session_options",
    "_upsert_changed_row_predicate",
    "_upsert_normalized_rows",
    "_upsert_rows",
    "_upsert_rows_values",
)


def _dedupe_rows_by_primary_key(primary_keys: list[str], rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    rows_by_primary_key: dict[tuple[Any, ...], dict[str, Any]] = {}
    for row in rows:
        primary_key_values = tuple(row.get(primary_key) for primary_key in primary_keys)
        if any(value is None for value in primary_key_values):
            continue
        rows_by_primary_key[primary_key_values] = row
    return list(rows_by_primary_key.values())


def _max_rows_per_statement(column_count: int) -> int:
    return max(1, min(500, 30000 // max(column_count, 1)))


def _is_copy_upsert_enabled() -> bool:
    return bool(monolith_attr("DEFAULT_COPY_UPSERT_ENABLED"))


def _is_seen_stage_enabled() -> bool:
    return bool(monolith_attr("DEFAULT_SEEN_STAGE_ENABLED"))


def _copy_upsert_min_rows() -> int:
    return max(int(monolith_attr("DEFAULT_COPY_UPSERT_MIN_ROWS")), 1)


def _transaction_session_options(
    transaction_session: Any | None,
) -> dict[str, Any]:
    """Return optional transaction binding without changing normal call shape."""
    if transaction_session is None:
        return {}
    return {"transaction_session": transaction_session}


def _bound_upsert_session() -> Any | None:
    """Return the task-local transaction session when one is active."""
    transaction_binding = monolith_override("db", db)._transaction_binding()
    return transaction_binding.session if transaction_binding is not None else None


def _normalized_endpoint_dataset_ids(
    dataset_ids: Iterable[str],
) -> list[str]:
    return sorted(
        {
            cleaned_dataset_id
            for dataset_id in dataset_ids
            if (cleaned_dataset_id := monolith_attr("_clean_text")(dataset_id))
        }
    )


def _endpoint_dataset_statuses_by_id(
    parent_rows: Iterable[Any],
) -> dict[str, str | None]:
    status_by_dataset_id: dict[str, str | None] = {}
    for parent_row in parent_rows:
        row_mapping = parent_row._mapping if hasattr(parent_row, "_mapping") else parent_row
        dataset_id = monolith_attr("_clean_text")(row_mapping.get("dataset_id"))
        if dataset_id:
            status_by_dataset_id[dataset_id] = monolith_attr("_clean_text")(row_mapping.get("status"))
    return status_by_dataset_id


async def _lock_mutable_endpoint_dataset_resource_parents(
    database_executor: Any,
    dataset_ids: Iterable[str],
) -> list[str]:
    """Share-lock exact dataset parents and reject sealed or missing rows."""
    selected_dataset_ids = monolith_override("_normalized_endpoint_dataset_ids", _normalized_endpoint_dataset_ids)(
        dataset_ids
    )
    if not selected_dataset_ids:
        return []
    parent_rows = await database_executor.all(
        f"""
        SELECT dataset_id, status
          FROM {monolith_attr("_qt")(monolith_attr("_schema")(), monolith_override("ProviderDirectoryEndpointDataset", ProviderDirectoryEndpointDataset).__tablename__)}
         WHERE dataset_id = ANY(CAST(:dataset_ids AS varchar[]))
         ORDER BY dataset_id
         FOR SHARE;
        """,
        dataset_ids=selected_dataset_ids,
    )
    status_by_dataset_id = monolith_override("_endpoint_dataset_statuses_by_id", _endpoint_dataset_statuses_by_id)(
        parent_rows
    )
    missing_dataset_ids = [dataset_id for dataset_id in selected_dataset_ids if dataset_id not in status_by_dataset_id]
    if missing_dataset_ids:
        raise RuntimeError(
            "provider_directory_endpoint_dataset_resource_parent_missing:" + ",".join(missing_dataset_ids)
        )
    immutable_parents = [
        (dataset_id, status_by_dataset_id[dataset_id])
        for dataset_id in selected_dataset_ids
        if status_by_dataset_id[dataset_id] in monolith_attr("IMMUTABLE_ENDPOINT_DATASET_STATUSES")
    ]
    if immutable_parents:
        immutable_details = ",".join(f"{dataset_id}={status}" for dataset_id, status in immutable_parents)
        raise RuntimeError("provider_directory_endpoint_dataset_resource_parent_immutable:" + immutable_details)
    return selected_dataset_ids


@contextlib.asynccontextmanager
async def _mutable_endpoint_dataset_resource_mutation(
    dataset_ids: Iterable[str],
    *,
    database_connection: Any | None = None,
) -> AsyncGenerator[Any]:
    """Fence one child mutation in its caller's or a new transaction."""
    from process.provider_directory_generic_source_policy import source_transaction

    async with source_transaction(monolith_override("db", db)):
        selected_dataset_ids = monolith_override("_normalized_endpoint_dataset_ids", _normalized_endpoint_dataset_ids)(
            dataset_ids
        )
        if database_connection is not None:
            database_connection = await monolith_override(
                "_require_source_native_connection", _require_source_native_connection
            )(database_connection)
            await monolith_override(
                "_lock_mutable_endpoint_dataset_resource_parents", _lock_mutable_endpoint_dataset_resource_parents
            )(
                database_connection,
                selected_dataset_ids,
            )
            yield database_connection
            return
        await monolith_override(
            "_lock_mutable_endpoint_dataset_resource_parents", _lock_mutable_endpoint_dataset_resource_parents
        )(
            monolith_override("db", db),
            selected_dataset_ids,
        )
        yield monolith_override("db", db)


def _location_address_key_batch_size() -> int:
    return max(int(monolith_attr("DEFAULT_LOCATION_ADDRESS_KEY_BATCH_SIZE")), 1)


def _location_coordinate_batch_size() -> int:
    return max(int(monolith_attr("DEFAULT_LOCATION_COORDINATE_BATCH_SIZE")), 1)


def _short_error(err: BaseException) -> str:
    message = str(getattr(err, "orig", err)).replace("\n", " ").strip()
    if len(message) > 240:
        return f"{message[:240]}..."
    return message


def _stage_table_name() -> str:
    return f"pd_stage_{monolith_override('os', os).getpid()}_{monolith_override('time', time).time_ns()}"


def _import_seen_stage_table_name(run_id: str) -> str:
    digest = monolith_override("hashlib", hashlib).sha1(run_id.encode("utf-8", errors="ignore")).hexdigest()[:16]
    return f"{monolith_attr('PROVIDER_DIRECTORY_IMPORT_SEEN_STAGE_PREFIX')}_{digest}"


def _json_columns(table) -> set[str]:
    json_column_names: set[str] = set()
    for column in table.columns:
        type_name = column.type.__class__.__name__.upper()
        if "JSON" in type_name:
            json_column_names.add(column.name)
    return json_column_names


def _strip_postgres_nuls(value: Any) -> Any:
    if isinstance(value, str):
        return value.replace("\x00", "") if "\x00" in value else value
    if isinstance(value, list):
        return [monolith_override("_strip_postgres_nuls", _strip_postgres_nuls)(item) for item in value]
    if isinstance(value, tuple):
        return tuple(monolith_override("_strip_postgres_nuls", _strip_postgres_nuls)(item) for item in value)
    if isinstance(value, dict):
        return {
            monolith_override("_strip_postgres_nuls", _strip_postgres_nuls)(key): monolith_override(
                "_strip_postgres_nuls", _strip_postgres_nuls
            )(item)
            for key, item in value.items()
        }
    return value


def _copy_record(row: dict[str, Any], columns: list[str], json_columns: set[str]) -> tuple[Any, ...]:
    values: list[Any] = []
    for column in columns:
        value = monolith_override("_strip_postgres_nuls", _strip_postgres_nuls)(row.get(column))
        if value is not None and column in json_columns:
            value = monolith_override("json", json).dumps(
                value, sort_keys=True, default=monolith_override("_json_default", _json_default)
            )
        values.append(value)
    return tuple(values)


async def _clear_resource_rows_seen(run_id: str | None) -> int:
    """Retire legacy seen rows; detached snapshots never write that shared ledger."""
    if not run_id:
        return 0
    from process.provider_directory_generic_source_policy import _FACTORY

    factory = _FACTORY.get()
    if factory is not None and getattr(factory, "storage_binding", None) is not None:
        factory._require_current_policy()
        return 0
    return int(
        await monolith_override("db", db).status(
            f"""
            DELETE FROM {monolith_attr("_qt")(monolith_attr("_schema")(), monolith_attr("PROVIDER_DIRECTORY_IMPORT_SEEN_TABLE"))}
             WHERE run_id = CAST(:run_id AS varchar);
            """,
            run_id=run_id,
        )
        or 0
    )


def _upsert_changed_row_predicate(table, statement, columns: list[str], primary_keys: list[str]):
    payload_columns = [
        column
        for column in columns
        if column not in primary_keys
        and column
        not in monolith_override("PROVIDER_DIRECTORY_RUN_METADATA_COLUMNS", PROVIDER_DIRECTORY_RUN_METADATA_COLUMNS)
    ]
    if not payload_columns:
        return None
    predicates = []
    json_type = monolith_override("SQLAlchemyJSON", SQLAlchemyJSON)
    jsonb_type = monolith_override("JSONB", JSONB)
    or_fn = monolith_override("or_", or_)
    for column in payload_columns:
        current_value = getattr(table.c, column)
        excluded_value = monolith_override("_effective_update_expression", _effective_update_expression)(
            table, statement, column
        )
        if isinstance(current_value.type, json_type):
            current_value = current_value.cast(jsonb_type)
            excluded_value = excluded_value.cast(jsonb_type)
        predicates.append(current_value.is_distinct_from(excluded_value))
    return or_fn(*predicates)


def _copy_upsert_changed_where_sql(table, columns: list[str], primary_keys: list[str]) -> str:
    payload_columns = [
        column
        for column in columns
        if column not in primary_keys
        and column
        not in monolith_override("PROVIDER_DIRECTORY_RUN_METADATA_COLUMNS", PROVIDER_DIRECTORY_RUN_METADATA_COLUMNS)
    ]
    predicates: list[str] = []
    json_columns = monolith_override("_json_columns", _json_columns)(table)
    target_table = monolith_attr("_q")(table.name)
    for column in payload_columns:
        quoted = monolith_attr("_q")(column)
        excluded_sql = monolith_override("_effective_update_sql", _effective_update_sql)(
            table,
            column,
            target_prefix=target_table,
            incoming_prefix="EXCLUDED",
        )
        if column in json_columns:
            predicates.append(f"{target_table}.{quoted}::jsonb IS DISTINCT FROM {excluded_sql}::jsonb")
        else:
            predicates.append(f"{target_table}.{quoted} IS DISTINCT FROM {excluded_sql}")
    return " OR ".join(predicates)


def _copy_stage_primary_key_join_sql(
    primary_keys: list[str],
    *,
    target_alias: str = "target_row",
    stage_alias: str = "stage_row",
) -> str:
    return " AND ".join(
        f"{target_alias}.{monolith_attr('_q')(column)} = {stage_alias}.{monolith_attr('_q')(column)}"
        for column in primary_keys
    )


def _copy_stage_changed_where_sql(
    table,
    columns: list[str],
    primary_keys: list[str],
    *,
    target_alias: str = "target_row",
    stage_alias: str = "stage_row",
) -> str:
    payload_columns = [
        column
        for column in columns
        if column not in primary_keys
        and column
        not in monolith_override("PROVIDER_DIRECTORY_RUN_METADATA_COLUMNS", PROVIDER_DIRECTORY_RUN_METADATA_COLUMNS)
    ]
    missing_predicate = f"{target_alias}.{monolith_attr('_q')(primary_keys[0])} IS NULL"
    predicates = [missing_predicate]
    json_columns = monolith_override("_json_columns", _json_columns)(table)
    for column in payload_columns:
        quoted = monolith_attr("_q")(column)
        incoming_sql = monolith_override("_effective_update_sql", _effective_update_sql)(
            table,
            column,
            target_prefix=target_alias,
            incoming_prefix=stage_alias,
        )
        if column in json_columns:
            predicates.append(f"{target_alias}.{quoted}::jsonb IS DISTINCT FROM {incoming_sql}::jsonb")
        else:
            predicates.append(f"{target_alias}.{quoted} IS DISTINCT FROM {incoming_sql}")
    return " OR ".join(predicates)


async def _upsert_rows_values(
    model,
    normalized: list[dict[str, Any]],
    columns: list[str],
    primary_keys: list[str],
    *,
    skip_unchanged: bool,
    transaction_session: Any | None = None,
) -> int:
    if model.__table__.info.get("managed_immutable_storage"):
        raise RuntimeError("provider_directory_generic_source_isolated_copy_required")
    if not normalized:
        return 0
    max_rows_per_statement = monolith_override("_max_rows_per_statement", _max_rows_per_statement)(len(columns))
    if len(normalized) > max_rows_per_statement:
        total = 0
        transaction_options = monolith_override("_transaction_session_options", _transaction_session_options)(
            transaction_session
        )
        for offset in range(0, len(normalized), max_rows_per_statement):
            total += await monolith_override("_upsert_rows_values", _upsert_rows_values)(
                model,
                normalized[offset : offset + max_rows_per_statement],
                columns,
                primary_keys,
                skip_unchanged=skip_unchanged,
                **transaction_options,
            )
        return total
    table = model.__table__
    statement = monolith_override("pg_insert", pg_insert)(table).values(normalized)
    updates_by_column = {
        column.name: monolith_override("_effective_update_expression", _effective_update_expression)(
            table, statement, column.name
        )
        for column in table.columns
        if column.name not in primary_keys
    }
    update_where = (
        monolith_override("_upsert_changed_row_predicate", _upsert_changed_row_predicate)(
            table, statement, columns, primary_keys
        )
        if skip_unchanged
        else None
    )
    statement = statement.on_conflict_do_update(
        index_elements=primary_keys,
        set_=updates_by_column,
        where=update_where,
    )
    if transaction_session is not None:
        await transaction_session.execute(statement)
    else:
        async with monolith_override("db", db).session() as session:
            await session.execute(statement)
    return len(normalized)


@contextlib.asynccontextmanager
async def _copy_upsert_connection(transaction_session: Any | None):
    """Yield a COPY-capable connection inside the requested transaction."""
    if transaction_session is None:
        async with monolith_override("db", db).acquire() as acquired_connection:
            yield acquired_connection
        return
    transaction_connection = await transaction_session.connection()
    raw_connection = await transaction_connection.get_raw_connection()
    yield monolith_override("ConnectionProxy", ConnectionProxy)(
        monolith_override("db", db), transaction_connection, raw_connection
    )


def _copy_upsert_conflict_sql(
    table: Any,
    columns: list[str],
    primary_keys: list[str],
    *,
    skip_unchanged: bool,
) -> str:
    update_columns = [column for column in columns if column not in primary_keys]
    if update_columns:
        target_table = monolith_attr("_q")(table.name)
        conflict_sql = "DO UPDATE SET " + ", ".join(
            f"{monolith_attr('_q')(column)} = "
            f"{monolith_override('_effective_update_sql', _effective_update_sql)(table, column, target_prefix=target_table, incoming_prefix='EXCLUDED')}"
            for column in update_columns
        )
        update_where = (
            monolith_override("_copy_upsert_changed_where_sql", _copy_upsert_changed_where_sql)(
                table, columns, primary_keys
            )
            if skip_unchanged
            else ""
        )
        if update_where:
            conflict_sql = f"{conflict_sql} WHERE {update_where}"
        return conflict_sql
    return "DO NOTHING"


def _copy_upsert_select_sql(
    table: Any,
    columns: list[str],
    primary_keys: list[str],
    *,
    quoted_stage: str,
    target_ref: str,
    skip_unchanged: bool,
) -> str:
    quoted_columns = ", ".join(monolith_attr("_q")(column) for column in columns)
    select_sql = f"SELECT {quoted_columns}\n            FROM {quoted_stage}"
    if not skip_unchanged:
        return select_sql
    stage_alias = "stage_row"
    target_alias = "target_row"
    changed_where = monolith_override("_copy_stage_changed_where_sql", _copy_stage_changed_where_sql)(
        table,
        columns,
        primary_keys,
        target_alias=target_alias,
        stage_alias=stage_alias,
    )
    primary_key_join = monolith_override("_copy_stage_primary_key_join_sql", _copy_stage_primary_key_join_sql)(
        primary_keys,
        target_alias=target_alias,
        stage_alias=stage_alias,
    )
    select_columns = ", ".join(f"{stage_alias}.{monolith_attr('_q')(column)}" for column in columns)
    return f"""
        SELECT {select_columns}
        FROM {quoted_stage} AS {stage_alias}
        LEFT JOIN {target_ref} AS {target_alias}
          ON {primary_key_join}
        WHERE {changed_where}
        """


async def _copy_upsert_rows(
    model,
    normalized_rows: list[dict[str, Any]],
    columns: list[str],
    primary_keys: list[str],
    *,
    skip_unchanged: bool,
    transaction_session: Any | None = None,
    ignore_conflicts: bool = False,
) -> int:
    """Copy upsert rows into the destination tables."""
    if model.__table__.info.get("managed_immutable_storage"):
        raise RuntimeError("provider_directory_generic_source_isolated_copy_required")
    table = model.__table__
    schema = table.schema or monolith_attr("_schema")()
    stage_table = monolith_override("_stage_table_name", _stage_table_name)()
    target_ref = monolith_attr("_qt")(schema, table.name)
    quoted_stage = monolith_attr("_q")(stage_table)
    quoted_columns = ", ".join(monolith_attr("_q")(column) for column in columns)
    quoted_conflict = ", ".join(monolith_attr("_q")(column) for column in primary_keys)
    conflict_sql = (
        "DO NOTHING"
        if ignore_conflicts
        else monolith_override("_copy_upsert_conflict_sql", _copy_upsert_conflict_sql)(
            table, columns, primary_keys, skip_unchanged=skip_unchanged
        )
    )
    select_sql = monolith_override("_copy_upsert_select_sql", _copy_upsert_select_sql)(
        table, columns, primary_keys, quoted_stage=quoted_stage, target_ref=target_ref, skip_unchanged=skip_unchanged
    )
    json_columns = monolith_override("_json_columns", _json_columns)(table)
    copy_records = [
        monolith_override("_copy_record", _copy_record)(normalized_row, columns, json_columns)
        for normalized_row in normalized_rows
    ]
    async with monolith_override("_copy_upsert_connection", _copy_upsert_connection)(transaction_session) as conn:
        await conn.status(
            f"""
            CREATE TEMP TABLE {quoted_stage}
            (LIKE {target_ref} INCLUDING DEFAULTS) ON COMMIT DROP;
            """
        )
        raw_conn = conn.raw_connection
        driver_conn = getattr(raw_conn, "driver_connection", raw_conn)
        copy_method = getattr(driver_conn, "copy_records_to_table", None)
        if copy_method is None:
            raise NotImplementedError("active database driver lacks copy_records_to_table")
        await copy_method(stage_table, columns=columns, records=copy_records)
        if skip_unchanged:
            await conn.status(f"ANALYZE {quoted_stage};")
        await conn.status(
            f"""
            INSERT INTO {target_ref} ({quoted_columns})
            {select_sql}
            ON CONFLICT ({quoted_conflict}) {conflict_sql};
            """
        )
    return len(normalized_rows)


async def _upsert_rows(
    model,
    resource_rows: list[dict[str, Any]],
    *,
    skip_unchanged: bool = False,
) -> int:
    if not resource_rows:
        return 0
    if model is monolith_override("ProviderDirectoryLocation", ProviderDirectoryLocation) and monolith_attr(
        "_has_missing_location_contact_fields"
    )(resource_rows):
        resource_rows = monolith_attr("_attach_location_contact_fields")(resource_rows)
    table = model.__table__
    columns = [column.name for column in table.columns]
    primary_keys = [column.name for column in table.primary_key.columns]
    resource_rows = monolith_override("_dedupe_rows_by_primary_key", _dedupe_rows_by_primary_key)(
        primary_keys, resource_rows
    )
    if not resource_rows:
        return 0
    normalized_rows = [{key: resource_row.get(key) for key in columns} for resource_row in resource_rows]
    if (
        model is monolith_override("ProviderDirectoryDatasetResource", ProviderDirectoryDatasetResource)
        and monolith_override("_bound_upsert_session", _bound_upsert_session)() is None
    ):
        async with monolith_override("db", db).transaction():
            return await monolith_override("_upsert_normalized_rows", _upsert_normalized_rows)(
                model,
                normalized_rows,
                columns,
                primary_keys,
                skip_unchanged=skip_unchanged,
            )
    return await monolith_override("_upsert_normalized_rows", _upsert_normalized_rows)(
        model,
        normalized_rows,
        columns,
        primary_keys,
        skip_unchanged=skip_unchanged,
    )


async def _upsert_normalized_rows(
    model,
    normalized_rows: list[dict[str, Any]],
    columns: list[str],
    primary_keys: list[str],
    *,
    skip_unchanged: bool,
) -> int:
    """Apply one normalized upsert inside its already selected boundary."""
    if model.__table__.info.get("managed_immutable_storage"):
        raise RuntimeError("provider_directory_generic_source_isolated_copy_required")
    transaction_session = monolith_override("_bound_upsert_session", _bound_upsert_session)()
    transaction_options = monolith_override("_transaction_session_options", _transaction_session_options)(
        transaction_session
    )
    if (
        monolith_override("_is_copy_upsert_enabled", _is_copy_upsert_enabled)()
        and len(normalized_rows) >= monolith_override("_copy_upsert_min_rows", _copy_upsert_min_rows)()
    ):
        try:
            return await monolith_override("_copy_upsert_rows", _copy_upsert_rows)(
                model,
                normalized_rows,
                columns,
                primary_keys,
                skip_unchanged=skip_unchanged,
                **transaction_options,
            )
        except Exception as exc:  # pragma: no cover - exercised on driver-specific fallback paths
            print(
                f"Provider Directory COPY upsert fallback for {model.__tablename__}: {monolith_override('_short_error', _short_error)(exc)}"
            )
    return await monolith_override("_upsert_rows_values", _upsert_rows_values)(
        model,
        normalized_rows,
        columns,
        primary_keys,
        skip_unchanged=skip_unchanged,
        **transaction_options,
    )


def _status_row_count(status: Any) -> int:
    if isinstance(status, int):
        return status
    if not status:
        return 0
    match = monolith_override("re", re).search(r"(\d+)(?!.*\d)", str(status))
    return int(match.group(1)) if match else 0

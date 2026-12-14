# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Repair older overlay schemas without blocking readers of a complete serving table."""

from __future__ import annotations

import asyncio

from sqlalchemy import text

from process.provider_directory_address_overlay_collapse import OVERLAY_MEMBER_COLUMN, member_array_sql

_SCHEMA_LOCK_TIMEOUT = "500ms"
_SCHEMA_LOCK_RETRIES = 5
_SCHEMA_LOCK_RETRY_DELAY_SECONDS = 0.25


def _quote_table(schema: str, table_name: str) -> str:
    quoted_schema = '"' + schema.replace('"', '""') + '"'
    quoted_table = '"' + table_name.replace('"', '""') + '"'
    return f"{quoted_schema}.{quoted_table}"


def coordinate_columns_sql(schema: str, table_name: str) -> str:
    """Add optional coordinate columns to older Provider Directory overlay tables."""
    return f"""
    ALTER TABLE {_quote_table(schema, table_name)}
        ADD COLUMN IF NOT EXISTS lat numeric,
        ADD COLUMN IF NOT EXISTS long numeric;
    """


def formatted_address_columns_sql(schema: str, table_name: str) -> str:
    """Add archive-backed formatted-address columns to older overlay tables."""
    return f"""
    ALTER TABLE {_quote_table(schema, table_name)}
        ADD COLUMN IF NOT EXISTS formatted_address varchar,
        ADD COLUMN IF NOT EXISTS formatted_address_version smallint,
        ADD COLUMN IF NOT EXISTS formatted_address_source varchar(32);
    """


def premise_key_column_sql(schema: str, table_name: str) -> str:
    """Add the archive-backed premise key to older overlay tables."""
    return f"""
    ALTER TABLE {_quote_table(schema, table_name)}
        ADD COLUMN IF NOT EXISTS premise_key uuid;
    """


def member_record_ids_column_sql(schema: str, table_name: str) -> str:
    """Add nullable member_record_ids for lossless overlay row collapse."""
    return f"""
    ALTER TABLE {_quote_table(schema, table_name)}
        ADD COLUMN IF NOT EXISTS member_record_ids varchar[];
    """


def corroboration_member_array_sql(has_member_record_ids: bool = True) -> str:
    """Return the overlay unnest array expression for corroboration SQL."""
    return member_array_sql("overlay") if has_member_record_ids else "ARRAY[overlay.source_record_id]"


def corroboration_select_sql(directory, db_schema: str | None = None, *, has_member_record_ids: bool = True) -> str:
    """Extract the SELECT body from the corroboration view SQL."""
    sql = (
        directory.provider_directory_address_corroboration_sql(db_schema)
        if has_member_record_ids
        else directory.provider_directory_address_corroboration_sql(db_schema, has_member_record_ids=False)
    )
    marker = " AS\n"
    if marker not in sql:
        raise ValueError("Provider Directory PTG corroboration SQL does not contain view AS marker")
    return sql.split(marker, 1)[1].strip().rstrip(";")


async def has_overlay_member_column(directory, schema: str) -> bool:
    """Return true when the active overlay relation already has member_record_ids."""
    database = directory.db
    attrs_by_name = getattr(database, "__dict__", {})
    if "status" in attrs_by_name and "scalar" not in attrs_by_name:
        return True
    has_engine = getattr(database, "engine", None) is not None
    has_binding = (
        callable(getattr(database, "_transaction_binding", None)) and database._transaction_binding() is not None
    )
    if not has_engine and not has_binding and "scalar" not in attrs_by_name:
        return True
    relation_ref = directory._qt(schema, directory.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE)
    return bool(
        await database.scalar(
            "SELECT EXISTS ("
            "SELECT 1 FROM pg_catalog.pg_attribute "
            "WHERE attrelid = to_regclass(:relation) "
            "AND attname = :column_name "
            "AND attnum > 0 AND NOT attisdropped"
            ")",
            relation=relation_ref,
            column_name=OVERLAY_MEMBER_COLUMN,
        )
    )


def _is_lock_timeout_error(error: Exception) -> bool:
    for candidate in (error, getattr(error, "orig", None), getattr(error, "__cause__", None)):
        if candidate is None:
            continue
        pgcode = getattr(candidate, "pgcode", None) or getattr(candidate, "sqlstate", None)
        if pgcode == "55P03":
            return True
    return "lock timeout" in str(error).lower()


async def _set_local_lock_timeout(database, tx_session) -> None:
    timeout_sql = f"SET LOCAL lock_timeout = '{_SCHEMA_LOCK_TIMEOUT}';"
    if tx_session is not None and callable(getattr(tx_session, "execute", None)):
        await tx_session.execute(text(timeout_sql))
        return
    await database.status(timeout_sql)


def _has_transactional_alter_support(database) -> bool:
    """Return true when the database handle owns a live session rather than a status-only stub."""
    attrs_by_name = getattr(database, "__dict__", {})
    if "status" in attrs_by_name and "transaction" not in attrs_by_name:
        return False
    has_engine = getattr(database, "engine", None) is not None
    has_binding = (
        callable(getattr(database, "_transaction_binding", None)) and database._transaction_binding() is not None
    )
    return (has_engine or has_binding) and callable(getattr(database, "transaction", None))


async def _apply_compatibility_alter(directory, ddl_statement: str) -> None:
    """Apply metadata-only ALTER TABLE under a sub-second lock_timeout without queuing readers."""
    database = directory.db
    if not _has_transactional_alter_support(database):
        await database.status(ddl_statement)
        return
    for attempt in range(1, _SCHEMA_LOCK_RETRIES + 1):
        try:
            async with database.transaction() as tx_session:
                await _set_local_lock_timeout(database, tx_session)
                await database.status(ddl_statement)
            return
        except Exception as error:
            if not _is_lock_timeout_error(error) or attempt >= _SCHEMA_LOCK_RETRIES:
                raise
            await asyncio.sleep(_SCHEMA_LOCK_RETRY_DELAY_SECONDS)


async def ensure_address_overlay_table(directory, schema):
    """Emit only missing compatibility DDL, retaining the declared live index set."""
    table = directory.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE
    columns, indexes = await directory.db.first(
        """SELECT ARRAY(SELECT attname::text FROM pg_catalog.pg_attribute
                         WHERE attrelid=to_regclass(:relation) AND attnum>0 AND NOT attisdropped),
                  ARRAY(SELECT c.relname::text FROM pg_catalog.pg_index i
                         JOIN pg_catalog.pg_class c ON c.oid=i.indexrelid
                         WHERE i.indrelid=to_regclass(:relation))""",
        relation=directory._qt(schema, table),
    )
    column_names = set(columns)
    if not column_names:
        await directory.db.status(directory.provider_directory_address_overlay_table_sql(schema))
        column_names = set(directory._provider_directory_address_overlay_columns())
    for required, statement in (
        ({"lat", "long"}, directory.address_overlay_coordinate_columns_sql),
        (
            {"formatted_address", "formatted_address_version", "formatted_address_source"},
            directory.address_overlay_formatted_address_columns_sql,
        ),
        ({"premise_key"}, directory.address_overlay_premise_key_column_sql),
        ({"member_record_ids"}, directory.address_overlay_member_column_sql),
    ):
        if not required <= column_names:
            await _apply_compatibility_alter(directory, statement(schema))
    expected_indexes = {
        directory._address_overlay_index_name(table, suffix)
        for suffix in directory.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_INDEX_SUFFIXES
        if suffix not in {"npi_premise_key_idx", "source_run_resource_idx"}
    }
    if not expected_indexes <= set(indexes):
        await directory._create_provider_directory_address_overlay_indexes(schema, table, include_premise_index=False)

# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Add nullable member_record_ids column for lossless overlay row collapse.

Revision ID: 20261214140000_provider_directory_address_overlay_member_ids
Revises: 20261214010000_platform_coverage_summary
"""

from __future__ import annotations

import os
import time

from sqlalchemy import text

from alembic import op

revision = "20261214140000_provider_directory_address_overlay_member_ids"
down_revision = "20261214010000_platform_coverage_summary"
branch_labels = None
depends_on = None

_OVERLAY_TABLE = "provider_directory_address_overlay"
_COLUMN_NAME = "member_record_ids"
_EXPECTED_TYPE = "character varying[]"
_LOCK_TIMEOUT = "500ms"
_LOCK_RETRIES = 5
_LOCK_RETRY_DELAY_SECONDS = 0.25


def _schema() -> str:
    runtime_schema = os.getenv("HLTHPRT_DB_SCHEMA")
    legacy_schema = os.getenv("DB_SCHEMA")
    if runtime_schema and legacy_schema and runtime_schema != legacy_schema:
        raise RuntimeError("DB_SCHEMA and HLTHPRT_DB_SCHEMA must match")
    return runtime_schema or legacy_schema or "mrf"


def _q(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'


def _qt(schema: str, table: str) -> str:
    return f"{_q(schema)}.{_q(table)}"


def _add_column_sql(schema: str) -> str:
    return f"ALTER TABLE IF EXISTS {_qt(schema, _OVERLAY_TABLE)} ADD COLUMN IF NOT EXISTS {_COLUMN_NAME} varchar[];"


def _drop_column_sql(schema: str) -> str:
    return f"ALTER TABLE IF EXISTS {_qt(schema, _OVERLAY_TABLE)} DROP COLUMN IF EXISTS {_COLUMN_NAME};"


def _guard_no_collapsed_members_sql(schema: str) -> str:
    relation = _qt(schema, _OVERLAY_TABLE)
    return (
        "DO $$\n"
        "BEGIN\n"
        f"  IF to_regclass('{relation}') IS NOT NULL\n"
        "     AND EXISTS (\n"
        "       SELECT 1\n"
        "         FROM pg_catalog.pg_attribute AS a\n"
        f"        WHERE a.attrelid = to_regclass('{relation}')\n"
        f"          AND a.attname = '{_COLUMN_NAME}'\n"
        "          AND a.attnum > 0 AND NOT a.attisdropped\n"
        "     )\n"
        "     AND EXISTS (\n"
        f"       SELECT 1 FROM {relation} WHERE {_COLUMN_NAME} IS NOT NULL LIMIT 1\n"
        "     ) THEN\n"
        f"    RAISE EXCEPTION 'cannot downgrade while collapsed {_COLUMN_NAME} rows exist';\n"
        "  END IF;\n"
        "END $$;"
    )


def _ensure_no_collapsed_members(connection, schema: str) -> None:
    existing_type = connection.scalar(
        text(
            "SELECT format_type(a.atttypid, a.atttypmod) "
            "FROM pg_catalog.pg_attribute AS a "
            "WHERE a.attrelid = to_regclass(:relation) "
            "AND a.attname = :column_name "
            "AND a.attnum > 0 AND NOT a.attisdropped"
        ),
        {"relation": _qt(schema, _OVERLAY_TABLE), "column_name": _COLUMN_NAME},
    )
    if existing_type is None:
        return
    has_collapsed = bool(
        connection.scalar(
            text(f"SELECT EXISTS (SELECT 1 FROM {_qt(schema, _OVERLAY_TABLE)} WHERE {_COLUMN_NAME} IS NOT NULL)")
        )
    )
    if has_collapsed:
        raise RuntimeError(f"cannot downgrade while collapsed {_COLUMN_NAME} rows exist in {schema}.{_OVERLAY_TABLE}")


def _is_lock_timeout_error(error: Exception) -> bool:
    for candidate in (error, getattr(error, "orig", None), getattr(error, "__cause__", None)):
        if candidate is None:
            continue
        pgcode = getattr(candidate, "pgcode", None) or getattr(candidate, "sqlstate", None)
        if pgcode == "55P03":
            return True
    return "lock timeout" in str(error).lower()


def _validate_existing_column(connection, schema: str) -> None:
    existing_type = connection.scalar(
        text(
            "SELECT format_type(a.atttypid, a.atttypmod) "
            "FROM pg_catalog.pg_attribute AS a "
            "WHERE a.attrelid = to_regclass(:relation) "
            "AND a.attname = :column_name "
            "AND a.attnum > 0 AND NOT a.attisdropped"
        ),
        {"relation": _qt(schema, _OVERLAY_TABLE), "column_name": _COLUMN_NAME},
    )
    if existing_type is not None and existing_type != _EXPECTED_TYPE:
        raise RuntimeError(
            f"{schema}.{_OVERLAY_TABLE}.{_COLUMN_NAME} has incompatible type "
            f"{existing_type!r}; expected {_EXPECTED_TYPE!r}"
        )


def _execute_short_lock_ddl(statement: str) -> None:
    context = op.get_context()
    if getattr(context, "as_sql", False) or not hasattr(op, "get_bind"):
        op.execute(f"SET LOCAL lock_timeout = '{_LOCK_TIMEOUT}';")
        op.execute(statement)
        return
    connection = op.get_bind()
    for attempt in range(1, _LOCK_RETRIES + 1):
        try:
            with connection.begin_nested():
                connection.execute(text(f"SET LOCAL lock_timeout = '{_LOCK_TIMEOUT}';"))
                connection.execute(text(statement))
            return
        except Exception as error:
            if not _is_lock_timeout_error(error) or attempt >= _LOCK_RETRIES:
                raise
            time.sleep(_LOCK_RETRY_DELAY_SECONDS)


def upgrade() -> None:
    """Add nullable member_record_ids varchar[] without queuing behind readers."""
    schema = _schema()
    context = op.get_context()
    if not getattr(context, "as_sql", False) and hasattr(op, "get_bind"):
        _validate_existing_column(op.get_bind(), schema)
    _execute_short_lock_ddl(_add_column_sql(schema))


def downgrade() -> None:
    """Refuse downgrade while collapsed rows exist; otherwise drop member_record_ids."""
    schema = _schema()
    context = op.get_context()
    if getattr(context, "as_sql", False) or not hasattr(op, "get_bind"):
        op.execute(_guard_no_collapsed_members_sql(schema))
    else:
        _ensure_no_collapsed_members(op.get_bind(), schema)
    _execute_short_lock_ddl(_drop_column_sql(schema))

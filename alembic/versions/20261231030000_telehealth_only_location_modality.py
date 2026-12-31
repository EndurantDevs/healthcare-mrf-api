# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Add telehealth-only location modality column to overlay and unified address tables.

Revision ID: 20261231030000_telehealth_only_location_modality
Revises: 20261231020000_address_corroboration_v14_captive
"""

from __future__ import annotations

import os
import re
import time
from contextlib import contextmanager

from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from alembic import op

revision = "20261231030000_telehealth_only_location_modality"
down_revision = "20261231020000_address_corroboration_v14_captive"
branch_labels = None
depends_on = None

_SAFE_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_LOCK_TIMEOUT = "250ms"
_LOCK_RETRIES = 25
_LOCK_RETRY_SLEEP_SECONDS = 0.25
_TARGET_TABLES: tuple[str, ...] = (
    "provider_directory_address_overlay",
    "entity_address_unified",
    "entity_address_unified_old",
)


def _db_schema() -> str:
    runtime_schema = os.getenv("HLTHPRT_DB_SCHEMA")
    legacy_schema = os.getenv("DB_SCHEMA")
    if runtime_schema and legacy_schema and runtime_schema != legacy_schema:
        raise RuntimeError("DB_SCHEMA and HLTHPRT_DB_SCHEMA must match")
    schema = runtime_schema or legacy_schema or "mrf"
    if not _SAFE_IDENTIFIER.fullmatch(schema):
        raise ValueError(f"Unsafe schema identifier: {schema!r}")
    return schema


def _quote(identifier: str) -> str:
    if not _SAFE_IDENTIFIER.fullmatch(identifier):
        raise ValueError(f"Unsafe SQL identifier: {identifier!r}")
    return f'"{identifier}"'


def _is_lock_timeout_error(exc: BaseException) -> bool:
    orig = getattr(exc, "orig", exc)
    pgcode = getattr(orig, "pgcode", None) or getattr(orig, "sqlstate", None)
    if pgcode == "55P03":
        return True
    return "lock timeout" in str(exc).lower()


@contextmanager
def _scoped_lock_timeout(connection, timeout_value: str):
    """Apply a short session lock_timeout and restore the caller setting afterward."""
    prior_timeout = connection.execute(text("SELECT current_setting('lock_timeout')")).scalar_one()
    connection.execute(text(f"SET lock_timeout = '{timeout_value}'"))
    try:
        yield
    finally:
        connection.execute(
            text("SELECT set_config('lock_timeout', :timeout, false)"),
            {"timeout": prior_timeout},
        )


def _table_exists(connection, schema: str, table_name: str) -> bool:
    regclass_ref = f"{_quote(schema)}.{_quote(table_name)}"
    return (
        connection.execute(
            text("SELECT to_regclass(:rel_ref) IS NOT NULL"),
            {"rel_ref": regclass_ref},
        ).scalar_one()
        is True
    )


def _run_ddl_with_retries(connection, statement: str) -> None:
    """Execute one independently committed metadata-only DDL statement under 250ms lock_timeout."""
    for attempt in range(1, _LOCK_RETRIES + 1):
        try:
            with _scoped_lock_timeout(connection, _LOCK_TIMEOUT):
                connection.execute(text(statement))
            return
        except DBAPIError as exc:
            if not _is_lock_timeout_error(exc) or attempt >= _LOCK_RETRIES:
                raise
            time.sleep(_LOCK_RETRY_SLEEP_SECONDS)


def _add_column_sql(schema: str, table_name: str) -> str:
    return (
        f"ALTER TABLE IF EXISTS {_quote(schema)}.{_quote(table_name)} "
        "ADD COLUMN IF NOT EXISTS is_telehealth_only boolean NOT NULL DEFAULT false"
    )


def _drop_column_sql(schema: str, table_name: str) -> str:
    return f"ALTER TABLE IF EXISTS {_quote(schema)}.{_quote(table_name)} DROP COLUMN IF EXISTS is_telehealth_only"


def upgrade() -> None:
    """Add is_telehealth_only metadata-only column to overlay and unified address tables."""
    schema = _db_schema()
    if op.get_context().as_sql:
        with op.get_context().autocommit_block():
            op.execute(f"SET lock_timeout = '{_LOCK_TIMEOUT}'")
            for table_name in _TARGET_TABLES:
                op.execute(_add_column_sql(schema, table_name))
            op.execute("RESET lock_timeout")
        return

    with op.get_context().autocommit_block():
        connection = op.get_bind()
        for table_name in _TARGET_TABLES:
            if _table_exists(connection, schema, table_name):
                _run_ddl_with_retries(connection, _add_column_sql(schema, table_name))


def downgrade() -> None:
    """Drop is_telehealth_only column from overlay and unified address tables."""
    schema = _db_schema()
    if op.get_context().as_sql:
        with op.get_context().autocommit_block():
            op.execute(f"SET lock_timeout = '{_LOCK_TIMEOUT}'")
            for table_name in reversed(_TARGET_TABLES):
                op.execute(_drop_column_sql(schema, table_name))
            op.execute("RESET lock_timeout")
        return

    with op.get_context().autocommit_block():
        connection = op.get_bind()
        for table_name in reversed(_TARGET_TABLES):
            if _table_exists(connection, schema, table_name):
                _run_ddl_with_retries(connection, _drop_column_sql(schema, table_name))

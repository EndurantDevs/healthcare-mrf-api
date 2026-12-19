# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Add nullable v4.1 QPP organization metadata, pooled cost benes, and QPP cost LOO target columns."""

from __future__ import annotations

import os
import random
import re
import time
from contextlib import contextmanager

from sqlalchemy import text

from alembic import op

revision = "20261219020000_provider_quality_v41_qpp_org_and_cost_targets"
down_revision = "20261218010000_plan_cost_efficiency_generation"
branch_labels = None
depends_on = None

_SCHEMA_PATTERN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,62}$")
_LOCK_RETRY_ATTEMPTS = 8
_LOCK_BASE_BACKOFF_SECONDS = 0.2
_LOCK_TIMEOUT = "100ms"

_TABLE_COLUMN_SPECS: tuple[tuple[str, tuple[tuple[str, str], ...]], ...] = (
    (
        "pricing_qpp_provider",
        (
            ("org_pac_id", "VARCHAR(64)"),
            ("org_member_count", "INTEGER"),
        ),
    ),
    (
        "pricing_provider_quality_feature",
        (("cost_effective_bene_n", "DOUBLE PRECISION"),),
    ),
    (
        "pricing_provider_quality_peer_target",
        (
            ("peer_n_qpp_cost", "INTEGER"),
            ("target_qpp_cost_iqr", "DOUBLE PRECISION"),
            ("qpp_cost_q25_0", "DOUBLE PRECISION"),
            ("qpp_cost_q25_1", "DOUBLE PRECISION"),
            ("qpp_cost_q25_2", "DOUBLE PRECISION"),
            ("qpp_cost_q50_0", "DOUBLE PRECISION"),
            ("qpp_cost_q50_1", "DOUBLE PRECISION"),
            ("qpp_cost_q50_2", "DOUBLE PRECISION"),
            ("qpp_cost_q75_0", "DOUBLE PRECISION"),
            ("qpp_cost_q75_1", "DOUBLE PRECISION"),
            ("qpp_cost_q75_2", "DOUBLE PRECISION"),
        ),
    ),
)


@contextmanager
def _scoped_lock_timeout(connection, timeout_value: str):
    """Apply a bounded lock_timeout and restore the caller's previous setting afterward."""
    prior_timeout = connection.execute(text("SELECT current_setting('lock_timeout')")).scalar_one()
    connection.execute(text(f"SET lock_timeout = '{timeout_value}'"))
    try:
        yield
    finally:
        connection.execute(
            text("SELECT set_config('lock_timeout', :timeout, false)"),
            {"timeout": str(prior_timeout)},
        )


def _schema_name() -> str:
    runtime_schema = (os.getenv("HLTHPRT_DB_SCHEMA") or "").strip()
    legacy_schema = (os.getenv("DB_SCHEMA") or "").strip()
    if runtime_schema and legacy_schema and runtime_schema != legacy_schema:
        raise RuntimeError("DB_SCHEMA and HLTHPRT_DB_SCHEMA must match")
    schema = runtime_schema or legacy_schema or "mrf"
    if not _SCHEMA_PATTERN.fullmatch(schema):
        raise ValueError(f"Invalid target schema name: {schema!r}")
    return schema


def _is_lock_timeout_error(exc: BaseException) -> bool:
    visited_ids: set[int] = set()
    current: BaseException | None = exc
    while current is not None and id(current) not in visited_ids:
        visited_ids.add(id(current))
        pgcode = getattr(current, "pgcode", None) or getattr(current, "sqlstate", None)
        if pgcode in {"55P03", "40P01"}:
            return True
        message = str(current).lower()
        if any(marker in message for marker in ("55p03", "lock timeout", "could not obtain lock", "deadlock detected")):
            return True
        current = getattr(current, "orig", None) or current.__cause__ or current.__context__
    return False


def _execute_ddl_with_retry(connection, ddl_sql: str) -> None:
    """Execute one idempotent autocommit DDL statement under short lock_timeout with jittered retries."""
    for attempt in range(1, _LOCK_RETRY_ATTEMPTS + 1):
        try:
            connection.execute(text(ddl_sql))
            return
        except Exception as exc:
            if not _is_lock_timeout_error(exc) or attempt >= _LOCK_RETRY_ATTEMPTS:
                raise
            time.sleep(_LOCK_BASE_BACKOFF_SECONDS * attempt + random.uniform(0.0, 0.1))


def _has_relation(connection, schema: str, table_name: str) -> bool:
    return bool(
        connection.execute(
            text(
                "SELECT pg_class.oid "
                "FROM pg_catalog.pg_class AS pg_class "
                "JOIN pg_catalog.pg_namespace AS pg_namespace ON pg_namespace.oid = pg_class.relnamespace "
                "WHERE pg_namespace.nspname = :schema_name "
                "AND pg_class.relname = :table_name "
                "AND pg_class.relkind IN ('r', 'p')"
            ),
            {"schema_name": schema, "table_name": table_name},
        ).scalar()
    )


def _alter_clauses(columns: tuple[tuple[str, str], ...], *, add: bool) -> str:
    if add:
        return ", ".join(f'ADD COLUMN IF NOT EXISTS "{col_name}" {col_type}' for col_name, col_type in columns)
    return ", ".join(f'DROP COLUMN IF EXISTS "{col_name}"' for col_name, _ in columns)


def _apply_column_changes(*, add: bool) -> None:
    schema = _schema_name()
    with op.get_context().autocommit_block():
        if op.get_context().as_sql:
            op.execute(f"SET lock_timeout = '{_LOCK_TIMEOUT}'")
            try:
                for table_name, columns in _TABLE_COLUMN_SPECS:
                    clauses = _alter_clauses(columns, add=add)
                    op.execute(f'ALTER TABLE IF EXISTS "{schema}"."{table_name}" {clauses}')
            finally:
                op.execute("RESET lock_timeout")
            return

        connection = op.get_bind()
        for table_name, columns in _TABLE_COLUMN_SPECS:
            if not _has_relation(connection, schema, table_name):
                continue
            clauses = _alter_clauses(columns, add=add)
            with _scoped_lock_timeout(connection, _LOCK_TIMEOUT):
                _execute_ddl_with_retry(connection, f'ALTER TABLE "{schema}"."{table_name}" {clauses}')


def upgrade() -> None:
    """Add nullable v4.1 QPP organization, pooled cost bene, and QPP cost target columns non-blockingly."""
    _apply_column_changes(add=True)


def downgrade() -> None:
    """Drop nullable v4.1 columns non-blockingly."""
    _apply_column_changes(add=False)

# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Add v3.1 per-day cost column and partial index for precomputed quality estimates."""

from __future__ import annotations

import os
import random
import re
import time
from contextlib import contextmanager

from sqlalchemy import text

from alembic import op

revision = "20261217120000_provider_quality_v31_calibration_and_partial_idx"
down_revision = "20261216230000_provider_quality_v3_inputs"
branch_labels = None
depends_on = None

_SCHEMA_PATTERN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_LOCK_RETRY_ATTEMPTS = 8
_LOCK_BASE_BACKOFF_SECONDS = 0.2
_LOCK_TIMEOUT = "100ms"
_CONCURRENT_INDEX_LOCK_TIMEOUT = "0"
_PARTIAL_INDEX_NAME = "pricing_provider_quality_peer_target_est_year_idx"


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


def _validate_schema(schema: str) -> str:
    normalized_schema = (schema or "").strip()
    if not _SCHEMA_PATTERN.match(normalized_schema):
        raise ValueError(f"Invalid target schema name: {schema!r}")
    return normalized_schema


def _schema_name() -> str:
    return _validate_schema(os.getenv("HLTHPRT_DB_SCHEMA") or "mrf")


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


def _has_column(connection, schema: str, table_name: str, column_name: str) -> bool:
    return bool(
        connection.execute(
            text(
                "SELECT 1 FROM pg_catalog.pg_attribute a "
                "JOIN pg_catalog.pg_class c ON c.oid = a.attrelid "
                "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
                "WHERE n.nspname = :schema_name AND c.relname = :table_name "
                "AND a.attname = :column_name AND a.attnum > 0 AND NOT a.attisdropped"
            ),
            {"schema_name": schema, "table_name": table_name, "column_name": column_name},
        ).scalar()
    )


_EXPECTED_INDEX_SUFFIX_RE = re.compile(r"\busing btree \(year\) where \(est_rr_point is not null\)$")


def _partial_index_validity(connection, schema: str, index_name: str) -> bool | None:
    index_row = connection.execute(
        text(
            "SELECT idx.indisvalid, idx.indisunique, tbl.relname, pg_catalog.pg_get_indexdef(idx.indexrelid) "
            "FROM pg_catalog.pg_index idx "
            "JOIN pg_catalog.pg_class cls ON cls.oid = idx.indexrelid "
            "JOIN pg_catalog.pg_class tbl ON tbl.oid = idx.indrelid "
            "JOIN pg_catalog.pg_namespace nsp ON nsp.oid = cls.relnamespace "
            "WHERE nsp.nspname = :schema_name AND cls.relname = :index_name"
        ),
        {"schema_name": schema, "index_name": index_name},
    ).fetchone()
    if index_row is None:
        return None
    is_valid, is_unique = bool(index_row[0]), bool(index_row[1])
    table_name, index_def = str(index_row[2]), str(index_row[3] or "")
    if table_name != "pricing_provider_quality_peer_target":
        raise RuntimeError(
            f"Index {schema}.{index_name} belongs to unexpected table {table_name}; refusing to modify it."
        )
    normalized_def = " ".join(index_def.lower().split())
    if is_unique or _EXPECTED_INDEX_SUFFIX_RE.search(normalized_def) is None:
        raise RuntimeError(f"Index {schema}.{index_name} has unexpected definition: {index_def}")
    return is_valid


def _ensure_valid_partial_index(connection, schema: str) -> None:
    """Create or rebuild the partial index concurrently without tripping lock_timeout on unrelated snapshots."""
    index_valid = _partial_index_validity(connection, schema, _PARTIAL_INDEX_NAME)
    if index_valid is True:
        return
    with _scoped_lock_timeout(connection, _CONCURRENT_INDEX_LOCK_TIMEOUT):
        if index_valid is False:
            connection.execute(text(f'DROP INDEX CONCURRENTLY IF EXISTS "{schema}"."{_PARTIAL_INDEX_NAME}"'))
        connection.execute(
            text(
                f'CREATE INDEX CONCURRENTLY IF NOT EXISTS "{_PARTIAL_INDEX_NAME}" '
                f'ON "{schema}"."pricing_provider_quality_peer_target" (year) '
                "WHERE est_rr_point IS NOT NULL"
            )
        )
    if _partial_index_validity(connection, schema, _PARTIAL_INDEX_NAME) is not True:
        raise RuntimeError(f"Partial index {schema}.{_PARTIAL_INDEX_NAME} failed concurrent validity verification.")


def upgrade() -> None:
    """Add nullable cost_allowed_per_day column and concurrent partial index without blocking API reads."""
    schema = _schema_name()
    with op.get_context().autocommit_block():
        if op.get_context().as_sql:
            op.execute(f"SET lock_timeout = '{_LOCK_TIMEOUT}'")
            try:
                op.execute(
                    f'ALTER TABLE IF EXISTS "{schema}"."pricing_provider_quality_feature" '
                    "ADD COLUMN IF NOT EXISTS cost_allowed_per_day DOUBLE PRECISION"
                )
            finally:
                op.execute("RESET lock_timeout")
            op.execute(f"SET lock_timeout = '{_CONCURRENT_INDEX_LOCK_TIMEOUT}'")
            try:
                op.execute(
                    f'CREATE INDEX CONCURRENTLY IF NOT EXISTS "{_PARTIAL_INDEX_NAME}" '
                    f'ON "{schema}"."pricing_provider_quality_peer_target" (year) '
                    "WHERE est_rr_point IS NOT NULL"
                )
            finally:
                op.execute("RESET lock_timeout")
            return

        connection = op.get_bind()
        if _has_relation(connection, schema, "pricing_provider_quality_feature"):
            with _scoped_lock_timeout(connection, _LOCK_TIMEOUT):
                _execute_ddl_with_retry(
                    connection,
                    f'ALTER TABLE "{schema}"."pricing_provider_quality_feature" '
                    "ADD COLUMN IF NOT EXISTS cost_allowed_per_day DOUBLE PRECISION",
                )
        if _has_relation(connection, schema, "pricing_provider_quality_peer_target") and _has_column(
            connection, schema, "pricing_provider_quality_peer_target", "est_rr_point"
        ):
            _ensure_valid_partial_index(connection, schema)


def downgrade() -> None:
    """Drop the partial index and cost_allowed_per_day column non-blockingly."""
    schema = _schema_name()
    with op.get_context().autocommit_block():
        if op.get_context().as_sql:
            op.execute(f"SET lock_timeout = '{_CONCURRENT_INDEX_LOCK_TIMEOUT}'")
            try:
                op.execute(f'DROP INDEX CONCURRENTLY IF EXISTS "{schema}"."{_PARTIAL_INDEX_NAME}"')
            finally:
                op.execute("RESET lock_timeout")
            op.execute(f"SET lock_timeout = '{_LOCK_TIMEOUT}'")
            try:
                op.execute(
                    f'ALTER TABLE IF EXISTS "{schema}"."pricing_provider_quality_feature" '
                    "DROP COLUMN IF EXISTS cost_allowed_per_day"
                )
            finally:
                op.execute("RESET lock_timeout")
            return

        connection = op.get_bind()
        if _partial_index_validity(connection, schema, _PARTIAL_INDEX_NAME) is not None:
            with _scoped_lock_timeout(connection, _CONCURRENT_INDEX_LOCK_TIMEOUT):
                connection.execute(text(f'DROP INDEX CONCURRENTLY IF EXISTS "{schema}"."{_PARTIAL_INDEX_NAME}"'))
        if _has_relation(connection, schema, "pricing_provider_quality_feature"):
            with _scoped_lock_timeout(connection, _LOCK_TIMEOUT):
                _execute_ddl_with_retry(
                    connection,
                    f'ALTER TABLE "{schema}"."pricing_provider_quality_feature" '
                    "DROP COLUMN IF EXISTS cost_allowed_per_day",
                )

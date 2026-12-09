# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Replace serving_zip5_npi expression index concurrently with plain (zip5, npi)."""

from __future__ import annotations

import contextlib
import os
import re
import time
from typing import Any

from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from alembic import op
from db.migration_adoption import _normalized_expression
from db.migration_index_adoption import has_matching_index

revision = "20261209140000_plain_serving_zip5_npi_index"
down_revision = "20261208120000_replay_address_canon_v5_functions"
branch_labels = None
depends_on = None

TABLE_NAME = "entity_address_unified"
INDEX_NAME = "entity_address_unified_idx_serving_zip5_npi"
REPLACEMENT_INDEX_NAME = "entity_address_unified_idx_serving_zip5_npi_replacement"
PLAIN_INDEX_COLUMNS = ("zip5", "npi")
LEGACY_KEY_SQL = "(COALESCE(zip5, LEFT(COALESCE(postal_code, ''), 5)))"
INCLUDE_COLUMNS = ("confidence_score",)
INDEX_PREDICATE = "type IN ('practice','site','primary','secondary')"
_RENAME_LOCK_TIMEOUT_MS = 500
_RENAME_MAX_ATTEMPTS = 20
_RENAME_RETRY_SLEEP_SECONDS = 0.25


def _schema() -> str:
    return os.getenv("HLTHPRT_DB_SCHEMA") or "mrf"


def _q(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'


def _qt(schema: str, identifier: str) -> str:
    return f"{_q(schema)}.{_q(identifier)}"


def _offline_context():
    migration_context = op.get_context()
    return migration_context if migration_context.as_sql else None


def _has_confidence_score_column(bind: Any, schema: str) -> bool:
    return bool(
        bind.execute(
            text(
                """
                SELECT EXISTS (
                    SELECT 1
                      FROM pg_attribute attr
                      JOIN pg_class rel ON rel.oid = attr.attrelid
                      JOIN pg_namespace ns ON ns.oid = rel.relnamespace
                     WHERE ns.nspname = :schema
                       AND rel.relname = :table_name
                       AND attr.attname = 'confidence_score'
                       AND attr.attnum > 0
                       AND NOT attr.attisdropped
                )
                """
            ),
            {"schema": schema, "table_name": TABLE_NAME},
        ).scalar()
    )


def _effective_include_columns(bind: Any | None, schema: str) -> tuple[str, ...]:
    if bind is None or _has_confidence_score_column(bind, schema):
        return INCLUDE_COLUMNS
    return ()


def _create_plain_replacement_sql(schema: str, include_columns: tuple[str, ...]) -> str:
    include_sql = f" INCLUDE ({', '.join(_q(column) for column in include_columns)})" if include_columns else ""
    return (
        f"CREATE INDEX CONCURRENTLY {_q(REPLACEMENT_INDEX_NAME)} "
        f"ON {_qt(schema, TABLE_NAME)} ({_q('zip5')}, {_q('npi')})"
        f"{include_sql} WHERE {INDEX_PREDICATE};"
    )


def _create_legacy_replacement_sql(schema: str, include_columns: tuple[str, ...]) -> str:
    include_sql = f" INCLUDE ({', '.join(_q(column) for column in include_columns)})" if include_columns else ""
    return (
        f"CREATE INDEX CONCURRENTLY {_q(REPLACEMENT_INDEX_NAME)} "
        f"ON {_qt(schema, TABLE_NAME)} ({LEGACY_KEY_SQL}, {_q('npi')})"
        f"{include_sql} WHERE {INDEX_PREDICATE};"
    )


def _fetch_index_record(bind: Any, schema: str, index_name: str) -> dict[str, Any] | None:
    """Fetch untruncated text key definitions and catalog flags for index_name."""
    catalog_row = (
        bind.execute(
            text(
                """
                SELECT idx.indisvalid,
                       idx.indisunique,
                       idx.indexprs IS NOT NULL AS expression_keys,
                       am.amname AS access_method,
                       pg_get_expr(idx.indpred, idx.indrelid)::text AS predicate,
                       ARRAY(
                           SELECT pg_get_indexdef(idx.indexrelid, pos::integer, true)::text
                             FROM generate_series(1, idx.indnkeyatts) AS pos
                            ORDER BY pos
                       ) AS key_columns,
                       ARRAY(
                           SELECT pg_get_indexdef(idx.indexrelid, pos::integer, true)::text
                             FROM generate_series(idx.indnkeyatts + 1, idx.indnatts) AS pos
                            ORDER BY pos
                       ) AS include_columns
                  FROM pg_index AS idx
                  JOIN pg_class AS tbl ON tbl.oid = idx.indrelid
                  JOIN pg_class AS irel ON irel.oid = idx.indexrelid
                  JOIN pg_am AS am ON am.oid = irel.relam
                  JOIN pg_namespace AS ns ON ns.oid = tbl.relnamespace
                 WHERE ns.nspname = :schema
                   AND tbl.relname = :table_name
                   AND irel.relname = :index_name
                """
            ),
            {"schema": schema, "table_name": TABLE_NAME, "index_name": index_name},
        )
        .mappings()
        .one_or_none()
    )
    return dict(catalog_row) if catalog_row is not None else None


_CAST_OR_WRAP_RE = re.compile(r"::(?:character\s*varying|varchar|text)(?:\[\])?|[(),\[\]\"\s]")
_EXPECTED_LEGACY_FIRST_KEY = "coalescezip5leftcoalescepostal_code''5"
_EXPECTED_SERVING_PREDICATES = frozenset(
    {
        "typein'practice''site''primary''secondary'",
        "type=anyarray'practice''site''primary''secondary'",
    }
)


def _canonical_sql_token(expression: str | None) -> str:
    """Strip PostgreSQL type casts, redundant grouping parens, quotes, and whitespace."""
    return _CAST_OR_WRAP_RE.sub("", _normalized_expression(expression).lower())


def _has_expected_serving_predicate(predicate: str | None) -> bool:
    """Match only the exact 4-value positive service-type partial index predicate."""
    return _canonical_sql_token(predicate) in _EXPECTED_SERVING_PREDICATES


def _is_known_legacy_expression_record(index_record: dict[str, Any], *, require_valid: bool = True) -> bool:
    """Recognize the prior COALESCE(zip5, LEFT(postal_code, 5)) expression index shapes."""
    if require_valid and not index_record.get("indisvalid"):
        return False
    if bool(index_record.get("indisunique")) or str(index_record.get("access_method")) != "btree":
        return False
    if not bool(index_record.get("expression_keys")):
        return False
    include_cols = tuple(index_record.get("include_columns") or ())
    if include_cols not in {(), INCLUDE_COLUMNS}:
        return False
    keys = tuple(index_record.get("key_columns") or ())
    if len(keys) != 2 or keys[1] != "npi":
        return False
    if _canonical_sql_token(keys[0]) != _EXPECTED_LEGACY_FIRST_KEY:
        return False
    return _has_expected_serving_predicate(index_record.get("predicate"))


def _is_known_plain_record(index_record: dict[str, Any], *, require_valid: bool = True) -> bool:
    """Recognize the plain (zip5, npi) serving index shape."""
    if require_valid and not index_record.get("indisvalid"):
        return False
    if bool(index_record.get("indisunique")) or str(index_record.get("access_method")) != "btree":
        return False
    if bool(index_record.get("expression_keys")):
        return False
    if tuple(index_record.get("include_columns") or ()) not in {(), INCLUDE_COLUMNS}:
        return False
    if tuple(index_record.get("key_columns") or ()) != PLAIN_INDEX_COLUMNS:
        return False
    return _has_expected_serving_predicate(index_record.get("predicate"))


def _is_recoverable_invalid_index_record(index_record: dict[str, Any]) -> bool:
    """Return True when an invalid index left by an interrupted concurrent drop is a known shape."""
    if index_record.get("indisvalid"):
        return False
    return _is_known_legacy_expression_record(index_record, require_valid=False) or _is_known_plain_record(
        index_record, require_valid=False
    )


def _has_plain_index(index_name: str, include_columns: tuple[str, ...]) -> bool:
    """Return whether index_name matches plain (zip5, npi), allowing known replaceable shapes."""
    schema = _schema()
    try:
        return has_matching_index(
            op,
            index_name,
            TABLE_NAME,
            PLAIN_INDEX_COLUMNS,
            schema=schema,
            postgresql_include=include_columns,
            postgresql_where=text(INDEX_PREDICATE),
        )
    except RuntimeError as exc:
        mismatch = f"existing_schema_index_mismatch:{schema}.{index_name}"
        invalid = f"existing_schema_index_invalid:{schema}.{index_name}"
        if str(exc) not in {mismatch, invalid}:
            raise
        if index_name == REPLACEMENT_INDEX_NAME:
            return False
        if str(exc) == invalid:
            raise
        alternate_include = () if include_columns else INCLUDE_COLUMNS
        with contextlib.suppress(RuntimeError):
            if has_matching_index(
                op,
                index_name,
                TABLE_NAME,
                PLAIN_INDEX_COLUMNS,
                schema=schema,
                postgresql_include=alternate_include,
                postgresql_where=text(INDEX_PREDICATE),
            ):
                return False
        index_record = _fetch_index_record(op.get_bind(), schema, index_name)
        if index_record is not None and _is_known_legacy_expression_record(index_record):
            return False
        raise


def _has_legacy_index(index_name: str, include_columns: tuple[str, ...]) -> bool:
    """Return whether index_name matches the legacy expression index for downgrade."""
    schema = _schema()
    index_record = _fetch_index_record(op.get_bind(), schema, index_name)
    if index_record is None:
        return False
    if not index_record.get("indisvalid"):
        if index_name == REPLACEMENT_INDEX_NAME:
            return False
        raise RuntimeError(f"existing_schema_index_invalid:{schema}.{index_name}")
    if (
        _is_known_legacy_expression_record(index_record)
        and tuple(index_record.get("include_columns") or ()) == include_columns
    ):
        return True
    if index_name == REPLACEMENT_INDEX_NAME:
        return False
    for candidate_include in (include_columns, () if include_columns else INCLUDE_COLUMNS):
        with contextlib.suppress(RuntimeError):
            if has_matching_index(
                op,
                index_name,
                TABLE_NAME,
                PLAIN_INDEX_COLUMNS,
                schema=schema,
                postgresql_include=candidate_include,
                postgresql_where=text(INDEX_PREDICATE),
            ):
                return False
    if _is_known_legacy_expression_record(index_record):
        return False
    raise RuntimeError(f"existing_schema_index_mismatch:{schema}.{index_name}")


def _run_concurrent_ddl(bind: Any, *statements: str) -> None:
    """Execute CONCURRENTLY DDL with unbounded statement_timeout and restored session GUCs."""
    prior_timeout = bind.execute(text("SELECT current_setting('statement_timeout')")).scalar_one()
    with op.get_context().autocommit_block():
        try:
            bind.exec_driver_sql("SET statement_timeout = '0'")
            for statement in statements:
                bind.exec_driver_sql(statement)
        finally:
            bind.execute(
                text("SELECT set_config('statement_timeout', :timeout, false)"),
                {"timeout": prior_timeout},
            )


def _execute_rename_with_retries(bind: Any, rename_sql: str) -> None:
    """Retry catalog rename when a sub-second lock_timeout expires."""
    bind.exec_driver_sql(f"SET lock_timeout = '{_RENAME_LOCK_TIMEOUT_MS}ms'")
    for attempt in range(1, _RENAME_MAX_ATTEMPTS + 1):
        try:
            bind.exec_driver_sql(rename_sql)
            return
        except DBAPIError as exc:
            orig = getattr(exc, "orig", None)
            pgcode = getattr(orig, "pgcode", None) or getattr(orig, "sqlstate", None)
            is_lock_timeout = pgcode == "55P03" or "lock timeout" in str(exc).lower()
            if not is_lock_timeout or attempt == _RENAME_MAX_ATTEMPTS:
                raise
            time.sleep(_RENAME_RETRY_SLEEP_SECONDS)


def _rename_replacement_nonblocking(bind: Any, schema: str) -> None:
    """Take ACCESS EXCLUSIVE only for catalog rename under sub-second lock_timeout with retry."""
    rename_sql = f"ALTER INDEX {_qt(schema, REPLACEMENT_INDEX_NAME)} RENAME TO {_q(INDEX_NAME)};"
    prior_lock_timeout = bind.execute(text("SELECT current_setting('lock_timeout')")).scalar_one()
    with op.get_context().autocommit_block():
        try:
            _execute_rename_with_retries(bind, rename_sql)
        finally:
            bind.execute(
                text("SELECT set_config('lock_timeout', :timeout, false)"),
                {"timeout": prior_lock_timeout},
            )


def _has_completed_target_or_recoverable_drop(
    bind: Any,
    schema: str,
    match_fn: Any,
    include_columns: tuple[str, ...],
    *,
    has_valid_replacement: bool,
) -> bool:
    """Return True when INDEX_NAME is already migrated; permit drop recovery if replacement is valid."""
    invalid_error = f"existing_schema_index_invalid:{schema}.{INDEX_NAME}"
    try:
        return bool(match_fn(INDEX_NAME, include_columns))
    except RuntimeError as exc:
        if str(exc) != invalid_error or not has_valid_replacement:
            raise
        existing_record = _fetch_index_record(bind, schema, INDEX_NAME)
        if existing_record is not None and _is_recoverable_invalid_index_record(existing_record):
            return False
        raise


def _replace_index(*, use_plain_columns: bool) -> None:
    schema = _schema()
    offline_context = _offline_context()
    create_fn = _create_plain_replacement_sql if use_plain_columns else _create_legacy_replacement_sql
    match_fn = _has_plain_index if use_plain_columns else _has_legacy_index

    if offline_context is not None:
        with offline_context.autocommit_block():
            op.execute(text(f"DROP INDEX CONCURRENTLY IF EXISTS {_qt(schema, REPLACEMENT_INDEX_NAME)};"))
            op.execute(text(create_fn(schema, INCLUDE_COLUMNS)))
            op.execute(text(f"DROP INDEX CONCURRENTLY IF EXISTS {_qt(schema, INDEX_NAME)};"))
            op.execute(text(f"ALTER INDEX {_qt(schema, REPLACEMENT_INDEX_NAME)} RENAME TO {_q(INDEX_NAME)};"))
        return

    bind = op.get_bind()
    if not bind.execute(
        text("SELECT to_regclass(:table_name)"),
        {"table_name": f"{_qt(schema, TABLE_NAME)}"},
    ).scalar():
        return

    include_columns = _effective_include_columns(bind, schema)
    has_valid_replacement = match_fn(REPLACEMENT_INDEX_NAME, include_columns)
    if _has_completed_target_or_recoverable_drop(
        bind,
        schema,
        match_fn,
        include_columns,
        has_valid_replacement=has_valid_replacement,
    ):
        if _fetch_index_record(bind, schema, REPLACEMENT_INDEX_NAME) is not None:
            _run_concurrent_ddl(
                bind,
                f"DROP INDEX CONCURRENTLY IF EXISTS {_qt(schema, REPLACEMENT_INDEX_NAME)};",
            )
        return

    if not has_valid_replacement:
        _run_concurrent_ddl(
            bind,
            f"DROP INDEX CONCURRENTLY IF EXISTS {_qt(schema, REPLACEMENT_INDEX_NAME)};",
            create_fn(schema, include_columns),
        )
        if not match_fn(REPLACEMENT_INDEX_NAME, include_columns):
            raise RuntimeError(f"required_replacement_index_missing:{schema}.{REPLACEMENT_INDEX_NAME}")

    _run_concurrent_ddl(
        bind,
        f"DROP INDEX CONCURRENTLY IF EXISTS {_qt(schema, INDEX_NAME)};",
    )
    _rename_replacement_nonblocking(bind, schema)
    if not match_fn(INDEX_NAME, include_columns):
        raise RuntimeError(f"required_index_missing:{schema}.{INDEX_NAME}")


def upgrade() -> None:
    """Replace expression serving_zip5_npi concurrently with plain (zip5, npi)."""
    _replace_index(use_plain_columns=True)


def downgrade() -> None:
    """Restore the legacy expression serving_zip5_npi index concurrently."""
    _replace_index(use_plain_columns=False)

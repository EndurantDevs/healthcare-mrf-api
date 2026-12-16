# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Restore ptg2_v3_code_global_id_key and ptg2_v3_graph_owner_lookup_idx non-blockingly.

Revision ID: 20261216220000_restore_ptg_code_uniqueness_and_graph_lookup
Revises: 20261216190000_hospital_price_v3_0_label
"""

from __future__ import annotations

import os
import re
import time
from typing import Any, NamedTuple

from sqlalchemy import text

from alembic import op

revision = "20261216220000_restore_ptg_code_uniqueness_and_graph_lookup"
down_revision = "20261216190000_hospital_price_v3_0_label"
branch_labels = None
depends_on = None

_SAFE_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,62}$")
_CONCURRENT_LOCK_TIMEOUT_MS = 2000
_CATALOG_SWITCH_LOCK_TIMEOUT_MS = 200
_MAX_LOCK_RETRIES = 10

_GRAPH_OWNER_TABLE = "ptg2_v3_graph_owner"
_GRAPH_OWNER_INDEX = "ptg2_v3_graph_owner_lookup_idx"
_GRAPH_OWNER_KEY_COLUMNS = ("snapshot_key", "direction", "owner_key")
_GRAPH_OWNER_INCLUDE_COLUMNS = ("first_chunk", "member_offset", "member_count")

_CODE_TABLE = "ptg2_v3_code"
_CODE_CONSTRAINT = "ptg2_v3_code_global_id_key"
_CODE_KEY_COLUMNS = ("snapshot_key", "code_global_id_128")


class _IndexMetadata(NamedTuple):
    table_name: str
    is_unique: bool
    is_valid: bool
    has_predicate: bool
    has_expressions: bool
    key_columns: tuple[str, ...]
    include_columns: tuple[str, ...]


class _ConstraintMetadata(NamedTuple):
    contype: str
    is_validated: bool
    index_valid: bool
    columns: tuple[str, ...]


class _OfflineIndexExpectation(NamedTuple):
    index_name: str
    table_name: str
    expected_unique: bool
    expected_keys_sql: str
    expected_includes_sql: str


def _schema() -> str:
    """Resolve and validate the target PostgreSQL schema identifier."""
    runtime_schema = os.getenv("HLTHPRT_DB_SCHEMA")
    legacy_schema = os.getenv("DB_SCHEMA")
    if runtime_schema and legacy_schema and runtime_schema != legacy_schema:
        raise RuntimeError("DB_SCHEMA and HLTHPRT_DB_SCHEMA must match")
    schema_name = runtime_schema or legacy_schema or "mrf"
    if not _SAFE_IDENTIFIER_RE.fullmatch(schema_name):
        raise ValueError(f"Unsafe schema identifier: {schema_name!r}")
    return schema_name


def _quote(identifier: str) -> str:
    """Validate and double-quote a PostgreSQL identifier."""
    if not _SAFE_IDENTIFIER_RE.fullmatch(identifier):
        raise ValueError(f"Unsafe SQL identifier: {identifier!r}")
    return f'"{identifier}"'


def _qualified(schema_name: str, relation_name: str) -> str:
    return f"{_quote(schema_name)}.{_quote(relation_name)}"


def _sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _is_lock_timeout_error(error: BaseException) -> bool:
    """Return True when PostgreSQL rejected DDL due to lock_timeout (55P03)."""
    current: BaseException | None = error
    seen_ids: set[int] = set()
    while current is not None and id(current) not in seen_ids:
        seen_ids.add(id(current))
        pgcode = getattr(current, "sqlstate", None) or getattr(current, "pgcode", None)
        if pgcode == "55P03":
            return True
        lowered = str(current).lower()
        if "lock timeout" in lowered or "could not obtain lock" in lowered or "55p03" in lowered:
            return True
        current = getattr(current, "orig", None) or current.__cause__ or current.__context__
    return False


def _graph_owner_index_sql(schema_name: str) -> str:
    return (
        f"CREATE INDEX IF NOT EXISTS {_quote(_GRAPH_OWNER_INDEX)} "
        f"ON {_qualified(schema_name, _GRAPH_OWNER_TABLE)} (snapshot_key, direction, owner_key) "
        "INCLUDE (first_chunk, member_offset, member_count)"
    )


def _code_unique_index_sql(schema_name: str) -> str:
    return (
        f"CREATE UNIQUE INDEX IF NOT EXISTS {_quote(_CODE_CONSTRAINT)} "
        f"ON {_qualified(schema_name, _CODE_TABLE)} (snapshot_key, code_global_id_128)"
    )


def _attach_code_constraint_sql(schema_name: str) -> str:
    return (
        f"ALTER TABLE ONLY {_qualified(schema_name, _CODE_TABLE)} "
        f"ADD CONSTRAINT {_quote(_CODE_CONSTRAINT)} "
        f"UNIQUE USING INDEX {_quote(_CODE_CONSTRAINT)}"
    )


def _offline_index_validation_block(
    schema_name: str,
    spec: _OfflineIndexExpectation,
    *,
    require_present: bool,
) -> str:
    schema_lit = _sql_literal(schema_name)
    unique_check = "NOT idx_rec.indisunique" if spec.expected_unique else "idx_rec.indisunique"
    missing_check = ""
    if require_present:
        table_regclass_lit = _sql_literal(_qualified(schema_name, spec.table_name))
        missing_check = (
            f"    IF NOT FOUND AND to_regclass({table_regclass_lit}) IS NOT NULL THEN\n"
            f"        RAISE EXCEPTION 'Expected index {spec.index_name} on {spec.table_name} is missing after DDL';\n"
            "    END IF;\n"
        )
    return (
        "    SELECT tbl.relname AS table_name, idx.indisunique, idx.indisvalid,\n"
        "           idx.indpred IS NOT NULL AS has_predicate, idx.indexprs IS NOT NULL AS has_expressions,\n"
        "           ARRAY(SELECT a.attname::text FROM unnest(idx.indkey::smallint[]) WITH ORDINALITY AS k(attnum, ord)\n"
        "                   JOIN pg_catalog.pg_attribute a ON a.attrelid = idx.indrelid AND a.attnum = k.attnum\n"
        "                  WHERE k.ord <= idx.indnkeyatts ORDER BY k.ord) AS key_cols,\n"
        "           ARRAY(SELECT a.attname::text FROM unnest(idx.indkey::smallint[]) WITH ORDINALITY AS k(attnum, ord)\n"
        "                   JOIN pg_catalog.pg_attribute a ON a.attrelid = idx.indrelid AND a.attnum = k.attnum\n"
        "                  WHERE k.ord > idx.indnkeyatts ORDER BY k.ord) AS inc_cols\n"
        "      INTO idx_rec\n"
        "      FROM pg_catalog.pg_index AS idx\n"
        "      JOIN pg_catalog.pg_class AS ic ON ic.oid = idx.indexrelid\n"
        "      JOIN pg_catalog.pg_class AS tbl ON tbl.oid = idx.indrelid\n"
        "      JOIN pg_catalog.pg_namespace AS ns ON ns.oid = ic.relnamespace\n"
        f"     WHERE ns.nspname = {schema_lit} AND ic.relname = {_sql_literal(spec.index_name)};\n"
        f"{missing_check}"
        "    IF FOUND AND (\n"
        f"        idx_rec.table_name <> {_sql_literal(spec.table_name)} OR NOT idx_rec.indisvalid OR {unique_check}\n"
        "        OR idx_rec.has_predicate OR idx_rec.has_expressions\n"
        f"        OR idx_rec.key_cols <> {spec.expected_keys_sql}\n"
        f"        OR idx_rec.inc_cols <> {spec.expected_includes_sql}\n"
        "    ) THEN\n"
        f"        RAISE EXCEPTION 'Existing {spec.index_name} does not match expected schema definition';\n"
        "    END IF;\n"
    )


def _offline_constraint_validation_block(schema_name: str, *, require_present: bool) -> str:
    schema_lit = _sql_literal(schema_name)
    missing_check = ""
    if require_present:
        table_regclass_lit = _sql_literal(_qualified(schema_name, _CODE_TABLE))
        missing_check = (
            f"    IF NOT FOUND AND to_regclass({table_regclass_lit}) IS NOT NULL THEN\n"
            "        RAISE EXCEPTION 'Expected constraint ptg2_v3_code.ptg2_v3_code_global_id_key is missing after DDL';\n"
            "    END IF;\n"
        )
    return (
        "    SELECT con.contype::text AS contype, con.convalidated, COALESCE(idx.indisvalid, false) AS index_valid,\n"
        "           ARRAY(SELECT a.attname::text FROM unnest(con.conkey) WITH ORDINALITY AS k(attnum, ord)\n"
        "                   JOIN pg_catalog.pg_attribute a ON a.attrelid = con.conrelid AND a.attnum = k.attnum\n"
        "                  ORDER BY k.ord) AS cols\n"
        "      INTO con_rec\n"
        "      FROM pg_catalog.pg_constraint AS con\n"
        "      JOIN pg_catalog.pg_class AS tbl ON tbl.oid = con.conrelid\n"
        "      JOIN pg_catalog.pg_namespace AS ns ON ns.oid = tbl.relnamespace\n"
        "      LEFT JOIN pg_catalog.pg_index AS idx ON idx.indexrelid = con.conindid\n"
        f"     WHERE ns.nspname = {schema_lit} AND tbl.relname = 'ptg2_v3_code'\n"
        "       AND con.conname = 'ptg2_v3_code_global_id_key';\n"
        f"{missing_check}"
        "    IF FOUND AND (\n"
        "        con_rec.contype <> 'u' OR NOT con_rec.convalidated OR NOT con_rec.index_valid\n"
        "        OR con_rec.cols <> ARRAY['snapshot_key', 'code_global_id_128']\n"
        "    ) THEN\n"
        "        RAISE EXCEPTION 'Existing ptg2_v3_code.ptg2_v3_code_global_id_key does not match expected definition';\n"
        "    END IF;\n"
    )


def _offline_validate_existing_objects_sql(schema_name: str, *, require_present: bool = False) -> str:
    """Build a PL/pgSQL guard validating existing (and optionally required post-DDL) offline objects."""
    graph_block = _offline_index_validation_block(
        schema_name,
        _OfflineIndexExpectation(
            index_name=_GRAPH_OWNER_INDEX,
            table_name=_GRAPH_OWNER_TABLE,
            expected_unique=False,
            expected_keys_sql="ARRAY['snapshot_key', 'direction', 'owner_key']",
            expected_includes_sql="ARRAY['first_chunk', 'member_offset', 'member_count']",
        ),
        require_present=require_present,
    )
    code_block = _offline_index_validation_block(
        schema_name,
        _OfflineIndexExpectation(
            index_name=_CODE_CONSTRAINT,
            table_name=_CODE_TABLE,
            expected_unique=True,
            expected_keys_sql="ARRAY['snapshot_key', 'code_global_id_128']",
            expected_includes_sql="ARRAY[]::text[]",
        ),
        require_present=require_present,
    )
    return (
        "DO $$\n"
        "DECLARE\n"
        "    idx_rec record;\n"
        "    con_rec record;\n"
        "BEGIN\n"
        f"{graph_block}"
        f"{_offline_constraint_validation_block(schema_name, require_present=require_present)}"
        f"{code_block}"
        "END\n"
        "$$"
    )


def _offline_enter_build_timeouts_sql() -> str:
    """Save current session timeouts and apply bounded SHARE-build timeouts for offline SQL."""
    return (
        "DO $$\n"
        "BEGIN\n"
        "    PERFORM set_config('ptg_restore.prev_lock_timeout', current_setting('lock_timeout'), false);\n"
        "    PERFORM set_config('ptg_restore.prev_statement_timeout', current_setting('statement_timeout'), false);\n"
        "    IF EXISTS (SELECT 1 FROM pg_catalog.pg_settings WHERE name = 'transaction_timeout') THEN\n"
        "        PERFORM set_config(\n"
        "            'ptg_restore.prev_transaction_timeout', current_setting('transaction_timeout'), false\n"
        "        );\n"
        "        PERFORM set_config('transaction_timeout', '0', false);\n"
        "    END IF;\n"
        f"    PERFORM set_config('lock_timeout', '{_CATALOG_SWITCH_LOCK_TIMEOUT_MS}ms', false);\n"
        "    PERFORM set_config('statement_timeout', '0', false);\n"
        "END\n"
        "$$"
    )


def _offline_restore_timeouts_sql() -> str:
    """Restore session timeouts saved before offline SHARE index creation."""
    return (
        "DO $$\n"
        "BEGIN\n"
        "    PERFORM set_config(\n"
        "        'lock_timeout', COALESCE(current_setting('ptg_restore.prev_lock_timeout', true), '0'), false\n"
        "    );\n"
        "    PERFORM set_config(\n"
        "        'statement_timeout', COALESCE(current_setting('ptg_restore.prev_statement_timeout', true), '0'), false\n"
        "    );\n"
        "    IF EXISTS (SELECT 1 FROM pg_catalog.pg_settings WHERE name = 'transaction_timeout') THEN\n"
        "        PERFORM set_config(\n"
        "            'transaction_timeout',\n"
        "            COALESCE(current_setting('ptg_restore.prev_transaction_timeout', true), '0'),\n"
        "            false\n"
        "        );\n"
        "    END IF;\n"
        "END\n"
        "$$"
    )


def _offline_attach_code_constraint_sql(schema_name: str) -> str:
    schema_lit = _sql_literal(schema_name)
    table_lit = _sql_literal(_CODE_TABLE)
    constraint_lit = _sql_literal(_CODE_CONSTRAINT)
    attach_sql = _attach_code_constraint_sql(schema_name)
    return (
        "DO $$\n"
        "BEGIN\n"
        f"    PERFORM set_config('lock_timeout', '{_CATALOG_SWITCH_LOCK_TIMEOUT_MS}ms', true);\n"
        "    IF NOT EXISTS (\n"
        "        SELECT 1\n"
        "          FROM pg_catalog.pg_constraint AS con\n"
        "          JOIN pg_catalog.pg_class AS tbl ON tbl.oid = con.conrelid\n"
        "          JOIN pg_catalog.pg_namespace AS ns ON ns.oid = tbl.relnamespace\n"
        f"         WHERE ns.nspname = {schema_lit}\n"
        f"           AND tbl.relname = {table_lit}\n"
        f"           AND con.conname = {constraint_lit}\n"
        "           AND con.contype = 'u'\n"
        "    ) THEN\n"
        f"        {attach_sql};\n"
        "    END IF;\n"
        "END\n"
        "$$"
    )


def _has_table(bind: Any, schema_name: str, table_name: str) -> bool:
    return bool(
        bind.scalar(
            text("SELECT to_regclass(:relation) IS NOT NULL"),
            {"relation": _qualified(schema_name, table_name)},
        )
    )


def _load_index_metadata(bind: Any, schema_name: str, index_name: str) -> _IndexMetadata | None:
    index_record = (
        bind.execute(
            text(
                """
                SELECT tbl.relname AS table_name,
                       idx.indisunique AS is_unique,
                       idx.indisvalid AS is_valid,
                       idx.indpred IS NOT NULL AS has_predicate,
                       idx.indexprs IS NOT NULL AS has_expressions,
                       ARRAY(
                           SELECT attr.attname::text
                             FROM unnest(idx.indkey::smallint[]) WITH ORDINALITY AS k(attnum, ord)
                             JOIN pg_catalog.pg_attribute AS attr
                               ON attr.attrelid = idx.indrelid
                              AND attr.attnum = k.attnum
                            WHERE k.ord <= idx.indnkeyatts
                            ORDER BY k.ord
                       ) AS key_columns,
                       ARRAY(
                           SELECT attr.attname::text
                             FROM unnest(idx.indkey::smallint[]) WITH ORDINALITY AS k(attnum, ord)
                             JOIN pg_catalog.pg_attribute AS attr
                               ON attr.attrelid = idx.indrelid
                              AND attr.attnum = k.attnum
                            WHERE k.ord > idx.indnkeyatts
                            ORDER BY k.ord
                       ) AS include_columns
                  FROM pg_catalog.pg_index AS idx
                  JOIN pg_catalog.pg_class AS idx_cls ON idx_cls.oid = idx.indexrelid
                  JOIN pg_catalog.pg_class AS tbl ON tbl.oid = idx.indrelid
                  JOIN pg_catalog.pg_namespace AS ns ON ns.oid = idx_cls.relnamespace
                 WHERE ns.nspname = :schema_name
                   AND idx_cls.relname = :index_name
                """
            ),
            {"schema_name": schema_name, "index_name": index_name},
        )
        .mappings()
        .first()
    )
    if index_record is None:
        return None
    return _IndexMetadata(
        table_name=str(index_record["table_name"]),
        is_unique=bool(index_record["is_unique"]),
        is_valid=bool(index_record["is_valid"]),
        has_predicate=bool(index_record["has_predicate"]),
        has_expressions=bool(index_record["has_expressions"]),
        key_columns=tuple(str(col) for col in (index_record["key_columns"] or ())),
        include_columns=tuple(str(col) for col in (index_record["include_columns"] or ())),
    )


def _load_constraint_metadata(
    bind: Any,
    schema_name: str,
    table_name: str,
    constraint_name: str,
) -> _ConstraintMetadata | None:
    constraint_record = (
        bind.execute(
            text(
                """
                SELECT con.contype::text AS contype,
                       con.convalidated AS is_validated,
                       COALESCE(idx.indisvalid, false) AS index_valid,
                       ARRAY(
                           SELECT attr.attname::text
                             FROM unnest(con.conkey) WITH ORDINALITY AS k(attnum, ord)
                             JOIN pg_catalog.pg_attribute AS attr
                               ON attr.attrelid = con.conrelid
                              AND attr.attnum = k.attnum
                            ORDER BY k.ord
                       ) AS constraint_columns
                  FROM pg_catalog.pg_constraint AS con
                  JOIN pg_catalog.pg_class AS tbl ON tbl.oid = con.conrelid
                  JOIN pg_catalog.pg_namespace AS ns ON ns.oid = tbl.relnamespace
                  LEFT JOIN pg_catalog.pg_index AS idx ON idx.indexrelid = con.conindid
                 WHERE ns.nspname = :schema_name
                   AND tbl.relname = :table_name
                   AND con.conname = :constraint_name
                """
            ),
            {
                "schema_name": schema_name,
                "table_name": table_name,
                "constraint_name": constraint_name,
            },
        )
        .mappings()
        .first()
    )
    if constraint_record is None:
        return None
    return _ConstraintMetadata(
        contype=str(constraint_record["contype"]),
        is_validated=bool(constraint_record["is_validated"]),
        index_valid=bool(constraint_record["index_valid"]),
        columns=tuple(str(col) for col in (constraint_record["constraint_columns"] or ())),
    )


def _read_session_timeouts(bind: Any) -> tuple[str, str, str | None]:
    lock_timeout = str(bind.scalar(text("SELECT current_setting('lock_timeout')")) or "0")
    statement_timeout = str(bind.scalar(text("SELECT current_setting('statement_timeout')")) or "0")
    has_tx_timeout = bool(
        bind.scalar(text("SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_settings WHERE name = 'transaction_timeout')"))
    )
    tx_timeout = (
        str(bind.scalar(text("SELECT current_setting('transaction_timeout')")) or "0") if has_tx_timeout else None
    )
    return lock_timeout, statement_timeout, tx_timeout


def _restore_session_timeouts(
    bind: Any,
    lock_timeout: str,
    statement_timeout: str,
    transaction_timeout: str | None,
) -> None:
    bind.execute(
        text(
            "SELECT set_config('lock_timeout', :lock_timeout, false), "
            "set_config('statement_timeout', :statement_timeout, false)"
        ),
        {"lock_timeout": lock_timeout, "statement_timeout": statement_timeout},
    )
    if transaction_timeout is not None:
        bind.execute(
            text("SELECT set_config('transaction_timeout', :transaction_timeout, false)"),
            {"transaction_timeout": transaction_timeout},
        )


def _has_transaction_timeout(bind: Any) -> bool:
    """Return True when the PostgreSQL server supports the transaction_timeout GUC."""
    return bool(
        bind.scalar(text("SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_settings WHERE name = 'transaction_timeout')"))
    )


def _is_share_locked_index_built_once(bind: Any, table_qualified: str, create_sql: str) -> bool:
    """Build one index under SHARE NOWAIT so API reads stay unblocked and unrelated snapshots cannot stall it."""
    has_tx_timeout = _has_transaction_timeout(bind)
    with op.get_context().autocommit_block():
        bind.exec_driver_sql("BEGIN")
        try:
            bind.exec_driver_sql(f"SET LOCAL lock_timeout = '{_CATALOG_SWITCH_LOCK_TIMEOUT_MS}ms'")
            bind.exec_driver_sql("SET LOCAL statement_timeout = '0'")
            if has_tx_timeout:
                bind.exec_driver_sql("SET LOCAL transaction_timeout = '0'")
            bind.exec_driver_sql(f"LOCK TABLE ONLY {table_qualified} IN SHARE MODE NOWAIT")
            bind.exec_driver_sql(create_sql)
            bind.exec_driver_sql("COMMIT")
            return True
        except Exception as exc:
            bind.exec_driver_sql("ROLLBACK")
            if _is_lock_timeout_error(exc):
                return False
            raise


def _is_concurrent_ddl_applied_once(bind: Any, statement: str) -> bool:
    """Run one CONCURRENTLY DDL statement outside transactions; return False on lock timeout."""
    with op.get_context().autocommit_block():
        prev_lock, prev_stmt, prev_tx = _read_session_timeouts(bind)
        try:
            bind.exec_driver_sql(f"SET lock_timeout = '{_CONCURRENT_LOCK_TIMEOUT_MS}ms'")
            bind.exec_driver_sql("SET statement_timeout = '0'")
            if prev_tx is not None:
                bind.exec_driver_sql("SET transaction_timeout = '0'")
            bind.exec_driver_sql(statement)
            return True
        except Exception as exc:
            if _is_lock_timeout_error(exc):
                return False
            raise
        finally:
            _restore_session_timeouts(bind, prev_lock, prev_stmt, prev_tx)


def _is_short_lock_tx_committed(bind: Any, statement: str) -> bool:
    """Run one metadata-only DDL statement inside a short-locked transaction with retries."""
    for attempt in range(_MAX_LOCK_RETRIES + 1):
        with op.get_context().autocommit_block():
            bind.exec_driver_sql("BEGIN")
            try:
                bind.exec_driver_sql(f"SET LOCAL lock_timeout = '{_CATALOG_SWITCH_LOCK_TIMEOUT_MS}ms'")
                bind.exec_driver_sql(statement)
                bind.exec_driver_sql("COMMIT")
                return True
            except Exception as exc:
                bind.exec_driver_sql("ROLLBACK")
                if not _is_lock_timeout_error(exc):
                    raise
                if attempt >= _MAX_LOCK_RETRIES:
                    return False
                time.sleep(min(0.05 * (1.5**attempt), 0.5))
    return False


def _assert_matching_index(
    metadata: _IndexMetadata,
    *,
    schema_name: str,
    index_name: str,
    table_name: str,
    expected_unique: bool,
    expected_keys: tuple[str, ...],
    expected_includes: tuple[str, ...],
) -> None:
    if metadata.table_name != table_name:
        raise RuntimeError(
            f"Index {schema_name}.{index_name} belongs to {metadata.table_name!r}, expected {table_name!r}"
        )
    if (
        metadata.is_unique != expected_unique
        or metadata.has_predicate
        or metadata.has_expressions
        or metadata.key_columns != expected_keys
        or metadata.include_columns != expected_includes
    ):
        raise RuntimeError(f"Existing index {schema_name}.{index_name} does not match expected schema definition")


def _drop_invalid_index(bind: Any, schema_name: str, index_name: str) -> None:
    drop_sql = f"DROP INDEX CONCURRENTLY IF EXISTS {_qualified(schema_name, index_name)}"
    for attempt in range(_MAX_LOCK_RETRIES + 1):
        if _is_concurrent_ddl_applied_once(bind, drop_sql):
            return
        if attempt < _MAX_LOCK_RETRIES:
            time.sleep(min(0.05 * (1.5**attempt), 0.5))
    raise RuntimeError(f"Could not drop invalid {schema_name}.{index_name} within non-blocking lock_timeout")


def _ensure_share_locked_index(
    bind: Any,
    *,
    schema_name: str,
    table_name: str,
    index_name: str,
    create_sql: str,
    expected_unique: bool,
    expected_keys: tuple[str, ...],
    expected_includes: tuple[str, ...],
) -> None:
    table_qualified = _qualified(schema_name, table_name)
    for attempt in range(_MAX_LOCK_RETRIES + 1):
        metadata = _load_index_metadata(bind, schema_name, index_name)
        if metadata is not None:
            if metadata.table_name != table_name:
                raise RuntimeError(
                    f"Index {schema_name}.{index_name} belongs to {metadata.table_name!r}, expected {table_name!r}"
                )
            if metadata.is_valid:
                _assert_matching_index(
                    metadata,
                    schema_name=schema_name,
                    index_name=index_name,
                    table_name=table_name,
                    expected_unique=expected_unique,
                    expected_keys=expected_keys,
                    expected_includes=expected_includes,
                )
                return
            _drop_invalid_index(bind, schema_name, index_name)
        if _is_share_locked_index_built_once(bind, table_qualified, create_sql):
            verified = _load_index_metadata(bind, schema_name, index_name)
            if verified is not None and verified.is_valid:
                _assert_matching_index(
                    verified,
                    schema_name=schema_name,
                    index_name=index_name,
                    table_name=table_name,
                    expected_unique=expected_unique,
                    expected_keys=expected_keys,
                    expected_includes=expected_includes,
                )
                return
            raise RuntimeError(f"Rebuilt index {schema_name}.{index_name} is missing or invalid")
        if attempt < _MAX_LOCK_RETRIES:
            time.sleep(min(0.05 * (1.5**attempt), 0.5))
    raise RuntimeError(f"Could not build {schema_name}.{index_name} within non-blocking lock_timeout")


def _ensure_graph_owner_lookup_index(bind: Any, schema_name: str) -> None:
    if not _has_table(bind, schema_name, _GRAPH_OWNER_TABLE):
        return
    _ensure_share_locked_index(
        bind,
        schema_name=schema_name,
        table_name=_GRAPH_OWNER_TABLE,
        index_name=_GRAPH_OWNER_INDEX,
        create_sql=_graph_owner_index_sql(schema_name),
        expected_unique=False,
        expected_keys=_GRAPH_OWNER_KEY_COLUMNS,
        expected_includes=_GRAPH_OWNER_INCLUDE_COLUMNS,
    )


def _assert_valid_code_constraint(
    metadata: _ConstraintMetadata,
    *,
    schema_name: str,
) -> None:
    if (
        metadata.contype != "u"
        or not metadata.is_validated
        or not metadata.index_valid
        or metadata.columns != _CODE_KEY_COLUMNS
    ):
        raise RuntimeError(
            f"Existing constraint {schema_name}.{_CODE_TABLE}.{_CODE_CONSTRAINT} does not match expected definition"
        )


def _ensure_code_global_id_constraint(bind: Any, schema_name: str) -> None:
    if not _has_table(bind, schema_name, _CODE_TABLE):
        return
    existing_constraint = _load_constraint_metadata(bind, schema_name, _CODE_TABLE, _CODE_CONSTRAINT)
    if existing_constraint is not None:
        _assert_valid_code_constraint(existing_constraint, schema_name=schema_name)
        return
    _ensure_share_locked_index(
        bind,
        schema_name=schema_name,
        table_name=_CODE_TABLE,
        index_name=_CODE_CONSTRAINT,
        create_sql=_code_unique_index_sql(schema_name),
        expected_unique=True,
        expected_keys=_CODE_KEY_COLUMNS,
        expected_includes=(),
    )
    if not _is_short_lock_tx_committed(bind, _attach_code_constraint_sql(schema_name)):
        raise RuntimeError(
            f"Could not attach {schema_name}.{_CODE_TABLE}.{_CODE_CONSTRAINT} within non-blocking lock_timeout"
        )
    verified = _load_constraint_metadata(bind, schema_name, _CODE_TABLE, _CODE_CONSTRAINT)
    if verified is None:
        raise RuntimeError(f"Constraint {schema_name}.{_CODE_TABLE}.{_CODE_CONSTRAINT} missing after attach")
    _assert_valid_code_constraint(verified, schema_name=schema_name)


def upgrade() -> None:
    """Restore ptg2_v3_graph_owner_lookup_idx and ptg2_v3_code_global_id_key non-blockingly."""
    schema_name = _schema()
    if getattr(op.get_context(), "as_sql", False):
        op.execute(_offline_validate_existing_objects_sql(schema_name, require_present=False))
        with op.get_context().autocommit_block():
            op.execute(_offline_enter_build_timeouts_sql())
            op.execute(_graph_owner_index_sql(schema_name))
            op.execute(_code_unique_index_sql(schema_name))
            op.execute(_offline_restore_timeouts_sql())
        op.execute(_offline_attach_code_constraint_sql(schema_name))
        op.execute(_offline_validate_existing_objects_sql(schema_name, require_present=True))
        return

    bind = op.get_bind()
    _ensure_graph_owner_lookup_index(bind, schema_name)
    _ensure_code_global_id_constraint(bind, schema_name)


def downgrade() -> None:
    """Keep baseline schema uniqueness and covering lookup safeguards on downgrade."""
    return

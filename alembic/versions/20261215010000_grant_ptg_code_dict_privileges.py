# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Propagate ptg2_v3_code table and sequence privileges to global PTG code dictionary tables.

Revision ID: 20261215010000_grant_ptg_code_dict_privileges
Revises: 20261214140000_provider_directory_address_overlay_member_ids
"""

from __future__ import annotations

import os
import re
import time
from collections import defaultdict

from sqlalchemy import text

from alembic import op

revision = "20261215010000_grant_ptg_code_dict_privileges"
down_revision = "20261214140000_provider_directory_address_overlay_member_ids"
branch_labels = None
depends_on = None

_SAFE_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,62}$")
_REFERENCE_TABLE = "ptg2_v3_code"
_CODE_DICT_TABLES = (
    "ptg2_code_token",
    "ptg2_code_dict",
    "ptg2_snapshot_code_scope",
    "ptg2_snapshot_code_map",
)
_IDENTITY_COLUMNS = (
    ("ptg2_code_token", "code_token_id"),
    ("ptg2_code_dict", "code_dict_id"),
)
_ALLOWED_TABLE_PRIVILEGES = frozenset({"SELECT", "INSERT", "UPDATE", "DELETE", "TRUNCATE", "REFERENCES", "TRIGGER"})
_SEQUENCE_WRITER_PRIVILEGES = frozenset({"INSERT", "UPDATE"})
_LOCK_TIMEOUT = "250ms"
_LOCK_RETRIES = 5
_LOCK_RETRY_DELAY_SECONDS = 0.25


def _schema() -> str:
    """Resolve and validate the target PostgreSQL schema name."""
    runtime_schema = os.getenv("HLTHPRT_DB_SCHEMA")
    legacy_schema = os.getenv("DB_SCHEMA")
    if runtime_schema and legacy_schema and runtime_schema != legacy_schema:
        raise RuntimeError("DB_SCHEMA and HLTHPRT_DB_SCHEMA must match")
    schema_name = runtime_schema or legacy_schema or "mrf"
    if not _SAFE_IDENTIFIER_RE.fullmatch(schema_name):
        raise ValueError(f"Unsafe schema identifier: {schema_name!r}")
    return schema_name


def _quote(identifier: str) -> str:
    """Safely double-quote a PostgreSQL identifier."""
    return '"' + identifier.replace('"', '""') + '"'


def _qualified(schema_name: str, relation_name: str) -> str:
    """Format a schema-qualified PostgreSQL relation identifier."""
    return f"{_quote(schema_name)}.{_quote(relation_name)}"


def _is_lock_timeout_error(error: Exception) -> bool:
    """Return True when error represents a PostgreSQL lock_timeout cancellation (55P03)."""
    for candidate in (error, getattr(error, "orig", None), getattr(error, "__cause__", None)):
        if candidate is None:
            continue
        pgcode = getattr(candidate, "pgcode", None) or getattr(candidate, "sqlstate", None)
        if pgcode == "55P03":
            return True
    return "lock timeout" in str(error).lower()


def _execute_short_lock_ddl(connection, statement: str) -> None:
    """Execute one GRANT statement under a bounded lock_timeout and restore the prior timeout."""
    previous_timeout = connection.scalar(text("SELECT current_setting('lock_timeout')"))
    try:
        for attempt in range(1, _LOCK_RETRIES + 1):
            try:
                with connection.begin_nested():
                    connection.execute(
                        text("SELECT set_config('lock_timeout', :timeout_value, true)"),
                        {"timeout_value": _LOCK_TIMEOUT},
                    )
                    connection.execute(text(statement))
                return
            except Exception as error:
                if not _is_lock_timeout_error(error) or attempt >= _LOCK_RETRIES:
                    raise
                time.sleep(_LOCK_RETRY_DELAY_SECONDS)
    finally:
        if previous_timeout is not None:
            with connection.begin_nested():
                connection.execute(
                    text("SELECT set_config('lock_timeout', :timeout_value, true)"),
                    {"timeout_value": str(previous_timeout)},
                )


def _existing_tables(connection, schema_name: str, table_names: tuple[str, ...]) -> list[str]:
    """Return the subset of table_names currently present in schema_name."""
    present_tables: list[str] = []
    for table_name in table_names:
        qualified_name = _qualified(schema_name, table_name)
        if connection.scalar(text("SELECT to_regclass(:relation) IS NOT NULL"), {"relation": qualified_name}):
            present_tables.append(qualified_name)
    return present_tables


def _existing_identity_sequences(connection, schema_name: str) -> list[str]:
    """Resolve schema-qualified identity sequences backing code dictionary tables."""
    sequence_names: list[str] = []
    for table_name, column_name in _IDENTITY_COLUMNS:
        qualified_table = _qualified(schema_name, table_name)
        if not connection.scalar(text("SELECT to_regclass(:relation) IS NOT NULL"), {"relation": qualified_table}):
            continue
        sequence_pair = connection.execute(
            text(
                "SELECT ns.nspname, seq.relname "
                "FROM pg_catalog.pg_class AS seq "
                "JOIN pg_catalog.pg_namespace AS ns ON ns.oid = seq.relnamespace "
                "WHERE seq.oid = pg_catalog.pg_get_serial_sequence(:relation, :column_name)::regclass"
            ),
            {"relation": qualified_table, "column_name": column_name},
        ).first()
        if sequence_pair is not None:
            sequence_names.append(_qualified(str(sequence_pair[0]), str(sequence_pair[1])))
    return sequence_names


def _reference_table_grants(connection, schema_name: str) -> list[tuple[str, str, bool]]:
    """Read non-owner, non-PUBLIC privileges currently granted on ptg2_v3_code."""
    grant_entries = connection.execute(
        text(
            "SELECT role.rolname AS grantee, "
            "       acl.privilege_type, "
            "       BOOL_OR(acl.is_grantable) AS is_grantable "
            "FROM pg_catalog.pg_class AS rel "
            "JOIN pg_catalog.pg_namespace AS ns ON ns.oid = rel.relnamespace "
            "CROSS JOIN LATERAL pg_catalog.aclexplode("
            "    COALESCE(rel.relacl, pg_catalog.acldefault('r', rel.relowner))"
            ") AS acl "
            "JOIN pg_catalog.pg_roles AS role ON role.oid = acl.grantee "
            "WHERE ns.nspname = :schema_name "
            "  AND rel.relname = :reference_table "
            "  AND acl.grantee <> rel.relowner "
            "  AND acl.grantee <> 0 "
            "GROUP BY role.rolname, acl.privilege_type "
            "ORDER BY role.rolname, acl.privilege_type"
        ),
        {"schema_name": schema_name, "reference_table": _REFERENCE_TABLE},
    ).all()
    return [
        (str(entry[0]), str(entry[1]).upper(), bool(entry[2]))
        for entry in grant_entries
        if str(entry[1]).upper() in _ALLOWED_TABLE_PRIVILEGES
    ]


def _build_grant_statements(
    target_tables: list[str],
    identity_sequences: list[str],
    reference_grants: list[tuple[str, str, bool]],
) -> list[str]:
    """Build deterministic GRANT statements mirroring reference table privileges."""
    privileges_by_key: dict[tuple[str, bool], list[str]] = defaultdict(list)
    writer_grantable_by_role: dict[str, bool] = {}
    for grantee, privilege_type, is_grantable in reference_grants:
        privileges_by_key[(grantee, is_grantable)].append(privilege_type)
        if privilege_type in _SEQUENCE_WRITER_PRIVILEGES:
            writer_grantable_by_role[grantee] = writer_grantable_by_role.get(grantee, False) or is_grantable

    statements: list[str] = []
    table_list_sql = ", ".join(target_tables)
    for (grantee, is_grantable), privilege_list in sorted(privileges_by_key.items()):
        privs_sql = ", ".join(sorted(set(privilege_list)))
        grant_option = " WITH GRANT OPTION" if is_grantable else ""
        statements.append(f"GRANT {privs_sql} ON TABLE {table_list_sql} TO {_quote(grantee)}{grant_option};")

    if identity_sequences:
        sequence_list_sql = ", ".join(identity_sequences)
        for grantee, is_grantable in sorted(writer_grantable_by_role.items()):
            grant_option = " WITH GRANT OPTION" if is_grantable else ""
            statements.append(
                f"GRANT USAGE, SELECT ON SEQUENCE {sequence_list_sql} TO {_quote(grantee)}{grant_option};"
            )
    return statements


def _offline_sequence_grant_sql(schema_literal: str) -> str:
    """Return the PL/pgSQL fragment granting identity sequence privileges to writers."""
    return (
        "    IF grant_entry.privilege_type IN ('INSERT', 'UPDATE') THEN\n"
        "      FOR seq_name IN\n"
        "        SELECT pg_catalog.pg_get_serial_sequence(format('%I.%I', s_ns, s_tbl), s_col)\n"
        f"          FROM (VALUES ('{schema_literal}', 'ptg2_code_token', 'code_token_id'),\n"
        f"                       ('{schema_literal}', 'ptg2_code_dict', 'code_dict_id')) AS v(s_ns, s_tbl, s_col)\n"
        "         WHERE to_regclass(format('%I.%I', s_ns, s_tbl)) IS NOT NULL\n"
        "      LOOP\n"
        "        IF seq_name IS NOT NULL THEN\n"
        "          EXECUTE format(\n"
        "            'GRANT USAGE, SELECT ON SEQUENCE %s TO %I%s',\n"
        "            seq_name,\n"
        "            grant_entry.grantee,\n"
        "            CASE WHEN grant_entry.is_grantable THEN ' WITH GRANT OPTION' ELSE '' END\n"
        "          );\n"
        "        END IF;\n"
        "      END LOOP;\n"
        "    END IF;\n"
    )


def _offline_sync_sql(schema_name: str) -> str:
    """Return an offline SQL script block propagating ptg2_v3_code grants to code dictionary tables."""
    schema_literal = schema_name.replace("'", "''")
    target_list = ", ".join(f"'{table_name}'" for table_name in _CODE_DICT_TABLES)
    allowed_privs = ", ".join(f"'{priv}'" for priv in sorted(_ALLOWED_TABLE_PRIVILEGES))
    return (
        "DO $$\n"
        "DECLARE\n"
        "  previous_lock_timeout text := current_setting('lock_timeout');\n"
        "  grant_entry record;\n"
        "  table_name text;\n"
        "  seq_name text;\n"
        "BEGIN\n"
        f"  IF to_regclass('{_qualified(schema_name, _REFERENCE_TABLE)}') IS NULL THEN\n"
        "    RETURN;\n"
        "  END IF;\n"
        f"  PERFORM set_config('lock_timeout', '{_LOCK_TIMEOUT}', true);\n"
        "  FOR grant_entry IN\n"
        "    SELECT role.rolname AS grantee, acl.privilege_type, BOOL_OR(acl.is_grantable) AS is_grantable\n"
        "      FROM pg_catalog.pg_class AS rel\n"
        "      JOIN pg_catalog.pg_namespace AS ns ON ns.oid = rel.relnamespace\n"
        "     CROSS JOIN LATERAL pg_catalog.aclexplode(\n"
        "           COALESCE(rel.relacl, pg_catalog.acldefault('r', rel.relowner))\n"
        "     ) AS acl\n"
        "      JOIN pg_catalog.pg_roles AS role ON role.oid = acl.grantee\n"
        f"     WHERE ns.nspname = '{schema_literal}' AND rel.relname = '{_REFERENCE_TABLE}'\n"
        "       AND acl.grantee <> rel.relowner AND acl.grantee <> 0\n"
        f"       AND UPPER(acl.privilege_type) IN ({allowed_privs})\n"
        "     GROUP BY role.rolname, acl.privilege_type\n"
        "     ORDER BY role.rolname, acl.privilege_type\n"
        "  LOOP\n"
        f"    FOREACH table_name IN ARRAY ARRAY[{target_list}] LOOP\n"
        f"      IF to_regclass(format('%I.%I', '{schema_literal}', table_name)) IS NOT NULL THEN\n"
        "        EXECUTE format(\n"
        "          'GRANT %s ON TABLE %I.%I TO %I%s',\n"
        f"          grant_entry.privilege_type, '{schema_literal}', table_name, grant_entry.grantee,\n"
        "          CASE WHEN grant_entry.is_grantable THEN ' WITH GRANT OPTION' ELSE '' END\n"
        "        );\n"
        "      END IF;\n"
        "    END LOOP;\n"
        f"{_offline_sequence_grant_sql(schema_literal)}"
        "  END LOOP;\n"
        "  PERFORM set_config('lock_timeout', previous_lock_timeout, true);\n"
        "END $$;"
    )


def upgrade() -> None:
    """Mirror ptg2_v3_code grants onto the global PTG code dictionary tables and sequences."""
    schema_name = _schema()
    context = op.get_context()
    if getattr(context, "as_sql", False) or not hasattr(op, "get_bind"):
        op.execute(_offline_sync_sql(schema_name))
        return

    connection = op.get_bind()
    if not _existing_tables(connection, schema_name, (_REFERENCE_TABLE,)):
        return
    target_tables = _existing_tables(connection, schema_name, _CODE_DICT_TABLES)
    if not target_tables:
        return
    reference_grants = _reference_table_grants(connection, schema_name)
    if not reference_grants:
        return
    identity_sequences = _existing_identity_sequences(connection, schema_name)
    for statement in _build_grant_statements(target_tables, identity_sequences, reference_grants):
        _execute_short_lock_ddl(connection, statement)


def downgrade() -> None:
    """Keep existing code dictionary privileges intact so rollbacks never break active readers."""
    return None

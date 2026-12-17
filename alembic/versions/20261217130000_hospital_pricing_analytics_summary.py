# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Add pre-aggregated hospital pricing analytics summary tables and mirror read/write grants."""

from __future__ import annotations

import os
import re
import time
from collections import defaultdict

from sqlalchemy import text

from alembic import op

revision = "20261217130000_hospital_pricing_analytics_summary"
down_revision = "20261217120000_provider_quality_v31_calibration_and_partial_idx"
branch_labels = None
depends_on = None

REPORT_SUMMARY_TABLE = "hospital_pricing_report_summary"
PROCEDURE_SUMMARY_TABLE = "hospital_pricing_procedure_summary"
_SUMMARY_TABLES = (REPORT_SUMMARY_TABLE, PROCEDURE_SUMMARY_TABLE)
_REFERENCE_TABLE = "hospital_price_current"
_ALLOWED_TABLE_PRIVILEGES = frozenset({"SELECT", "INSERT", "UPDATE", "DELETE"})
_SAFE_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,62}$")
_LOCK_TIMEOUT = "250ms"
_LOCK_RETRIES = 5
_LOCK_RETRY_DELAY_SECONDS = 0.25


def _schema_name() -> str:
    runtime_schema = os.environ.get("HLTHPRT_DB_SCHEMA")
    legacy_schema = os.environ.get("DB_SCHEMA")
    if runtime_schema and legacy_schema and runtime_schema != legacy_schema:
        raise RuntimeError("DB_SCHEMA and HLTHPRT_DB_SCHEMA must match")
    resolved = runtime_schema or legacy_schema or "mrf"
    if not _SAFE_IDENTIFIER_RE.fullmatch(resolved):
        raise ValueError(f"Unsafe schema identifier: {resolved!r}")
    return resolved


def _quote(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'


def _qualified(schema_name: str, table_name: str) -> str:
    return f"{_quote(schema_name)}.{_quote(table_name)}"


def _has_installed_table(qualified_table: str) -> bool:
    bind = op.get_bind()
    return bool(
        bind.execute(
            text("SELECT to_regclass(:name) IS NOT NULL"),
            {"name": qualified_table},
        ).scalar_one()
    )


def _is_lock_timeout_error(error: Exception) -> bool:
    for candidate in (error, getattr(error, "orig", None), getattr(error, "__cause__", None)):
        if candidate is None:
            continue
        pgcode = getattr(candidate, "pgcode", None) or getattr(candidate, "sqlstate", None)
        if pgcode == "55P03":
            return True
    return "lock timeout" in str(error).lower()


def _execute_short_lock_ddl(connection, statement: str) -> None:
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


def _reference_table_grants(connection, schema_name: str) -> list[tuple[str, str, bool]]:
    if not connection.scalar(
        text("SELECT to_regclass(:relation) IS NOT NULL"),
        {"relation": _qualified(schema_name, _REFERENCE_TABLE)},
    ):
        return []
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
    schema_name: str,
    reference_grants: list[tuple[str, str, bool]],
) -> list[str]:
    privileges_by_key: dict[tuple[str, bool], list[str]] = defaultdict(list)
    for grantee, privilege_type, is_grantable in reference_grants:
        privileges_by_key[(grantee, is_grantable)].append(privilege_type)
    table_list_sql = ", ".join(_qualified(schema_name, tbl) for tbl in _SUMMARY_TABLES)
    statements: list[str] = []
    for (grantee, is_grantable), privilege_list in sorted(privileges_by_key.items()):
        privs_sql = ", ".join(sorted(set(privilege_list)))
        grant_option = " WITH GRANT OPTION" if is_grantable else ""
        statements.append(f"GRANT {privs_sql} ON TABLE {table_list_sql} TO {_quote(grantee)}{grant_option};")
    return statements


def _offline_grant_sync_sql(schema_name: str) -> str:
    schema_literal = schema_name.replace("'", "''")
    target_list = ", ".join(f"'{table_name}'" for table_name in _SUMMARY_TABLES)
    allowed_privs = ", ".join(f"'{priv}'" for priv in sorted(_ALLOWED_TABLE_PRIVILEGES))
    return (
        "DO $$\n"
        "DECLARE\n"
        "  previous_lock_timeout text := current_setting('lock_timeout');\n"
        "  grant_entry record;\n"
        "  table_name text;\n"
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
        "  END LOOP;\n"
        "  PERFORM set_config('lock_timeout', previous_lock_timeout, true);\n"
        "END $$;"
    )


def _create_summary_tables(schema_name: str, *, is_offline: bool) -> None:
    report_table = _qualified(schema_name, REPORT_SUMMARY_TABLE)
    if is_offline or not _has_installed_table(report_table):
        op.execute(
            f"""CREATE TABLE {report_table} (
                report_key text PRIMARY KEY CHECK (btrim(report_key) <> ''),
                schema_version integer NOT NULL CHECK (schema_version > 0),
                source_epoch text NOT NULL CHECK (btrim(source_epoch) <> ''),
                payload_json jsonb NOT NULL CHECK (jsonb_typeof(payload_json) = 'object'),
                computed_at timestamptz NOT NULL DEFAULT now(),
                updated_at timestamptz NOT NULL DEFAULT now()
            )"""
        )

    procedure_table = _qualified(schema_name, PROCEDURE_SUMMARY_TABLE)
    if is_offline or not _has_installed_table(procedure_table):
        op.execute(
            f"""CREATE TABLE {procedure_table} (
                code_type text NOT NULL CHECK (code_type IN ('CPT', 'HCPCS')),
                code text NOT NULL CHECK (btrim(code) <> ''),
                scope_type text NOT NULL CHECK (scope_type IN ('national', 'state')),
                scope_code text NOT NULL CHECK (btrim(scope_code) <> ''),
                hospitals_priced integer NOT NULL CHECK (hospitals_priced >= 0),
                gross_median numeric(14,2),
                gross_p10 numeric(14,2),
                gross_p90 numeric(14,2),
                cash_median numeric(14,2),
                cash_p10 numeric(14,2),
                cash_p90 numeric(14,2),
                min_negotiated_median numeric(14,2),
                max_negotiated_median numeric(14,2),
                cash_beats_max_share numeric(6,4),
                gross_to_cash_ratio numeric(8,2),
                source_epoch text NOT NULL CHECK (btrim(source_epoch) <> ''),
                computed_at timestamptz NOT NULL DEFAULT now(),
                updated_at timestamptz NOT NULL DEFAULT now(),
                PRIMARY KEY (code_type, code, scope_type, scope_code)
            )"""
        )


def upgrade() -> None:
    """Create standalone hospital pricing summary tables and mirror serving/writer grants."""
    schema_name = _schema_name()
    is_offline = bool(getattr(op.get_context(), "as_sql", False) or not hasattr(op, "get_bind"))
    _create_summary_tables(schema_name, is_offline=is_offline)
    if is_offline:
        op.execute(_offline_grant_sync_sql(schema_name))
        return
    connection = op.get_bind()
    reference_grants = _reference_table_grants(connection, schema_name)
    for statement in _build_grant_statements(schema_name, reference_grants):
        _execute_short_lock_ddl(connection, statement)


def downgrade() -> None:
    """Drop the hospital pricing analytics summary tables under a short lock timeout."""
    schema_name = _schema_name()
    op.execute("SET LOCAL lock_timeout = '500ms'")
    op.execute(f"DROP TABLE IF EXISTS {_qualified(schema_name, PROCEDURE_SUMMARY_TABLE)} RESTRICT")
    op.execute(f"DROP TABLE IF EXISTS {_qualified(schema_name, REPORT_SUMMARY_TABLE)} RESTRICT")

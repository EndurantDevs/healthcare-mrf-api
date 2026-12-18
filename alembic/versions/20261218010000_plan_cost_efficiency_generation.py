# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Add commercial PTG plan cost-efficiency generation registry and serving pointer tables."""

from __future__ import annotations

import os
import re
import time
from collections import defaultdict

from sqlalchemy import text

from alembic import op

revision = "20261218010000_plan_cost_efficiency_generation"
down_revision = "20261217150000_cms_care_compare_ratings_and_outcomes"
branch_labels = None
depends_on = None

GENERATION_TABLE = "plan_cost_efficiency_generation"
POINTER_TABLE = "plan_cost_efficiency_pointer"
_ALL_TABLES = (GENERATION_TABLE, POINTER_TABLE)
_REFERENCE_TABLES = ("pricing_provider_quality_score", "plan_release_serving_revision")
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
    reference_table = next(
        (
            candidate
            for candidate in _REFERENCE_TABLES
            if connection.scalar(
                text("SELECT to_regclass(:relation) IS NOT NULL"),
                {"relation": _qualified(schema_name, candidate)},
            )
        ),
        None,
    )
    if reference_table is None:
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
        {"schema_name": schema_name, "reference_table": reference_table},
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
    table_list_sql = ", ".join(_qualified(schema_name, tbl) for tbl in _ALL_TABLES)
    statements: list[str] = []
    for (grantee, is_grantable), privilege_list in sorted(privileges_by_key.items()):
        privs_sql = ", ".join(sorted(set(privilege_list)))
        grant_option = " WITH GRANT OPTION" if is_grantable else ""
        statements.append(f"GRANT {privs_sql} ON TABLE {table_list_sql} TO {_quote(grantee)}{grant_option};")
    return statements


def _offline_grant_sync_sql(schema_name: str) -> str:
    schema_literal = schema_name.replace("'", "''")
    target_list = ", ".join(f"'{table_name}'" for table_name in _ALL_TABLES)
    allowed_privs = ", ".join(f"'{priv}'" for priv in sorted(_ALLOWED_TABLE_PRIVILEGES))
    return (
        "DO $$\n"
        "DECLARE\n"
        "  previous_lock_timeout text := current_setting('lock_timeout');\n"
        "  ref_table text;\n"
        "  grant_entry record;\n"
        "  table_name text;\n"
        "BEGIN\n"
        f"  IF to_regclass('{_qualified(schema_name, 'pricing_provider_quality_score')}') IS NOT NULL THEN\n"
        "    ref_table := 'pricing_provider_quality_score';\n"
        f"  ELSIF to_regclass('{_qualified(schema_name, 'plan_release_serving_revision')}') IS NOT NULL THEN\n"
        "    ref_table := 'plan_release_serving_revision';\n"
        "  ELSE\n"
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
        f"     WHERE ns.nspname = '{schema_literal}' AND rel.relname = ref_table\n"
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


_TABLE_SPEC_DDL: tuple[tuple[str, str, tuple[tuple[str, str], ...]], ...] = (
    (
        GENERATION_TABLE,
        """CREATE TABLE {table} (
            generation_id varchar(64) PRIMARY KEY CHECK (btrim(generation_id) <> ''),
            generation_schema varchar(63) NOT NULL UNIQUE
                CHECK (generation_schema ~ '^plan_cost_gen_[0-9a-f]{16,32}$'),
            binding_set_digest varchar(64) NOT NULL CHECK (binding_set_digest ~ '^[0-9a-f]{64}$'),
            model_version varchar(32) NOT NULL CHECK (btrim(model_version) <> ''),
            anchor_catalog_version varchar(32) NOT NULL CHECK (btrim(anchor_catalog_version) <> ''),
            anchor_year integer NOT NULL CHECK (anchor_year >= 2013),
            rates_as_of date NOT NULL,
            valid_until date,
            status varchar(16) NOT NULL CHECK (status IN ('building', 'ready', 'retired')),
            benchmark_code_count integer NOT NULL DEFAULT 0 CHECK (benchmark_code_count >= 0),
            eligible_benchmark_count integer NOT NULL DEFAULT 0 CHECK (eligible_benchmark_count >= 0),
            provider_count integer NOT NULL DEFAULT 0 CHECK (provider_count >= 0),
            build_seconds double precision CHECK (build_seconds IS NULL OR build_seconds >= 0.0),
            created_at timestamptz NOT NULL DEFAULT now(),
            published_at timestamptz
        )""",
        (
            (
                f"{GENERATION_TABLE}_idx_binding_ready",
                "(binding_set_digest, model_version, anchor_catalog_version, status)",
            ),
            (f"{GENERATION_TABLE}_idx_status_published", "(status, published_at DESC)"),
        ),
    ),
    (
        POINTER_TABLE,
        """CREATE TABLE {table} (
            serving_revision_id varchar(64) PRIMARY KEY CHECK (btrim(serving_revision_id) <> ''),
            plan_release_id varchar(64) NOT NULL CHECK (btrim(plan_release_id) <> ''),
            binding_set_digest varchar(64) NOT NULL CHECK (binding_set_digest ~ '^[0-9a-f]{64}$'),
            generation_id varchar(64) NOT NULL CHECK (btrim(generation_id) <> ''),
            generation_schema varchar(63) NOT NULL
                CHECK (generation_schema ~ '^plan_cost_gen_[0-9a-f]{16,32}$'),
            previous_generation_id varchar(64),
            updated_at timestamptz NOT NULL DEFAULT now()
        )""",
        (
            (f"{POINTER_TABLE}_idx_plan_release", "(plan_release_id)"),
            (f"{POINTER_TABLE}_idx_generation_id", "(generation_id)"),
        ),
    ),
)


def _create_tables_and_indexes(schema_name: str, *, is_offline: bool) -> None:
    """Create commercial plan cost-efficiency generation registry and pointer tables when absent."""
    for table_name, create_ddl, index_specs in _TABLE_SPEC_DDL:
        qualified_table = _qualified(schema_name, table_name)
        if not is_offline and _has_installed_table(qualified_table):
            continue
        op.execute(create_ddl.replace("{table}", qualified_table))
        for index_name, columns_sql in index_specs:
            op.execute(f"CREATE INDEX IF NOT EXISTS {index_name} ON {qualified_table} {columns_sql}")


def upgrade() -> None:
    """Create plan cost-efficiency generation/pointer tables and mirror grants."""
    schema_name = _schema_name()
    is_offline = bool(getattr(op.get_context(), "as_sql", False) or not hasattr(op, "get_bind"))
    _create_tables_and_indexes(schema_name, is_offline=is_offline)
    if is_offline:
        op.execute(_offline_grant_sync_sql(schema_name))
        return
    connection = op.get_bind()
    reference_grants = _reference_table_grants(connection, schema_name)
    for statement in _build_grant_statements(schema_name, reference_grants):
        _execute_short_lock_ddl(connection, statement)


def downgrade() -> None:
    """Drop plan cost-efficiency pointer and generation tables under a short lock timeout."""
    schema_name = _schema_name()
    op.execute("SET LOCAL lock_timeout = '500ms'")
    for table_name in reversed(_ALL_TABLES):
        op.execute(f"DROP TABLE IF EXISTS {_qualified(schema_name, table_name)} RESTRICT")

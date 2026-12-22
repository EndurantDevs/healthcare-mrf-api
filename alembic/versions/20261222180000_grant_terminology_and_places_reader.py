# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Grant SELECT on terminology_synonym and pricing_places_zcta to reader roles.

Revision ID: 20261222180000_grant_terminology_and_places_reader
Revises: 20261220030000_grant_address_alias_artifact_state_reader
"""

from __future__ import annotations

import os
import re
import time

from sqlalchemy import text

from alembic import op

revision = "20261222180000_grant_terminology_and_places_reader"
down_revision = "20261220030000_grant_address_alias_artifact_state_reader"
branch_labels = None
depends_on = None

_SAFE_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,62}$")
_TARGET_TABLES = (
    "terminology_synonym",
    "terminology_synonym_old",
    "pricing_places_zcta",
)
_REFERENCE_TABLES = (
    "nucc_taxonomy",
    "entity_address_unified",
    "npi",
)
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
    return '"' + identifier.replace('"', '""') + '"'


def _qualified(schema_name: str, relation_name: str) -> str:
    return f"{_quote(schema_name)}.{_quote(relation_name)}"


def _is_lock_timeout_error(error: Exception) -> bool:
    for candidate in (error, getattr(error, "orig", None), getattr(error, "__cause__", None)):
        if candidate is None:
            continue
        pgcode = getattr(candidate, "pgcode", None) or getattr(candidate, "sqlstate", None)
        if pgcode == "55P03":
            return True
    return "lock timeout" in str(error).lower()


def _execute_short_lock_ddl(connection, statement: str) -> None:
    """Execute one GRANT under a bounded lock_timeout, restoring the caller timeout."""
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


def _discover_reader_grantees(connection, schema_name: str) -> set[str]:
    """Discover non-owner, non-PUBLIC reader roles from reference tables and configured env."""
    grantees: set[str] = set()
    for reference_table in _REFERENCE_TABLES:
        ref_ref = _qualified(schema_name, reference_table)
        if not connection.scalar(text("SELECT to_regclass(:relation) IS NOT NULL"), {"relation": ref_ref}):
            continue
        grant_entries = connection.execute(
            text(
                "SELECT DISTINCT role.rolname::text AS grantee "
                "FROM pg_catalog.pg_class AS rel "
                "JOIN pg_catalog.pg_namespace AS ns ON ns.oid = rel.relnamespace "
                "CROSS JOIN LATERAL ("
                "  SELECT acl.grantee, acl.privilege_type "
                "    FROM pg_catalog.aclexplode(COALESCE(rel.relacl, pg_catalog.acldefault('r', rel.relowner))) AS acl "
                "  UNION ALL "
                "  SELECT col_acl.grantee, col_acl.privilege_type "
                "    FROM pg_catalog.pg_attribute AS att "
                "    CROSS JOIN LATERAL pg_catalog.aclexplode(att.attacl) AS col_acl "
                "   WHERE att.attrelid = rel.oid AND att.attnum > 0 AND NOT att.attisdropped"
                ") AS grants "
                "JOIN pg_catalog.pg_roles AS role ON role.oid = grants.grantee "
                "WHERE ns.nspname = :schema_name "
                "  AND rel.relname = :reference_table "
                "  AND grants.privilege_type = 'SELECT' "
                "  AND grants.grantee <> rel.relowner "
                "  AND grants.grantee <> 0 "
                "ORDER BY role.rolname::text"
            ),
            {"schema_name": schema_name, "reference_table": reference_table},
        ).all()
        grantees.update(str(grant_entry[0]) for grant_entry in grant_entries if grant_entry and grant_entry[0])

    configured_reader = os.getenv("HLTHPRT_DB_READER_USER", "").strip()
    if configured_reader and configured_reader.upper() != "PUBLIC" and "\x00" not in configured_reader:
        exists_non_super = connection.scalar(
            text(
                "SELECT EXISTS ("
                "  SELECT 1 FROM pg_catalog.pg_roles "
                "  WHERE rolname = :role_name AND NOT rolsuper AND rolname <> current_user"
                ")"
            ),
            {"role_name": configured_reader},
        )
        if exists_non_super:
            grantees.add(configured_reader)
    return grantees


def upgrade() -> None:
    """Grant SELECT on terminology_synonym and pricing_places_zcta to snapshot readers."""
    connection = op.get_bind()
    schema_name = _schema()
    grantees = sorted(_discover_reader_grantees(connection, schema_name))
    if not grantees:
        return
    for target_table in _TARGET_TABLES:
        target_ref = _qualified(schema_name, target_table)
        if not connection.scalar(text("SELECT to_regclass(:relation) IS NOT NULL"), {"relation": target_ref}):
            continue
        for grantee in grantees:
            _execute_short_lock_ddl(
                connection,
                f"GRANT SELECT ON TABLE {target_ref} TO {_quote(grantee)}",
            )


def downgrade() -> None:
    """No-op downgrade: preserve reader SELECT access."""

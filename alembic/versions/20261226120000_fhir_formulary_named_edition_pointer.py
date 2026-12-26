# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Create formulary_editions pointer and build-lifecycle tables.

Revision ID: 20261226120000_fhir_formulary_named_edition_pointer
Revises: 20261224010000_custom_import_edition_copy
"""

from __future__ import annotations

import os
import re
import time

from sqlalchemy import text

from alembic import op

revision = "20261226120000_fhir_formulary_named_edition_pointer"
down_revision = "20261224010000_custom_import_edition_copy"
branch_labels = None
depends_on = None

_SAFE_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,62}$")
_POINTER_SCHEMA = "formulary_editions"
_CURRENT_EDITION_TABLE = "current_edition"
_EDITION_BUILD_TABLE = "edition_build"
_REFERENCE_TABLES = (
    "fhir_formulary_current",
    "issuer",
)
_LOCK_TIMEOUT = "250ms"
_LOCK_RETRIES = 5
_LOCK_RETRY_DELAY_SECONDS = 0.25


def _schema() -> str:
    """Resolve and validate the target PostgreSQL catalog schema name."""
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
    """Execute one DDL statement under a bounded lock_timeout, restoring caller settings."""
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


def _discover_reader_grantees(connection, catalog_schema: str) -> set[str]:
    """Discover non-owner, non-PUBLIC reader roles from reference tables and configured env."""
    grantees: set[str] = set()
    for reference_table in _REFERENCE_TABLES:
        ref_relation = _qualified(catalog_schema, reference_table)
        if not connection.scalar(text("SELECT to_regclass(:relation) IS NOT NULL"), {"relation": ref_relation}):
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
            {"schema_name": catalog_schema, "reference_table": reference_table},
        ).all()
        grantees.update(str(grant_entry[0]) for grant_entry in grant_entries if grant_entry and grant_entry[0])

    configured_reader = os.getenv("HLTHPRT_DB_READER_USER", "").strip()
    if configured_reader and configured_reader.upper() != "PUBLIC" and "\x00" not in configured_reader:
        has_non_super = connection.scalar(
            text(
                "SELECT EXISTS ("
                "  SELECT 1 FROM pg_catalog.pg_roles "
                "  WHERE rolname = :role_name AND NOT rolsuper AND rolname <> current_user"
                ")"
            ),
            {"role_name": configured_reader},
        )
        if has_non_super:
            grantees.add(configured_reader)
    return grantees


def _create_current_edition_table(connection) -> None:
    current_ref = _qualified(_POINTER_SCHEMA, _CURRENT_EDITION_TABLE)
    _execute_short_lock_ddl(
        connection,
        f"""
        CREATE TABLE IF NOT EXISTS {current_ref} (
            catalog_schema text NOT NULL,
            source_id text NOT NULL,
            dataset_id text NOT NULL,
            schema_name text NOT NULL,
            generation bigint NOT NULL,
            published_at timestamptz NOT NULL,
            previous_dataset_id text,
            previous_schema_name text,
            previous_generation bigint,
            previous_published_at timestamptz,
            PRIMARY KEY (catalog_schema, source_id),
            CONSTRAINT formulary_current_edition_dataset_key
                UNIQUE (catalog_schema, dataset_id),
            CONSTRAINT formulary_current_edition_catalog_schema_check
                CHECK (catalog_schema ~ '^[A-Za-z_][A-Za-z0-9_]{{0,62}}$'),
            CONSTRAINT formulary_current_edition_source_id_check
                CHECK (btrim(source_id) <> '' AND char_length(source_id) <= 64),
            CONSTRAINT formulary_current_edition_dataset_id_check
                CHECK (btrim(dataset_id) <> '' AND char_length(dataset_id) <= 64),
            CONSTRAINT formulary_current_edition_generation_check
                CHECK (generation > 0),
            CONSTRAINT formulary_current_edition_schema_name_check
                CHECK (schema_name ~ '^formulary_edition_[0-9a-f]{{32}}$'),
            CONSTRAINT formulary_current_edition_previous_pair_check
                CHECK ((previous_dataset_id IS NULL) = (previous_schema_name IS NULL)),
            CONSTRAINT formulary_current_edition_previous_meta_check
                CHECK (
                    (previous_dataset_id IS NULL) = (previous_generation IS NULL)
                    AND (previous_dataset_id IS NULL) = (previous_published_at IS NULL)
                ),
            CONSTRAINT formulary_current_edition_previous_schema_check
                CHECK (
                    previous_schema_name IS NULL
                    OR previous_schema_name ~ '^formulary_edition_[0-9a-f]{{32}}$'
                ),
            CONSTRAINT formulary_current_edition_previous_generation_check
                CHECK (previous_generation IS NULL OR previous_generation > 0)
        )
        """,
    )


def _create_edition_build_table(connection) -> None:
    build_ref = _qualified(_POINTER_SCHEMA, _EDITION_BUILD_TABLE)
    _execute_short_lock_ddl(
        connection,
        f"""
        CREATE TABLE IF NOT EXISTS {build_ref} (
            schema_name text NOT NULL,
            catalog_schema text NOT NULL,
            source_id text NOT NULL,
            dataset_id text NOT NULL,
            run_id text NOT NULL,
            status text NOT NULL,
            created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
            updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
            published_at timestamptz,
            retired_at timestamptz,
            PRIMARY KEY (schema_name),
            CONSTRAINT formulary_edition_build_schema_name_check
                CHECK (schema_name ~ '^formulary_edition_[0-9a-f]{{32}}$'),
            CONSTRAINT formulary_edition_build_catalog_schema_check
                CHECK (catalog_schema ~ '^[A-Za-z_][A-Za-z0-9_]{{0,62}}$'),
            CONSTRAINT formulary_edition_build_source_id_check
                CHECK (btrim(source_id) <> '' AND char_length(source_id) <= 64),
            CONSTRAINT formulary_edition_build_dataset_id_check
                CHECK (btrim(dataset_id) <> '' AND char_length(dataset_id) <= 64),
            CONSTRAINT formulary_edition_build_run_id_check
                CHECK (btrim(run_id) <> '' AND char_length(run_id) <= 64),
            CONSTRAINT formulary_edition_build_status_check
                CHECK (status IN ('building', 'verified', 'published', 'retired', 'failed'))
        )
        """,
    )
    _execute_short_lock_ddl(
        connection,
        f"CREATE INDEX IF NOT EXISTS formulary_edition_build_source_status_idx "
        f"ON {build_ref} (catalog_schema, source_id, status)",
    )


def _create_pointer_tables(connection) -> None:
    _execute_short_lock_ddl(connection, f"CREATE SCHEMA IF NOT EXISTS {_quote(_POINTER_SCHEMA)}")
    _create_current_edition_table(connection)
    _create_edition_build_table(connection)


def upgrade() -> None:
    """Create formulary_editions pointer/build tables and grant reader SELECT."""
    connection = op.get_bind()
    catalog_schema = _schema()
    _create_pointer_tables(connection)

    pointer_schema = _quote(_POINTER_SCHEMA)
    current_ref = _qualified(_POINTER_SCHEMA, _CURRENT_EDITION_TABLE)
    build_ref = _qualified(_POINTER_SCHEMA, _EDITION_BUILD_TABLE)
    _execute_short_lock_ddl(connection, f"REVOKE ALL ON SCHEMA {pointer_schema} FROM PUBLIC")
    _execute_short_lock_ddl(connection, f"REVOKE ALL ON TABLE {current_ref} FROM PUBLIC")
    _execute_short_lock_ddl(connection, f"REVOKE ALL ON TABLE {build_ref} FROM PUBLIC")

    for grantee in sorted(_discover_reader_grantees(connection, catalog_schema)):
        quoted_grantee = _quote(grantee)
        _execute_short_lock_ddl(connection, f"GRANT USAGE ON SCHEMA {pointer_schema} TO {quoted_grantee}")
        _execute_short_lock_ddl(connection, f"GRANT SELECT ON TABLE {current_ref} TO {quoted_grantee}")


def downgrade() -> None:
    """Drop formulary_editions objects when no active edition pointers remain."""
    connection = op.get_bind()
    pointer_schema = _quote(_POINTER_SCHEMA)
    current_ref = _qualified(_POINTER_SCHEMA, _CURRENT_EDITION_TABLE)
    build_ref = _qualified(_POINTER_SCHEMA, _EDITION_BUILD_TABLE)

    if connection.scalar(text("SELECT to_regclass(:relation) IS NOT NULL"), {"relation": current_ref}):
        _execute_short_lock_ddl(connection, f"LOCK TABLE {current_ref} IN ACCESS EXCLUSIVE MODE")
        if connection.scalar(text(f"SELECT EXISTS (SELECT 1 FROM {current_ref} LIMIT 1)")):
            raise RuntimeError("formulary_editions_downgrade_blocked_active_current_edition")

    _execute_short_lock_ddl(connection, f"DROP TABLE IF EXISTS {build_ref} RESTRICT")
    _execute_short_lock_ddl(connection, f"DROP TABLE IF EXISTS {current_ref} RESTRICT")
    _execute_short_lock_ddl(connection, f"DROP SCHEMA IF EXISTS {pointer_schema} RESTRICT")

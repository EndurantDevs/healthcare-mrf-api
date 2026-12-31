# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Add V14 captive corroboration buildings table, source exclusivity metric, and first-party flag.

Revision ID: 20261231020000_address_corroboration_v14_captive
Revises: 20261231010000_custom_client_networks
"""

from __future__ import annotations

import os
import re
import time

from sqlalchemy import text

from alembic import op

revision = "20261231020000_address_corroboration_v14_captive"
down_revision = "20261231010000_custom_client_networks"
branch_labels = None
depends_on = None

_SAFE_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,62}$")
_CAPTIVE_TABLE = "address_corroboration_captive_buildings"
_SOURCE_STATS_TABLE = "address_corroboration_source_stats"
_SOURCE_TABLE = "provider_directory_source"
_GRANT_REFERENCE_TABLES = (
    "address_corroboration_source_stats",
    "entity_address_result_generation",
    "provider_directory_address_overlay",
)
_FIRST_PARTY_COVERAGE_MODES = (
    "health_system_wp_directory",
    "health_system_provider_sitemap",
    "first_party_dental_group_directory",
    "wisconsin_individual_dental_associates_directory",
)
_LOCK_TIMEOUT = "250ms"
_LOCK_RETRIES = 25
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


def _execute_autocommit_short_lock(connection, statement: str) -> None:
    """Execute one independently committed DDL statement under a bounded lock_timeout."""
    previous_timeout = connection.execute(text("SELECT current_setting('lock_timeout')")).scalar_one()
    for attempt in range(1, _LOCK_RETRIES + 1):
        try:
            connection.execute(
                text("SELECT set_config('lock_timeout', :timeout_value, false)"),
                {"timeout_value": _LOCK_TIMEOUT},
            )
            connection.exec_driver_sql(statement)
            return
        except Exception as error:
            if not _is_lock_timeout_error(error) or attempt >= _LOCK_RETRIES:
                raise
            time.sleep(_LOCK_RETRY_DELAY_SECONDS)
        finally:
            connection.execute(
                text("SELECT set_config('lock_timeout', :timeout_value, false)"),
                {"timeout_value": str(previous_timeout)},
            )


def _validate_existing_column_type(
    connection, schema_name: str, table_name: str, column_name: str, expected_type: str
) -> None:
    actual_type = connection.execute(
        text(
            "SELECT format_type(att.atttypid, att.atttypmod) "
            "FROM pg_catalog.pg_namespace AS ns "
            "JOIN pg_catalog.pg_class AS rel ON rel.relnamespace = ns.oid "
            "JOIN pg_catalog.pg_attribute AS att ON att.attrelid = rel.oid "
            "WHERE ns.nspname = :schema_name "
            "  AND rel.relname = :table_name "
            "  AND att.attname = :column_name "
            "  AND att.attnum > 0 "
            "  AND NOT att.attisdropped"
        ),
        {"schema_name": schema_name, "table_name": table_name, "column_name": column_name},
    ).scalar()
    if actual_type is not None and actual_type != expected_type:
        raise RuntimeError(
            f"{schema_name}.{table_name}.{column_name} has incompatible type {actual_type!r}; "
            f"expected {expected_type!r}"
        )


def _discover_reader_grantees(connection, schema_name: str) -> set[str]:
    """Discover non-owner, non-PUBLIC roles holding table or column SELECT on reference tables."""
    grantees: set[str] = set()
    for reference_table in _GRANT_REFERENCE_TABLES:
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
    return grantees


def _create_captive_table_sql(schema_name: str) -> str:
    target_ref = _qualified(schema_name, _CAPTIVE_TABLE)
    return (
        f"CREATE TABLE IF NOT EXISTS {target_ref} ("
        "scoring_version smallint NOT NULL, "
        "building_key varchar(128) NOT NULL, "
        "family_key varchar(128) NOT NULL, "
        "state_code varchar(2) NOT NULL DEFAULT '', "
        "n_family_npis integer NOT NULL, "
        "n_solo_npis integer NOT NULL, "
        "avg_other_families real NOT NULL, "
        "n_anchored integer NOT NULL, "
        "enrichment_ratio real NOT NULL, "
        "kappa_bldg real NOT NULL, "
        "updated_at timestamptz NOT NULL DEFAULT now(), "
        "PRIMARY KEY (scoring_version, building_key, family_key)"
        ")"
    )


def _backfill_first_party_sql(schema_name: str) -> str:
    source_ref = _qualified(schema_name, _SOURCE_TABLE)
    modes_sql = ", ".join(f"'{mode}'" for mode in _FIRST_PARTY_COVERAGE_MODES)
    return (
        f"UPDATE {source_ref} "
        "SET is_first_party_operator = true "
        "WHERE is_first_party_operator IS DISTINCT FROM true "
        f"AND metadata_json->>'provider_directory_coverage_mode' IN ({modes_sql})"
    )


def _offline_short_lock_block(body_sql: str) -> str:
    return (
        "DO $$\n"
        "DECLARE\n"
        "    prev_lock_timeout text := current_setting('lock_timeout');\n"
        "BEGIN\n"
        f"    PERFORM set_config('lock_timeout', '{_LOCK_TIMEOUT}', true);\n"
        f"{body_sql}\n"
        "    PERFORM set_config('lock_timeout', prev_lock_timeout, true);\n"
        "EXCEPTION WHEN OTHERS THEN\n"
        "    PERFORM set_config('lock_timeout', prev_lock_timeout, true);\n"
        "    RAISE;\n"
        "END $$"
    )


def _offline_reader_grants_block(schema_name: str) -> str:
    captive_ref = _qualified(schema_name, _CAPTIVE_TABLE)
    ref_list = ", ".join(f"'{table_name}'" for table_name in _GRANT_REFERENCE_TABLES)
    return (
        "DO $$\n"
        "DECLARE\n"
        "    prev_lock_timeout text := current_setting('lock_timeout');\n"
        "    grantee_rec record;\n"
        "BEGIN\n"
        f"    PERFORM set_config('lock_timeout', '{_LOCK_TIMEOUT}', true);\n"
        "    FOR grantee_rec IN\n"
        "        SELECT DISTINCT role.rolname::text AS grantee\n"
        "          FROM pg_catalog.pg_class AS rel\n"
        "          JOIN pg_catalog.pg_namespace AS ns ON ns.oid = rel.relnamespace\n"
        "          CROSS JOIN LATERAL (\n"
        "              SELECT acl.grantee, acl.privilege_type\n"
        "                FROM pg_catalog.aclexplode(COALESCE(rel.relacl, pg_catalog.acldefault('r', rel.relowner))) AS acl\n"
        "              UNION ALL\n"
        "              SELECT col_acl.grantee, col_acl.privilege_type\n"
        "                FROM pg_catalog.pg_attribute AS att\n"
        "                CROSS JOIN LATERAL pg_catalog.aclexplode(att.attacl) AS col_acl\n"
        "               WHERE att.attrelid = rel.oid AND att.attnum > 0 AND NOT att.attisdropped\n"
        "          ) AS grants\n"
        "          JOIN pg_catalog.pg_roles AS role ON role.oid = grants.grantee\n"
        f"         WHERE ns.nspname = '{schema_name}' AND rel.relname IN ({ref_list})\n"
        "           AND grants.privilege_type = 'SELECT' AND grants.grantee <> rel.relowner AND grants.grantee <> 0\n"
        "         ORDER BY role.rolname::text\n"
        "    LOOP\n"
        f"        EXECUTE 'GRANT SELECT ON TABLE {captive_ref} TO ' || quote_ident(grantee_rec.grantee);\n"
        "    END LOOP;\n"
        "    PERFORM set_config('lock_timeout', prev_lock_timeout, true);\n"
        "EXCEPTION WHEN OTHERS THEN\n"
        "    PERFORM set_config('lock_timeout', prev_lock_timeout, true);\n"
        "    RAISE;\n"
        "END $$"
    )


def _offline_validate_add_col_block(
    schema_name: str,
    table_name: str,
    column_name: str,
    expected_type: str,
    alter_sql: str,
) -> str:
    return (
        "DO $$\n"
        "DECLARE\n"
        "    prev_lock_timeout text := current_setting('lock_timeout');\n"
        "    actual_type text;\n"
        "BEGIN\n"
        "    SELECT format_type(att.atttypid, att.atttypmod) INTO actual_type\n"
        "      FROM pg_catalog.pg_namespace AS ns\n"
        "      JOIN pg_catalog.pg_class AS rel ON rel.relnamespace = ns.oid\n"
        "      JOIN pg_catalog.pg_attribute AS att ON att.attrelid = rel.oid\n"
        f"     WHERE ns.nspname = '{schema_name}' AND rel.relname = '{table_name}'\n"
        f"       AND att.attname = '{column_name}' AND att.attnum > 0 AND NOT att.attisdropped;\n"
        f"    IF actual_type IS NOT NULL AND actual_type <> '{expected_type}' THEN\n"
        f"        RAISE EXCEPTION USING MESSAGE = '{schema_name}.{table_name}.{column_name} has incompatible type ' || actual_type || '; expected {expected_type}';\n"
        "    END IF;\n"
        f"    PERFORM set_config('lock_timeout', '{_LOCK_TIMEOUT}', true);\n"
        f"    {alter_sql};\n"
        "    PERFORM set_config('lock_timeout', prev_lock_timeout, true);\n"
        "EXCEPTION WHEN OTHERS THEN\n"
        "    PERFORM set_config('lock_timeout', prev_lock_timeout, true);\n"
        "    RAISE;\n"
        "END $$"
    )


def _offline_backfill_block(schema_name: str, backfill_sql: str) -> str:
    source_ref = _qualified(schema_name, _SOURCE_TABLE)
    return (
        "DO $$\n"
        "BEGIN\n"
        f"    IF to_regclass('{source_ref}') IS NOT NULL AND EXISTS (\n"
        "        SELECT 1 FROM pg_catalog.pg_namespace AS ns\n"
        "          JOIN pg_catalog.pg_class AS rel ON rel.relnamespace = ns.oid\n"
        "          JOIN pg_catalog.pg_attribute AS att ON att.attrelid = rel.oid\n"
        f"         WHERE ns.nspname = '{schema_name}' AND rel.relname = '{_SOURCE_TABLE}'\n"
        "           AND att.attname = 'metadata_json' AND att.attnum > 0 AND NOT att.attisdropped\n"
        "    ) THEN\n"
        f"        {backfill_sql};\n"
        "    END IF;\n"
        "END $$"
    )


def _run_offline_upgrade(
    schema_name: str,
    create_captive_sql: str,
    add_avg_other_sql: str,
    add_first_party_sql: str,
    backfill_sql: str,
) -> None:
    with op.get_context().autocommit_block():
        op.execute(_offline_short_lock_block(f"    {create_captive_sql};"))
        op.execute(_offline_reader_grants_block(schema_name))
        op.execute(
            _offline_validate_add_col_block(
                schema_name, _SOURCE_STATS_TABLE, "source_avg_other_families", "real", add_avg_other_sql
            )
        )
        op.execute(
            _offline_validate_add_col_block(
                schema_name, _SOURCE_TABLE, "is_first_party_operator", "boolean", add_first_party_sql
            )
        )
    op.execute(_offline_backfill_block(schema_name, backfill_sql))


def upgrade() -> None:
    """Create V14 captive corroboration schema and backfill explicit first-party directory modes."""
    schema_name = _schema()
    create_captive_sql = _create_captive_table_sql(schema_name)
    add_avg_other_sql = (
        f"ALTER TABLE IF EXISTS {_qualified(schema_name, _SOURCE_STATS_TABLE)} "
        "ADD COLUMN IF NOT EXISTS source_avg_other_families real"
    )
    add_first_party_sql = (
        f"ALTER TABLE IF EXISTS {_qualified(schema_name, _SOURCE_TABLE)} "
        "ADD COLUMN IF NOT EXISTS is_first_party_operator boolean NOT NULL DEFAULT false"
    )
    backfill_sql = _backfill_first_party_sql(schema_name)

    if op.get_context().as_sql:
        _run_offline_upgrade(schema_name, create_captive_sql, add_avg_other_sql, add_first_party_sql, backfill_sql)
        return

    connection = op.get_bind()
    with op.get_context().autocommit_block():
        _execute_autocommit_short_lock(connection, create_captive_sql)
        captive_ref = _qualified(schema_name, _CAPTIVE_TABLE)
        for grantee in sorted(_discover_reader_grantees(connection, schema_name)):
            _execute_autocommit_short_lock(
                connection,
                f"GRANT SELECT ON TABLE {captive_ref} TO {_quote(grantee)}",
            )
        _validate_existing_column_type(
            connection, schema_name, _SOURCE_STATS_TABLE, "source_avg_other_families", "real"
        )
        _execute_autocommit_short_lock(connection, add_avg_other_sql)
        _validate_existing_column_type(connection, schema_name, _SOURCE_TABLE, "is_first_party_operator", "boolean")
        _execute_autocommit_short_lock(connection, add_first_party_sql)

    source_ref = _qualified(schema_name, _SOURCE_TABLE)
    has_source_metadata = bool(
        connection.scalar(
            text(
                "SELECT EXISTS ("
                "  SELECT 1 FROM pg_catalog.pg_namespace AS ns "
                "  JOIN pg_catalog.pg_class AS rel ON rel.relnamespace = ns.oid "
                "  JOIN pg_catalog.pg_attribute AS att ON att.attrelid = rel.oid "
                "  WHERE ns.nspname = :schema_name AND rel.relname = :table_name "
                "    AND att.attname = 'metadata_json' AND att.attnum > 0 AND NOT att.attisdropped"
                ")"
            ),
            {"schema_name": schema_name, "table_name": _SOURCE_TABLE},
        )
    )
    if has_source_metadata and connection.scalar(
        text("SELECT to_regclass(:relation) IS NOT NULL"), {"relation": source_ref}
    ):
        connection.execute(text(backfill_sql))


def downgrade() -> None:
    """Drop V14 captive corroboration columns and table under bounded lock_timeout."""
    schema_name = _schema()
    statements = (
        f"ALTER TABLE IF EXISTS {_qualified(schema_name, _SOURCE_TABLE)} DROP COLUMN IF EXISTS is_first_party_operator",
        f"ALTER TABLE IF EXISTS {_qualified(schema_name, _SOURCE_STATS_TABLE)} "
        "DROP COLUMN IF EXISTS source_avg_other_families",
        f"DROP TABLE IF EXISTS {_qualified(schema_name, _CAPTIVE_TABLE)}",
    )
    if op.get_context().as_sql:
        with op.get_context().autocommit_block():
            for statement in statements:
                op.execute(_offline_short_lock_block(f"    {statement};"))
        return
    connection = op.get_bind()
    with op.get_context().autocommit_block():
        for statement in statements:
            _execute_autocommit_short_lock(connection, statement)

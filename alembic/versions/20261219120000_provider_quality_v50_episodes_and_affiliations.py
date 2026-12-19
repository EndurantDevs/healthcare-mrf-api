# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Add v5.0 CMS public measure, episode profile, facility affiliation tables and nullable feature/measure columns."""

from __future__ import annotations

import os
import random
import re
import time
from collections import defaultdict
from contextlib import contextmanager

from sqlalchemy import text

from alembic import op

revision = "20261219120000_provider_quality_v50_episodes_and_affiliations"
down_revision = "20261219020000_provider_quality_v41_qpp_org_and_cost_targets"
branch_labels = None
depends_on = None

_SCHEMA_PATTERN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,62}$")
_LOCK_RETRY_ATTEMPTS = 8
_LOCK_BASE_BACKOFF_SECONDS = 0.2
_LOCK_TIMEOUT = "100ms"
_ALLOWED_TABLE_PRIVILEGES = frozenset({"SELECT", "INSERT", "UPDATE", "DELETE"})
_REFERENCE_TABLES = ("pricing_provider_quality_score", "pricing_qpp_provider")

_NEW_TABLES: tuple[str, ...] = (
    "pricing_cms_public_measure",
    "pricing_provider_episode_profile",
    "pricing_provider_facility_affiliation",
)

_PROVIDER_QUALITY_V4_RELATIONS: tuple[str, ...] = (
    "pricing_qpp_provider",
    "pricing_svi_zcta",
    "pricing_provider_quality_measure",
    "pricing_provider_quality_domain",
    "pricing_provider_quality_score",
    "pricing_provider_quality_feature",
    "pricing_provider_quality_procedure_lsh",
    "pricing_provider_quality_peer_target",
)

_PROVIDER_QUALITY_V5_RELATIONS: tuple[str, ...] = (
    "pricing_qpp_provider",
    "pricing_svi_zcta",
    "pricing_cms_public_measure",
    "pricing_provider_quality_measure",
    "pricing_provider_quality_domain",
    "pricing_provider_quality_score",
    "pricing_provider_quality_feature",
    "pricing_provider_quality_procedure_lsh",
    "pricing_provider_quality_peer_target",
    "pricing_provider_episode_profile",
    "pricing_provider_facility_affiliation",
)

_NAMED_GENERATION_FAMILIES: dict[str, tuple[str, ...]] = {
    "nucc": ("nucc_taxonomy",),
    "mrf": (
        "issuer",
        "plan",
        "plan_formulary",
        "plan_benefits_marketplace",
        "plan_transparency",
        "plan_drug_raw",
        "plan_drug_stats",
        "plan_drug_tier_stats",
        "plan_npi_raw",
        "plan_networktier",
        "mrf_address",
        "mrf_address_evidence",
    ),
    "mrf-address": ("mrf_address", "mrf_address_evidence"),
    "plan-attributes": ("plan_attributes", "plan_prices", "plan_rating_areas", "plan_benefits"),
    "places-zcta": ("pricing_places_zcta",),
    "geo": ("geo_zip_lookup",),
    "geo-census": ("geo_zip_census_profile",),
    "lodes": ("lodes_workplace_aggregate",),
    "cms-doctors": ("doctor_clinician_address", "cms_doctor_education", "cms_doctor_group_site"),
    "facility-anchors": ("facility_anchor", "facility_address_contribution"),
    "tiger": ("zip_state", "zcta5"),
    "medicare-enrollment": ("medicare_enrollment_county_stats", "medicare_enrollment_stats"),
    "pharmacy-economics": ("pharmacy_economics_summary",),
    "terminology-synonyms": ("terminology_synonym",),
    "provider-quality": _PROVIDER_QUALITY_V5_RELATIONS,
}

_TABLE_DDL_SPECS: tuple[tuple[str, str, tuple[tuple[str, str], ...]], ...] = (
    (
        "pricing_cms_public_measure",
        """CREATE TABLE IF NOT EXISTS {table} (
            entity_type VARCHAR(16) NOT NULL,
            entity_id VARCHAR(64) NOT NULL,
            measure_cd VARCHAR(128) NOT NULL,
            year INTEGER NOT NULL,
            collection_type VARCHAR(32),
            prf_rate DOUBLE PRECISION,
            patient_count INTEGER,
            invs_msr BOOLEAN,
            aco_id VARCHAR(64),
            count_display VARCHAR(32),
            source VARCHAR(128),
            updated_at TIMESTAMP,
            PRIMARY KEY (entity_type, entity_id, measure_cd, year)
        )""",
        (
            ("pricing_cms_public_measure_year_type_code_idx", "(year, entity_type, measure_cd)"),
            ("pricing_cms_public_measure_year_type_entity_idx", "(year, entity_type, entity_id)"),
        ),
    ),
    (
        "pricing_provider_episode_profile",
        """CREATE TABLE IF NOT EXISTS {table} (
            npi BIGINT NOT NULL,
            year INTEGER NOT NULL,
            episode_key VARCHAR(48) NOT NULL,
            episode_label VARCHAR(128),
            episode_category VARCHAR(32),
            attribution_scope VARCHAR(32) NOT NULL,
            cost_score_0_100 DOUBLE PRECISION,
            cost_level VARCHAR(5),
            cost_risk_ratio DOUBLE PRECISION,
            cost_patient_count INTEGER,
            complication_score_0_100 DOUBLE PRECISION,
            complication_rate DOUBLE PRECISION,
            complication_patient_count INTEGER,
            cms_volume_count_display VARCHAR(32),
            cms_volume_percentile DOUBLE PRECISION,
            partb_service_count DOUBLE PRECISION,
            partb_non_facility_share DOUBLE PRECISION,
            org_pac_id VARCHAR(64),
            org_member_count INTEGER,
            performance_year INTEGER,
            updated_at TIMESTAMP,
            PRIMARY KEY (npi, year, episode_key)
        )""",
        (
            ("pricing_provider_episode_profile_year_ep_scope_idx", "(year, episode_key, attribution_scope)"),
            ("pricing_provider_episode_profile_year_npi_idx", "(year, npi)"),
        ),
    ),
    (
        "pricing_provider_facility_affiliation",
        """CREATE TABLE IF NOT EXISTS {table} (
            npi BIGINT NOT NULL,
            year INTEGER NOT NULL,
            medicare_ccn VARCHAR(16) NOT NULL,
            facility_type VARCHAR(32) NOT NULL,
            affiliation_rank INTEGER NOT NULL,
            facility_name VARCHAR(256),
            city VARCHAR(128),
            state VARCHAR(2),
            overall_star_rating DOUBLE PRECISION,
            measures_better INTEGER,
            measures_same INTEGER,
            measures_worse INTEGER,
            source VARCHAR(128),
            updated_at TIMESTAMP,
            PRIMARY KEY (npi, year, medicare_ccn, facility_type)
        )""",
        (("pricing_provider_facility_affil_year_npi_rank_idx", "(year, npi, affiliation_rank)"),),
    ),
)

_TABLE_COLUMN_SPECS: tuple[tuple[str, tuple[tuple[str, str], ...]], ...] = (
    (
        "pricing_provider_quality_feature",
        (
            ("is_prior_year_carry_forward", "BOOLEAN"),
            ("resolved_org_pac_id", "VARCHAR(64)"),
            ("resolved_aco_id", "VARCHAR(64)"),
            ("resolved_org_member_count", "INTEGER"),
            ("org_link_source", "VARCHAR(32)"),
        ),
    ),
    (
        "pricing_provider_quality_measure",
        (
            ("attribution_scope", "VARCHAR(32)"),
            ("raw_cms_rate", "DOUBLE PRECISION"),
        ),
    ),
)


def _quote(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'


def _qualified(schema: str, table_name: str) -> str:
    return f"{_quote(schema)}.{_quote(table_name)}"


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


@contextmanager
def _scoped_lock_timeout(connection, timeout_value: str):
    prior_timeout = connection.execute(text("SELECT current_setting('lock_timeout')")).scalar_one()
    connection.execute(text(f"SET lock_timeout = '{timeout_value}'"))
    try:
        yield
    finally:
        connection.execute(
            text("SELECT set_config('lock_timeout', :timeout, false)"),
            {"timeout": str(prior_timeout)},
        )


def _execute_ddl_with_retry(connection, ddl_sql: str) -> None:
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


def _reference_table_grants(connection, schema_name: str) -> list[tuple[str, str, bool]]:
    ref_table = next((tbl for tbl in _REFERENCE_TABLES if _has_relation(connection, schema_name, tbl)), None)
    if ref_table is None:
        return []
    grant_rows = connection.execute(
        text(
            "SELECT role.rolname AS grantee, acl.privilege_type, BOOL_OR(acl.is_grantable) AS is_grantable "
            "FROM pg_catalog.pg_class AS rel "
            "JOIN pg_catalog.pg_namespace AS ns ON ns.oid = rel.relnamespace "
            "CROSS JOIN LATERAL pg_catalog.aclexplode("
            "    COALESCE(rel.relacl, pg_catalog.acldefault('r', rel.relowner))"
            ") AS acl "
            "JOIN pg_catalog.pg_roles AS role ON role.oid = acl.grantee "
            "WHERE ns.nspname = :schema_name AND rel.relname = :reference_table "
            "  AND acl.grantee <> rel.relowner AND acl.grantee <> 0 "
            "GROUP BY role.rolname, acl.privilege_type "
            "ORDER BY role.rolname, acl.privilege_type"
        ),
        {"schema_name": schema_name, "reference_table": ref_table},
    ).all()
    return [
        (str(entry[0]), str(entry[1]).upper(), bool(entry[2]))
        for entry in grant_rows
        if str(entry[1]).upper() in _ALLOWED_TABLE_PRIVILEGES
    ]


def _build_grant_statements(schema_name: str, grants: list[tuple[str, str, bool]]) -> list[str]:
    privs_by_key: dict[tuple[str, bool], list[str]] = defaultdict(list)
    for grantee, priv_type, is_grantable in grants:
        privs_by_key[(grantee, is_grantable)].append(priv_type)
    table_list = ", ".join(_qualified(schema_name, tbl) for tbl in _NEW_TABLES)
    statements: list[str] = []
    for (grantee, is_grantable), priv_list in sorted(privs_by_key.items()):
        privs_sql = ", ".join(sorted(set(priv_list)))
        suffix = " WITH GRANT OPTION" if is_grantable else ""
        statements.append(f"GRANT {privs_sql} ON TABLE {table_list} TO {_quote(grantee)}{suffix}")
    return statements


def _alter_clauses(columns: tuple[tuple[str, str], ...], *, add: bool) -> str:
    if add:
        return ", ".join(f'ADD COLUMN IF NOT EXISTS "{col_name}" {col_type}' for col_name, col_type in columns)
    return ", ".join(f'DROP COLUMN IF EXISTS "{col_name}"' for col_name, _ in columns)


def _shape_check_expression(pq_relations: tuple[str, ...]) -> str:
    families_map = {**_NAMED_GENERATION_FAMILIES, "provider-quality": pq_relations}
    importers_sql = ",".join(f"'{importer}'" for importer in families_map)
    families_sql = " OR ".join(
        f"(importer_id='{importer}' AND serving_relation_names=ARRAY["
        + ",".join(f"'{name}'" for name in names)
        + "]::text[])"
        for importer, names in families_map.items()
    )
    return (
        f"importer_id IN ({importers_sql}) "
        "AND local_generation BETWEEN 0 AND 9223372036854775807 AND ("
        "(origin_lineage_id IS NULL AND origin_generation IS NULL AND published_at IS NULL "
        "AND serving_schema IS NULL AND serving_relation_names IS NULL) OR "
        "(origin_lineage_id IS NOT NULL AND origin_generation IS NOT NULL "
        "AND origin_generation BETWEEN 1 AND 9223372036854775807 AND published_at IS NOT NULL "
        "AND serving_schema IS NOT NULL AND serving_schema ~ '^[A-Za-z_][A-Za-z0-9_]{0,62}$' "
        f"AND serving_relation_names IS NOT NULL AND ({families_sql})))"
    )


def _upgrade_generation_shape_sql(schema_name: str) -> str:
    schema_literal = schema_name.replace("'", "''")
    authority_table = _qualified(schema_name, "reference_family_result_generation")
    v5_array = "ARRAY[" + ",".join(f"'{name}'" for name in _PROVIDER_QUALITY_V5_RELATIONS) + "]::text[]"
    check_expr = _shape_check_expression(_PROVIDER_QUALITY_V5_RELATIONS)
    return (
        "DO $pq_v50_shape$\n"
        "DECLARE\n"
        "  deferred_trigger record;\n"
        "BEGIN\n"
        f"  IF to_regclass('{authority_table}') IS NULL THEN\n"
        "    RETURN;\n"
        "  END IF;\n"
        "  IF NOT EXISTS (\n"
        "    SELECT 1 FROM information_schema.columns\n"
        f"    WHERE table_schema = '{schema_literal}'\n"
        "      AND table_name = 'reference_family_result_generation'\n"
        "      AND column_name = 'serving_relation_names'\n"
        "  ) THEN\n"
        "    RETURN;\n"
        "  END IF;\n"
        f"  ALTER TABLE {authority_table} DROP CONSTRAINT IF EXISTS reference_family_result_generation_shape_check;\n"
        f"  UPDATE {authority_table}\n"
        "     SET local_generation = local_generation + 1,\n"
        "         origin_lineage_id = local_lineage_id,\n"
        "         origin_generation = local_generation + 1,\n"
        "         published_at = transaction_timestamp(),\n"
        f"         serving_relation_names = {v5_array}\n"
        "   WHERE importer_id = 'provider-quality'\n"
        "     AND origin_lineage_id IS NOT NULL\n"
        f"     AND serving_relation_names IS DISTINCT FROM {v5_array};\n"
        "  FOR deferred_trigger IN\n"
        "    SELECT conname, condeferred\n"
        "      FROM pg_catalog.pg_constraint\n"
        f"     WHERE conrelid = '{authority_table}'::regclass\n"
        "       AND contype = 't'\n"
        "       AND condeferrable\n"
        "     ORDER BY conname\n"
        "  LOOP\n"
        f"    EXECUTE format('SET CONSTRAINTS %I.%I IMMEDIATE', '{schema_literal}', deferred_trigger.conname);\n"
        "    IF deferred_trigger.condeferred THEN\n"
        f"      EXECUTE format('SET CONSTRAINTS %I.%I DEFERRED', '{schema_literal}', deferred_trigger.conname);\n"
        "    END IF;\n"
        "  END LOOP;\n"
        f"  ALTER TABLE {authority_table}\n"
        f"    ADD CONSTRAINT reference_family_result_generation_shape_check CHECK ({check_expr});\n"
        "END $pq_v50_shape$;"
    )


def _downgrade_generation_shape_sql(schema_name: str) -> str:
    schema_literal = schema_name.replace("'", "''")
    authority_table = _qualified(schema_name, "reference_family_result_generation")
    check_expr = _shape_check_expression(_PROVIDER_QUALITY_V4_RELATIONS)
    return (
        "DO $pq_v50_shape_down$\n"
        "BEGIN\n"
        f"  IF to_regclass('{authority_table}') IS NULL THEN\n"
        "    RETURN;\n"
        "  END IF;\n"
        "  IF NOT EXISTS (\n"
        "    SELECT 1 FROM information_schema.columns\n"
        f"    WHERE table_schema = '{schema_literal}'\n"
        "      AND table_name = 'reference_family_result_generation'\n"
        "      AND column_name = 'serving_relation_names'\n"
        "  ) THEN\n"
        "    RETURN;\n"
        "  END IF;\n"
        f"  IF EXISTS (SELECT 1 FROM {authority_table} WHERE importer_id = 'provider-quality' AND origin_lineage_id IS NOT NULL) THEN\n"
        "    RAISE EXCEPTION 'Provider quality generation evidence prevents downgrade';\n"
        "  END IF;\n"
        f"  ALTER TABLE {authority_table} DROP CONSTRAINT IF EXISTS reference_family_result_generation_shape_check;\n"
        f"  ALTER TABLE {authority_table}\n"
        f"    ADD CONSTRAINT reference_family_result_generation_shape_check CHECK ({check_expr});\n"
        "END $pq_v50_shape_down$;"
    )


def _offline_grant_sync_sql(schema_name: str) -> str:
    schema_literal = schema_name.replace("'", "''")
    target_list = ", ".join(f"'{table_name}'" for table_name in _NEW_TABLES)
    allowed_privs = ", ".join(f"'{priv}'" for priv in sorted(_ALLOWED_TABLE_PRIVILEGES))
    ref_primary = _qualified(schema_name, _REFERENCE_TABLES[0])
    ref_fallback = _qualified(schema_name, _REFERENCE_TABLES[1])
    return (
        "DO $pq_v50_grants$\n"
        "DECLARE\n"
        "  ref_table text;\n"
        "  grant_entry record;\n"
        "  table_name text;\n"
        "BEGIN\n"
        f"  IF to_regclass('{ref_primary}') IS NOT NULL THEN\n"
        f"    ref_table := '{_REFERENCE_TABLES[0]}';\n"
        f"  ELSIF to_regclass('{ref_fallback}') IS NOT NULL THEN\n"
        f"    ref_table := '{_REFERENCE_TABLES[1]}';\n"
        "  ELSE\n"
        "    RETURN;\n"
        "  END IF;\n"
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
        "END $pq_v50_grants$;"
    )


def _upgrade_offline(schema: str) -> None:
    op.execute(f"SET lock_timeout = '{_LOCK_TIMEOUT}'")
    try:
        for table_name, create_sql, index_specs in _TABLE_DDL_SPECS:
            qualified = _qualified(schema, table_name)
            op.execute(create_sql.format(table=qualified))
            for idx_name, idx_cols in index_specs:
                op.execute(f"CREATE INDEX IF NOT EXISTS {_quote(idx_name)} ON {qualified} {idx_cols}")
        op.execute(_offline_grant_sync_sql(schema))
        for table_name, columns in _TABLE_COLUMN_SPECS:
            clauses = _alter_clauses(columns, add=True)
            op.execute(f"ALTER TABLE IF EXISTS {_qualified(schema, table_name)} {clauses}")
        op.execute(_upgrade_generation_shape_sql(schema))
    finally:
        op.execute("RESET lock_timeout")


def _downgrade_offline(schema: str) -> None:
    op.execute(f"SET lock_timeout = '{_LOCK_TIMEOUT}'")
    try:
        op.execute(_downgrade_generation_shape_sql(schema))
        for table_name, columns in _TABLE_COLUMN_SPECS:
            clauses = _alter_clauses(columns, add=False)
            op.execute(f"ALTER TABLE IF EXISTS {_qualified(schema, table_name)} {clauses}")
        for table_name in reversed(_NEW_TABLES):
            op.execute(f"DROP TABLE IF EXISTS {_qualified(schema, table_name)}")
    finally:
        op.execute("RESET lock_timeout")


def upgrade() -> None:
    """Create v5.0 tables, mirror existing reader/export grants, add columns, and update generation shape."""
    schema = _schema_name()
    with op.get_context().autocommit_block():
        if op.get_context().as_sql:
            _upgrade_offline(schema)
            return
        connection = op.get_bind()
        with _scoped_lock_timeout(connection, _LOCK_TIMEOUT):
            for table_name, create_sql, index_specs in _TABLE_DDL_SPECS:
                qualified = _qualified(schema, table_name)
                _execute_ddl_with_retry(connection, create_sql.format(table=qualified))
                for idx_name, idx_cols in index_specs:
                    _execute_ddl_with_retry(
                        connection, f"CREATE INDEX IF NOT EXISTS {_quote(idx_name)} ON {qualified} {idx_cols}"
                    )
            for grant_sql in _build_grant_statements(schema, _reference_table_grants(connection, schema)):
                _execute_ddl_with_retry(connection, grant_sql)
            for table_name, columns in _TABLE_COLUMN_SPECS:
                if not _has_relation(connection, schema, table_name):
                    continue
                clauses = _alter_clauses(columns, add=True)
                _execute_ddl_with_retry(connection, f"ALTER TABLE {_qualified(schema, table_name)} {clauses}")
            _execute_ddl_with_retry(connection, _upgrade_generation_shape_sql(schema))


def downgrade() -> None:
    """Drop v5.0 nullable columns and tables non-blockingly."""
    schema = _schema_name()
    with op.get_context().autocommit_block():
        if op.get_context().as_sql:
            _downgrade_offline(schema)
            return
        connection = op.get_bind()
        with _scoped_lock_timeout(connection, _LOCK_TIMEOUT):
            _execute_ddl_with_retry(connection, _downgrade_generation_shape_sql(schema))
            for table_name, columns in _TABLE_COLUMN_SPECS:
                if not _has_relation(connection, schema, table_name):
                    continue
                clauses = _alter_clauses(columns, add=False)
                _execute_ddl_with_retry(connection, f"ALTER TABLE {_qualified(schema, table_name)} {clauses}")
            for table_name in reversed(_NEW_TABLES):
                _execute_ddl_with_retry(connection, f"DROP TABLE IF EXISTS {_qualified(schema, table_name)}")

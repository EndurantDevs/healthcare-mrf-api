# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Add CMS Care Compare star ratings, clinical outcomes, and NPI/hospital-price crosswalk tables."""

from __future__ import annotations

import os
import re
import time
from collections import defaultdict

from sqlalchemy import text

from alembic import op

revision = "20261217150000_cms_care_compare_ratings_and_outcomes"
down_revision = "20261217120000_replay_address_canon_v9_and_evidence_match_v2"
branch_labels = None
depends_on = None

SOURCE_STATE_TABLE = "cms_care_compare_source_state"
FACILITY_TABLE = "cms_care_compare_facility"
MEASURE_TABLE = "cms_care_compare_measure"
NPI_LINK_TABLE = "cms_care_compare_npi_link"
HOSPITAL_PRICE_LINK_TABLE = "cms_care_compare_hospital_price_link"
_ALL_TABLES = (
    SOURCE_STATE_TABLE,
    FACILITY_TABLE,
    MEASURE_TABLE,
    NPI_LINK_TABLE,
    HOSPITAL_PRICE_LINK_TABLE,
)
_REFERENCE_TABLES = ("facility_anchor", "hospital_price_current")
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
        f"  IF to_regclass('{_qualified(schema_name, 'facility_anchor')}') IS NOT NULL THEN\n"
        "    ref_table := 'facility_anchor';\n"
        f"  ELSIF to_regclass('{_qualified(schema_name, 'hospital_price_current')}') IS NOT NULL THEN\n"
        "    ref_table := 'hospital_price_current';\n"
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
        SOURCE_STATE_TABLE,
        """CREATE TABLE {table} (
            dataset_key varchar(64) PRIMARY KEY CHECK (btrim(dataset_key) <> ''),
            dataset_id varchar(32) NOT NULL CHECK (btrim(dataset_id) <> ''),
            dataset_title varchar(255) NOT NULL CHECK (btrim(dataset_title) <> ''),
            catalog_modified varchar(64),
            download_url text NOT NULL CHECK (btrim(download_url) <> ''),
            http_etag varchar(255),
            http_last_modified varchar(128),
            content_sha256 varchar(64) NOT NULL CHECK (content_sha256 ~ '^[0-9a-f]{64}$'),
            row_count integer NOT NULL DEFAULT 0 CHECK (row_count >= 0),
            import_id varchar(32) NOT NULL CHECK (btrim(import_id) <> ''),
            checked_at timestamptz NOT NULL DEFAULT now(),
            published_at timestamptz NOT NULL DEFAULT now()
        )""",
        ((f"{SOURCE_STATE_TABLE}_idx_dataset_id", "(dataset_id)"),),
    ),
    (
        FACILITY_TABLE,
        """CREATE TABLE {table} (
            facility_type varchar(32) NOT NULL
                CHECK (facility_type IN ('hospital', 'nursing_home', 'home_health', 'dialysis', 'asc')),
            medicare_ccn varchar(32) NOT NULL CHECK (btrim(medicare_ccn) <> ''),
            source_npi bigint,
            facility_name varchar(256) NOT NULL CHECK (btrim(facility_name) <> ''),
            address_line1 varchar(256),
            address_line2 varchar(256),
            city varchar(128),
            state varchar(2),
            zip_code varchar(16),
            county_name varchar(128),
            telephone_number varchar(32),
            latitude double precision,
            longitude double precision,
            facility_subtype varchar(128),
            ownership_type varchar(128),
            emergency_services boolean,
            birthing_friendly boolean,
            chain_name varchar(256),
            certified_beds integer,
            overall_star_rating numeric(3,1)
                CHECK (overall_star_rating IS NULL OR (overall_star_rating >= 1.0 AND overall_star_rating <= 5.0)),
            overall_rating_footnote varchar(64),
            patient_experience_star_rating numeric(3,1)
                CHECK (patient_experience_star_rating IS NULL OR
                       (patient_experience_star_rating >= 1.0 AND patient_experience_star_rating <= 5.0)),
            health_inspection_star_rating numeric(3,1)
                CHECK (health_inspection_star_rating IS NULL OR
                       (health_inspection_star_rating >= 1.0 AND health_inspection_star_rating <= 5.0)),
            staffing_star_rating numeric(3,1)
                CHECK (staffing_star_rating IS NULL OR
                       (staffing_star_rating >= 1.0 AND staffing_star_rating <= 5.0)),
            quality_measure_star_rating numeric(3,1)
                CHECK (quality_measure_star_rating IS NULL OR
                       (quality_measure_star_rating >= 1.0 AND quality_measure_star_rating <= 5.0)),
            long_stay_qm_star_rating numeric(3,1)
                CHECK (long_stay_qm_star_rating IS NULL OR
                       (long_stay_qm_star_rating >= 1.0 AND long_stay_qm_star_rating <= 5.0)),
            short_stay_qm_star_rating numeric(3,1)
                CHECK (short_stay_qm_star_rating IS NULL OR
                       (short_stay_qm_star_rating >= 1.0 AND short_stay_qm_star_rating <= 5.0)),
            measures_total integer NOT NULL DEFAULT 0 CHECK (measures_total >= 0),
            measures_better integer NOT NULL DEFAULT 0 CHECK (measures_better >= 0),
            measures_same integer NOT NULL DEFAULT 0 CHECK (measures_same >= 0),
            measures_worse integer NOT NULL DEFAULT 0 CHECK (measures_worse >= 0),
            survey_completed_count integer,
            survey_response_rate_pct numeric(5,2),
            survey_start_date date,
            survey_end_date date,
            rating_details jsonb NOT NULL DEFAULT '{}'::jsonb
                CHECK (jsonb_typeof(rating_details) = 'object'),
            source_dataset_id varchar(32) NOT NULL,
            source_modified varchar(64),
            import_id varchar(32) NOT NULL,
            updated_at timestamptz NOT NULL DEFAULT now(),
            PRIMARY KEY (facility_type, medicare_ccn)
        )""",
        (
            (f"{FACILITY_TABLE}_idx_medicare_ccn", "(medicare_ccn)"),
            (f"{FACILITY_TABLE}_idx_state_type_stars", "(state, facility_type, overall_star_rating)"),
            (f"{FACILITY_TABLE}_idx_zip_type", "(zip_code, facility_type)"),
            (f"{FACILITY_TABLE}_idx_type_stars", "(facility_type, overall_star_rating)"),
            (f"{FACILITY_TABLE}_idx_source_npi", "(source_npi)"),
        ),
    ),
    (
        MEASURE_TABLE,
        """CREATE TABLE {table} (
            facility_type varchar(32) NOT NULL
                CHECK (facility_type IN ('hospital', 'nursing_home', 'home_health', 'dialysis', 'asc')),
            medicare_ccn varchar(32) NOT NULL CHECK (btrim(medicare_ccn) <> ''),
            measure_domain varchar(32) NOT NULL
                CHECK (measure_domain IN (
                    'complications_deaths', 'unplanned_visits', 'timely_effective',
                    'outpatient_imaging', 'asc_quality', 'patient_experience',
                    'home_health_outcomes', 'dialysis_outcomes'
                )),
            measure_id varchar(64) NOT NULL CHECK (btrim(measure_id) <> ''),
            measure_name varchar(512) NOT NULL CHECK (btrim(measure_name) <> ''),
            condition_group varchar(64),
            source_condition varchar(128),
            compared_to_national varchar(128),
            performance_tier varchar(16) NOT NULL DEFAULT 'unavailable'
                CHECK (performance_tier IN ('better', 'same', 'worse', 'unavailable')),
            score_numeric double precision,
            score_text varchar(128),
            star_rating numeric(3,1)
                CHECK (star_rating IS NULL OR (star_rating >= 1.0 AND star_rating <= 5.0)),
            denominator integer,
            lower_estimate double precision,
            higher_estimate double precision,
            patient_count integer,
            patients_returned integer,
            footnote varchar(128),
            start_date date,
            end_date date,
            reporting_year integer,
            source_dataset_id varchar(32) NOT NULL,
            updated_at timestamptz NOT NULL DEFAULT now(),
            PRIMARY KEY (facility_type, medicare_ccn, measure_domain, measure_id)
        )""",
        (
            (f"{MEASURE_TABLE}_idx_measure_tier", "(measure_id, performance_tier)"),
            (f"{MEASURE_TABLE}_idx_condition_facility", "(condition_group, facility_type, medicare_ccn)"),
            (f"{MEASURE_TABLE}_idx_facility_domain", "(facility_type, medicare_ccn, measure_domain)"),
        ),
    ),
    (
        NPI_LINK_TABLE,
        """CREATE TABLE {table} (
            facility_type varchar(32) NOT NULL
                CHECK (facility_type IN ('hospital', 'nursing_home', 'home_health', 'dialysis', 'asc')),
            medicare_ccn varchar(32) NOT NULL CHECK (btrim(medicare_ccn) <> ''),
            npi bigint NOT NULL CHECK (npi > 0),
            match_method varchar(64) NOT NULL CHECK (btrim(match_method) <> ''),
            match_confidence double precision NOT NULL
                CHECK (match_confidence >= 0.0 AND match_confidence <= 1.0),
            is_primary boolean NOT NULL DEFAULT false,
            evidence jsonb NOT NULL DEFAULT '{}'::jsonb
                CHECK (jsonb_typeof(evidence) = 'object'),
            updated_at timestamptz NOT NULL DEFAULT now(),
            PRIMARY KEY (facility_type, medicare_ccn, npi)
        )""",
        (
            (f"{NPI_LINK_TABLE}_idx_npi_type", "(npi, facility_type)"),
            (f"{NPI_LINK_TABLE}_idx_ccn_primary", "(medicare_ccn, is_primary)"),
        ),
    ),
    (
        HOSPITAL_PRICE_LINK_TABLE,
        """CREATE TABLE {table} (
            hospital_id varchar(64) NOT NULL CHECK (btrim(hospital_id) <> ''),
            medicare_ccn varchar(32) NOT NULL CHECK (btrim(medicare_ccn) <> ''),
            facility_type varchar(32) NOT NULL DEFAULT 'hospital'
                CHECK (facility_type IN ('hospital', 'asc')),
            match_method varchar(64) NOT NULL CHECK (btrim(match_method) <> ''),
            match_confidence double precision NOT NULL
                CHECK (match_confidence >= 0.0 AND match_confidence <= 1.0),
            is_primary boolean NOT NULL DEFAULT true,
            matched_npi bigint,
            evidence jsonb NOT NULL DEFAULT '{}'::jsonb
                CHECK (jsonb_typeof(evidence) = 'object'),
            updated_at timestamptz NOT NULL DEFAULT now(),
            PRIMARY KEY (hospital_id, medicare_ccn)
        )""",
        (
            (f"{HOSPITAL_PRICE_LINK_TABLE}_idx_hospital_primary", "(hospital_id, is_primary)"),
            (f"{HOSPITAL_PRICE_LINK_TABLE}_idx_ccn_hospital", "(medicare_ccn, hospital_id)"),
        ),
    ),
)


def _create_tables_and_indexes(schema_name: str, *, is_offline: bool) -> None:
    """Create all five CMS Care Compare tables and indexes when absent."""
    for table_name, create_ddl, index_specs in _TABLE_SPEC_DDL:
        qualified_table = _qualified(schema_name, table_name)
        if not is_offline and _has_installed_table(qualified_table):
            continue
        op.execute(create_ddl.replace("{table}", qualified_table))
        for index_name, columns_sql in index_specs:
            op.execute(f"CREATE INDEX IF NOT EXISTS {index_name} ON {qualified_table} {columns_sql}")


def upgrade() -> None:
    """Create CMS Care Compare tables/indexes and mirror serving/writer grants."""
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
    """Drop CMS Care Compare tables under a bounded lock timeout."""
    schema_name = _schema_name()
    op.execute("SET LOCAL lock_timeout = '500ms'")
    for table_name in reversed(_ALL_TABLES):
        op.execute(f"DROP TABLE IF EXISTS {_qualified(schema_name, table_name)} RESTRICT")

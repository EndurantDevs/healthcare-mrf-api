# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Idempotent DDL bootstrap, constants, and reader-safe grants for `custom_networks`."""

from __future__ import annotations

import logging
import os
from typing import Any

from sqlalchemy import text

from db.registry_schema import registry_schema
from process.stage_grant_helpers import _configured_reader_roles, quote_role_name

logger = logging.getLogger(__name__)

STANDARD_NETWORK_ID_MAX = 1_500_000_000
CUSTOM_NETWORK_ID_MIN = 1_500_000_001
CUSTOM_NETWORK_ID_MAX = 2_147_483_647
MAX_CUSTOM_NETWORKS_PER_CLIENT = 1000
MAX_CUSTOM_NETWORK_ROWS = 100_000
MAX_CUSTOM_NETWORK_UPLOAD_BYTES = 32 * 1024 * 1024
MAX_CUSTOM_NETWORK_DECOMPRESSED_BYTES = 64 * 1024 * 1024
CUSTOM_NETWORK_ADDRESS_SCORE = 65
MAX_CANONICAL_NETWORK_IDS = 60
VALID_ADDRESS_MODES = frozenset({"db_plus_csv", "csv_only"})
CUSTOM_NETWORK_SCHEMA = "custom_networks"
CUSTOM_NETWORK_SEQUENCE = "custom_network_id_seq"

# Reader-safe serving tables granted SELECT to API reader roles.
READER_SAFE_TABLES: tuple[str, ...] = (
    "custom_network_client_state",
    "custom_network",
    "custom_network_version",
    "custom_network_member",
    "custom_network_location",
)

# Writer-only tables: NEVER granted SELECT to reader roles; PUBLIC explicitly revoked.
WRITER_ONLY_TABLES: tuple[str, ...] = (
    "custom_network_member_private",
    "custom_network_import_job",
)

ALL_CUSTOM_NETWORK_TABLES: tuple[str, ...] = READER_SAFE_TABLES + WRITER_ONLY_TABLES

_SCHEMA_ADVISORY_LOCK_KEY = 44_712_310_100_001

# 100% synthetic example CSV using Luhn-valid synthetic NPIs and placeholder addresses.
CUSTOM_NETWORK_EXAMPLE_CSV = (
    "Entity,Business Name,Address,City,State,Zip,TIN,NPI,Notes\n"
    "Summit Health Group,Summit Primary Care Clinic,100 Main St Suite 200,Austin,TX,78701,12-3456789,1000000004,Primary outpatient clinic\n"
    "Summit Health Group,Summit Primary Care Clinic,250 Oak Avenue,Austin,Texas,78702-1234,12-3456789,1000000004,Second practice site for same NPI\n"
    "Valley Medical Associates,Valley Diagnostics Center,400 Pine Road,Columbus,OH,43215,98-7654321,1000000012,Diagnostic center\n"
    "Northside Care Network,Northside Clinic,,,,,55-1122334,1000000020,NPI-only row uses database locations in db_plus_csv mode\n"
    "Harbor Health Partners,Harbor Billing Office,PO Box 420,Portland,ME,04101,44-5566778,1000000038,PO Box skipped as physical office while NPI remains in network\n"
)

_TABLE_DDL: tuple[tuple[str, str], ...] = (
    (
        "custom_network_client_state",
        f"""
        CREATE TABLE IF NOT EXISTS {CUSTOM_NETWORK_SCHEMA}.custom_network_client_state (
            owner_client_id text PRIMARY KEY,
            revision bigint NOT NULL DEFAULT 1,
            active_count integer NOT NULL DEFAULT 0,
            updated_at timestamptz NOT NULL DEFAULT now(),
            CONSTRAINT custom_network_client_state_owner_ck CHECK (length(owner_client_id) BETWEEN 1 AND 64),
            CONSTRAINT custom_network_client_state_revision_ck CHECK (revision >= 1),
            CONSTRAINT custom_network_client_state_active_count_ck CHECK (active_count >= 0)
        )
        """,
    ),
    (
        "custom_network",
        f"""
        CREATE TABLE IF NOT EXISTS {CUSTOM_NETWORK_SCHEMA}.custom_network (
            network_id integer PRIMARY KEY DEFAULT nextval('{CUSTOM_NETWORK_SCHEMA}.{CUSTOM_NETWORK_SEQUENCE}'),
            owner_client_id text NOT NULL,
            display_name text NOT NULL,
            aliases jsonb NOT NULL DEFAULT '[]'::jsonb,
            address_mode text NOT NULL DEFAULT 'db_plus_csv',
            active_version integer NULL,
            previous_version integer NULL,
            previous_address_mode text NULL,
            next_version_seq integer NOT NULL DEFAULT 0,
            mutation_revision bigint NOT NULL DEFAULT 1,
            archived boolean NOT NULL DEFAULT false,
            archived_at timestamptz NULL,
            created_by text NULL,
            created_at timestamptz NOT NULL DEFAULT now(),
            updated_at timestamptz NOT NULL DEFAULT now(),
            CONSTRAINT custom_network_id_range_ck CHECK (network_id BETWEEN {CUSTOM_NETWORK_ID_MIN} AND {CUSTOM_NETWORK_ID_MAX}),
            CONSTRAINT custom_network_owner_ck CHECK (length(owner_client_id) BETWEEN 1 AND 64),
            CONSTRAINT custom_network_display_name_ck CHECK (length(btrim(display_name)) BETWEEN 1 AND 255),
            CONSTRAINT custom_network_aliases_ck CHECK (jsonb_typeof(aliases) = 'array'),
            CONSTRAINT custom_network_address_mode_ck CHECK (address_mode IN ('db_plus_csv', 'csv_only')),
            CONSTRAINT custom_network_active_version_ck CHECK (active_version IS NULL OR active_version > 0),
            CONSTRAINT custom_network_previous_version_ck CHECK (previous_version IS NULL OR previous_version > 0),
            CONSTRAINT custom_network_previous_address_mode_ck CHECK (
                previous_address_mode IS NULL OR previous_address_mode IN ('db_plus_csv', 'csv_only')
            ),
            CONSTRAINT custom_network_next_version_seq_ck CHECK (next_version_seq >= 0),
            CONSTRAINT custom_network_mutation_revision_ck CHECK (mutation_revision >= 1)
        )
        """,
    ),
    (
        "custom_network_version",
        f"""
        CREATE TABLE IF NOT EXISTS {CUSTOM_NETWORK_SCHEMA}.custom_network_version (
            network_id integer NOT NULL,
            version integer NOT NULL,
            roster_sha256 text NOT NULL,
            address_keys_sha256 text NOT NULL,
            content_sha256 text NOT NULL,
            address_mode_at_build text NOT NULL,
            total_rows integer NOT NULL DEFAULT 0,
            valid_rows integer NOT NULL DEFAULT 0,
            invalid_rows integer NOT NULL DEFAULT 0,
            unknown_npi_count integer NOT NULL DEFAULT 0,
            member_count integer NOT NULL DEFAULT 0,
            type1_count integer NOT NULL DEFAULT 0,
            type2_count integer NOT NULL DEFAULT 0,
            location_count integer NOT NULL DEFAULT 0,
            geocoded_archive_count integer NOT NULL DEFAULT 0,
            geocoded_openaddresses_count integer NOT NULL DEFAULT 0,
            reused_coord_count integer NOT NULL DEFAULT 0,
            skipped_po_box_count integer NOT NULL DEFAULT 0,
            ungeocoded_count integer NOT NULL DEFAULT 0,
            diagnostics_json jsonb NOT NULL DEFAULT '{{}}'::jsonb,
            actor_user_id text NULL,
            deactivated_at timestamptz NULL,
            created_at timestamptz NOT NULL DEFAULT now(),
            PRIMARY KEY (network_id, version),
            CONSTRAINT custom_network_version_id_range_ck CHECK (network_id BETWEEN {CUSTOM_NETWORK_ID_MIN} AND {CUSTOM_NETWORK_ID_MAX}),
            CONSTRAINT custom_network_version_positive_ck CHECK (version > 0),
            CONSTRAINT custom_network_version_mode_ck CHECK (address_mode_at_build IN ('db_plus_csv', 'csv_only')),
            CONSTRAINT custom_network_version_diag_ck CHECK (jsonb_typeof(diagnostics_json) = 'object')
        )
        """,
    ),
    (
        "custom_network_member",
        f"""
        CREATE TABLE IF NOT EXISTS {CUSTOM_NETWORK_SCHEMA}.custom_network_member (
            network_id integer NOT NULL,
            version integer NOT NULL,
            npi bigint NOT NULL,
            entity_type_code smallint NULL,
            primary_taxonomy_array integer[] NOT NULL DEFAULT '{{}}'::integer[],
            taxonomy_array integer[] NULL,
            npi_exists boolean NOT NULL DEFAULT false,
            PRIMARY KEY (network_id, version, npi),
            CONSTRAINT custom_network_member_id_range_ck CHECK (network_id BETWEEN {CUSTOM_NETWORK_ID_MIN} AND {CUSTOM_NETWORK_ID_MAX}),
            CONSTRAINT custom_network_member_version_ck CHECK (version > 0),
            CONSTRAINT custom_network_member_npi_ck CHECK (npi BETWEEN 1000000000 AND 2999999999)
        )
        """,
    ),
    (
        "custom_network_member_private",
        f"""
        CREATE TABLE IF NOT EXISTS {CUSTOM_NETWORK_SCHEMA}.custom_network_member_private (
            network_id integer NOT NULL,
            version integer NOT NULL,
            npi bigint NOT NULL,
            csv_business_name text NULL,
            tin text NULL,
            notes text NULL,
            PRIMARY KEY (network_id, version, npi),
            CONSTRAINT custom_network_member_private_id_range_ck CHECK (network_id BETWEEN {CUSTOM_NETWORK_ID_MIN} AND {CUSTOM_NETWORK_ID_MAX}),
            CONSTRAINT custom_network_member_private_version_ck CHECK (version > 0),
            CONSTRAINT custom_network_member_private_npi_ck CHECK (npi BETWEEN 1000000000 AND 2999999999)
        )
        """,
    ),
    (
        "custom_network_location",
        f"""
        CREATE TABLE IF NOT EXISTS {CUSTOM_NETWORK_SCHEMA}.custom_network_location (
            network_id integer NOT NULL,
            version integer NOT NULL,
            npi bigint NOT NULL,
            address_key uuid NOT NULL,
            premise_key uuid NULL,
            location_key varchar(64) NOT NULL,
            location_id uuid NOT NULL,
            origin text NOT NULL,
            first_line text NULL,
            second_line text NULL,
            city_name text NULL,
            city_norm text NULL,
            state_code varchar(2) NULL,
            zip5 varchar(5) NULL,
            zip4 varchar(4) NULL,
            zip5_valid boolean NOT NULL DEFAULT false,
            country_code varchar(8) NOT NULL DEFAULT 'US',
            formatted_address text NULL,
            lat double precision NOT NULL,
            long double precision NOT NULL,
            geog public.geography(Point, 4326) NOT NULL,
            geo_source text NOT NULL,
            address_score smallint NOT NULL DEFAULT {CUSTOM_NETWORK_ADDRESS_SCORE},
            entity_type_code smallint NULL,
            primary_taxonomy_array integer[] NOT NULL DEFAULT '{{}}'::integer[],
            taxonomy_array integer[] NULL,
            PRIMARY KEY (network_id, version, npi, address_key),
            CONSTRAINT custom_network_location_id_range_ck CHECK (network_id BETWEEN {CUSTOM_NETWORK_ID_MIN} AND {CUSTOM_NETWORK_ID_MAX}),
            CONSTRAINT custom_network_location_version_ck CHECK (version > 0),
            CONSTRAINT custom_network_location_npi_ck CHECK (npi BETWEEN 1000000000 AND 2999999999),
            CONSTRAINT custom_network_location_origin_ck CHECK (origin IN ('csv_geocoded', 'csv_asserted_db')),
            CONSTRAINT custom_network_location_geo_source_ck CHECK (
                geo_source IN ('archive_v2', 'archive_v2_premise', 'openaddresses', 'carried_forward')
            ),
            CONSTRAINT custom_network_location_id_non_nil_ck CHECK (
                location_id <> '00000000-0000-0000-0000-000000000000'::uuid
            ),
            CONSTRAINT custom_network_location_key_hex_ck CHECK (location_key ~ '^[0-9a-f]{{64}}$'),
            CONSTRAINT custom_network_location_coord_ck CHECK (
                lat BETWEEN -90.0 AND 90.0 AND long BETWEEN -180.0 AND 180.0
            ),
            CONSTRAINT custom_network_location_score_ck CHECK (address_score BETWEEN 0 AND 100)
        )
        """,
    ),
    (
        "custom_network_import_job",
        f"""
        CREATE TABLE IF NOT EXISTS {CUSTOM_NETWORK_SCHEMA}.custom_network_import_job (
            job_id uuid PRIMARY KEY,
            network_id integer NOT NULL,
            owner_client_id text NOT NULL,
            address_mode text NOT NULL,
            status text NOT NULL DEFAULT 'queued',
            csv_gzip bytea NULL,
            csv_sha256 text NOT NULL,
            csv_bytes integer NOT NULL,
            idempotency_key text NULL,
            lease_id uuid NULL,
            lease_expires_at timestamptz NULL,
            result_version integer NULL,
            error_code text NULL,
            error_message text NULL,
            progress_json jsonb NOT NULL DEFAULT '{{}}'::jsonb,
            diagnostics_json jsonb NOT NULL DEFAULT '{{}}'::jsonb,
            actor_user_id text NULL,
            created_at timestamptz NOT NULL DEFAULT now(),
            updated_at timestamptz NOT NULL DEFAULT now(),
            CONSTRAINT custom_network_import_job_id_range_ck CHECK (network_id BETWEEN {CUSTOM_NETWORK_ID_MIN} AND {CUSTOM_NETWORK_ID_MAX}),
            CONSTRAINT custom_network_import_job_owner_ck CHECK (length(owner_client_id) BETWEEN 1 AND 64),
            CONSTRAINT custom_network_import_job_mode_ck CHECK (address_mode IN ('db_plus_csv', 'csv_only')),
            CONSTRAINT custom_network_import_job_status_ck CHECK (
                status IN ('queued', 'running', 'published', 'noop_unchanged', 'failed')
            ),
            CONSTRAINT custom_network_import_job_bytes_ck CHECK (csv_bytes >= 0),
            CONSTRAINT custom_network_import_job_version_ck CHECK (result_version IS NULL OR result_version > 0),
            CONSTRAINT custom_network_import_job_progress_ck CHECK (jsonb_typeof(progress_json) = 'object'),
            CONSTRAINT custom_network_import_job_diag_ck CHECK (jsonb_typeof(diagnostics_json) = 'object')
        )
        """,
    ),
)

_INDEX_DDL: tuple[tuple[str, str, str], ...] = (
    (
        "custom_network",
        "custom_network_owner_archived_idx",
        f"CREATE INDEX IF NOT EXISTS custom_network_owner_archived_idx "
        f"ON {CUSTOM_NETWORK_SCHEMA}.custom_network (owner_client_id, archived, network_id)",
    ),
    (
        "custom_network_member",
        "custom_network_member_npi_idx",
        f"CREATE INDEX IF NOT EXISTS custom_network_member_npi_idx "
        f"ON {CUSTOM_NETWORK_SCHEMA}.custom_network_member (npi, network_id, version)",
    ),
    (
        "custom_network_location",
        "custom_network_location_geog_idx",
        f"CREATE INDEX IF NOT EXISTS custom_network_location_geog_idx "
        f"ON {CUSTOM_NETWORK_SCHEMA}.custom_network_location USING gist (geog)",
    ),
    (
        "custom_network_location",
        "custom_network_location_net_ver_addr_idx",
        f"CREATE INDEX IF NOT EXISTS custom_network_location_net_ver_addr_idx "
        f"ON {CUSTOM_NETWORK_SCHEMA}.custom_network_location (network_id, version, address_key)",
    ),
    (
        "custom_network_location",
        "custom_network_location_npi_net_ver_idx",
        f"CREATE INDEX IF NOT EXISTS custom_network_location_npi_net_ver_idx "
        f"ON {CUSTOM_NETWORK_SCHEMA}.custom_network_location (npi, network_id, version)",
    ),
    (
        "custom_network_location",
        "custom_network_location_net_ver_loc_key_idx",
        f"CREATE INDEX IF NOT EXISTS custom_network_location_net_ver_loc_key_idx "
        f"ON {CUSTOM_NETWORK_SCHEMA}.custom_network_location (network_id, version, location_key)",
    ),
    (
        "custom_network_location",
        "custom_network_location_net_ver_lat_long_idx",
        f"CREATE INDEX IF NOT EXISTS custom_network_location_net_ver_lat_long_idx "
        f"ON {CUSTOM_NETWORK_SCHEMA}.custom_network_location (network_id, version, lat, long)",
    ),
    (
        "custom_network_import_job",
        "custom_network_import_job_net_idem_uidx",
        f"CREATE UNIQUE INDEX IF NOT EXISTS custom_network_import_job_net_idem_uidx "
        f"ON {CUSTOM_NETWORK_SCHEMA}.custom_network_import_job (network_id, idempotency_key) "
        f"WHERE idempotency_key IS NOT NULL",
    ),
    (
        "custom_network_import_job",
        "custom_network_import_job_net_created_idx",
        f"CREATE INDEX IF NOT EXISTS custom_network_import_job_net_created_idx "
        f"ON {CUSTOM_NETWORK_SCHEMA}.custom_network_import_job (network_id, created_at DESC)",
    ),
    (
        "custom_network_import_job",
        "custom_network_import_job_status_idx",
        f"CREATE INDEX IF NOT EXISTS custom_network_import_job_status_idx "
        f"ON {CUSTOM_NETWORK_SCHEMA}.custom_network_import_job (status, lease_expires_at) "
        f"WHERE status IN ('queued', 'running')",
    ),
)


_REQUIRED_EXTRA_COLUMNS: tuple[tuple[str, str, str], ...] = (
    ("custom_network_member", "taxonomy_array", "integer[] NULL"),
    ("custom_network_location", "taxonomy_array", "integer[] NULL"),
)


def _quote_ident(name: str) -> str:
    return '"' + str(name).replace('"', '""') + '"'


def _mrf_schema() -> str:
    return (os.getenv("HLTHPRT_DB_SCHEMA") or "mrf").strip() or "mrf"


def _empty_bootstrap_summary() -> dict[str, list[str]]:
    return {
        "tables": [],
        "columns": [],
        "indexes": [],
        "constraints": [],
        "skipped_columns": [],
        "retired": [],
    }


def _verified_non_superuser_roles_sync(sync_conn: Any, candidate_roles: list[str]) -> tuple[str, ...]:
    if not candidate_roles:
        return ()
    verified_entries = sync_conn.execute(
        text(
            """
            SELECT r.rolname
            FROM pg_catalog.pg_roles AS r
            WHERE r.rolname = ANY(CAST(:role_names AS text[]))
              AND NOT r.rolsuper
              AND r.rolname <> current_user
              AND NOT starts_with(r.rolname, 'pg_')
            ORDER BY r.rolname
            """
        ),
        {"role_names": sorted(set(candidate_roles))},
    ).all()
    return tuple(str(entry[0]) for entry in verified_entries if entry[0])


def _probe_readonly_select_roles_sync(sync_conn: Any, probe_schema: str, probe_table: str) -> set[str]:
    """Find non-superuser roles that hold SELECT only (no INSERT/UPDATE/DELETE) on probe table."""
    live_rel = f"{_quote_ident(probe_schema)}.{_quote_ident(probe_table)}"
    owner_probe_rel = f"{_quote_ident(probe_schema)}.{_quote_ident('alembic_version')}"
    has_live_table = bool(
        sync_conn.execute(
            text("SELECT to_regclass(:rel) IS NOT NULL"),
            {"rel": live_rel},
        ).scalar()
    )
    if not has_live_table:
        return set()
    role_entries = sync_conn.execute(
        text(
            """
            SELECT r.rolname
            FROM pg_catalog.pg_roles AS r
            WHERE NOT r.rolsuper
              AND r.rolname <> current_user
              AND NOT starts_with(r.rolname, 'pg_')
              AND NOT pg_catalog.has_table_privilege('public', CAST(:live_rel AS regclass), 'SELECT')
              AND pg_catalog.has_table_privilege(r.oid, CAST(:live_rel AS regclass), 'SELECT')
              AND NOT pg_catalog.has_table_privilege(r.oid, CAST(:live_rel AS regclass), 'INSERT')
              AND NOT pg_catalog.has_table_privilege(r.oid, CAST(:live_rel AS regclass), 'UPDATE')
              AND NOT pg_catalog.has_table_privilege(r.oid, CAST(:live_rel AS regclass), 'DELETE')
              AND (
                  to_regclass(:owner_probe_rel) IS NULL
                  OR NOT pg_catalog.has_table_privilege(r.oid, to_regclass(:owner_probe_rel), 'INSERT')
              )
            ORDER BY r.rolname
            """
        ),
        {"live_rel": live_rel, "owner_probe_rel": owner_probe_rel},
    ).all()
    return {cleaned for entry in role_entries if (cleaned := str(entry[0]).strip()) and cleaned.upper() != "PUBLIC"}


def _discover_reader_roles_sync(sync_conn: Any) -> tuple[str, ...]:
    """Discover non-superuser read-only roles from env config and live serving table grants."""
    discovered_roles: set[str] = set(_verified_non_superuser_roles_sync(sync_conn, list(_configured_reader_roles())))
    discovered_roles.update(_probe_readonly_select_roles_sync(sync_conn, _mrf_schema(), "entity_address_unified"))
    return _verified_non_superuser_roles_sync(sync_conn, list(discovered_roles))


def _inspect_registry_sequence_sync(sync_conn: Any) -> dict[str, Any] | None:
    """Read-only pg_catalog check for registry.network_registry_identity identity sequence."""
    reg_schema = registry_schema()
    rel = f"{_quote_ident(reg_schema)}.{_quote_ident('network_registry_identity')}"
    has_identity_table = bool(
        sync_conn.execute(
            text("SELECT to_regclass(:rel) IS NOT NULL"),
            {"rel": rel},
        ).scalar()
    )
    if not has_identity_table:
        return None
    seq_name = sync_conn.execute(
        text("SELECT pg_catalog.pg_get_serial_sequence(:rel, 'network_id')"),
        {"rel": rel},
    ).scalar()
    if not seq_name:
        return None
    seq_entry = sync_conn.execute(
        text(
            """
            SELECT s.seqmax,
                   sn.nspname,
                   sc.relname,
                   pg_catalog.has_schema_privilege(current_user, sn.nspname, 'CREATE') AS can_alter
            FROM pg_catalog.pg_sequence AS s
            JOIN pg_catalog.pg_class AS sc ON sc.oid = s.seqrelid
            JOIN pg_catalog.pg_namespace AS sn ON sn.oid = sc.relnamespace
            WHERE sc.oid = to_regclass(:seq_name)
            """
        ),
        {"seq_name": seq_name},
    ).first()
    if seq_entry is None:
        return None
    return {
        "schema": reg_schema,
        "table": "network_registry_identity",
        "seq_name": str(seq_name),
        "seqmax": int(seq_entry[0]),
        "seq_schema": str(seq_entry[1]),
        "seq_relname": str(seq_entry[2]),
        "can_alter": bool(seq_entry[3]),
    }


def _existing_custom_tables_sync(sync_conn: Any) -> set[str]:
    table_entries = sync_conn.execute(
        text(
            """
            SELECT c.relname
            FROM pg_catalog.pg_class AS c
            JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
            WHERE n.nspname = :schema
              AND c.relkind IN ('r', 'p')
            """
        ),
        {"schema": CUSTOM_NETWORK_SCHEMA},
    ).all()
    return {str(entry[0]) for entry in table_entries}


def _existing_custom_columns_sync(sync_conn: Any) -> set[tuple[str, str]]:
    col_entries = sync_conn.execute(
        text(
            """
            SELECT c.relname, a.attname
            FROM pg_catalog.pg_attribute AS a
            JOIN pg_catalog.pg_class AS c ON c.oid = a.attrelid
            JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
            WHERE n.nspname = :schema
              AND a.attnum > 0
              AND NOT a.attisdropped
            """
        ),
        {"schema": CUSTOM_NETWORK_SCHEMA},
    ).all()
    return {(str(entry[0]), str(entry[1])) for entry in col_entries}


def _existing_custom_indexes_sync(sync_conn: Any) -> set[str]:
    index_entries = sync_conn.execute(
        text("SELECT indexname FROM pg_catalog.pg_indexes WHERE schemaname = :schema"),
        {"schema": CUSTOM_NETWORK_SCHEMA},
    ).all()
    return {str(entry[0]) for entry in index_entries}


def _has_any_private_table_privilege_sync(
    sync_conn: Any, role_literal_or_param: str, table_rel: str, *, is_public: bool
) -> bool:
    if is_public:
        return bool(
            sync_conn.execute(
                text(
                    """
                    SELECT (
                        pg_catalog.has_table_privilege('public', CAST(:rel AS regclass), 'SELECT')
                        OR pg_catalog.has_table_privilege('public', CAST(:rel AS regclass), 'INSERT')
                        OR pg_catalog.has_table_privilege('public', CAST(:rel AS regclass), 'UPDATE')
                        OR pg_catalog.has_table_privilege('public', CAST(:rel AS regclass), 'DELETE')
                    )
                    """
                ),
                {"rel": table_rel},
            ).scalar()
        )
    return bool(
        sync_conn.execute(
            text(
                """
                SELECT (
                    pg_catalog.has_table_privilege(:role, CAST(:rel AS regclass), 'SELECT')
                    OR pg_catalog.has_table_privilege(:role, CAST(:rel AS regclass), 'INSERT')
                    OR pg_catalog.has_table_privilege(:role, CAST(:rel AS regclass), 'UPDATE')
                    OR pg_catalog.has_table_privilege(:role, CAST(:rel AS regclass), 'DELETE')
                )
                """
            ),
            {"role": role_literal_or_param, "rel": table_rel},
        ).scalar()
    )


def _needs_grant_reconciliation_sync(sync_conn: Any, reader_roles: tuple[str, ...]) -> bool:
    for private_table in WRITER_ONLY_TABLES:
        rel = f"{CUSTOM_NETWORK_SCHEMA}.{private_table}"
        if _has_any_private_table_privilege_sync(sync_conn, "public", rel, is_public=True):
            return True
    for role in reader_roles:
        has_usage = bool(
            sync_conn.execute(
                text("SELECT pg_catalog.has_schema_privilege(:role, :schema, 'USAGE')"),
                {"role": role, "schema": CUSTOM_NETWORK_SCHEMA},
            ).scalar()
        )
        if not has_usage:
            return True
        for safe_table in READER_SAFE_TABLES:
            rel = f"{CUSTOM_NETWORK_SCHEMA}.{safe_table}"
            has_sel = bool(
                sync_conn.execute(
                    text("SELECT pg_catalog.has_table_privilege(:role, CAST(:rel AS regclass), 'SELECT')"),
                    {"role": role, "rel": rel},
                ).scalar()
            )
            if not has_sel:
                return True
        for private_table in WRITER_ONLY_TABLES:
            rel = f"{CUSTOM_NETWORK_SCHEMA}.{private_table}"
            if _has_any_private_table_privilege_sync(sync_conn, role, rel, is_public=False):
                return True
    return False


def _needs_bootstrap_sync(
    sync_conn: Any,
    *,
    include_indexes: bool,
    reader_roles: tuple[str, ...],
) -> bool:
    """Perform strictly read-only pg_catalog checks before taking any lock or running DDL."""
    has_schema = bool(
        sync_conn.execute(
            text("SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname = :schema)"),
            {"schema": CUSTOM_NETWORK_SCHEMA},
        ).scalar()
    )
    if not has_schema:
        return True
    has_seq = bool(
        sync_conn.execute(
            text("SELECT to_regclass(:seq_rel) IS NOT NULL"),
            {"seq_rel": f"{CUSTOM_NETWORK_SCHEMA}.{CUSTOM_NETWORK_SEQUENCE}"},
        ).scalar()
    )
    if not has_seq:
        return True
    existing_tables = _existing_custom_tables_sync(sync_conn)
    if any(table_name not in existing_tables for table_name in ALL_CUSTOM_NETWORK_TABLES):
        return True
    existing_cols = _existing_custom_columns_sync(sync_conn)
    if any((tbl_name, col_name) not in existing_cols for tbl_name, col_name, _col_def in _REQUIRED_EXTRA_COLUMNS):
        return True
    if include_indexes:
        existing_indexes = _existing_custom_indexes_sync(sync_conn)
        if any(idx_name not in existing_indexes for _tbl, idx_name, _ddl in _INDEX_DDL):
            return True
    seq_info = _inspect_registry_sequence_sync(sync_conn)
    if seq_info is not None and seq_info["seqmax"] > STANDARD_NETWORK_ID_MAX and seq_info["can_alter"]:
        return True
    return _needs_grant_reconciliation_sync(sync_conn, reader_roles)


def _should_skip_read_only_bootstrap_sync(sync_conn: Any) -> bool:
    is_read_only = str(sync_conn.execute(text("SHOW transaction_read_only")).scalar() or "").strip().lower() == "on"
    if is_read_only:
        logger.info("Skipping custom_networks schema bootstrap on read-only connection.")
        return True
    has_schema = bool(
        sync_conn.execute(
            text("SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname = :schema)"),
            {"schema": CUSTOM_NETWORK_SCHEMA},
        ).scalar()
    )
    can_write = bool(
        sync_conn.execute(
            text(
                "SELECT pg_catalog.has_schema_privilege(current_user, :schema, 'CREATE')"
                if has_schema
                else "SELECT pg_catalog.has_database_privilege(current_user, current_database(), 'CREATE')"
            ),
            {"schema": CUSTOM_NETWORK_SCHEMA} if has_schema else {},
        ).scalar()
    )
    if not can_write:
        logger.warning("Skipping custom_networks schema bootstrap: current role lacks CREATE privileges.")
        return True
    return False


def _cap_registry_identity_sequence_sync(sync_conn: Any, summary_by_kind: dict[str, list[str]]) -> None:
    seq_info = _inspect_registry_sequence_sync(sync_conn)
    if seq_info is None or seq_info["seqmax"] <= STANDARD_NETWORK_ID_MAX:
        return None
    if not seq_info["can_alter"]:
        logger.warning(
            "Skipping MAXVALUE cap on %s.%s: current role lacks schema CREATE privilege.",
            seq_info["seq_schema"],
            seq_info["seq_relname"],
        )
        return None
    reg_rel = f"{_quote_ident(seq_info['schema'])}.{_quote_ident(seq_info['table'])}"
    max_existing = sync_conn.execute(text(f"SELECT COALESCE(MAX(network_id), 0) FROM {reg_rel}")).scalar()
    if int(max_existing or 0) > STANDARD_NETWORK_ID_MAX:
        raise RuntimeError(
            f"{reg_rel} already contains network_id={max_existing} above STANDARD_NETWORK_ID_MAX={STANDARD_NETWORK_ID_MAX}"
        )
    seq_rel = f"{_quote_ident(seq_info['seq_schema'])}.{_quote_ident(seq_info['seq_relname'])}"
    sync_conn.execute(text(f"ALTER SEQUENCE {seq_rel} MAXVALUE {STANDARD_NETWORK_ID_MAX}"))
    summary_by_kind["constraints"].append(f"{seq_info['schema']}.{seq_info['table']}.network_id_maxvalue")
    return None


def _apply_custom_network_grants_sync(sync_conn: Any, reader_roles: tuple[str, ...]) -> None:
    for private_table in WRITER_ONLY_TABLES:
        rel = f"{CUSTOM_NETWORK_SCHEMA}.{private_table}"
        sync_conn.execute(text(f"REVOKE ALL ON TABLE {rel} FROM PUBLIC"))
        for role in reader_roles:
            sync_conn.execute(text(f"REVOKE ALL ON TABLE {rel} FROM {quote_role_name(role)}"))
        for role in reader_roles:
            if _has_any_private_table_privilege_sync(sync_conn, role, rel, is_public=False):
                raise RuntimeError(
                    f"Reader role {role} still retains effective privileges on writer-only table {rel} "
                    "(for example via inherited group membership)"
                )
    for role in reader_roles:
        quoted_role = quote_role_name(role)
        sync_conn.execute(text(f"GRANT USAGE ON SCHEMA {CUSTOM_NETWORK_SCHEMA} TO {quoted_role}"))
        for safe_table in READER_SAFE_TABLES:
            sync_conn.execute(text(f"GRANT SELECT ON TABLE {CUSTOM_NETWORK_SCHEMA}.{safe_table} TO {quoted_role}"))


def _apply_custom_network_ddl_sync(
    sync_conn: Any,
    *,
    include_indexes: bool,
    summary_by_kind: dict[str, list[str]],
) -> None:
    sync_conn.execute(text(f"CREATE SCHEMA IF NOT EXISTS {CUSTOM_NETWORK_SCHEMA}"))
    sync_conn.execute(
        text(
            f"CREATE SEQUENCE IF NOT EXISTS {CUSTOM_NETWORK_SCHEMA}.{CUSTOM_NETWORK_SEQUENCE} "
            f"AS integer START WITH {CUSTOM_NETWORK_ID_MIN} INCREMENT BY 1 "
            f"MINVALUE {CUSTOM_NETWORK_ID_MIN} MAXVALUE {CUSTOM_NETWORK_ID_MAX} NO CYCLE"
        )
    )
    existing_tables = _existing_custom_tables_sync(sync_conn)
    for table_name, table_ddl in _TABLE_DDL:
        sync_conn.execute(text(table_ddl))
        if table_name not in existing_tables:
            summary_by_kind["tables"].append(f"{CUSTOM_NETWORK_SCHEMA}.{table_name}")
    existing_cols = _existing_custom_columns_sync(sync_conn)
    for table_name, col_name, col_def in _REQUIRED_EXTRA_COLUMNS:
        if (table_name, col_name) not in existing_cols:
            sync_conn.execute(
                text(f"ALTER TABLE {CUSTOM_NETWORK_SCHEMA}.{table_name} ADD COLUMN IF NOT EXISTS {col_name} {col_def}")
            )
            summary_by_kind["columns"].append(f"{CUSTOM_NETWORK_SCHEMA}.{table_name}.{col_name}")
    if include_indexes:
        existing_indexes = _existing_custom_indexes_sync(sync_conn)
        for table_name, index_name, index_ddl in _INDEX_DDL:
            sync_conn.execute(text(index_ddl))
            if index_name not in existing_indexes:
                summary_by_kind["indexes"].append(f"{CUSTOM_NETWORK_SCHEMA}.{table_name}.{index_name}")


def ensure_custom_networks_schema_sync(
    sync_conn: Any,
    *,
    include_indexes: bool = True,
    summary: dict[str, list[str]] | None = None,
    allow_read_only_skip: bool = False,
) -> dict[str, list[str]]:
    """Idempotently ensure the `custom_networks` schema, tables, indexes, sequence cap, and grants."""
    summary_by_kind = summary if summary is not None else _empty_bootstrap_summary()
    reader_roles = _discover_reader_roles_sync(sync_conn)
    if not _needs_bootstrap_sync(sync_conn, include_indexes=include_indexes, reader_roles=reader_roles):
        return summary_by_kind
    if allow_read_only_skip and _should_skip_read_only_bootstrap_sync(sync_conn):
        return summary_by_kind

    # Serialize concurrent bootstrap attempts and bound lock waits so readers are never blocked.
    sync_conn.execute(
        text("SELECT pg_catalog.pg_advisory_xact_lock(:lock_key)"),
        {"lock_key": _SCHEMA_ADVISORY_LOCK_KEY},
    )
    sync_conn.execute(text("SET LOCAL lock_timeout = '250ms'"))

    reader_roles = _discover_reader_roles_sync(sync_conn)
    if not _needs_bootstrap_sync(sync_conn, include_indexes=include_indexes, reader_roles=reader_roles):
        return summary_by_kind

    _apply_custom_network_ddl_sync(sync_conn, include_indexes=include_indexes, summary_by_kind=summary_by_kind)
    _cap_registry_identity_sequence_sync(sync_conn, summary_by_kind)
    _apply_custom_network_grants_sync(sync_conn, reader_roles)
    return summary_by_kind


async def ensure_custom_networks_schema(
    conn_or_db: Any,
    *,
    include_indexes: bool = True,
    allow_read_only_skip: bool = False,
) -> dict[str, list[str]]:
    """Async/sync entrypoint ensuring `custom_networks` schema, tables, indexes, and grants."""
    if conn_or_db is None:
        return _empty_bootstrap_summary()
    if hasattr(conn_or_db, "connect") and hasattr(conn_or_db, "engine"):
        await conn_or_db.connect()
        if conn_or_db.engine is None:
            return _empty_bootstrap_summary()
        async with conn_or_db.engine.begin() as async_conn:
            return await async_conn.run_sync(
                ensure_custom_networks_schema_sync,
                include_indexes=include_indexes,
                allow_read_only_skip=allow_read_only_skip,
            )
    if hasattr(conn_or_db, "begin") and not hasattr(conn_or_db, "run_sync") and not hasattr(conn_or_db, "execute"):
        async with conn_or_db.begin() as async_conn:
            return await async_conn.run_sync(
                ensure_custom_networks_schema_sync,
                include_indexes=include_indexes,
                allow_read_only_skip=allow_read_only_skip,
            )
    if hasattr(conn_or_db, "run_sync"):
        return await conn_or_db.run_sync(
            ensure_custom_networks_schema_sync,
            include_indexes=include_indexes,
            allow_read_only_skip=allow_read_only_skip,
        )
    return ensure_custom_networks_schema_sync(
        conn_or_db,
        include_indexes=include_indexes,
        allow_read_only_skip=allow_read_only_skip,
    )

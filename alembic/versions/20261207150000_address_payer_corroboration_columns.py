# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Add metadata-only V5 cross-payer address corroboration columns and rollup tables."""

from __future__ import annotations

import os
import re

from sqlalchemy import text

from alembic import op

revision = "20261207150000_address_payer_corroboration_columns"
down_revision = "20261203230000_serving_lookup_indexes"
branch_labels = None
depends_on = None

_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,62}$")
_TABLES = ("entity_address_unified", "entity_address_unified_old")
_COLUMNS: tuple[tuple[str, str, str], ...] = (
    ("building_key", "varchar(128)", "charactervarying(128)"),
    ("global_logit", "real", "real"),
    ("confidence_tier", "smallint", "smallint"),
    ("distinct_payer_count", "integer NOT NULL DEFAULT 0", "integer"),
    ("distinct_fhir_payer_count", "integer NOT NULL DEFAULT 0", "integer"),
    ("distinct_mrf_only_payer_count", "integer NOT NULL DEFAULT 0", "integer"),
    ("fhir_payer_credit", "numeric(6, 2) NOT NULL DEFAULT 0", "numeric(6,2)"),
    ("mrf_only_payer_credit", "numeric(6, 2) NOT NULL DEFAULT 0", "numeric(6,2)"),
    ("is_hospital_facility", "boolean NOT NULL DEFAULT false", "boolean"),
    ("min_payer_npi_location_count", "integer", "integer"),
)


def _schema() -> str:
    schema = os.getenv("HLTHPRT_DB_SCHEMA") or os.getenv("DB_SCHEMA") or "mrf"
    if not _IDENTIFIER.fullmatch(schema):
        raise ValueError("database schema must be a simple PostgreSQL identifier")
    return schema


def _validate_existing_columns(connection, schema: str) -> None:
    for table_name in _TABLES:
        relation = f'"{schema}"."{table_name}"'
        for column_name, _ddl, expected_type in _COLUMNS:
            existing_type = connection.scalar(
                text(
                    "SELECT format_type(a.atttypid, a.atttypmod) "
                    "FROM pg_attribute a "
                    "WHERE a.attrelid = to_regclass(:relation) "
                    "AND a.attname = :column_name "
                    "AND a.attnum > 0 AND NOT a.attisdropped"
                ),
                {"relation": relation, "column_name": column_name},
            )
            if existing_type is not None and existing_type.replace(" ", "") != expected_type.replace(" ", ""):
                raise ValueError(
                    f"{schema}.{table_name}.{column_name} has unexpected type {existing_type!r}; "
                    f"expected {expected_type!r}"
                )


def _create_corroboration_tables(schema: str) -> None:
    # Compact per-(npi, building_key, parent_key) positive logit rollup for O(1) LOO
    # subtraction during network builds and incremental partial refreshes. No FKs/triggers.
    op.execute(
        f"""
        CREATE TABLE IF NOT EXISTS "{schema}"."npi_building_payer_credit" (
            npi bigint NOT NULL,
            building_key varchar(128) NOT NULL,
            parent_key varchar(128) NOT NULL,
            channel char(1) NOT NULL CHECK (channel IN ('f', 'm')),
            pos_logit real NOT NULL,
            PRIMARY KEY (npi, building_key, parent_key)
        )
        """
    )
    op.execute(
        f"""
        CREATE INDEX IF NOT EXISTS npi_building_payer_credit_parent_idx
            ON "{schema}"."npi_building_payer_credit" (npi, parent_key)
        """
    )
    # Learned unsupervised source reliability & clone-merge metadata (~350 rows).
    op.execute(
        f"""
        CREATE TABLE IF NOT EXISTS "{schema}"."address_corroboration_source_stats" (
            channel char(1) NOT NULL CHECK (channel IN ('f', 'm')),
            parent_key varchar(128) NOT NULL,
            n_npis bigint NOT NULL DEFAULT 0,
            avg_locs_per_npi real NOT NULL DEFAULT 2.0,
            sensitivity_p real NOT NULL,
            false_positive_q real NOT NULL,
            llr_pos real NOT NULL,
            llr_neg real NOT NULL,
            updated_at timestamptz NOT NULL DEFAULT now(),
            PRIMARY KEY (channel, parent_key)
        )
        """
    )
    # Optional operator quarantine switch for broken upstream FHIR directories.
    op.execute(
        f"""
        ALTER TABLE IF EXISTS "{schema}"."provider_directory_source"
            ADD COLUMN IF NOT EXISTS corroboration_eligible boolean NOT NULL DEFAULT true
        """
    )


def upgrade() -> None:
    """Add additive V5 corroboration columns and compact rollup tables under 1s lock_timeout."""
    schema = _schema()
    connection = op.get_bind()
    _validate_existing_columns(connection, schema)
    add_clauses = ", ".join(f"ADD COLUMN IF NOT EXISTS {column_name} {ddl}" for column_name, ddl, _expected in _COLUMNS)
    connection.execute(text("SET LOCAL lock_timeout = '1s'"))
    for table_name in _TABLES:
        op.execute(f'ALTER TABLE IF EXISTS "{schema}"."{table_name}" {add_clauses}')
    _create_corroboration_tables(schema)


def downgrade() -> None:
    """Drop the additive V5 corroboration columns and rollup tables under 1s lock_timeout."""
    schema = _schema()
    connection = op.get_bind()
    drop_clauses = ", ".join(f"DROP COLUMN IF EXISTS {column_name}" for column_name, _ddl, _expected in _COLUMNS)
    connection.execute(text("SET LOCAL lock_timeout = '1s'"))
    for table_name in _TABLES:
        op.execute(f'ALTER TABLE IF EXISTS "{schema}"."{table_name}" {drop_clauses}')
    op.execute(f'DROP TABLE IF EXISTS "{schema}"."npi_building_payer_credit"')
    op.execute(f'DROP TABLE IF EXISTS "{schema}"."address_corroboration_source_stats"')
    op.execute(
        f"""
        ALTER TABLE IF EXISTS "{schema}"."provider_directory_source"
            DROP COLUMN IF EXISTS corroboration_eligible
        """
    )

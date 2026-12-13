# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Add V8 calibration, clone-merge, regional footprint, and correlation columns."""

from __future__ import annotations

import os

from sqlalchemy import text

from alembic import op

revision = "20261213010000_address_corroboration_v8_calibration"
down_revision = "20261210220000_pricing_factor_graph"
branch_labels = None
depends_on = None

_TABLE_NAME = "address_corroboration_source_stats"
_COLUMNS = (
    ("scoring_version", "smallint", "smallint"),
    ("canonical_parent_key", "varchar(128)", "character varying(128)"),
    ("covered_states", "varchar(2)[]", "character varying(2)[]"),
    ("high_rho_peers", "jsonb", "jsonb"),
)


def _schema() -> str:
    return os.environ.get("HLTHPRT_DB_SCHEMA") or os.environ.get("DB_SCHEMA") or "mrf"


def _validate_existing_columns(connection, schema: str) -> None:
    expected_type_by_column = {name: typ for name, _ddl, typ in _COLUMNS}
    column_rows = connection.execute(
        text(
            """
            SELECT a.attname, format_type(a.atttypid, a.atttypmod) AS col_type
              FROM pg_catalog.pg_namespace AS n
              JOIN pg_catalog.pg_class AS c ON c.relnamespace = n.oid
              JOIN pg_catalog.pg_attribute AS a ON a.attrelid = c.oid
             WHERE n.nspname = :schema
               AND c.relname = :table_name
               AND a.attnum > 0
               AND NOT a.attisdropped
               AND a.attname = ANY(:column_names)
            """
        ),
        {
            "schema": schema,
            "table_name": _TABLE_NAME,
            "column_names": list(expected_type_by_column),
        },
    ).all()
    for column_name, actual_type in column_rows:
        expected_type = expected_type_by_column[column_name]
        if actual_type != expected_type:
            raise RuntimeError(
                f"{schema}.{_TABLE_NAME}.{column_name} has incompatible type "
                f"{actual_type!r}; expected {expected_type!r}"
            )


def upgrade() -> None:
    """Add nullable V8 source-calibration metadata columns under 1s lock_timeout."""
    schema = _schema()
    connection = op.get_bind()
    _validate_existing_columns(connection, schema)
    add_clauses = ", ".join(f"ADD COLUMN IF NOT EXISTS {column_name} {ddl}" for column_name, ddl, _expected in _COLUMNS)
    connection.execute(text("SET LOCAL lock_timeout = '1s'"))
    op.execute(f'ALTER TABLE IF EXISTS "{schema}"."{_TABLE_NAME}" {add_clauses}')


def downgrade() -> None:
    """Drop the additive V8 source-calibration columns under 1s lock_timeout."""
    schema = _schema()
    connection = op.get_bind()
    drop_clauses = ", ".join(f"DROP COLUMN IF EXISTS {column_name}" for column_name, _ddl, _expected in _COLUMNS)
    connection.execute(text("SET LOCAL lock_timeout = '1s'"))
    op.execute(f'ALTER TABLE IF EXISTS "{schema}"."{_TABLE_NAME}" {drop_clauses}')

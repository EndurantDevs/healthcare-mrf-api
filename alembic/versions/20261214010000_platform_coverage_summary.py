# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Add the materialized platform coverage summary snapshot table."""

from __future__ import annotations

import os

from sqlalchemy import text

from alembic import op

revision = "20261214010000_platform_coverage_summary"
down_revision = "20261213030000_preserve_compound_suite_display"
branch_labels = None
depends_on = None


def _table() -> str:
    schema = os.environ.get("HLTHPRT_DB_SCHEMA") or os.environ.get("DB_SCHEMA") or "mrf"
    return '"' + schema.replace('"', '""') + '".platform_coverage_summary'


def _has_installed_table(table: str) -> bool:
    bind = op.get_bind()
    return bool(bind.execute(text("SELECT to_regclass(:name) IS NOT NULL"), {"name": table}).scalar_one())


def upgrade() -> None:
    """Create the single-row platform coverage summary snapshot table."""
    table = _table()
    if not op.get_context().as_sql and _has_installed_table(table):
        return
    op.execute(
        f"""CREATE TABLE {table} (
            summary_key text PRIMARY KEY CHECK (btrim(summary_key) <> ''),
            schema_version integer NOT NULL CHECK (schema_version > 0),
            source_epoch text NOT NULL CHECK (btrim(source_epoch) <> ''),
            payload_json jsonb NOT NULL CHECK (jsonb_typeof(payload_json) = 'object'),
            computed_at timestamptz NOT NULL DEFAULT now(),
            updated_at timestamptz NOT NULL DEFAULT now()
        )"""
    )


def downgrade() -> None:
    """Drop the platform coverage summary snapshot table."""
    table = _table()
    op.execute(f"DROP TABLE IF EXISTS {table} RESTRICT")

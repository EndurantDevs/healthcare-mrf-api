# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Refresh entity_address_unified visibility map for serving_zip5_npi Index-Only Scans."""

from __future__ import annotations

import os
import re

from sqlalchemy import text

from alembic import op

revision = "20261209173000_refresh_serving_zip5_visibility"
down_revision = "20261209140000_plain_serving_zip5_npi_index"
branch_labels = None
depends_on = None

TABLE_NAME = "entity_address_unified"
INDEX_NAME = "entity_address_unified_idx_serving_zip5_npi"
MIN_ALL_VISIBLE_RATIO = 0.90
_SAFE_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _schema() -> str:
    schema = os.getenv("HLTHPRT_DB_SCHEMA") or os.getenv("DB_SCHEMA") or "mrf"
    if not _SAFE_IDENTIFIER.fullmatch(schema):
        raise ValueError(f"Unsafe schema identifier: {schema!r}")
    return schema


def _quote(identifier: str) -> str:
    if not _SAFE_IDENTIFIER.fullmatch(identifier):
        raise ValueError(f"Unsafe SQL identifier: {identifier!r}")
    return f'"{identifier}"'


def _vacuum_sql(schema: str) -> str:
    return f"VACUUM (SKIP_LOCKED, TRUNCATE OFF, INDEX_CLEANUP OFF) {_quote(schema)}.{_quote(TABLE_NAME)}"


def _offline_context():
    try:
        context = op.get_context()
    except NameError:
        return None
    return context if getattr(context, "as_sql", False) else None


def _needs_visibility_refresh(bind, schema: str) -> bool:
    table_regclass = f"{_quote(schema)}.{_quote(TABLE_NAME)}"
    if bind.execute(text("SELECT to_regclass(:rel)"), {"rel": table_regclass}).scalar() is None:
        return False
    index_valid = bind.execute(
        text(
            "SELECT i.indisvalid "
            "FROM pg_catalog.pg_index i "
            "JOIN pg_catalog.pg_class c ON c.oid = i.indexrelid "
            "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
            "WHERE n.nspname = :schema AND c.relname = :name"
        ),
        {"schema": schema, "name": INDEX_NAME},
    ).scalar()
    if index_valid is not True:
        return False
    stats_row = (
        bind.execute(
            text(
                "SELECT c.relpages, c.relallvisible "
                "FROM pg_catalog.pg_class c "
                "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
                "WHERE n.nspname = :schema AND c.relname = :table"
            ),
            {"schema": schema, "table": TABLE_NAME},
        )
        .mappings()
        .first()
    )
    if stats_row is None:
        return False
    relpages = int(stats_row["relpages"] or 0)
    relallvisible = int(stats_row["relallvisible"] or 0)
    if relpages <= 0:
        return True
    return relallvisible < int(relpages * MIN_ALL_VISIBLE_RATIO)


def _run_visibility_vacuum(bind, schema: str) -> None:
    prev_statement_timeout = bind.execute(text("SELECT current_setting('statement_timeout')")).scalar()
    with op.get_context().autocommit_block():
        try:
            bind.exec_driver_sql("SET statement_timeout = '0'")
            bind.exec_driver_sql(_vacuum_sql(schema))
        finally:
            bind.execute(
                text("SELECT set_config('statement_timeout', :stmt, false)"),
                {"stmt": prev_statement_timeout or "0"},
            )


def upgrade() -> None:
    """Populate heap visibility non-blockingly when serving_zip5_npi needs Index-Only Scans."""
    schema = _schema()
    if _offline_context() is not None:
        with op.get_context().autocommit_block():
            op.execute(_vacuum_sql(schema))
        return
    bind = op.get_bind()
    if _needs_visibility_refresh(bind, schema):
        _run_visibility_vacuum(bind, schema)


def downgrade() -> None:
    """Visibility map refresh leaves no schema objects to revert."""

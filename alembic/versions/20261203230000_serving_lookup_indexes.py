# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Add concurrent serving lookup indexes for primary NPI taxonomy and plan benefit prefixes."""

from __future__ import annotations

import os

from sqlalchemy import text

from alembic import op

revision = "20261203230000_serving_lookup_indexes"
down_revision = "20261127120000_retire_reviewed_subset_source_guards"
branch_labels = None
depends_on = None

_INDEXES = (
    (
        "npi_taxonomy",
        "npi_taxonomy_npi_code_primary_idx",
        "(npi, healthcare_provider_taxonomy_code) "
        "WHERE UPPER(COALESCE(healthcare_provider_primary_taxonomy_switch, '')) = 'Y'",
    ),
    (
        "plan_benefits",
        "plan_benefits_full_plan_id_pattern_year_idx",
        "(full_plan_id varchar_pattern_ops, year)",
    ),
)


def _schema() -> str:
    return os.getenv("HLTHPRT_DB_SCHEMA") or os.getenv("DB_SCHEMA") or "mrf"


def _quote(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'


def _create_sql(schema: str, table: str, name: str, definition: str) -> str:
    return f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {_quote(name)} ON {_quote(schema)}.{_quote(table)} {definition}"


def _drop_sql(schema: str, name: str) -> str:
    return f"DROP INDEX CONCURRENTLY IF EXISTS {_quote(schema)}.{_quote(name)}"


def _existing_index_validity(bind, schema: str, name: str) -> bool | None:
    return bind.scalar(
        text(
            "SELECT i.indisvalid "
            "FROM pg_catalog.pg_index i "
            "JOIN pg_catalog.pg_class c ON c.oid = i.indexrelid "
            "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
            "WHERE n.nspname = :schema AND c.relname = :name"
        ),
        {"schema": schema, "name": name},
    )


def _run_concurrently(statement: str) -> None:
    bind = op.get_bind()
    limits = bind.execute(text("SELECT current_setting('lock_timeout'), current_setting('statement_timeout')")).one()
    with op.get_context().autocommit_block():
        try:
            bind.execute(
                text(
                    "SELECT set_config('lock_timeout', LEAST(NULLIF(setting::bigint, 0), 2000)::text, false) "
                    "FROM pg_settings WHERE name = 'lock_timeout'"
                )
            )
            bind.exec_driver_sql(statement)
        finally:
            bind.execute(
                text("SELECT set_config('lock_timeout', :lock, false), set_config('statement_timeout', :stmt, false)"),
                {"lock": limits[0], "stmt": limits[1]},
            )


def upgrade() -> None:
    """Create concurrent serving indexes when the target tables are present."""
    schema = _schema()
    if op.get_context().as_sql:
        with op.get_context().autocommit_block():
            for table, name, definition in _INDEXES:
                op.execute(_create_sql(schema, table, name, definition))
        return
    bind = op.get_bind()
    for table, name, definition in _INDEXES:
        table_exists = bind.scalar(text("SELECT to_regclass(:name)"), {"name": f"{_quote(schema)}.{_quote(table)}"})
        if table_exists is None:
            continue
        index_valid = _existing_index_validity(bind, schema, name)
        if index_valid is True:
            continue
        if index_valid is False:
            _run_concurrently(_drop_sql(schema, name))
        _run_concurrently(_create_sql(schema, table, name, definition))


def downgrade() -> None:
    """Drop concurrent serving indexes without locking table readers."""
    schema = _schema()
    if op.get_context().as_sql:
        with op.get_context().autocommit_block():
            for _table, name, _definition in reversed(_INDEXES):
                op.execute(_drop_sql(schema, name))
        return
    for _table, name, _definition in reversed(_INDEXES):
        _run_concurrently(_drop_sql(schema, name))

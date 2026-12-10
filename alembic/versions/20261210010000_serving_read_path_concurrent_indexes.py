# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Add non-blocking concurrent serving indexes for coalesced NPI, phone, and epoch lookups."""

from __future__ import annotations

import os
import re

from sqlalchemy import text

from alembic import op

revision = "20261210010000_serving_read_path_concurrent_indexes"
down_revision = "20261209173000_refresh_serving_zip5_visibility"
branch_labels = None
depends_on = None

_SAFE_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_PHONE_LOOKUP_EXPR = (
    "COALESCE(NULLIF(phone_number, ''), regexp_replace(COALESCE(telephone_number, ''), '[^0-9]', '', 'g'))"
)
_SERVICE_TYPES_PREDICATE = "type IN ('primary', 'secondary', 'practice', 'site')"

_INDEXES: tuple[tuple[str, str, str], ...] = (
    (
        "entity_address_unified",
        "entity_address_unified_idx_coalesced_npi",
        "((COALESCE(npi, inferred_npi)))",
    ),
    (
        "entity_address_unified",
        "entity_address_unified_idx_service_coalesced_npi",
        f"((COALESCE(npi, inferred_npi)), type, address_key, location_key) "
        f"WHERE {_SERVICE_TYPES_PREDICATE} AND COALESCE(npi, inferred_npi) IS NOT NULL",
    ),
    (
        "entity_address_unified",
        "entity_address_unified_idx_service_phone_lookup_npi",
        f"(({_PHONE_LOOKUP_EXPR}), npi) WHERE {_SERVICE_TYPES_PREDICATE} AND {_PHONE_LOOKUP_EXPR} <> ''",
    ),
    (
        "import_run",
        "import_run_succeeded_importer_finished_idx",
        "(importer, finished_at DESC NULLS LAST, run_id DESC) WHERE status = 'succeeded'",
    ),
    (
        "pricing_provider_rx_rollup",
        "pricing_provider_rx_rollup_fingerprint_idx",
        "(source_relation_fingerprint)",
    ),
    (
        "plan_search_summary",
        "plan_search_summary_updated_at_idx",
        "(updated_at)",
    ),
    (
        "procedure_taxonomy_signal",
        "procedure_taxonomy_signal_epoch_idx",
        "(updated_at, source_relation_fingerprint)",
    ),
    (
        "hospital_price_import_attempt",
        "hospital_price_import_attempt_epoch_idx",
        "(status, started_at, finished_at, error_code)",
    ),
)

_VISIBILITY_TABLES: tuple[str, ...] = (
    "import_run",
    "pricing_provider_rx_rollup",
    "plan_search_summary",
    "procedure_taxonomy_signal",
    "hospital_price_import_attempt",
)

_PREEXISTING_INDEX_NAMES: frozenset[str] = frozenset(
    {
        "entity_address_unified_idx_coalesced_npi",
        "entity_address_unified_idx_service_phone_lookup_npi",
    }
)


def _schema() -> str:
    schema = os.getenv("HLTHPRT_DB_SCHEMA") or os.getenv("DB_SCHEMA") or "mrf"
    if not _SAFE_IDENTIFIER.fullmatch(schema):
        raise ValueError(f"Unsafe schema identifier: {schema!r}")
    return schema


def _quote(identifier: str) -> str:
    if not _SAFE_IDENTIFIER.fullmatch(identifier):
        raise ValueError(f"Unsafe SQL identifier: {identifier!r}")
    return f'"{identifier}"'


def _create_sql(schema: str, table: str, name: str, definition: str) -> str:
    return f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {_quote(name)} ON {_quote(schema)}.{_quote(table)} {definition}"


def _drop_sql(schema: str, name: str) -> str:
    return f"DROP INDEX CONCURRENTLY IF EXISTS {_quote(schema)}.{_quote(name)}"


def _vacuum_sql(schema: str, table: str) -> str:
    return f"VACUUM (SKIP_LOCKED, TRUNCATE OFF, INDEX_CLEANUP OFF) {_quote(schema)}.{_quote(table)}"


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


def _has_table_columns(bind, schema: str, table: str, required_columns: tuple[str, ...]) -> bool:
    if not required_columns:
        return True
    present = bind.scalars(
        text(
            "SELECT a.attname "
            "FROM pg_catalog.pg_attribute a "
            "JOIN pg_catalog.pg_class c ON c.oid = a.attrelid "
            "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
            "WHERE n.nspname = :schema AND c.relname = :table "
            "AND a.attnum > 0 AND NOT a.attisdropped "
            "AND a.attname = ANY(:cols)"
        ),
        {"schema": schema, "table": table, "cols": list(required_columns)},
    ).all()
    return len(set(present)) == len(set(required_columns))


_REQUIRED_COLUMNS_BY_INDEX: dict[str, tuple[str, ...]] = {
    "entity_address_unified_idx_coalesced_npi": ("npi", "inferred_npi"),
    "entity_address_unified_idx_service_coalesced_npi": ("npi", "inferred_npi", "type", "address_key", "location_key"),
    "entity_address_unified_idx_service_phone_lookup_npi": ("phone_number", "telephone_number", "npi", "type"),
    "import_run_succeeded_importer_finished_idx": ("importer", "finished_at", "run_id", "status"),
    "pricing_provider_rx_rollup_fingerprint_idx": ("source_relation_fingerprint",),
    "plan_search_summary_updated_at_idx": ("updated_at",),
    "procedure_taxonomy_signal_epoch_idx": ("updated_at", "source_relation_fingerprint"),
    "hospital_price_import_attempt_epoch_idx": ("status", "started_at", "finished_at", "error_code"),
}


def _run_concurrently(statement: str) -> None:
    bind = op.get_bind()
    limits = bind.execute(text("SELECT current_setting('lock_timeout'), current_setting('statement_timeout')")).one()
    with op.get_context().autocommit_block():
        try:
            bind.execute(
                text(
                    "SELECT set_config('lock_timeout', LEAST(NULLIF(setting::bigint, 0), 2000)::text, false), "
                    "set_config('statement_timeout', '0', false) "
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
    """Create concurrent serving indexes and refresh visibility maps without blocking API reads."""
    schema = _schema()
    if op.get_context().as_sql:
        with op.get_context().autocommit_block():
            for table, name, definition in _INDEXES:
                op.execute(_create_sql(schema, table, name, definition))
        return
    bind = op.get_bind()
    touched_tables: set[str] = set()
    for table, name, definition in _INDEXES:
        if bind.scalar(text("SELECT to_regclass(:name)"), {"name": f"{_quote(schema)}.{_quote(table)}"}) is None:
            continue
        if not _has_table_columns(bind, schema, table, _REQUIRED_COLUMNS_BY_INDEX.get(name, ())):
            continue
        index_valid = _existing_index_validity(bind, schema, name)
        if index_valid is True:
            continue
        if index_valid is False:
            _run_concurrently(_drop_sql(schema, name))
        _run_concurrently(_create_sql(schema, table, name, definition))
        touched_tables.add(table)
    for table in _VISIBILITY_TABLES:
        if table in touched_tables:
            _run_concurrently(_vacuum_sql(schema, table))


def downgrade() -> None:
    """Drop concurrent serving indexes added by this revision without locking table readers."""
    schema = _schema()
    droppable_names = [name for _table, name, _definition in reversed(_INDEXES) if name not in _PREEXISTING_INDEX_NAMES]
    if op.get_context().as_sql:
        with op.get_context().autocommit_block():
            for name in droppable_names:
                op.execute(_drop_sql(schema, name))
        return
    for name in droppable_names:
        _run_concurrently(_drop_sql(schema, name))

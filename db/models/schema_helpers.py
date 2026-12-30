# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Shared schema resolution and column-ordering helpers for ORM models."""

from __future__ import annotations

import os

__all__ = (
    "PTG2_DATABASE_SCHEMA",
    "move_address_key_column_to_end",
    "resolve_ptg2_database_schema",
)


def resolve_ptg2_database_schema() -> str:
    """Resolve the active target database schema for PTG2 tables."""
    runtime_schema = os.getenv("HLTHPRT_DB_SCHEMA")
    legacy_schema = os.getenv("DB_SCHEMA")
    if runtime_schema and legacy_schema and runtime_schema != legacy_schema:
        raise RuntimeError("DB_SCHEMA and HLTHPRT_DB_SCHEMA must identify the same schema")
    return runtime_schema or legacy_schema or "mrf"


PTG2_DATABASE_SCHEMA = resolve_ptg2_database_schema()
_resolve_ptg2_database_schema = resolve_ptg2_database_schema
_PTG2_DATABASE_SCHEMA = PTG2_DATABASE_SCHEMA


def move_address_key_column_to_end(model: object) -> None:
    """Move a trailing address_key column to the end of a model table definition."""
    table = getattr(model, "__table__", None)
    if table is None or "address_key" not in table.c:
        return
    if list(table.c.keys())[-1] == "address_key":
        return
    column = table.c.address_key
    table._columns.remove(column)
    table.append_column(column)


_move_address_key_column_to_end = move_address_key_column_to_end

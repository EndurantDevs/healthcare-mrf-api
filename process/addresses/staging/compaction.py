# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Hot-row source_record_ids compaction helpers for staged entity-address tables."""

from __future__ import annotations

from typing import Any

from db.models import db
from process import entity_address_preparation_admission as preparation_admission
from process.addresses.compat import unified_attr, unified_override
from process.addresses.constants import DEFAULT_COMPACT_SOURCE_RECORD_IDS_BY_REWRITE
from process.addresses.runtime import invoke_sql_phase, sql_literal
from process.addresses.staging.profiles import (
    compact_stage_table_name,
    entity_address_unified_columns,
)

__all__ = (
    "compact_hot_row_record_ids",
    "compact_record_ids_metadata_reset",
    "compacted_source_record_ids_expr",
    "replace_record_ids_metadata_column",
    "rewrite_compacted_record_ids_stage",
)


def compacted_source_record_ids_expr(source_record_ids: str = "source_record_ids") -> str:
    """Return SQL keeping only provider_directory_fhir record IDs for FHIR-sourced rows."""
    return (
        "CASE "
        "WHEN address_sources @> ARRAY['provider_directory_fhir']::varchar[] THEN "
        "COALESCE(("
        "SELECT ARRAY_REMOVE(ARRAY_AGG(DISTINCT rid.rid ORDER BY rid.rid), NULL)::varchar[] "
        f"FROM unnest(COALESCE({source_record_ids}, ARRAY[]::varchar[])) AS rid(rid) "
        "WHERE rid.rid LIKE 'provider_directory_fhir:%'"
        "), ARRAY[]::varchar[]) "
        "ELSE ARRAY[]::varchar[] END"
    )


async def replace_record_ids_metadata_column(
    db_schema: str,
    stage_table: str,
    phase_context: dict[str, Any],
) -> None:
    """Replace the hot identifier column without rewriting the stage table."""
    compact_column = "source_record_ids_compact"
    phase = "entity-address-unified compacting hot rows metadata"
    compacted_expr_fn = unified_override("_compacted_source_record_ids_expr", compacted_source_record_ids_expr)
    statements = (
        f"""
        ALTER TABLE {db_schema}.{stage_table}
            DROP COLUMN IF EXISTS {compact_column};
        """,
        f"""
        ALTER TABLE {db_schema}.{stage_table}
            ADD COLUMN {compact_column} varchar[] NOT NULL DEFAULT '{{}}'::varchar[];
        """,
        f"""
        UPDATE {db_schema}.{stage_table}
           SET {compact_column} = {compacted_expr_fn()}
         WHERE address_sources @> ARRAY['provider_directory_fhir']::varchar[];
        """,
        f"ALTER TABLE {db_schema}.{stage_table} DROP COLUMN source_record_ids;",
        f"""
        ALTER TABLE {db_schema}.{stage_table}
            RENAME COLUMN {compact_column} TO source_record_ids;
        """,
    )
    for statement in statements:
        await invoke_sql_phase(statement, context=phase_context, phase=phase)


async def compact_record_ids_metadata_reset(
    db_schema: str,
    stage_table: str,
    phase_context: dict[str, Any],
) -> int:
    """Compact identifiers in place and return the stage row estimate."""
    admission = unified_override("preparation_admission", preparation_admission)
    active_db = unified_override("db", db)
    row_estimate = int(
        await admission.read_scalar(
            active_db,
            f"""
            SELECT GREATEST(COALESCE(c.reltuples, 0), 0)::bigint
              FROM pg_class c
              JOIN pg_namespace n
                ON n.oid = c.relnamespace
             WHERE n.nspname = {sql_literal(db_schema)}
               AND c.relname = {sql_literal(stage_table)};
            """,
        )
        or 0
    )
    replace_col_fn = unified_override("_replace_source_record_ids_metadata_column", replace_record_ids_metadata_column)
    await replace_col_fn(
        db_schema,
        stage_table,
        phase_context,
    )
    return row_estimate


async def rewrite_compacted_record_ids_stage(
    db_schema: str,
    stage_table: str,
    phase_context: dict[str, Any],
) -> int:
    """Rewrite the stage with compact identifiers and swap it into place."""
    admission = unified_override("preparation_admission", preparation_admission)
    has_column = unified_attr("_has_table_column")
    compact_name_fn = unified_override("_compact_stage_table_name", compact_stage_table_name)
    columns_fn = unified_override("_entity_address_unified_columns", entity_address_unified_columns)
    compacted_expr_fn = unified_override("_compacted_source_record_ids_expr", compacted_source_record_ids_expr)
    compact_table = compact_name_fn(stage_table)
    columns = list(columns_fn())
    if await has_column(db_schema, stage_table, "payer_positive_logits"):
        columns.append("payer_positive_logits")
    columns_sql = ", ".join(columns)
    select_sql = ", ".join(
        f"{compacted_expr_fn()} AS source_record_ids" if column == "source_record_ids" else column for column in columns
    )
    await admission.create_stage_sql(
        db_schema,
        compact_table,
        f"CREATE TABLE {db_schema}.{compact_table} (LIKE {db_schema}.{stage_table} INCLUDING ALL);",
        context=phase_context,
        phase="entity-address-unified compacting hot rows setup",
    )
    rowcount = await invoke_sql_phase(
        f"""
        INSERT INTO {db_schema}.{compact_table} ({columns_sql})
        SELECT {select_sql}
          FROM {db_schema}.{stage_table};
        """,
        context=phase_context,
        phase="entity-address-unified compacting hot rows",
    )
    await admission.replace_compacted_stage(db_schema, stage_table, compact_table, phase_context)
    return int(rowcount or 0)


async def compact_hot_row_record_ids(
    db_schema: str,
    stage_table: str,
    *,
    context: dict[str, Any] | None = None,
) -> int:
    """Compact source-record identifiers while preserving stage row identity."""
    phase_context = context if context is not None else {}
    should_rewrite = bool(
        unified_override(
            "DEFAULT_COMPACT_SOURCE_RECORD_IDS_BY_REWRITE",
            DEFAULT_COMPACT_SOURCE_RECORD_IDS_BY_REWRITE,
        )
    )
    if should_rewrite:
        rewrite_fn = unified_override("_rewrite_compacted_source_record_ids_stage", rewrite_compacted_record_ids_stage)
        return await rewrite_fn(
            db_schema,
            stage_table,
            phase_context,
        )
    reset_fn = unified_override("_compact_record_ids_by_metadata_reset", compact_record_ids_metadata_reset)
    return await reset_fn(
        db_schema,
        stage_table,
        phase_context,
    )

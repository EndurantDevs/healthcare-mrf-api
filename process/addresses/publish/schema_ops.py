# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Stage cleanup, table/column probes, live schema sync, and facility-candidate promotion."""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any

from sqlalchemy.dialects import postgresql
from sqlalchemy.schema import CreateColumn

from db.models import (
    EntityAddressMedicationBridge,
    EntityAddressNetworkBridge,
    EntityAddressPlanBridge,
    EntityAddressProcedureBridge,
    EntityAddressUnified,
    db,
)
from process import entity_address_candidate_preparation as candidate_preparation
from process import entity_address_preparation_admission as preparation_admission
from process.addresses.compat import unified_override

__all__ = (
    "drop_stage_artifacts",
    "ensure_unified_live_columns",
    "has_table",
    "has_table_column",
    "is_support_bridge_reuse_available",
    "promote_approved_facility_candidates",
    "promote_facility_candidates_sql",
)


async def drop_stage_artifacts(
    db_schema: str,
    stage_cls: Any,
    support_stage_class_map: dict[Any, Any],
    *,
    extra_tables: Iterable[str] = (),
) -> None:
    """Drop main, support, and auxiliary stage tables for a skipped or patched run."""
    admission = unified_override("preparation_admission", preparation_admission)
    await admission.drop_stage(db_schema, stage_cls.__tablename__)
    for stage_model in support_stage_class_map.values():
        await admission.drop_stage(db_schema, stage_model.__tablename__)
    for table_name in extra_tables:
        if table_name:
            await admission.drop_stage(db_schema, table_name)


async def has_table(db_schema: str, table_name: str) -> bool:
    """Return whether a table (or prepared relation override) exists in db_schema."""
    cand_prep = unified_override("candidate_preparation", candidate_preparation)
    admission = unified_override("preparation_admission", preparation_admission)
    active_db = unified_override("db", db)
    resolved_table = cand_prep.table_name(table_name)
    return bool(
        await admission.read_scalar(active_db, f"SELECT to_regclass('{db_schema}.{resolved_table}') IS NOT NULL;")
    )


async def has_table_column(db_schema: str, table_name: str, column_name: str) -> bool:
    """Return whether a column exists on a table (or prepared override) in db_schema."""
    cand_prep = unified_override("candidate_preparation", candidate_preparation)
    admission = unified_override("preparation_admission", preparation_admission)
    active_db = unified_override("db", db)
    resolved_table = cand_prep.table_name(table_name)
    return bool(
        await admission.read_scalar(
            active_db,
            """
            SELECT EXISTS (
                SELECT 1
                  FROM information_schema.columns
                 WHERE table_schema = :db_schema
                   AND table_name = :table_name
                   AND column_name = :column_name
            );
            """,
            db_schema=db_schema,
            table_name=resolved_table,
            column_name=column_name,
        )
    )


async def ensure_unified_live_columns(
    db_schema: str,
    table_name: str = EntityAddressUnified.__main_table__,
) -> None:
    """Add any missing EntityAddressUnified model columns onto an existing table."""
    has_table_fn = unified_override("_has_table", has_table)
    if not await has_table_fn(db_schema, table_name):
        return
    admission = unified_override("preparation_admission", preparation_admission)
    active_db = unified_override("db", db)
    existing_rows = await admission.read_all(
        active_db,
        """
        SELECT column_name
          FROM information_schema.columns
         WHERE table_schema = :db_schema
           AND table_name = :table_name
        """,
        db_schema=db_schema,
        table_name=table_name,
    )
    existing_columns = {
        str((col_row._mapping if hasattr(col_row, "_mapping") else col_row).get("column_name"))
        for col_row in existing_rows
    }
    dialect = postgresql.dialect()
    for column in EntityAddressUnified.__table__.columns:
        if column.name in existing_columns:
            continue
        column_ddl = str(CreateColumn(column).compile(dialect=dialect)).strip()
        await active_db.status(f"ALTER TABLE {db_schema}.{table_name} ADD COLUMN IF NOT EXISTS {column_ddl};")


async def is_support_bridge_reuse_available(db_schema: str, *, build_network_bridge: bool) -> bool:
    """Return whether all required live support bridge tables exist for partial reuse."""
    has_table_fn = unified_override("_has_table", has_table)
    bridge_models: list[Any] = [
        EntityAddressPlanBridge,
        EntityAddressProcedureBridge,
        EntityAddressMedicationBridge,
    ]
    if build_network_bridge:
        bridge_models.append(EntityAddressNetworkBridge)
    for model in bridge_models:
        if not await has_table_fn(db_schema, model.__main_table__):
            return False
    return True


def promote_facility_candidates_sql(db_schema: str) -> str:
    """Build SQL upserting approved facility anchor NPI candidates into overrides."""
    return f"""
    INSERT INTO {db_schema}.facility_anchor_npi_override (
        facility_anchor_id,
        npi,
        status,
        confidence,
        method,
        source,
        evidence,
        reviewed_by,
        reviewed_at,
        updated_at
    )
    SELECT
        c.facility_anchor_id,
        c.candidate_npi,
        'approved'::varchar AS status,
        c.match_confidence AS confidence,
        COALESCE(c.candidate_method, 'facility_anchor_npi_candidate')::varchar AS method,
        'facility_anchor_npi_candidate'::varchar AS source,
        json_build_object(
            'candidate_id', c.candidate_id,
            'location_key', c.location_key,
            'candidate_status', c.candidate_status,
            'review_status', c.review_status,
            'reviewed_by', c.reviewed_by,
            'reviewed_at', c.reviewed_at,
            'candidate_evidence', c.evidence
        )::json AS evidence,
        c.reviewed_by,
        COALESCE(c.reviewed_at, NOW())::timestamp AS reviewed_at,
        NOW()::timestamp AS updated_at
      FROM {db_schema}.facility_anchor_npi_candidate AS c
     WHERE c.review_status = 'approved'
       AND c.candidate_npi IS NOT NULL
       AND c.facility_anchor_id IS NOT NULL
    ON CONFLICT (facility_anchor_id, npi) DO UPDATE
       SET status = 'approved',
           confidence = EXCLUDED.confidence,
           method = EXCLUDED.method,
           source = EXCLUDED.source,
           evidence = EXCLUDED.evidence,
           reviewed_by = EXCLUDED.reviewed_by,
           reviewed_at = EXCLUDED.reviewed_at,
           updated_at = EXCLUDED.updated_at;
    """


async def promote_approved_facility_candidates(db_schema: str) -> int:
    """Promote approved facility anchor NPI candidates when both tables exist."""
    has_table_fn = unified_override("_has_table", has_table)
    if not (
        await has_table_fn(db_schema, "facility_anchor_npi_candidate")
        and await has_table_fn(db_schema, "facility_anchor_npi_override")
    ):
        return 0
    active_db = unified_override("db", db)
    promote_sql_fn = unified_override("_promote_facility_npi_candidates_sql", promote_facility_candidates_sql)
    return int(await active_db.status(promote_sql_fn(db_schema)) or 0)

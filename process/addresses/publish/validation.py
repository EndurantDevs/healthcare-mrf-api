# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Pre-cutover and post-publish row count, primary-key, and integrity validation helpers."""

from __future__ import annotations

import time
from typing import Any

from db.models import db
from process import entity_address_preparation_admission as preparation_admission
from process import entity_address_publish_validation as publish_validation
from process.addresses.compat import unified_module, unified_override
from process.addresses.runtime import record_phase_timing, sql_literal
from process.live_progress import write_phase_progress as _emit_phase_progress

__all__ = (
    "is_location_pk_validated",
    "run_publish_validation",
    "validate_publish_integrity",
    "validate_publish_row_count",
)


def validate_publish_row_count(
    *,
    stage_rows: int,
    previous_rows: int,
    test_mode: bool,
    min_rows_required: int,
) -> None:
    """Abort publish when non-test stage row counts drop below floor or 80% threshold."""
    if test_mode:
        return
    if stage_rows < min_rows_required:
        raise RuntimeError(
            f"EntityAddressUnified stage row count {stage_rows} below minimum {min_rows_required}; aborting publish."
        )
    min_delta_rows = int(previous_rows * 0.8)
    if previous_rows > 0 and stage_rows < min_delta_rows:
        raise RuntimeError(
            "EntityAddressUnified stage row count "
            f"{stage_rows} below 80% of previous publish {previous_rows}; aborting publish."
        )


async def is_location_pk_validated(db_schema: str, table_name: str) -> bool:
    """A valid PK on location_key proves both non-null and uniqueness."""
    admission = unified_override("preparation_admission", preparation_admission)
    active_db = unified_override("db", db)
    return bool(
        await admission.read_scalar(
            active_db,
            f"""
            SELECT 1
              FROM pg_constraint con
              JOIN pg_class tbl
                ON tbl.oid = con.conrelid
              JOIN pg_namespace ns
                ON ns.oid = tbl.relnamespace
              JOIN LATERAL unnest(con.conkey) WITH ORDINALITY cols(attnum, ord)
                ON TRUE
              JOIN pg_attribute att
                ON att.attrelid = tbl.oid
               AND att.attnum = cols.attnum
             WHERE ns.nspname = {sql_literal(db_schema)}
               AND tbl.relname = {sql_literal(table_name)}
               AND con.contype = 'p'
               AND con.convalidated IS TRUE
          GROUP BY con.oid
            HAVING array_agg(att.attname::text ORDER BY cols.ord) = ARRAY['location_key']::text[]
               AND bool_and(att.attnotnull)
             LIMIT 1;
            """,
        )
    )


async def validate_publish_integrity(
    db_schema: str,
    stage_table: str,
    support_stage_class_map: dict[Any, Any],
    *,
    test_mode: bool,
    archive_relation: tuple[str, str] | None = None,
) -> dict[str, Any]:
    """Validate staged address and support-table publish invariants."""
    return await publish_validation.validate_publish_integrity(
        unified_module(),
        db_schema,
        stage_table,
        support_stage_class_map,
        test_mode=test_mode,
        archive_relation=archive_relation,
    )


async def run_publish_validation(
    db_schema: str,
    stage_table: str,
    support_classes: dict[Any, Any],
    context: dict[str, Any],
    run_id: str,
    *,
    phase: str = "entity-address-unified validating publication",
) -> dict[str, Any]:
    """Run timed publication integrity validation with phase progress reporting."""
    emit_phase = unified_override("_emit_phase_progress", _emit_phase_progress)
    validate_fn = unified_override("_validate_publish_integrity", validate_publish_integrity)
    await emit_phase(
        run_id,
        phase,
        unit="operations",
        done=0,
        total=1,
        message="validating finalized publication",
    )
    started = time.monotonic()
    validation_summary = await validate_fn(
        db_schema,
        stage_table,
        support_classes,
        test_mode=bool(context.get("test_mode")),
    )
    record_phase_timing(context, phase, time.monotonic() - started, context.get("staged_rows"))
    await emit_phase(
        run_id,
        phase,
        unit="operations",
        done=1,
        total=1,
        message="publication validation complete",
    )
    return validation_summary

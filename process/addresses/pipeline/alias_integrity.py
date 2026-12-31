# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Address alias generation, overlay fence, and raw-stage alias-integrity validation."""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass
from typing import Any

from db.models import db as default_db
from process import entity_address_batch as address_batches
from process import entity_address_candidate_preparation as candidate_preparation
from process import entity_address_post_stage_fast as post_stage_fast
from process import entity_address_preparation_admission as preparation_admission
from process.addresses.compat import unified_module, unified_override
from process.addresses.publish.schema_ops import has_table
from process.addresses.staging.stage_indexes import stage_index_name
from process.ext import address_alias_sql
from process.live_progress import write_live_progress as default_write_live_progress

RAW_ALIAS_INTEGRITY_SQL = address_batches.ALIAS_INTEGRITY_SQL


@dataclass
class AliasIntegrityProgress:
    run_id: str | None
    total: int
    started: float
    completed: int = 0


async def address_alias_generation(db_schema: str) -> int:
    """Read the supported alias generation used by derived address artifacts."""
    database = unified_override("db", default_db)
    alias_row = await preparation_admission.read_first(
        database, address_alias_sql.active_alias_generation_sql(schema=db_schema)
    )
    if alias_row is None:
        raise RuntimeError("address alias singleton state is missing")
    if int(alias_row.schema_version) != address_alias_sql.ADDRESS_ALIAS_SCHEMA_VERSION:
        raise RuntimeError(f"unsupported address alias schema version: {alias_row.schema_version}")
    if int(alias_row.active_ruleset_version) != address_alias_sql.ADDRESS_ALIAS_RULESET_VERSION:
        raise RuntimeError(f"unsupported address alias ruleset: {alias_row.active_ruleset_version}")
    return int(alias_row.generation)


def uses_provider_directory_overlay(
    db_schema: str,
    source_selects: list[str],
) -> bool:
    overlay_from = (
        f"FROM {db_schema}.{candidate_preparation.table_name('provider_directory_address_overlay')} AS overlay"
    )
    return any(overlay_from in source_select for source_select in source_selects)


async def overlay_alias_fence(db_schema: str) -> tuple[int, tuple[str, str], str]:
    """Return the named overlay's alias generation and logical publication revision."""
    database = unified_override("db", default_db)
    receipt_row = await preparation_admission.read_first(
        database,
        f"""
        SELECT receipt.generation, receipt.updated_at,
               to_regclass(:overlay_relation) IS NOT NULL AS relation_exists
        FROM {db_schema}.{address_alias_sql.ADDRESS_ALIAS_ARTIFACT_STATE_TABLE} AS receipt
        WHERE receipt.artifact_name = :artifact_name;
        """,
        overlay_relation=f"{db_schema}.provider_directory_address_overlay",
        artifact_name="provider_directory_address_overlay",
    )
    if receipt_row is None:
        raise RuntimeError("Provider Directory address overlay alias-generation receipt is missing")
    if not receipt_row.relation_exists:
        raise RuntimeError("Provider Directory address overlay relation is missing")
    return (
        int(receipt_row.generation),
        (db_schema, "provider_directory_address_overlay"),
        receipt_row.updated_at.isoformat(),
    )


async def capture_overlay_alias_fence(db_schema: str, source_selects: list[str], context: dict[str, Any]) -> None:
    """Capture the selected overlay publication before the address build."""
    await candidate_preparation.capture_selected_overlay_fence(db_schema, source_selects, context)


async def assert_overlay_alias_fence(db_schema: str, context: dict[str, Any]) -> None:
    """Recheck the selected overlay publication at cutover."""
    await candidate_preparation.assert_selected_overlay_fence(db_schema, context)


async def report_raw_alias_integrity_progress(
    progress: AliasIntegrityProgress,
    *,
    is_completed: bool,
) -> None:
    """Emit phase-local progress for the sharded raw-alias fence."""
    if not progress.run_id or progress.total <= 1:
        return
    write_progress = unified_override("write_live_progress", default_write_live_progress)
    if not is_completed:
        await asyncio.to_thread(
            write_progress,
            run_id=progress.run_id,
            importer="entity-address-unified",
            status="running",
            phase="entity-address-unified validating aliases",
            stage_id="entity-address-unified-alias-integrity",
            stage_pct=0.0,
            unit="shards",
            done=0,
            total=progress.total,
            elapsed_seconds=0.0,
            message=f"validating {progress.total} alias-integrity shards",
        )
        return
    progress.completed += 1
    elapsed_seconds = time.monotonic() - progress.started
    remaining_shards = progress.total - progress.completed
    await asyncio.to_thread(
        write_progress,
        run_id=progress.run_id,
        importer="entity-address-unified",
        status="running",
        phase="entity-address-unified validating aliases",
        stage_id="entity-address-unified-alias-integrity",
        stage_pct=(progress.completed / progress.total) * 100.0,
        unit="shards",
        done=progress.completed,
        total=progress.total,
        elapsed_seconds=elapsed_seconds,
        eta_seconds=remaining_shards * elapsed_seconds / progress.completed,
        message=(f"validated {progress.completed}/{progress.total} alias-integrity shards"),
    )


async def raw_alias_integrity_violation_for_range(
    db_schema: str,
    raw_table: str,
    computed_address_key: str,
    checksum_range: tuple[int | None, int | None],
    semaphore: asyncio.Semaphore,
    progress: AliasIntegrityProgress,
    is_address_canon_available: bool = True,
) -> Any:
    """Return one range's first alias violation and report its completion."""
    checksum_min, checksum_max = checksum_range
    checksum_where = ""
    if checksum_min is not None and checksum_max is not None:
        checksum_where = f"WHERE raw.checksum >= {int(checksum_min)} AND raw.checksum < {int(checksum_max)}"
    database = unified_override("db", default_db)
    sql_template = unified_override("_RAW_ALIAS_INTEGRITY_SQL", RAW_ALIAS_INTEGRITY_SQL)
    async with semaphore:
        violation = await preparation_admission.read_first(
            database,
            sql_template.format(
                db_schema=db_schema,
                raw_table=raw_table,
                alias_table=address_alias_sql.ADDRESS_ALIAS_TABLE,
                archive_relation=candidate_preparation.table_name("address_archive_v2"),
                computed_address_key=address_batches.key_sql(
                    computed_address_key, "raw.address_source", is_address_canon_available
                ),
                checksum_where=checksum_where,
                source_identity_key=(
                    address_batches.identity_sql(db_schema, "raw") if is_address_canon_available else "NULL::text"
                ),
                batch_join=address_batches.join_sql("raw", checksum_shard=bool(checksum_where)),
            ),
        )
    report_progress_fn = unified_override("_report_raw_alias_integrity_progress", report_raw_alias_integrity_progress)
    await report_progress_fn(progress, is_completed=True)
    return violation


def first_raw_alias_integrity_violation(shard_outcomes: list[Any]) -> Any:
    """Propagate database failures or select the deterministic first violation."""
    for shard_outcome in shard_outcomes:
        if isinstance(shard_outcome, BaseException):
            raise shard_outcome
    return min(
        (shard_outcome for shard_outcome in shard_outcomes if shard_outcome is not None),
        key=lambda violation_row: (
            str(violation_row.violation_kind),
            str(violation_row.source_address_key),
            str(violation_row.target_address_key),
        ),
        default=None,
    )


async def raw_alias_integrity_checksum_ranges(
    db_schema: str,
    raw_table: str,
    checksum_ranges: list[tuple[int, int]],
    *,
    is_raw_stage_reused: bool,
) -> list[tuple[int, int]]:
    """Avoid repeated heap scans when a reused stage lacks its shard index."""
    if not is_raw_stage_reused or not checksum_ranges:
        return checksum_ranges
    has_table_fn = unified_override("_has_table", has_table)
    has_checksum_index = await has_table_fn(
        db_schema,
        stage_index_name(raw_table, "checksum"),
    )
    return checksum_ranges if has_checksum_index else []


async def validate_raw_alias_integrity(
    db_schema: str,
    raw_table: str,
    *,
    is_address_canon_available: bool,
    checksum_ranges: list[tuple[int, int]] | None = None,
    concurrency: int = 1,
    context: dict[str, Any] | None = None,
    run_id: str | None = None,
) -> None:
    """Fail when an active alias no longer matches enriched raw identity."""
    await post_stage_fast.validate_raw_alias_integrity(
        unified_module(),
        db_schema,
        raw_table,
        is_address_canon_available=is_address_canon_available,
        checksum_ranges=checksum_ranges,
        concurrency=concurrency,
        context=context,
        run_id=run_id,
    )

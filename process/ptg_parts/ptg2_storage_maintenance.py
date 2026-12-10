# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Non-blocking online PTG storage optimization, zero-scan index cleanup, and retention pruning."""

from __future__ import annotations

import argparse
import asyncio
import inspect
import json
import logging
from dataclasses import asdict, dataclass
from typing import Any

from sqlalchemy import text

from db.connection import db
from process.ptg_parts.db_tables import _quote_ident
from process.ptg_parts.ptg2_code_dict import row_to_dict
from process.ptg_parts.ptg2_code_dict_backfill import (
    DEFAULT_LOCK_TIMEOUT_MS,
    DEFAULT_MAX_LOCK_RETRIES,
    compact_eligible_snapshots_online,
    is_lock_not_available_error,
    run_with_lock_timeout_retry,
)
from process.ptg_parts.ptg2_schema import resolve_ptg2_schema

_logger = logging.getLogger(__name__)

PTG2_EXTERNAL_STORAGE_TARGETS = (
    ("ptg2_v3_block", "payload"),
    ("ptg2_v3_source_audit_witness", "payload"),
    ("ptg2_v3_source_audit_witness_part", "payload"),
    ("ptg2_artifact_blob_chunk", "payload"),
)
PTG2_VERIFIED_REDUNDANT_STANDALONE_INDEXES = ("ptg2_v3_graph_owner_lookup_idx",)
PTG2_VERIFIED_REDUNDANT_UNIQUE_CONSTRAINTS = (("ptg2_v3_code", "ptg2_v3_code_global_id_key"),)
PTG2_HISTORY_PARENT_TABLES = (
    "ptg2_v4_snapshot_map_pack",
    "ptg2_provider_tax_identity",
    "ptg2_provider_group_tax_identity",
    "ptg2_v4_npi_scope",
    "ptg2_v4_provider_component",
    "ptg2_v4_pattern",
    "ptg2_v4_provider_set_npi_prefix",
    "ptg2_v4_heavy_owner",
    "ptg2_provider_group_tax_identity_source",
)
DEFAULT_MAINTENANCE_BATCH_ROWS = 4_096
DEFAULT_PIN_GC_GRACE_SECONDS = 21_600
DEFAULT_BUILDING_MAX_AGE_SECONDS = 21_600


@dataclass(frozen=True)
class PTG2StorageMaintenanceReport:
    """Structured summary of non-blocking PTG storage and retention operations."""

    schema_name: str
    external_storage_columns_updated: tuple[str, ...]
    dropped_indexes: tuple[str, ...]
    dropped_constraints: tuple[str, ...]
    pruned_build_pins: int
    pruned_history_rows: int
    detached_empty_history_tables: tuple[str, ...]
    pruned_witness_snapshots: int


async def _set_local_lock_timeout(session: Any, lock_timeout_ms: int) -> None:
    """Set transaction-local lock_timeout so statements never queue ahead of readers."""

    checked_ms = max(int(lock_timeout_ms), 1)
    await session.execute(
        text("SELECT set_config('lock_timeout', :timeout_val, true)"),
        {"timeout_val": f"{checked_ms}ms"},
    )


def _is_permission_or_privilege_error(error: BaseException) -> bool:
    """Return True when PostgreSQL rejected an operation due to insufficient privileges (42501)."""

    current: BaseException | None = error
    visited_ids: set[int] = set()
    while current is not None and id(current) not in visited_ids:
        visited_ids.add(id(current))
        sqlstate = getattr(current, "sqlstate", None) or getattr(current, "pgcode", None)
        if sqlstate == "42501":
            return True
        lowered_msg = str(current).lower()
        if "permission denied" in lowered_msg or "must be owner" in lowered_msg:
            return True
        current = getattr(current, "orig", None) or current.__cause__ or current.__context__
    return False


async def _discover_external_storage_relations(
    executor: Any,
    *,
    schema_name: str,
) -> list[tuple[str, str]]:
    """Return existing (relation_name, column_name) targets whose attstorage is not yet EXTERNAL ('e')."""

    quoted_schema = _quote_ident(schema_name)
    pending_targets: list[tuple[str, str]] = []
    for table_name, column_name in PTG2_EXTERNAL_STORAGE_TARGETS:
        relation_rows = await executor.all(
            """
            SELECT relation_name
              FROM (
                    SELECT cls.relname AS relation_name, 0 AS tree_level
                      FROM pg_catalog.pg_class AS cls
                      JOIN pg_catalog.pg_namespace AS ns ON ns.oid = cls.relnamespace
                      JOIN pg_catalog.pg_attribute AS attr
                        ON attr.attrelid = cls.oid
                       AND attr.attname = :column_name
                       AND attr.attnum > 0
                       AND NOT attr.attisdropped
                     WHERE ns.nspname = :schema_name
                       AND cls.relname = :table_name
                       AND cls.relkind IN ('r', 'p')
                       AND attr.attstorage <> 'e'
                    UNION
                    SELECT cls.relname AS relation_name, part_tree.level AS tree_level
                      FROM pg_catalog.pg_partition_tree(to_regclass(:root_rel)) AS part_tree
                      JOIN pg_catalog.pg_class AS cls ON cls.oid = part_tree.relid
                      JOIN pg_catalog.pg_attribute AS attr
                        ON attr.attrelid = cls.oid
                       AND attr.attname = :column_name
                       AND attr.attnum > 0
                       AND NOT attr.attisdropped
                     WHERE attr.attstorage <> 'e'
              ) AS pending_relations
             ORDER BY tree_level, relation_name
            """,
            schema_name=schema_name,
            table_name=table_name,
            column_name=column_name,
            root_rel=f"{quoted_schema}.{_quote_ident(table_name)}",
        )
        for relation_entry in relation_rows:
            entry_by_field = row_to_dict(relation_entry)
            pending_targets.append((str(entry_by_field["relation_name"]), column_name))
    return pending_targets


async def apply_external_storage_nonblocking(
    *,
    schema_name: str | None = None,
    executor: Any | None = None,
    lock_timeout_ms: int = DEFAULT_LOCK_TIMEOUT_MS,
    max_lock_retries: int = DEFAULT_MAX_LOCK_RETRIES,
) -> tuple[str, ...]:
    """Set STORAGE EXTERNAL one relation/partition at a time under a 200ms lock_timeout retry loop."""

    resolved_schema = resolve_ptg2_schema(schema_name)
    quoted_schema = _quote_ident(resolved_schema)
    active_executor = executor or db
    pending_targets = await _discover_external_storage_relations(active_executor, schema_name=resolved_schema)
    updated_targets: list[str] = []
    for relation_name, column_name in pending_targets:
        quoted_relation = _quote_ident(relation_name)
        quoted_column = _quote_ident(column_name)

        async def _alter_one(rel: str = quoted_relation, col: str = quoted_column) -> None:
            async with active_executor.transaction() as session:
                await _set_local_lock_timeout(session, lock_timeout_ms)
                await session.execute(
                    text(f"ALTER TABLE ONLY {quoted_schema}.{rel} ALTER COLUMN {col} SET STORAGE EXTERNAL")
                )

        await run_with_lock_timeout_retry(_alter_one, max_retries=max_lock_retries)
        updated_targets.append(f"{relation_name}.{column_name}")
    return tuple(updated_targets)


async def _run_autocommit_ddl(
    executor: Any,
    statement: str,
    *,
    lock_timeout_ms: int,
    max_lock_retries: int,
) -> None:
    """Execute CONCURRENTLY DDL on an autocommit connection with bounded lock_timeout retries."""

    checked_ms = max(int(lock_timeout_ms), 1)

    async def _attempt_ddl() -> None:
        if getattr(executor, "engine", None) is None and callable(getattr(executor, "connect", None)):
            await executor.connect()
        async with executor.engine.connect() as conn:
            autocommit_conn = conn.execution_options(isolation_level="AUTOCOMMIT")
            if inspect.isawaitable(autocommit_conn):
                autocommit_conn = await autocommit_conn
            prev_lock = await autocommit_conn.scalar(text("SELECT current_setting('lock_timeout')"))
            try:
                await autocommit_conn.exec_driver_sql(f"SET lock_timeout = '{checked_ms}ms'")
                await autocommit_conn.exec_driver_sql(statement)
            finally:
                await autocommit_conn.execute(
                    text("SELECT set_config('lock_timeout', :prev_lock, false)"),
                    {"prev_lock": prev_lock or "0"},
                )

    await run_with_lock_timeout_retry(_attempt_ddl, max_retries=max_lock_retries)


async def _droppable_history_indexes(executor: Any, *, schema_name: str) -> list[str]:
    """Return unattached, non-constraint ptg_history_index_* names safe for DROP INDEX CONCURRENTLY."""

    index_entries = await executor.all(
        """
        SELECT idx_cls.relname AS index_name
          FROM pg_catalog.pg_index AS idx
          JOIN pg_catalog.pg_class AS idx_cls ON idx_cls.oid = idx.indexrelid
          JOIN pg_catalog.pg_class AS tbl_cls ON tbl_cls.oid = idx.indrelid
          JOIN pg_catalog.pg_namespace AS ns ON ns.oid = idx_cls.relnamespace
         WHERE ns.nspname = :schema_name
           AND idx_cls.relname LIKE 'ptg_history_index_%'
           AND NOT idx_cls.relispartition
           AND NOT tbl_cls.relispartition
           AND NOT EXISTS (
               SELECT 1 FROM pg_catalog.pg_constraint AS con WHERE con.conindid = idx.indexrelid
           )
         ORDER BY idx_cls.relname
        """,
        schema_name=schema_name,
    )
    return [str(row_to_dict(entry)["index_name"]) for entry in index_entries]


async def _drop_single_redundant_constraint(
    executor: Any,
    *,
    schema_name: str,
    quoted_schema: str,
    table_name: str,
    constraint_name: str,
    lock_timeout_ms: int,
    max_lock_retries: int,
) -> tuple[str | None, str | None]:
    """Drop one verified redundant UNIQUE constraint or orphan index non-blockingly."""

    constraint_rows = await executor.all(
        """
        SELECT 1 AS present
          FROM pg_catalog.pg_constraint AS con
          JOIN pg_catalog.pg_class AS tbl ON tbl.oid = con.conrelid
          JOIN pg_catalog.pg_namespace AS ns ON ns.oid = tbl.relnamespace
         WHERE ns.nspname = :schema_name
           AND tbl.relname = :table_name
           AND con.conname = :constraint_name
           AND con.contype = 'u'
        """,
        schema_name=schema_name,
        table_name=table_name,
        constraint_name=constraint_name,
    )
    if constraint_rows:

        async def _drop_constraint() -> None:
            async with executor.transaction() as session:
                await _set_local_lock_timeout(session, lock_timeout_ms)
                await session.execute(
                    text(
                        f"ALTER TABLE ONLY {quoted_schema}.{_quote_ident(table_name)} "
                        f"DROP CONSTRAINT IF EXISTS {_quote_ident(constraint_name)}"
                    )
                )

        await run_with_lock_timeout_retry(_drop_constraint, max_retries=max_lock_retries)
        return None, f"{table_name}.{constraint_name}"

    orphan_rows = await executor.all(
        "SELECT to_regclass(:idx_rel) IS NOT NULL AS present",
        idx_rel=f"{quoted_schema}.{_quote_ident(constraint_name)}",
    )
    if orphan_rows and bool(row_to_dict(orphan_rows[0]).get("present")):
        await _run_autocommit_ddl(
            executor,
            f"DROP INDEX CONCURRENTLY IF EXISTS {quoted_schema}.{_quote_ident(constraint_name)}",
            lock_timeout_ms=lock_timeout_ms,
            max_lock_retries=max_lock_retries,
        )
        return constraint_name, None
    return None, None


async def drop_verified_redundant_indexes_online(
    *,
    schema_name: str | None = None,
    executor: Any | None = None,
    lock_timeout_ms: int = DEFAULT_LOCK_TIMEOUT_MS,
    max_lock_retries: int = DEFAULT_MAX_LOCK_RETRIES,
) -> tuple[tuple[str, ...], tuple[str, ...]]:
    """Drop verified zero-scan PTG indexes (CONCURRENTLY) and unused constraints (200ms lock_timeout)."""

    resolved_schema = resolve_ptg2_schema(schema_name)
    quoted_schema = _quote_ident(resolved_schema)
    active_executor = executor or db
    dropped_indexes: list[str] = []
    dropped_constraints: list[str] = []

    candidate_indexes = [
        *PTG2_VERIFIED_REDUNDANT_STANDALONE_INDEXES,
        *(await _droppable_history_indexes(active_executor, schema_name=resolved_schema)),
    ]
    for index_name in candidate_indexes:
        exists_rows = await active_executor.all(
            "SELECT 1 AS present FROM pg_catalog.pg_class AS cls "
            "JOIN pg_catalog.pg_namespace AS ns ON ns.oid = cls.relnamespace "
            "WHERE ns.nspname = :schema_name AND cls.relname = :index_name AND cls.relkind IN ('i', 'I')",
            schema_name=resolved_schema,
            index_name=index_name,
        )
        if not exists_rows:
            continue
        await _run_autocommit_ddl(
            active_executor,
            f"DROP INDEX CONCURRENTLY IF EXISTS {quoted_schema}.{_quote_ident(index_name)}",
            lock_timeout_ms=lock_timeout_ms,
            max_lock_retries=max_lock_retries,
        )
        dropped_indexes.append(index_name)

    for table_name, constraint_name in PTG2_VERIFIED_REDUNDANT_UNIQUE_CONSTRAINTS:
        dropped_idx, dropped_con = await _drop_single_redundant_constraint(
            active_executor,
            schema_name=resolved_schema,
            quoted_schema=quoted_schema,
            table_name=table_name,
            constraint_name=constraint_name,
            lock_timeout_ms=lock_timeout_ms,
            max_lock_retries=max_lock_retries,
        )
        if dropped_idx is not None:
            dropped_indexes.append(dropped_idx)
        if dropped_con is not None:
            dropped_constraints.append(dropped_con)
    return tuple(dropped_indexes), tuple(dropped_constraints)


def _prune_build_pins_sql(quoted_schema: str) -> str:
    """Build SQL that prunes sealed or expired dead build-pin groups and queues non-sealed block GC."""

    return f"""
        WITH doomed_pins AS MATERIALIZED (
            SELECT pin.ctid,
                   pin.block_hash,
                   EXISTS (
                       SELECT 1 FROM {quoted_schema}.ptg2_v3_snapshot_layout AS sealed_layout
                        WHERE sealed_layout.snapshot_key = pin.snapshot_key
                          AND sealed_layout.state = 'sealed'
                   ) AS belongs_to_sealed_layout
              FROM {quoted_schema}.ptg2_block_build_pin AS pin
             WHERE EXISTS (
                       SELECT 1 FROM {quoted_schema}.ptg2_v3_snapshot_layout AS sealed_layout
                        WHERE sealed_layout.snapshot_key = pin.snapshot_key
                          AND sealed_layout.state = 'sealed'
                   )
                OR (
                       NOT EXISTS (
                           SELECT 1 FROM {quoted_schema}.ptg2_block_build_pin AS live_pin
                            WHERE live_pin.snapshot_key = pin.snapshot_key
                              AND live_pin.build_token = pin.build_token
                              AND live_pin.pin_token = pin.pin_token
                              AND live_pin.lease_until > transaction_timestamp()
                       )
                       AND NOT EXISTS (
                           SELECT 1 FROM {quoted_schema}.ptg2_v3_snapshot_layout AS active_build
                            WHERE active_build.snapshot_key = pin.snapshot_key
                              AND active_build.state = 'building'
                              AND active_build.build_token = pin.build_token
                              AND COALESCE(active_build.lease_until, '-infinity'::timestamptz)
                                  > transaction_timestamp()
                       )
                   )
             ORDER BY pin.lease_until, pin.snapshot_key
             LIMIT :batch_rows
               FOR UPDATE OF pin SKIP LOCKED
        ),
        queued_candidates AS (
            INSERT INTO {quoted_schema}.ptg2_v3_gc_candidate AS candidate
                (block_hash, eligible_at, queued_at)
            SELECT DISTINCT doomed.block_hash,
                   transaction_timestamp() + (:grace_seconds * INTERVAL '1 second'),
                   transaction_timestamp()
              FROM doomed_pins AS doomed
              JOIN {quoted_schema}.ptg2_v3_block AS stored_block
                ON stored_block.block_hash = doomed.block_hash
             WHERE NOT doomed.belongs_to_sealed_layout
            ON CONFLICT (block_hash) DO UPDATE
                SET eligible_at = GREATEST(candidate.eligible_at, EXCLUDED.eligible_at)
            RETURNING block_hash
        )
        DELETE FROM {quoted_schema}.ptg2_block_build_pin AS pin
         USING doomed_pins
         WHERE pin.ctid = doomed_pins.ctid
           AND (SELECT COUNT(*) FROM queued_candidates) >= 0
        RETURNING 1
    """


async def _prune_build_pin_batch(
    executor: Any,
    *,
    quoted_schema: str,
    batch_rows: int,
    grace_seconds: int,
    lock_timeout_ms: int,
) -> int:
    """Delete one bounded batch of terminal build pins under transaction-local lock_timeout."""

    async with executor.transaction() as session:
        await _set_local_lock_timeout(session, lock_timeout_ms)
        pin_exists = await session.scalar(
            text("SELECT to_regclass(:pin_rel) IS NOT NULL"),
            {"pin_rel": f"{quoted_schema}.ptg2_block_build_pin"},
        )
        if not bool(pin_exists):
            return 0
        deleted_output = await session.execute(
            text(_prune_build_pins_sql(quoted_schema)),
            {"batch_rows": int(batch_rows), "grace_seconds": int(grace_seconds)},
        )
        return len(deleted_output.all())


async def prune_terminal_block_build_pins_online(
    *,
    schema_name: str | None = None,
    executor: Any | None = None,
    batch_rows: int = DEFAULT_MAINTENANCE_BATCH_ROWS,
    max_batches: int = 250,
    grace_seconds: int = DEFAULT_PIN_GC_GRACE_SECONDS,
    lock_timeout_ms: int = DEFAULT_LOCK_TIMEOUT_MS,
    max_lock_retries: int = DEFAULT_MAX_LOCK_RETRIES,
) -> int:
    """Prune build pins for sealed layouts and expired dead builds in bounded non-blocking batches."""

    resolved_schema = resolve_ptg2_schema(schema_name)
    quoted_schema = _quote_ident(resolved_schema)
    active_executor = executor or db
    checked_batch = max(int(batch_rows), 1)
    total_pruned = 0
    for _ in range(max(int(max_batches), 1)):
        deleted_in_batch = await run_with_lock_timeout_retry(
            lambda: _prune_build_pin_batch(
                active_executor,
                quoted_schema=quoted_schema,
                batch_rows=checked_batch,
                grace_seconds=grace_seconds,
                lock_timeout_ms=lock_timeout_ms,
            ),
            max_retries=max_lock_retries,
        )
        total_pruned += deleted_in_batch
        if deleted_in_batch < checked_batch:
            break
    return total_pruned


async def _invoke_lifecycle_history_delete(
    executor: Any,
    *,
    schema_name: str,
    quoted_schema: str,
    quoted_history: str,
    batch_rows: int,
    building_max_age_seconds: int,
    lock_timeout_ms: int,
) -> None:
    """Invoke delete_ptg_snapshot_history when present for unbound snapshots with layout rows."""

    has_fn_rows = await executor.all(
        "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_proc AS proc "
        "JOIN pg_catalog.pg_namespace AS ns ON ns.oid = proc.pronamespace "
        "WHERE ns.nspname = :schema_name AND proc.proname = 'delete_ptg_snapshot_history') AS has_fn",
        schema_name=schema_name,
    )
    if not has_fn_rows or not bool(row_to_dict(has_fn_rows[0]).get("has_fn")):
        return
    eligible_rows = await executor.all(
        f"SELECT DISTINCT hist.snapshot_key FROM ONLY {quoted_schema}.{quoted_history} AS hist "
        f"JOIN {quoted_schema}.ptg2_v3_snapshot_layout AS layout ON layout.snapshot_key = hist.snapshot_key "
        f"WHERE NOT EXISTS (SELECT 1 FROM {quoted_schema}.ptg2_v3_snapshot_binding AS binding "
        f"WHERE binding.snapshot_key = hist.snapshot_key) ORDER BY hist.snapshot_key LIMIT 64"
    )
    for layout_entry in eligible_rows:
        snap_key = int(row_to_dict(layout_entry)["snapshot_key"])
        try:
            async with executor.transaction() as session:
                await _set_local_lock_timeout(session, lock_timeout_ms)
                await session.execute(
                    text(f"SELECT {quoted_schema}.delete_ptg_snapshot_history(:snap_key, :batch_rows, :max_age, NULL)"),
                    {
                        "snap_key": snap_key,
                        "batch_rows": min(int(batch_rows), 65_536),
                        "max_age": int(building_max_age_seconds),
                    },
                )
        except Exception as exc:
            if is_lock_not_available_error(exc):
                continue
            _logger.exception(
                "delete_ptg_snapshot_history failed for %s snapshot_key=%s",
                quoted_history,
                snap_key,
            )
            raise


async def _delete_orphan_history_batch(
    executor: Any,
    *,
    quoted_schema: str,
    quoted_history: str,
    batch_rows: int,
    lock_timeout_ms: int,
) -> int:
    """Delete one bounded batch of orphan rows from ONLY <table_name>_history when permitted by PostgreSQL."""

    delete_sql = text(
        f"WITH doomed AS MATERIALIZED ("
        f"SELECT hist.ctid FROM ONLY {quoted_schema}.{quoted_history} AS hist "
        f"WHERE NOT EXISTS (SELECT 1 FROM {quoted_schema}.ptg2_v3_snapshot_binding AS binding "
        f"WHERE binding.snapshot_key = hist.snapshot_key) "
        f"AND NOT EXISTS (SELECT 1 FROM {quoted_schema}.ptg2_v3_snapshot_layout AS layout "
        f"WHERE layout.snapshot_key = hist.snapshot_key) "
        f"AND NOT EXISTS (SELECT 1 FROM {quoted_schema}.ptg2_block_build_pin AS pin "
        f"WHERE pin.snapshot_key = hist.snapshot_key AND pin.lease_until > transaction_timestamp()) "
        f"LIMIT :batch_rows FOR UPDATE SKIP LOCKED) "
        f"DELETE FROM ONLY {quoted_schema}.{quoted_history} AS target_hist USING doomed "
        f"WHERE target_hist.ctid = doomed.ctid RETURNING 1"
    )
    try:
        async with executor.transaction() as session:
            await _set_local_lock_timeout(session, lock_timeout_ms)
            deleted_out = await session.execute(delete_sql, {"batch_rows": int(batch_rows)})
            return len(deleted_out.all())
    except Exception as exc:
        if _is_permission_or_privilege_error(exc):
            return 0
        raise


async def _prune_history_table_retired_rows(
    executor: Any,
    *,
    schema_name: str,
    quoted_schema: str,
    history_table: str,
    batch_rows: int,
    building_max_age_seconds: int,
    lock_timeout_ms: int,
    max_lock_retries: int,
) -> int:
    """Prune unreferenced rows from ONLY <table_name>_history in bounded batches."""

    quoted_history = _quote_ident(history_table)
    await _invoke_lifecycle_history_delete(
        executor,
        schema_name=schema_name,
        quoted_schema=quoted_schema,
        quoted_history=quoted_history,
        batch_rows=batch_rows,
        building_max_age_seconds=building_max_age_seconds,
        lock_timeout_ms=lock_timeout_ms,
    )
    pruned_count = 0
    while True:
        deleted_orphans = await run_with_lock_timeout_retry(
            lambda: _delete_orphan_history_batch(
                executor,
                quoted_schema=quoted_schema,
                quoted_history=quoted_history,
                batch_rows=batch_rows,
                lock_timeout_ms=lock_timeout_ms,
            ),
            max_retries=max_lock_retries,
        )
        pruned_count += deleted_orphans
        if deleted_orphans < batch_rows:
            return pruned_count


async def _detach_empty_history_partition(
    executor: Any,
    *,
    quoted_schema: str,
    parent_table: str,
    history_table: str,
    lock_timeout_ms: int,
    max_lock_retries: int,
) -> None:
    """Detach an empty *_history partition CONCURRENTLY (falling back to FINALIZE if pending detach)."""

    base_stmt = (
        f"ALTER TABLE {quoted_schema}.{_quote_ident(parent_table)} "
        f"DETACH PARTITION {quoted_schema}.{_quote_ident(history_table)}"
    )
    try:
        await _run_autocommit_ddl(
            executor,
            f"{base_stmt} CONCURRENTLY",
            lock_timeout_ms=lock_timeout_ms,
            max_lock_retries=max_lock_retries,
        )
    except Exception as exc:
        if "pending detach" not in str(exc).lower():
            raise
        await _run_autocommit_ddl(
            executor,
            f"{base_stmt} FINALIZE",
            lock_timeout_ms=lock_timeout_ms,
            max_lock_retries=max_lock_retries,
        )


async def _prune_and_detach_history_table(
    executor: Any,
    *,
    schema_name: str,
    quoted_schema: str,
    parent_table: str,
    batch_rows: int,
    building_max_age_seconds: int,
    lock_timeout_ms: int,
    max_lock_retries: int,
) -> tuple[int, str | None]:
    """Prune retired rows for one *_history table and CONCURRENTLY detach it when empty."""

    history_table = f"{parent_table}_history"
    state_rows = await executor.all(
        "SELECT hist.relispartition AS is_attached, parent.oid IS NOT NULL AS has_parent "
        "FROM pg_catalog.pg_class AS hist JOIN pg_catalog.pg_namespace AS ns ON ns.oid = hist.relnamespace "
        "LEFT JOIN pg_catalog.pg_class AS parent ON parent.relnamespace = ns.oid AND parent.relname = :parent_table "
        "WHERE ns.nspname = :schema_name AND hist.relname = :history_table AND hist.relkind = 'r'",
        schema_name=schema_name,
        parent_table=parent_table,
        history_table=history_table,
    )
    if not state_rows:
        return 0, None
    state_by_field = row_to_dict(state_rows[0])
    pruned_rows = await _prune_history_table_retired_rows(
        executor,
        schema_name=schema_name,
        quoted_schema=quoted_schema,
        history_table=history_table,
        batch_rows=batch_rows,
        building_max_age_seconds=building_max_age_seconds,
        lock_timeout_ms=lock_timeout_ms,
        max_lock_retries=max_lock_retries,
    )
    live_rows = await executor.all(
        f"SELECT EXISTS (SELECT 1 FROM ONLY {quoted_schema}.{_quote_ident(history_table)} LIMIT 1) AS has_rows"
    )
    if live_rows and bool(row_to_dict(live_rows[0]).get("has_rows")):
        return pruned_rows, None
    if bool(state_by_field.get("is_attached")) and bool(state_by_field.get("has_parent")):
        await _detach_empty_history_partition(
            executor,
            quoted_schema=quoted_schema,
            parent_table=parent_table,
            history_table=history_table,
            lock_timeout_ms=lock_timeout_ms,
            max_lock_retries=max_lock_retries,
        )
        return pruned_rows, history_table
    return pruned_rows, None


async def prune_retired_history_partitions_online(
    *,
    schema_name: str | None = None,
    executor: Any | None = None,
    batch_rows: int = DEFAULT_MAINTENANCE_BATCH_ROWS,
    building_max_age_seconds: int = DEFAULT_BUILDING_MAX_AGE_SECONDS,
    lock_timeout_ms: int = DEFAULT_LOCK_TIMEOUT_MS,
    max_lock_retries: int = DEFAULT_MAX_LOCK_RETRIES,
) -> tuple[int, tuple[str, ...], tuple[str, ...]]:
    """Prune retired rows in *_history tables, CONCURRENTLY detach empty ones, and drop ptg_history_index_*."""

    resolved_schema = resolve_ptg2_schema(schema_name)
    quoted_schema = _quote_ident(resolved_schema)
    active_executor = executor or db
    checked_batch = max(int(batch_rows), 1)
    total_pruned_rows = 0
    detached_tables: list[str] = []

    for parent_table in PTG2_HISTORY_PARENT_TABLES:
        pruned_rows, detached_name = await _prune_and_detach_history_table(
            active_executor,
            schema_name=resolved_schema,
            quoted_schema=quoted_schema,
            parent_table=parent_table,
            batch_rows=checked_batch,
            building_max_age_seconds=building_max_age_seconds,
            lock_timeout_ms=lock_timeout_ms,
            max_lock_retries=max_lock_retries,
        )
        total_pruned_rows += pruned_rows
        if detached_name is not None:
            detached_tables.append(detached_name)

    dropped_indexes, _ = await drop_verified_redundant_indexes_online(
        schema_name=resolved_schema,
        executor=active_executor,
        lock_timeout_ms=lock_timeout_ms,
        max_lock_retries=max_lock_retries,
    )
    return total_pruned_rows, tuple(detached_tables), dropped_indexes


def _witness_binding_predicate_sql(
    quoted_schema: str,
    avail_by_field: dict[str, Any],
    *,
    include_superseded_published: bool,
) -> str:
    """Build the SQL predicate selecting witness rows eligible for safe pruning."""

    if not include_superseded_published:
        return (
            f"NOT EXISTS (SELECT 1 FROM {quoted_schema}.ptg2_v3_snapshot_binding AS binding "
            f"WHERE binding.snapshot_key = witness.snapshot_key)"
        )
    guards = [
        f"NOT EXISTS (SELECT 1 FROM {quoted_schema}.ptg2_v3_snapshot_binding AS binding "
        f"JOIN {quoted_schema}.ptg2_snapshot AS snap ON snap.snapshot_id = binding.snapshot_id "
        f"WHERE binding.snapshot_key = witness.snapshot_key "
        f"AND snap.status IN ('pending', 'running', 'building', 'validated'))"
    ]
    pointer_specs = (
        ("has_current_src", "ptg2_current_source_snapshot", True),
        ("has_current_plan", "ptg2_current_plan_source", True),
        ("has_current_snap", "ptg2_current_snapshot", True),
        ("has_snap_pin", "ptg2_snapshot_pin", False),
        ("has_release_pin", "plan_release_snapshot_pin", False),
        ("has_release_bind", "plan_release_snapshot_binding", False),
    )
    for flag_name, pointer_table, has_prev_col in pointer_specs:
        if not bool(avail_by_field.get(flag_name)):
            continue
        join_cond = (
            "ptr.snapshot_id = binding.snapshot_id OR ptr.previous_snapshot_id = binding.snapshot_id"
            if has_prev_col
            else "ptr.snapshot_id = binding.snapshot_id"
        )
        guards.append(
            f"NOT EXISTS (SELECT 1 FROM {quoted_schema}.ptg2_v3_snapshot_binding AS binding "
            f"JOIN {quoted_schema}.{pointer_table} AS ptr ON ({join_cond}) "
            f"WHERE binding.snapshot_key = witness.snapshot_key)"
        )
    return " AND ".join(guards)


async def _delete_witness_batch(
    executor: Any,
    *,
    quoted_schema: str,
    binding_predicate: str,
    has_part_table: bool,
    batch_snapshots: int,
    lock_timeout_ms: int,
) -> int:
    """Delete one bounded batch of retired source audit witnesses and their parts."""

    select_sql = text(
        f"SELECT witness.snapshot_key FROM {quoted_schema}.ptg2_v3_source_audit_witness AS witness "
        f"WHERE {binding_predicate} AND NOT EXISTS ("
        f"SELECT 1 FROM {quoted_schema}.ptg2_v3_snapshot_layout AS layout "
        f"WHERE layout.snapshot_key = witness.snapshot_key AND layout.state = 'building' "
        f"AND COALESCE(layout.lease_until, '-infinity'::timestamptz) > transaction_timestamp()) "
        f"ORDER BY witness.snapshot_key LIMIT :batch_snapshots FOR UPDATE OF witness SKIP LOCKED"
    )
    async with executor.transaction() as session:
        await _set_local_lock_timeout(session, lock_timeout_ms)
        selected_out = await session.execute(select_sql, {"batch_snapshots": batch_snapshots})
        snapshot_keys = [int(key_row[0]) for key_row in selected_out.all()]
        if not snapshot_keys:
            return 0
        if has_part_table:
            await session.execute(
                text(
                    f"DELETE FROM {quoted_schema}.ptg2_v3_source_audit_witness_part "
                    "WHERE snapshot_key = ANY(CAST(:keys AS bigint[]))"
                ),
                {"keys": snapshot_keys},
            )
        del_parent = await session.execute(
            text(
                f"DELETE FROM {quoted_schema}.ptg2_v3_source_audit_witness "
                "WHERE snapshot_key = ANY(CAST(:keys AS bigint[])) RETURNING snapshot_key"
            ),
            {"keys": snapshot_keys},
        )
        return len(del_parent.all())


async def prune_retired_source_audit_witnesses_online(
    *,
    schema_name: str | None = None,
    executor: Any | None = None,
    batch_snapshots: int = 32,
    include_superseded_published: bool = False,
    lock_timeout_ms: int = DEFAULT_LOCK_TIMEOUT_MS,
    max_lock_retries: int = DEFAULT_MAX_LOCK_RETRIES,
) -> int:
    """Prune 26MB/row source audit witnesses for unbound layouts (and optionally superseded non-pinned snapshots)."""

    resolved_schema = resolve_ptg2_schema(schema_name)
    quoted_schema = _quote_ident(resolved_schema)
    active_executor = executor or db
    checked_batch = max(int(batch_snapshots), 1)
    avail_rows = await active_executor.all(
        "SELECT to_regclass(:witness_rel) IS NOT NULL AS has_witness, "
        "to_regclass(:part_rel) IS NOT NULL AS has_part, "
        "to_regclass(:current_src_rel) IS NOT NULL AS has_current_src, "
        "to_regclass(:current_plan_rel) IS NOT NULL AS has_current_plan, "
        "to_regclass(:current_snap_rel) IS NOT NULL AS has_current_snap, "
        "to_regclass(:snap_pin_rel) IS NOT NULL AS has_snap_pin, "
        "to_regclass(:release_pin_rel) IS NOT NULL AS has_release_pin, "
        "to_regclass(:release_bind_rel) IS NOT NULL AS has_release_bind",
        witness_rel=f"{quoted_schema}.ptg2_v3_source_audit_witness",
        part_rel=f"{quoted_schema}.ptg2_v3_source_audit_witness_part",
        current_src_rel=f"{quoted_schema}.ptg2_current_source_snapshot",
        current_plan_rel=f"{quoted_schema}.ptg2_current_plan_source",
        current_snap_rel=f"{quoted_schema}.ptg2_current_snapshot",
        snap_pin_rel=f"{quoted_schema}.ptg2_snapshot_pin",
        release_pin_rel=f"{quoted_schema}.plan_release_snapshot_pin",
        release_bind_rel=f"{quoted_schema}.plan_release_snapshot_binding",
    )
    avail_by_field = row_to_dict(avail_rows[0]) if avail_rows else {}
    if not bool(avail_by_field.get("has_witness")):
        return 0
    binding_predicate = _witness_binding_predicate_sql(
        quoted_schema,
        avail_by_field,
        include_superseded_published=include_superseded_published,
    )
    has_part_table = bool(avail_by_field.get("has_part"))
    total_deleted = 0
    while True:
        batch_deleted = await run_with_lock_timeout_retry(
            lambda: _delete_witness_batch(
                active_executor,
                quoted_schema=quoted_schema,
                binding_predicate=binding_predicate,
                has_part_table=has_part_table,
                batch_snapshots=checked_batch,
                lock_timeout_ms=lock_timeout_ms,
            ),
            max_retries=max_lock_retries,
        )
        total_deleted += batch_deleted
        if batch_deleted < checked_batch:
            return total_deleted


async def run_ptg2_storage_maintenance(
    *,
    schema_name: str | None = None,
    executor: Any | None = None,
    batch_rows: int = DEFAULT_MAINTENANCE_BATCH_ROWS,
    lock_timeout_ms: int = DEFAULT_LOCK_TIMEOUT_MS,
    max_lock_retries: int = DEFAULT_MAX_LOCK_RETRIES,
    include_superseded_witnesses: bool = False,
) -> PTG2StorageMaintenanceReport:
    """Execute the full non-blocking PTG storage, index cleanup, and retention maintenance pass."""

    resolved_schema = resolve_ptg2_schema(schema_name)
    active_executor = executor or db
    updated_storage = await apply_external_storage_nonblocking(
        schema_name=resolved_schema,
        executor=active_executor,
        lock_timeout_ms=lock_timeout_ms,
        max_lock_retries=max_lock_retries,
    )
    dropped_indexes, dropped_constraints = await drop_verified_redundant_indexes_online(
        schema_name=resolved_schema,
        executor=active_executor,
        lock_timeout_ms=lock_timeout_ms,
        max_lock_retries=max_lock_retries,
    )
    pruned_pins = await prune_terminal_block_build_pins_online(
        schema_name=resolved_schema,
        executor=active_executor,
        batch_rows=batch_rows,
        lock_timeout_ms=lock_timeout_ms,
        max_lock_retries=max_lock_retries,
    )
    pruned_history, detached_history, extra_dropped_indexes = await prune_retired_history_partitions_online(
        schema_name=resolved_schema,
        executor=active_executor,
        batch_rows=batch_rows,
        lock_timeout_ms=lock_timeout_ms,
        max_lock_retries=max_lock_retries,
    )
    pruned_witnesses = await prune_retired_source_audit_witnesses_online(
        schema_name=resolved_schema,
        executor=active_executor,
        include_superseded_published=include_superseded_witnesses,
        lock_timeout_ms=lock_timeout_ms,
        max_lock_retries=max_lock_retries,
    )
    all_dropped_indexes = tuple(dict.fromkeys([*dropped_indexes, *extra_dropped_indexes]))
    return PTG2StorageMaintenanceReport(
        schema_name=resolved_schema,
        external_storage_columns_updated=updated_storage,
        dropped_indexes=all_dropped_indexes,
        dropped_constraints=dropped_constraints,
        pruned_build_pins=pruned_pins,
        pruned_history_rows=pruned_history,
        detached_empty_history_tables=detached_history,
        pruned_witness_snapshots=pruned_witnesses,
    )


def _build_cli_parser() -> argparse.ArgumentParser:
    """Configure command-line flags for non-blocking PTG storage maintenance."""

    parser = argparse.ArgumentParser(description="Non-blocking PTG storage maintenance and code compaction.")
    parser.add_argument("--schema", default=None, help="Target PostgreSQL schema (default: HLTHPRT_DB_SCHEMA or mrf).")
    parser.add_argument("--batch-rows", type=int, default=DEFAULT_MAINTENANCE_BATCH_ROWS)
    parser.add_argument("--lock-timeout-ms", type=int, default=DEFAULT_LOCK_TIMEOUT_MS)
    parser.add_argument("--compact-snapshots", type=int, default=0, help="Compact up to N sealed snapshots online.")
    parser.add_argument(
        "--retain-legacy-code-rows",
        action="store_true",
        help="Keep legacy ptg2_v3_code rows after compacting snapshots (for rolling dual-read deploy).",
    )
    parser.add_argument(
        "--prune-superseded-witnesses",
        action="store_true",
        help="Also prune source audit witnesses for superseded non-pinned published snapshots.",
    )
    return parser


async def _cli_async_entry(parsed_args: argparse.Namespace) -> dict[str, Any]:
    """Run non-blocking storage maintenance and optional snapshot code compaction."""

    report = await run_ptg2_storage_maintenance(
        schema_name=parsed_args.schema,
        batch_rows=parsed_args.batch_rows,
        lock_timeout_ms=parsed_args.lock_timeout_ms,
        include_superseded_witnesses=bool(parsed_args.prune_superseded_witnesses),
    )
    output_by_field: dict[str, Any] = {"maintenance": asdict(report)}
    if int(parsed_args.compact_snapshots) > 0:
        compacted = await compact_eligible_snapshots_online(
            schema_name=parsed_args.schema,
            max_snapshots=int(parsed_args.compact_snapshots),
            batch_rows=int(parsed_args.batch_rows),
            lock_timeout_ms=int(parsed_args.lock_timeout_ms),
            reclaim_legacy_rows=not bool(parsed_args.retain_legacy_code_rows),
        )
        output_by_field["compacted_snapshots"] = [asdict(item_out) for item_out in compacted]
    return output_by_field


def cli_main() -> int:
    """CLI entrypoint for non-blocking PTG storage maintenance."""

    parsed_args = _build_cli_parser().parse_args()
    summary_by_field = asyncio.run(_cli_async_entry(parsed_args))
    print(json.dumps(summary_by_field, indent=2, sort_keys=True))
    return 0


__all__ = [
    "DEFAULT_BUILDING_MAX_AGE_SECONDS",
    "DEFAULT_MAINTENANCE_BATCH_ROWS",
    "DEFAULT_PIN_GC_GRACE_SECONDS",
    "PTG2StorageMaintenanceReport",
    "PTG2_EXTERNAL_STORAGE_TARGETS",
    "PTG2_HISTORY_PARENT_TABLES",
    "PTG2_VERIFIED_REDUNDANT_STANDALONE_INDEXES",
    "PTG2_VERIFIED_REDUNDANT_UNIQUE_CONSTRAINTS",
    "apply_external_storage_nonblocking",
    "cli_main",
    "drop_verified_redundant_indexes_online",
    "prune_retired_history_partitions_online",
    "prune_retired_source_audit_witnesses_online",
    "prune_terminal_block_build_pins_online",
    "run_ptg2_storage_maintenance",
]


if __name__ == "__main__":
    raise SystemExit(cli_main())

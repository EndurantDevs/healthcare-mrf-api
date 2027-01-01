# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Deferred corroboration score-table preparation, ownership, and fallback materialization."""

from __future__ import annotations

from collections.abc import Sequence
from pathlib import Path
from typing import Any
from uuid import uuid4

from process import address_corroboration_scoring as scoring
from process import entity_address_scratch_cleanup as scratch_cleanup
from process.addresses.compat import unified_module
from process.addresses.runtime import sql_literal
from process.entity_address_cutover_contract import preserve_transaction_sql_settings
from process.uhc_flex_practitioner_async_safety import drain_operation

VIRTUAL_ONLY_SCORE_DEFAULTS: dict[str, str] = {
    "confidence_score": "0::smallint",
    "confidence_tier": "1::smallint",
    "distinct_payer_count": "0::int",
    "distinct_fhir_payer_count": "0::int",
    "distinct_mrf_only_payer_count": "0::int",
    "fhir_payer_credit": "0.0::numeric(6,2)",
    "mrf_only_payer_credit": "0.0::numeric(6,2)",
    "global_logit": "-15.0::double precision",
    "payer_positive_logits": "'{}'::jsonb",
}

_DEFERRED_UPDATE_SETTING_NAMES = ("lock_timeout", "synchronous_commit", "work_mem", "jit")


def _active_ledgers(context: dict[str, Any] | None) -> tuple[Any, ...]:
    ledgers: list[Any] = []
    for candidate in (scratch_cleanup.context_ledger(context), scratch_cleanup.current_ledger()):
        if candidate is not None and candidate not in ledgers:
            ledgers.append(candidate)
    return tuple(ledgers)


def register_deferred_score_owner(
    db_schema: str,
    load_table: str,
    context: dict[str, Any] | None,
    *,
    enforce_virtual_only: bool,
) -> None:
    """Attach ownership of a deferred cs_load table to context and active scratch ledgers."""
    scoring._validate_identifier(db_schema, "db_schema")
    scoring._validate_identifier(load_table, "load_table")
    native_mod = unified_module()
    for ledger in _active_ledgers(context):
        ledger.register(native_mod, db_schema, load_table, role="helper")
    if context is not None:
        context["deferred_corroboration_score_table"] = load_table
        context["deferred_corroboration_score_schema"] = db_schema
        context["deferred_corroboration_enforce_virtual_only"] = bool(enforce_virtual_only)


def retire_deferred_score_owner(
    db_schema: str,
    load_table: str | None,
    context: dict[str, Any] | None,
) -> None:
    """Retire ownership of a deferred cs_load table after apply or cleanup so it is never dropped twice."""
    if load_table:
        for ledger in _active_ledgers(context):
            ledger.retire(db_schema, load_table)
    if context is not None and (load_table is None or context.get("deferred_corroboration_score_table") == load_table):
        context.pop("deferred_corroboration_score_table", None)
        context.pop("deferred_corroboration_score_schema", None)
        context.pop("deferred_corroboration_enforce_virtual_only", None)


async def cleanup_deferred_score_table(
    database: Any,
    db_schema: str,
    context: dict[str, Any] | None,
) -> None:
    """Drop and retire any deferred cs_load table still owned by context on failure or cancellation."""
    if not isinstance(context, dict):
        return
    load_table = str(context.get("deferred_corroboration_score_table") or "").strip()
    if not load_table:
        return
    table_schema = str(context.get("deferred_corroboration_score_schema") or db_schema or "").strip()
    if not table_schema:
        return
    from process import address_corroboration_parallel_io as parallel_io

    try:
        await drain_operation(
            parallel_io._drop_scratch_tables(database, table_schema, (load_table,)),
            preserve_cancellation=True,
        )
    finally:
        retire_deferred_score_owner(table_schema, load_table, context)


async def _has_stage_column(raw_conn: Any, db_schema: str, stage_table: str, column_name: str) -> bool:
    return bool(
        await raw_conn.fetchval(
            "SELECT EXISTS (SELECT 1 FROM information_schema.columns "
            "WHERE table_schema = $1 AND table_name = $2 AND column_name = $3)",
            db_schema,
            stage_table,
            column_name,
        )
    )


async def _has_stage_column_in_tx(database: Any, db_schema: str, stage_table: str, column_name: str) -> bool:
    return bool(
        await database.scalar(
            f"SELECT EXISTS (SELECT 1 FROM information_schema.columns "
            f"WHERE table_schema = {sql_literal(db_schema)} "
            f"AND table_name = {sql_literal(stage_table)} "
            f"AND column_name = {sql_literal(column_name)})"
        )
    )


def _virtual_only_zero_sql(db_schema: str, stage_table: str, *, has_logits: bool) -> str:
    assignments = [
        f"{col} = {expr}"
        for col, expr in VIRTUAL_ONLY_SCORE_DEFAULTS.items()
        if col != "payer_positive_logits" or has_logits
    ]
    return f"UPDATE {db_schema}.{stage_table} SET {', '.join(assignments)} WHERE COALESCE(is_telehealth_only, false)"


async def _zero_virtual_only_stage_rows(raw_conn: Any, db_schema: str, stage_table: str, *, has_logits: bool) -> None:
    if not await _has_stage_column(raw_conn, db_schema, stage_table, "is_telehealth_only"):
        return
    await raw_conn.execute(_virtual_only_zero_sql(db_schema, stage_table, has_logits=has_logits))


async def _apply_deferred_in_active_tx(
    database: Any,
    db_schema: str,
    stage_table: str,
    load_table: str,
    *,
    enforce_virtual_only: bool,
    worker_lock_timeout: str,
) -> None:
    async with preserve_transaction_sql_settings(database, _DEFERRED_UPDATE_SETTING_NAMES, sql_literal):
        await database.status(f"SET LOCAL lock_timeout = {sql_literal(worker_lock_timeout)};")
        await database.status("SET LOCAL synchronous_commit = off;")
        await database.status("SET LOCAL work_mem = '512MB';")
        await database.status("SET LOCAL jit = off;")
        has_logits = await _has_stage_column_in_tx(database, db_schema, stage_table, "payer_positive_logits")
        await database.status(
            scoring.apply_score_load_table_sql(
                db_schema,
                stage_table,
                load_table,
                load_schema=db_schema,
                has_payer_logits_column=has_logits,
            )
        )
        if enforce_virtual_only and await _has_stage_column_in_tx(
            database, db_schema, stage_table, "is_telehealth_only"
        ):
            await database.status(_virtual_only_zero_sql(db_schema, stage_table, has_logits=has_logits))


async def prepare_deferred_score_table(
    database: Any,
    db_schema: str,
    stage_table: str,
    score_files: Sequence[Path],
    *,
    expected_rows: int,
    worker_budget: int,
) -> str:
    """Load, index, and orphan-check Rust scores without rewriting stage_table yet."""
    from process import address_corroboration_parallel_io as parallel_io

    load_table = f"cs_load_{uuid4().hex[:12]}"
    created_tables: list[str] = []
    is_retained = False
    try:
        await parallel_io._load_and_index_score_table(
            database,
            db_schema,
            load_table,
            score_files,
            expected_rows=expected_rows,
            worker_budget=worker_budget,
            created_tables=created_tables,
        )
        async with database.acquire_driver() as check_conn:
            async with check_conn.transaction():
                await check_conn.execute(parallel_io._DISABLE_COORDINATOR_TIMEOUTS_SQL)
                await check_conn.execute(f"LOCK TABLE {db_schema}.{stage_table} IN ACCESS SHARE MODE NOWAIT")
                if await parallel_io._has_orphan_score_rows(check_conn, db_schema, load_table, stage_table):
                    raise RuntimeError("Corroboration score apply found orphan location_key rows absent from stage.")
        is_retained = True
        return load_table
    finally:
        if not is_retained:
            await drain_operation(
                parallel_io._drop_scratch_tables(database, db_schema, created_tables),
                preserve_cancellation=True,
            )


async def apply_deferred_score_table(
    database: Any,
    db_schema: str,
    stage_table: str,
    load_table: str,
    *,
    enforce_virtual_only: bool = False,
    cleanup_temp_tables: list[str] | None = None,
    context: dict[str, Any] | None = None,
) -> None:
    """Materialize a deferred cs_load table into stage_table on the owning transaction or a pooled driver."""
    from process import address_corroboration_parallel_io as parallel_io

    scoring._validate_identifier(db_schema, "db_schema")
    scoring._validate_identifier(stage_table, "stage_table")
    scoring._validate_identifier(load_table, "load_table")
    tx_binding = getattr(database, "_transaction_binding", None)
    has_active_tx = callable(tx_binding) and tx_binding() is not None
    if has_active_tx:
        if cleanup_temp_tables is not None and load_table not in cleanup_temp_tables:
            cleanup_temp_tables.append(load_table)
        await _apply_deferred_in_active_tx(
            database,
            db_schema,
            stage_table,
            load_table,
            enforce_virtual_only=enforce_virtual_only,
            worker_lock_timeout=parallel_io._WORKER_LOCK_TIMEOUT,
        )
        if cleanup_temp_tables is None:
            await database.status(f"DROP TABLE IF EXISTS {db_schema}.{load_table};")
            retire_deferred_score_owner(db_schema, load_table, context)
        return
    try:
        async with database.acquire_driver() as raw_conn:
            async with raw_conn.transaction():
                await raw_conn.execute(f"SET LOCAL lock_timeout = '{parallel_io._WORKER_LOCK_TIMEOUT}'")
                await raw_conn.execute("SET LOCAL synchronous_commit = off")
                await raw_conn.execute("SET LOCAL work_mem = '512MB'")
                await raw_conn.execute("SET LOCAL jit = off")
                has_logits = await _has_stage_column(raw_conn, db_schema, stage_table, "payer_positive_logits")
                await raw_conn.execute(
                    scoring.apply_score_load_table_sql(
                        db_schema,
                        stage_table,
                        load_table,
                        load_schema=db_schema,
                        has_payer_logits_column=has_logits,
                    )
                )
                if enforce_virtual_only:
                    await _zero_virtual_only_stage_rows(raw_conn, db_schema, stage_table, has_logits=has_logits)
    finally:
        await drain_operation(
            parallel_io._drop_scratch_tables(database, db_schema, (load_table,)),
            preserve_cancellation=True,
        )
        retire_deferred_score_owner(db_schema, load_table, context)


async def prepare_deferred_scores_fast(
    database: Any,
    db_schema: str,
    stage_table: str,
    score_files: Sequence[Path],
    *,
    expected_rows: int,
    enforce_virtual_only: bool = False,
) -> Any:
    """Try deferring stage rewrite into a validated cs_load table for merged geo COPY FREEZE."""
    from process import address_corroboration_parallel_io as parallel_io

    requested_workers = max(1, min(16, parallel_io._DEFAULT_MAX_APPLY_WORKERS))
    worker_budget = min(
        parallel_io._pool_worker_budget(database, requested_workers),
        max(0, parallel_io._available_pool_connections(database) - 1),
    )
    if not (parallel_io._can_use_parallel_pool(database) and worker_budget >= 2):
        return None
    async with database.acquire_driver() as probe_conn:
        stage_columns = await parallel_io._stage_rewrite_columns(probe_conn, db_schema, stage_table)
    if stage_columns is None:
        return None
    load_table = await prepare_deferred_score_table(
        database,
        db_schema,
        stage_table,
        score_files,
        expected_rows=expected_rows,
        worker_budget=worker_budget,
    )
    return parallel_io.ScoreApplyOutcome(
        virtual_only_scores_enforced=enforce_virtual_only and "is_telehealth_only" in stage_columns,
        deferred_score_table=load_table,
    )

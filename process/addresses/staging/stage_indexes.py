# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Pre-cutover stage index, inference index, and primary-key DDL helpers."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Iterable
from contextlib import AsyncExitStack
from dataclasses import dataclass
from functools import partial
from typing import Any

from db.models import EntityAddressUnified, db
from process import entity_address_candidate_preparation as candidate_preparation
from process import entity_address_post_stage_fast as post_stage_fast
from process import entity_address_preparation_admission as preparation_admission
from process.addresses.compat import unified_logger, unified_override
from process.addresses.constants import DEFAULT_SQL_MAINTENANCE_WORK_MEM, DEFAULT_STAGE_INDEX_CONCURRENCY
from process.addresses.runtime import archived_identifier, env_int, invoke_sql_phase, sql_literal
from process.addresses.staging.profiles import (
    is_stage_index_enabled,
    stage_index_name,
    stage_index_profile,
)
from process.entity_address_cutover_contract import postgres_sqlstate
from process.live_progress import write_phase_progress as _emit_phase_progress

__all__ = (
    "_ENSURE_STAGE_PRIMARY_KEY_SQL",
    "_StageIndexProgress",
    "build_guarded_stage_index",
    "build_stage_index",
    "create_stage_indexes",
    "drop_stage_primary_key_sql",
    "ensure_stage_primary_key",
    "ensure_stage_primary_key_sql",
    "is_postgis_unavailable_error",
    "prepare_inference_stage_indexes",
    "report_stage_index_progress",
    "require_geo_taxonomy_index",
    "required_geo_taxonomy_index_sql",
    "run_stage_index_statements",
    "stage_index_statements",
)


_MAX_EVIDENCE_INDEX_SLOTS = 3
_MAX_NON_GIST_INDEX_SLOTS = 5
_HEAVY_STAGE_INDEX_ORDER = (
    "location_key",
    "serving_office_page",
    "service_coalesced_npi",
    "service_plans_network_array",
    "service_phone_lookup_npi",
    "service_phone_digits_npi",
    "service_phone_number_npi",
    "service_address_key_npi",
    "service_premise_key_npi",
    "serving_zip5_npi",
    "serving_zip5_taxonomy",
    "entity",
    "address_key",
    "premise_key",
    "service_scored_npi",
    "npi",
    "coalesced_npi",
    "address_sources",
    "canonical_network_ids",
    "taxonomy_plans_network",
    "geo_bbox",
    "geo_primary_bbox",
    "source_run_id",
    "source_id",
)
_HEAVY_STAGE_INDEX_RANK = {name: rank for rank, name in enumerate(_HEAVY_STAGE_INDEX_ORDER)}


def _stage_index_lpt_sort_key(entry: tuple[str, str]) -> tuple[int, int]:
    """Order stage indexes largest-first with GiST builds leading in declaration order."""
    index_name, statement = entry
    if " USING gist " in statement:
        return (0, 0)
    if index_name in _HEAVY_STAGE_INDEX_RANK:
        return (1, _HEAVY_STAGE_INDEX_RANK[index_name])
    return (2, 0)


def _stage_index_statement_settings(
    admission: Any,
    active_db: Any,
    *,
    is_gist: bool,
    non_gist_slots: int,
) -> tuple[tuple[str, str], ...]:
    """Return non-starving maintenance worker and sort-memory tuning for ordinary live builds."""
    if (
        admission._ADMISSION.get() is not None
        or getattr(active_db, "engine", None) is None
        or post_stage_fast._has_monkeypatched_db_methods(active_db)
    ):
        return ()
    has_default_maint_mem = dict(admission.native_sql_settings()).get("maintenance_work_mem") == (
        DEFAULT_SQL_MAINTENANCE_WORK_MEM
    )
    if is_gist:
        return (
            (("maintenance_work_mem", "4GB"), ("max_parallel_maintenance_workers", "0"))
            if has_default_maint_mem
            else (("max_parallel_maintenance_workers", "0"),)
        )
    if non_gist_slots <= _MAX_EVIDENCE_INDEX_SLOTS:
        workers, target_mem = "4", "6GB"
    else:
        workers, target_mem = "3", "4GB"
    if has_default_maint_mem:
        return (("maintenance_work_mem", target_mem), ("max_parallel_maintenance_workers", workers))
    return (("max_parallel_maintenance_workers", workers),)


def stage_index_statements(
    stage_cls: Any,
    db_schema: str,
    indexes: list[dict[str, Any]],
    phase_context: dict[str, Any],
) -> list[tuple[str, str]]:
    """Build enabled stage-index statements and record skipped indexes."""
    enabled_check = unified_override("_is_stage_index_enabled", is_stage_index_enabled)
    statements: list[tuple[str, str]] = []
    for index in indexes:
        raw_elements = index.get("index_elements")
        if raw_elements is None:
            raise TypeError("stage index specification requires index_elements")
        index_name = index.get("name", "_".join(raw_elements))
        if not phase_context.get("complete_stage_indexes") and not enabled_check(stage_cls, index):
            skipped_indexes = phase_context.setdefault("skipped_stage_indexes", [])
            skipped_indexes.append(f"{stage_cls.__tablename__}.{index_name}")
            continue
        using = f"USING {index.get('using')} " if index.get("using") else ""
        include = f" INCLUDE ({', '.join(index.get('include') or ())})" if index.get("include") else ""
        with_clause = f" WITH ({', '.join(index.get('with') or ())})" if index.get("with") else ""
        where = f" WHERE {index.get('where')}" if index.get("where") else ""
        stmt = (
            f"CREATE INDEX IF NOT EXISTS "
            f"{stage_index_name(stage_cls.__tablename__, index_name)} "
            f"ON {db_schema}.{stage_cls.__tablename__} {using}"
            f"({', '.join(raw_elements)}){include}{with_clause}{where};"
        )
        statements.append((index_name, stmt))
    # Start GiST and heaviest B-tree/GIN builds first so long tails do not finish alone.
    return sorted(statements, key=_stage_index_lpt_sort_key)


def is_postgis_unavailable_error(exc: Exception) -> bool:
    """Return whether a database exception indicates PostGIS is unavailable."""
    sqlstate_fn = unified_override("postgres_sqlstate", postgres_sqlstate)
    root_error = getattr(exc, "orig", None) or getattr(exc, "__cause__", None) or exc
    message = str(root_error).lower()
    sqlstate = sqlstate_fn(exc)
    mentions_postgis = any(term in message for term in ("st_makepoint", "geography", "postgis"))
    explicitly_missing = any(
        term in message
        for term in (
            "does not exist",
            "no such function",
            "no such type",
            "postgis is unavailable",
            "postgis unavailable",
        )
    )
    return mentions_postgis and (sqlstate in {"42704", "42883"} or explicitly_missing)


@dataclass
class _StageIndexProgress:
    run_id: str
    total: int
    lock: asyncio.Lock
    completed: int = 0


async def report_stage_index_progress(
    progress: _StageIndexProgress | None,
    index_name: str,
    *,
    completed: bool,
) -> None:
    """Emit serialized start or completion progress for one stage index."""
    if progress is None:
        return
    emit_phase = unified_override("_emit_phase_progress", _emit_phase_progress)
    async with progress.lock:
        progress.completed += int(completed)
        await emit_phase(
            progress.run_id,
            "entity-address-unified indexing stage",
            unit="indexes",
            done=progress.completed,
            total=progress.total,
            message=f"{'finished' if completed else 'building'} {index_name}; "
            f"{progress.completed}/{progress.total} indexes finished",
        )


async def build_stage_index(
    index_name: str,
    statement: str,
    phase_context: dict[str, Any],
    postgis_skipped_indexes: list[str],
    progress: _StageIndexProgress | None = None,
    *,
    statement_settings: tuple[tuple[str, str], ...] = (),
) -> None:
    """Build one stage index while retaining timing and PostGIS fallback."""
    await report_stage_index_progress(progress, index_name, completed=False)
    started_at = time.time()
    is_completed = False
    cand_prep = unified_override("candidate_preparation", candidate_preparation)
    admission = unified_override("preparation_admission", preparation_admission)
    postgis_check = unified_override("_is_postgis_unavailable_error", is_postgis_unavailable_error)
    execute = partial(admission.tuned_status, statement_settings=statement_settings) if statement_settings else None
    try:
        await invoke_sql_phase(
            statement,
            context=phase_context,
            phase="entity-address-unified indexing stage",
            execute=execute,
        )
        is_completed = True
    except Exception as exc:
        if cand_prep.current() is None and postgis_check(exc):
            unified_logger().warning(
                "Skipping geo index %s because PostGIS is unavailable in current DB: %s",
                index_name,
                exc,
            )
            postgis_skipped_indexes.append(index_name)
            is_completed = True
            return
        raise
    finally:
        finished_at = time.time()
        timings = phase_context.setdefault("stage_index_timings", [])
        timings.append(
            {
                "index": index_name,
                "seconds": round(finished_at - started_at, 3),
                "started_at": round(started_at, 6),
                "finished_at": round(finished_at, 6),
            }
        )
        if is_completed:
            await report_stage_index_progress(progress, index_name, completed=True)


async def build_guarded_stage_index(
    index_statement: tuple[str, str],
    phase_context: dict[str, Any],
    postgis_skipped_indexes: list[str],
    semaphore: asyncio.Semaphore,
    progress: _StageIndexProgress | None = None,
    *,
    statement_settings: tuple[tuple[str, str], ...] = (),
    pool_semaphore: asyncio.Semaphore | None = None,
) -> None:
    """Build one stage index inside the configured total and optional pool bounds."""
    build_fn = unified_override("_build_stage_index", build_stage_index)
    async with AsyncExitStack() as stack:
        if pool_semaphore is not None:
            await stack.enter_async_context(pool_semaphore)
        await stack.enter_async_context(semaphore)
        if statement_settings and build_fn is build_stage_index:
            await build_fn(
                *index_statement,
                phase_context,
                postgis_skipped_indexes,
                progress,
                statement_settings=statement_settings,
            )
            return
        await build_fn(
            *index_statement,
            phase_context,
            postgis_skipped_indexes,
            progress,
        )


async def run_stage_index_statements(
    statements: list[tuple[str, str]],
    phase_context: dict[str, Any],
    index_concurrency: int,
    postgis_skipped_indexes: list[str],
) -> None:
    """Run stage-index statements under one total concurrency bound with non-GiST worker capping."""
    active_db = unified_override("db", db)
    admission = unified_override("preparation_admission", preparation_admission)
    build_fn = unified_override("_build_stage_index", build_stage_index)
    run_id = str(phase_context.get("control_run_id") or "")
    progress = (
        _StageIndexProgress(run_id, len(statements), asyncio.Lock())
        if run_id and phase_context.get("finalizing_phase_progress")
        else None
    )
    has_bound_session = (
        getattr(active_db, "_transaction_binding", lambda: None)() is not None
        or getattr(active_db, "_reader_binding", lambda: None)() is not None
    )
    if has_bound_session or index_concurrency <= 1 or len(statements) == 1:
        for index_name, statement in statements:
            await build_fn(
                index_name,
                statement,
                phase_context,
                postgis_skipped_indexes,
                progress,
            )
        return
    is_evidence_stage = any("entity_address_evidence" in stmt for _, stmt in statements)
    max_non_gist = _MAX_EVIDENCE_INDEX_SLOTS if is_evidence_stage else _MAX_NON_GIST_INDEX_SLOTS
    non_gist_slots = max(1, min(index_concurrency, max_non_gist))
    total_semaphore = asyncio.Semaphore(index_concurrency)
    non_gist_semaphore = asyncio.Semaphore(non_gist_slots)
    tasks = []
    for index_name, statement in statements:
        is_gist = " USING gist " in statement
        settings = _stage_index_statement_settings(
            admission,
            active_db,
            is_gist=is_gist,
            non_gist_slots=non_gist_slots,
        )
        tasks.append(
            build_guarded_stage_index(
                (index_name, statement),
                phase_context,
                postgis_skipped_indexes,
                total_semaphore,
                progress,
                statement_settings=settings,
                pool_semaphore=None if is_gist else non_gist_semaphore,
            )
        )
    index_results = await admission.gather(*tasks, return_exceptions=True)
    for index_result in index_results:
        if isinstance(index_result, BaseException):
            raise index_result


def required_geo_taxonomy_index_sql(
    db_schema: str,
    stage_table: str,
    *,
    table_oid: int | None = None,
) -> str:
    """Build SQL verifying a valid geo_taxonomy GiST index exists on the stage table."""
    from process.entity_address_search_index_sql import required_geo_taxonomy_index_sql as build_check_sql

    return build_check_sql(
        sql_literal(db_schema),
        sql_literal(stage_table),
        sql_literal(stage_index_name(stage_table, "geo_taxonomy")),
        sql_literal(stage_index_name(stage_table, "geo_idx")),
        table_oid=table_oid,
    )


async def require_geo_taxonomy_index(
    stage_cls: Any,
    db_schema: str,
    phase_context: dict[str, Any],
    postgis_skipped_indexes: tuple[str, ...] | list[str] = (),
) -> None:
    """Assert that the staged main table has a valid geo_taxonomy GiST index."""
    if phase_context.get("stage_index_profile") == "none":
        return
    if {"geo_idx", "geo_taxonomy"}.issubset(postgis_skipped_indexes):
        return
    admission = unified_override("preparation_admission", preparation_admission)
    active_db = unified_override("db", db)
    if not await admission.read_scalar(
        active_db,
        required_geo_taxonomy_index_sql(db_schema, stage_cls.__tablename__),
    ):
        raise RuntimeError("entity-address-unified stage requires a valid geo_taxonomy GiST index")
    phase_context["geo_taxonomy_stage_index_valid"] = True


async def create_stage_indexes(
    stage_cls: Any,
    db_schema: str,
    *,
    context: dict[str, Any] | None = None,
) -> None:
    """Build configured indexes for one staged entity-address table."""
    admission = unified_override("preparation_admission", preparation_admission)
    profile_fn = unified_override("_stage_index_profile", stage_index_profile)
    stmts_fn = unified_override("_stage_index_statements", stage_index_statements)
    run_stmts_fn = unified_override("_run_stage_index_statements", run_stage_index_statements)
    require_geo_fn = unified_override("_require_geo_taxonomy_stage_index", require_geo_taxonomy_index)
    env_int_fn = unified_override("_env_int", env_int)
    default_concurrency = unified_override("DEFAULT_STAGE_INDEX_CONCURRENCY", DEFAULT_STAGE_INDEX_CONCURRENCY)

    phase_context = context if context is not None else {}
    if getattr(stage_cls, "__main_table__", "") == EntityAddressUnified.__main_table__:
        phase_context["stage_index_profile"] = profile_fn()
    indexes = admission.stage_indexes(stage_cls)
    if not indexes:
        return
    statements = stmts_fn(
        stage_cls,
        db_schema,
        indexes,
        phase_context,
    )
    if not statements:
        return

    index_concurrency = min(
        env_int_fn(
            "HLTHPRT_ENTITY_ADDRESS_UNIFIED_STAGE_INDEX_CONCURRENCY",
            default_concurrency,
            minimum=1,
        ),
        len(statements),
    )
    phase_context["stage_index_concurrency"] = index_concurrency
    postgis_skipped_indexes: list[str] = []
    phase_context.setdefault("postgis_skipped_stage_indexes", {})[stage_cls.__tablename__] = postgis_skipped_indexes
    await run_stmts_fn(
        statements,
        phase_context,
        index_concurrency,
        postgis_skipped_indexes,
    )
    if getattr(stage_cls, "__main_table__", "") == EntityAddressUnified.__main_table__:
        await require_geo_fn(
            stage_cls,
            db_schema,
            phase_context,
            postgis_skipped_indexes,
        )


async def prepare_inference_stage_indexes(
    db_schema: str,
    stage_table: str,
    *,
    context: dict[str, Any] | None = None,
) -> None:
    """Create partial facility-inference helper indexes and ANALYZE the stage table."""
    phase_context = context if context is not None else {}
    await invoke_sql_phase(
        f"""
        CREATE INDEX IF NOT EXISTS {stage_index_name(stage_table, "facility_unresolved_identity")}
        ON {db_schema}.{stage_table} (entity_subtype, entity_id, type, checksum)
        WHERE entity_type = 'facility_anchor'
          AND npi IS NULL
          AND inferred_npi IS NULL;
        """,
        context=phase_context,
        phase="entity-address-unified preparing inference indexes",
    )
    await invoke_sql_phase(
        f"""
        CREATE INDEX IF NOT EXISTS {stage_index_name(stage_table, "facility_unresolved_address")}
        ON {db_schema}.{stage_table} (address_key, entity_subtype)
        WHERE entity_type = 'facility_anchor'
          AND npi IS NULL
          AND inferred_npi IS NULL
          AND address_key IS NOT NULL;
        """,
        context=phase_context,
        phase="entity-address-unified preparing inference indexes",
    )
    await invoke_sql_phase(
        f"ANALYZE {db_schema}.{stage_table};",
        context=phase_context,
        phase="entity-address-unified preparing inference indexes",
    )


def drop_stage_primary_key_sql(db_schema: str, table_name: str) -> str:
    """Build SQL dropping any existing primary-key constraint on a stage table."""
    return f"""
    DO $$
    DECLARE
        existing_constraint text;
    BEGIN
        SELECT c.conname
          INTO existing_constraint
          FROM pg_constraint c
          JOIN pg_class t
            ON t.oid = c.conrelid
          JOIN pg_namespace n
            ON n.oid = t.relnamespace
         WHERE n.nspname = {sql_literal(db_schema)}
           AND t.relname = {sql_literal(table_name)}
           AND c.contype = 'p'
         LIMIT 1;

        IF existing_constraint IS NOT NULL THEN
            EXECUTE format(
                'ALTER TABLE %I.%I DROP CONSTRAINT %I',
                {sql_literal(db_schema)},
                {sql_literal(table_name)},
                existing_constraint
            );
        END IF;
    END $$;
    """


_ENSURE_STAGE_PRIMARY_KEY_SQL = """
    DO $$
    DECLARE
        target_table_oid oid;
        conflicting_relation text;
        conflicting_table_oid oid;
        conflicting_constraint text;
        orphan_index text;
        resolved_constraint_name text := {constraint_name_literal};
    BEGIN
        SELECT t.oid
          INTO target_table_oid
          FROM pg_class t
          JOIN pg_namespace n
            ON n.oid = t.relnamespace
         WHERE n.nspname = {schema_literal}
           AND t.relname = {table_literal}
         LIMIT 1;

        IF NOT EXISTS (
            SELECT 1
              FROM pg_constraint c
             WHERE c.conrelid = target_table_oid
               AND c.contype = 'p'
        ) THEN
            SELECT i.relname, ix.indrelid, c.conname
              INTO conflicting_relation, conflicting_table_oid, conflicting_constraint
              FROM pg_class i
              JOIN pg_namespace n
                ON n.oid = i.relnamespace
              LEFT JOIN pg_index ix
                ON ix.indexrelid = i.oid
              LEFT JOIN pg_constraint c
                ON c.conindid = i.oid
             WHERE n.nspname = {schema_literal}
               AND i.relname = {constraint_name_literal}
             LIMIT 1;

            IF conflicting_relation IS NOT NULL
               AND conflicting_table_oid = target_table_oid
               AND conflicting_constraint IS NULL THEN
                orphan_index := conflicting_relation;
            ELSIF conflicting_relation IS NOT NULL
                  AND conflicting_table_oid = target_table_oid
                  AND conflicting_constraint IS NOT NULL THEN
                EXECUTE format(
                    'ALTER TABLE %I.%I DROP CONSTRAINT %I',
                    {schema_literal},
                    {table_literal},
                    conflicting_constraint
                );
            ELSIF conflicting_relation IS NOT NULL THEN
                resolved_constraint_name := LEFT({constraint_name_literal}, 54)
                    || '_'
                    || SUBSTRING(MD5(target_table_oid::text), 1, 8);
            END IF;

            IF orphan_index IS NOT NULL THEN
                EXECUTE format(
                    'DROP INDEX IF EXISTS %I.%I',
                    {schema_literal},
                    orphan_index
                );
            END IF;

            EXECUTE format(
                'ALTER TABLE %I.%I ADD CONSTRAINT %I PRIMARY KEY ({column_sql})',
                {schema_literal},
                {table_literal},
                resolved_constraint_name
            );
        END IF;
    END $$;
"""


def ensure_stage_primary_key_sql(
    db_schema: str,
    table_name: str,
    primary_key_columns: Iterable[str],
) -> str:
    """Build SQL that restores the requested stage-table primary key."""
    columns = list(primary_key_columns)
    if not columns:
        return ""
    constraint_name = archived_identifier(table_name, "_pkey")
    column_sql = ", ".join(columns)
    return _ENSURE_STAGE_PRIMARY_KEY_SQL.format(
        schema_literal=sql_literal(db_schema),
        table_literal=sql_literal(table_name),
        constraint_name_literal=sql_literal(constraint_name),
        column_sql=column_sql,
    )


async def ensure_stage_primary_key(
    stage_cls: Any,
    db_schema: str,
    *,
    context: dict[str, Any] | None = None,
    synchronous_commit: bool = False,
) -> None:
    """Ensure a staged table has its declared SQLAlchemy primary key."""
    if not hasattr(stage_cls, "__table__"):
        return
    primary_key_columns = [column.name for column in stage_cls.__table__.primary_key.columns]
    if not primary_key_columns:
        return
    admission = unified_override("preparation_admission", preparation_admission)
    execute = (
        partial(admission.tuned_status, statement_settings=(("synchronous_commit", "on"),))
        if synchronous_commit
        else None
    )
    await invoke_sql_phase(
        ensure_stage_primary_key_sql(
            db_schema,
            stage_cls.__tablename__,
            primary_key_columns,
        ),
        context=context,
        phase="entity-address-unified indexing support primary key",
        execute=execute,
    )

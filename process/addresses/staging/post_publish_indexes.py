# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Post-publish live index planning, invalid-index cleanup, and warmup helpers."""

from __future__ import annotations

import asyncio
import time
from typing import Any

from db.models import EntityAddressUnified, db
from db.models import entity_address_unified as address_model
from process import entity_address_preparation_admission as preparation_admission
from process.addresses.compat import unified_logger, unified_override
from process.addresses.constants import DEFAULT_STAGE_INDEX_CONCURRENCY, _PostPublishIndexBuild
from process.addresses.runtime import env_int, invoke_sql_phase, record_phase_timing, sql_literal
from process.addresses.staging.profiles import (
    is_main_index_enabled,
    post_publish_index_profile,
    should_build_post_publish_concurrently,
)
from process.addresses.staging.stage_indexes import is_postgis_unavailable_error

__all__ = (
    "analyze_post_publish_table",
    "build_post_publish_index",
    "create_post_publish_indexes",
    "drop_invalid_post_publish_index",
    "ensure_post_publish_extensions",
    "guarded_post_publish_index",
    "is_post_publish_index_invalid",
    "post_publish_index_plan",
    "record_post_publish_index_result",
    "run_post_publish_ddl",
    "run_post_publish_indexes",
)


def post_publish_index_plan(
    db_schema: str,
    profile: str,
    *,
    build_concurrently: bool,
) -> tuple[list[tuple[str, str]], list[str]]:
    """Build ordered post-publish CREATE INDEX statements and skipped index names."""
    table_name = EntityAddressUnified.__main_table__
    statements: list[tuple[str, str]] = []
    skipped_indexes: list[str] = []
    for index in getattr(EntityAddressUnified, "__my_additional_indexes__", []) or []:
        raw_elements = index.get("index_elements")
        if raw_elements is None:
            raise TypeError("post-publish index specification requires index_elements")
        index_name = index.get("name", "_".join(raw_elements))
        if index_name == address_model.ENTITY_ADDRESS_PRIMARY_GEO_BBOX_INDEX:
            continue
        if not is_main_index_enabled(index_name, profile):
            skipped_indexes.append(f"{table_name}.{index_name}")
            continue
        using = f"USING {index.get('using')} " if index.get("using") else ""
        include = f" INCLUDE ({', '.join(index.get('include') or ())})" if index.get("include") else ""
        with_clause = f" WITH ({', '.join(index.get('with') or ())})" if index.get("with") else ""
        where = f" WHERE {index.get('where')}" if index.get("where") else ""
        live_index_name = f"{table_name}_idx_{index_name}"
        concurrently = "CONCURRENTLY " if build_concurrently else ""
        stmt = (
            f"CREATE INDEX {concurrently}IF NOT EXISTS {live_index_name} "
            f"ON {db_schema}.{table_name} {using}"
            f"({', '.join(raw_elements)}){include}{with_clause}{where};"
        )
        statements.append((index_name, stmt))
    return statements, skipped_indexes


async def run_post_publish_ddl(
    build: _PostPublishIndexBuild,
    statement: str,
    phase: str,
) -> None:
    """Execute one post-publish DDL statement via execute_ddl or tuned SQL phase."""
    active_db = unified_override("db", db)
    if build.should_build_concurrently and hasattr(active_db, "execute_ddl"):
        await active_db.execute_ddl(statement)
        return
    await invoke_sql_phase(statement, context=build.phase_context, phase=phase)


async def analyze_post_publish_table(build: _PostPublishIndexBuild) -> None:
    """Run ANALYZE on the published address table and record duration metrics."""
    started_at = time.time()
    run_ddl_fn = unified_override("_run_post_publish_ddl", run_post_publish_ddl)
    await run_ddl_fn(
        build,
        f"ANALYZE {build.db_schema}.{build.table_name};",
        "entity-address-unified post-publish analyze",
    )
    build.phase_context["post_publish_analyze_seconds"] = round(time.time() - started_at, 3)
    build.phase_context["post_publish_analyzed"] = True


async def ensure_post_publish_extensions(
    build: _PostPublishIndexBuild,
    statements: list[tuple[str, str]],
) -> None:
    """Ensure btree_gin exists before building GIN post-publish indexes."""
    if not any(" USING gin " in statement for _name, statement in statements):
        return
    run_ddl_fn = unified_override("_run_post_publish_ddl", run_post_publish_ddl)
    await run_ddl_fn(
        build,
        "CREATE EXTENSION IF NOT EXISTS btree_gin",
        "entity-address-unified post-publish extension",
    )


async def is_post_publish_index_invalid(
    build: _PostPublishIndexBuild,
    live_index_name: str,
) -> bool:
    """Return whether an existing live index is marked invalid in pg_index."""
    admission = unified_override("preparation_admission", preparation_admission)
    active_db = unified_override("db", db)
    invalid = await admission.read_scalar(
        active_db,
        f"""
        SELECT 1
          FROM pg_class i
          JOIN pg_namespace n
            ON n.oid = i.relnamespace
          JOIN pg_index ix
            ON ix.indexrelid = i.oid
         WHERE n.nspname = {sql_literal(build.db_schema)}
           AND i.relname = {sql_literal(live_index_name)}
           AND ix.indisvalid IS FALSE
         LIMIT 1;
        """,
    )
    return bool(invalid)


async def drop_invalid_post_publish_index(
    build: _PostPublishIndexBuild,
    live_index_name: str,
) -> None:
    """Drop an invalid live index before recreating it."""
    is_invalid_fn = unified_override("_is_post_publish_index_invalid", is_post_publish_index_invalid)
    if not await is_invalid_fn(build, live_index_name):
        return
    concurrent = "CONCURRENTLY " if build.should_build_concurrently else ""
    run_ddl_fn = unified_override("_run_post_publish_ddl", run_post_publish_ddl)
    await run_ddl_fn(
        build,
        f"DROP INDEX {concurrent}IF EXISTS {build.db_schema}.{live_index_name};",
        "entity-address-unified post-publish invalid index cleanup",
    )


def record_post_publish_index_result(
    build: _PostPublishIndexBuild,
    index_name: str,
    started_at: float,
    is_completed: bool,
) -> None:
    """Append timing telemetry and update completion counters for one live index."""
    finished_at = time.time()
    build.phase_context.setdefault("post_publish_index_timings", []).append(
        {
            "index": index_name,
            "seconds": round(finished_at - started_at, 3),
            "started_at": round(started_at, 6),
            "finished_at": round(finished_at, 6),
        }
    )
    if not is_completed:
        return
    completed = int(build.phase_context.get("post_publish_index_completed") or 0) + 1
    build.phase_context["post_publish_index_completed"] = completed
    build.phase_context["post_publish_index_pending"] = completed < int(
        build.phase_context.get("post_publish_index_total") or 0
    )


async def build_post_publish_index(
    build: _PostPublishIndexBuild,
    index_name: str,
    statement: str,
) -> None:
    """Create one post-publish index with invalid-index cleanup and PostGIS fallback."""
    active_db = unified_override("db", db)
    postgis_check = unified_override("_is_postgis_unavailable_error", is_postgis_unavailable_error)
    started_at = time.time()
    is_completed = False
    try:
        drop_invalid_fn = unified_override("_drop_invalid_post_publish_index", drop_invalid_post_publish_index)
        await drop_invalid_fn(build, f"{build.table_name}_idx_{index_name}")
        if build.should_build_concurrently and hasattr(active_db, "execute_ddl"):
            await active_db.execute_ddl(statement)
            record_timing_fn = unified_override("_record_phase_timing", record_phase_timing)
            record_timing_fn(
                build.phase_context,
                "entity-address-unified post-publish indexing",
                time.time() - started_at,
                None,
            )
        else:
            await invoke_sql_phase(
                statement,
                context=build.phase_context,
                phase="entity-address-unified post-publish indexing",
            )
        is_completed = True
    except Exception as exc:
        if not postgis_check(exc):
            raise
        unified_logger().warning(
            "Skipping post-publish geo index %s because PostGIS is unavailable in current DB: %s",
            index_name,
            exc,
        )
        is_completed = True
    finally:
        record_result_fn = unified_override("_record_post_publish_index_result", record_post_publish_index_result)
        record_result_fn(build, index_name, started_at, is_completed)


async def guarded_post_publish_index(
    semaphore: asyncio.Semaphore,
    build: _PostPublishIndexBuild,
    index_name: str,
    statement: str,
) -> None:
    """Execute one post-publish index build under a bounded semaphore."""
    build_fn = unified_override("_build_post_publish_index", build_post_publish_index)
    async with semaphore:
        await build_fn(build, index_name, statement)


async def run_post_publish_indexes(
    build: _PostPublishIndexBuild,
    statements: list[tuple[str, str]],
    concurrency: int,
) -> None:
    """Run all planned post-publish index builds sequentially or concurrently."""
    build_fn = unified_override("_build_post_publish_index", build_post_publish_index)
    if concurrency <= 1 or len(statements) == 1:
        for index_name, statement in statements:
            await build_fn(build, index_name, statement)
        return
    admission = unified_override("preparation_admission", preparation_admission)
    guarded_fn = unified_override("_guarded_post_publish_index", guarded_post_publish_index)
    semaphore = asyncio.Semaphore(concurrency)
    index_results = await admission.gather(
        *(guarded_fn(semaphore, build, index_name, statement) for index_name, statement in statements),
        return_exceptions=True,
    )
    for index_result in index_results:
        if isinstance(index_result, BaseException):
            raise index_result


def _reset_post_publish_index_state(
    phase_context: dict[str, Any],
    *,
    include_skipped: bool = False,
) -> None:
    phase_context.update(
        post_publish_index_pending=False,
        post_publish_index_total=0,
        post_publish_index_completed=0,
    )
    if include_skipped:
        phase_context["post_publish_skipped_indexes"] = []


def _resolve_post_publish_concurrency(statement_count: int, *, should_build_concurrently: bool) -> int:
    env_int_fn = unified_override("_env_int", env_int)
    default_concurrency = unified_override("DEFAULT_STAGE_INDEX_CONCURRENCY", DEFAULT_STAGE_INDEX_CONCURRENCY)
    configured_concurrency = env_int_fn(
        "HLTHPRT_ENTITY_ADDRESS_UNIFIED_POST_PUBLISH_INDEX_CONCURRENCY",
        env_int_fn(
            "HLTHPRT_ENTITY_ADDRESS_UNIFIED_STAGE_INDEX_CONCURRENCY",
            default_concurrency,
            minimum=1,
        ),
        minimum=1,
    )
    return 1 if should_build_concurrently else min(configured_concurrency, statement_count)


async def create_post_publish_indexes(
    db_schema: str,
    *,
    context: dict[str, Any] | None = None,
) -> None:
    """Build and analyze configured indexes on the published address table."""
    phase_context = context if context is not None else {}
    profile = unified_override("_post_publish_index_profile", post_publish_index_profile)()
    should_build_concurrently = unified_override(
        "_should_build_post_publish_concurrently", should_build_post_publish_concurrently
    )()
    phase_context["post_publish_index_profile"] = profile
    phase_context["post_publish_index_concurrently"] = should_build_concurrently
    if profile == "none":
        _reset_post_publish_index_state(phase_context, include_skipped=True)
        return
    build = _PostPublishIndexBuild(
        db_schema,
        EntityAddressUnified.__main_table__,
        phase_context,
        should_build_concurrently,
    )
    statements, skipped_indexes = unified_override("_post_publish_index_plan", post_publish_index_plan)(
        db_schema, profile, build_concurrently=should_build_concurrently
    )
    phase_context["post_publish_skipped_indexes"] = skipped_indexes
    analyze_fn = unified_override("_analyze_post_publish_table", analyze_post_publish_table)
    if not statements:
        _reset_post_publish_index_state(phase_context)
        await analyze_fn(build)
        return
    phase_context.update(
        post_publish_index_pending=True,
        post_publish_index_total=len(statements),
        post_publish_index_completed=0,
    )
    await unified_override("_ensure_post_publish_extensions", ensure_post_publish_extensions)(build, statements)
    index_concurrency = _resolve_post_publish_concurrency(
        len(statements), should_build_concurrently=should_build_concurrently
    )
    phase_context["post_publish_index_concurrency"] = index_concurrency
    await unified_override("_run_post_publish_indexes", run_post_publish_indexes)(build, statements, index_concurrency)
    await analyze_fn(build)

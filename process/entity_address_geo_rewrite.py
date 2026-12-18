# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Write a fully reclassified private address stage directly into its durable heap."""

from __future__ import annotations

import asyncio
import os
import re
from dataclasses import dataclass, field
from typing import Any
from uuid import uuid4

from api import ptg2_geo_projection as geo_projection
from api.ptg2_geo_policy import (
    provider_address_identity_coherence_sql,
    provider_address_identity_reference_joins_sql,
    provider_address_point_coherence_sql,
    provider_address_point_reference_join_sql,
)
from db.models.entity_address_unified import has_supported_address_storage_columns
from process import address_corroboration_parallel_io as parallel_io
from process import address_corroboration_scoring as scoring
from process.uhc_flex_practitioner_async_safety import drain_operation


def _geo_projection_reference_sql(db_schema: str, *, dependency_bindings=None) -> tuple[str, str, str]:
    """Build the exact legacy identity predicate and point join for projection."""

    identity_joins_sql = provider_address_identity_reference_joins_sql(
        "target",
        schema_name=db_schema,
        geo_zip_alias="projection_geo_zip",
        zip_state_alias="projection_zip_state",
        dependency_bindings=dependency_bindings,
    )
    identity_predicate_sql = provider_address_identity_coherence_sql(
        "target",
        schema_name=db_schema,
        use_projection=False,
        reference_aliases=("projection_geo_zip", "projection_zip_state"),
    )
    point_join_sql = provider_address_point_reference_join_sql(
        "target",
        zcta_alias="projection_zcta",
        schema_name=db_schema,
        dependency_bindings=dependency_bindings,
    )
    point_predicate_sql = provider_address_point_coherence_sql(
        "target",
        use_projection=False,
        zcta_alias="projection_zcta",
    )
    return identity_joins_sql, identity_predicate_sql, f"LEFT {point_join_sql} AND {point_predicate_sql}"


def _geo_projection_filter_sql(*, force: bool) -> str:
    """Select every row for reused stages, otherwise only stale projections."""

    valid_source_ids = ", ".join(str(source_id) for source_id in geo_projection.GEO_EVIDENCE_SOURCE_IDS)
    return (
        "TRUE"
        if force
        else f"""(
                target.geo_assurance_version = {geo_projection.GEO_ASSURANCE_VERSION}
            AND target.geo_evidence_source_id IN ({valid_source_ids})
            AND target.geo_identity_coherent IS NOT NULL
            AND target.geo_point_coherent IS NOT NULL
         ) IS NOT TRUE"""
    )


_MIN_TID_CHUNK_PAGES = 4_096
_MAX_TID_CHUNK_PAGES = 65_536
_DEFAULT_TID_CHUNK_PAGES = 40_000
_TID_CHUNK_REFERENCE_WORK_MEM_BYTES = 256 * 1024 * 1024


def projection_targets_cte_sql(db_schema: str, stage_table: str, *, force: bool, dependency_bindings) -> str:
    """Read each selected stage row once with its spatial coherence and stored projection."""

    identity_joins_sql, identity_predicate_sql, point_join_sql = _geo_projection_reference_sql(
        db_schema, dependency_bindings=dependency_bindings
    )
    return f"""projection_targets AS MATERIALIZED (
        SELECT
            target.ctid AS stage_ctid,
            target.location_key,
            target.npi,
            target.address_key,
            target.premise_key,
            target.address_source_mask,
            target.geo_evidence_source_id AS stored_evidence_source_id,
            target.geo_identity_coherent AS stored_identity_coherent,
            target.geo_point_coherent AS stored_point_coherent,
            target.geo_assurance_version AS stored_assurance_version,
            COALESCE({identity_predicate_sql}, FALSE) AS geo_identity_coherent,
            (projection_zcta.zcta5ce IS NOT NULL) AS geo_point_coherent
          FROM {db_schema}.{stage_table} AS target
          {identity_joins_sql}
          {point_join_sql}
         WHERE {_geo_projection_filter_sql(force=force)}
    )"""


def is_fresh_stage(stage: str, context: dict | None) -> bool:
    """Only ordinary full builds create an expendable, unlogged main stage."""
    return bool(
        context
        and context.get("refresh_mode") == "full"
        and context.get("stage_prepared")
        and context.get("unlogged_stage")
        and not context.get("stage_reused")
        and stage != "entity_address_unified_old"
        and re.fullmatch(r"entity_address_unified_[a-z0-9]{1,32}", stage)
    )


@dataclass(frozen=True)
class _GeoCopyPlan:
    """Validated identifiers and column projection for one isolated geo stage rewrite."""

    schema: str
    stage: str
    compact: str
    changes: str
    select_sql: str


async def _has_stage_ctid(database, changes: str) -> bool:
    """Return True when the temporary classification table carries stage_ctid."""
    return bool(
        await database.scalar(
            """
            SELECT EXISTS (
                SELECT 1
                  FROM pg_catalog.pg_attribute
                 WHERE attrelid = to_regclass(format('pg_temp.%I', CAST(:changes AS text)))
                   AND attname = 'stage_ctid'
                   AND attnum > 0
                   AND NOT attisdropped
            )
            """,
            changes=changes,
        )
    )


async def _tid_chunk_page_size(database) -> int:
    """Size sequential TID chunks so each hash table fits comfortably inside work_mem."""
    work_mem_bytes = await database.scalar("SELECT pg_size_bytes(current_setting('work_mem'))")
    if not work_mem_bytes or int(work_mem_bytes) <= 0:
        return _DEFAULT_TID_CHUNK_PAGES
    scaled_pages = (_DEFAULT_TID_CHUNK_PAGES * int(work_mem_bytes)) // _TID_CHUNK_REFERENCE_WORK_MEM_BYTES
    return max(_MIN_TID_CHUNK_PAGES, min(_MAX_TID_CHUNK_PAGES, int(scaled_pages)))


def _tid_chunk_insert_sql(copy_plan: _GeoCopyPlan, start_page: int, end_page: int | None) -> str:
    """Build one sequential TID-range chunk insert that avoids random stage index scans."""
    start_tid = f"'({start_page},0)'::tid"
    if end_page is not None:
        end_tid = f"'({end_page},0)'::tid"
        bounds_sql = (
            f"s.ctid >= {start_tid} AND s.ctid < {end_tid} AND c.stage_ctid >= {start_tid} AND c.stage_ctid < {end_tid}"
        )
    else:
        bounds_sql = f"s.ctid >= {start_tid} AND c.stage_ctid >= {start_tid}"
    return (
        f"INSERT INTO {copy_plan.schema}.{copy_plan.compact} SELECT {copy_plan.select_sql} "
        f"FROM {copy_plan.schema}.{copy_plan.stage} s JOIN pg_temp.{copy_plan.changes} c "
        "ON s.ctid = c.stage_ctid AND s.location_key = c.location_key "
        f"WHERE {bounds_sql}"
    )


async def _copy_by_tid_ranges(
    database,
    copy_plan: _GeoCopyPlan,
    *,
    pages_per_chunk: int | None = None,
) -> int:
    """Copy the locked stage sequentially in bounded TID ranges without temp spill."""
    await database.status(f"ANALYZE {copy_plan.schema}.{copy_plan.stage}")
    total_pages = int(
        await database.scalar(
            "SELECT GREATEST(1, pg_relation_size(to_regclass(format('%I.%I', CAST(:schema AS text), CAST(:stage AS text)))) "
            "/ current_setting('block_size')::bigint)",
            schema=copy_plan.schema,
            stage=copy_plan.stage,
        )
        or 1
    )
    chunk_pages = pages_per_chunk if pages_per_chunk and pages_per_chunk > 0 else await _tid_chunk_page_size(database)
    if total_pages > chunk_pages:
        await database.status(
            f"CREATE INDEX ON pg_temp.{copy_plan.changes} USING brin (stage_ctid) WITH (pages_per_range = 32)"
        )
    await database.status(f"ANALYZE pg_temp.{copy_plan.changes}")
    await database.status("SET LOCAL enable_nestloop = off")
    inserted_rows = 0
    for start_page in range(0, total_pages, chunk_pages):
        end_page = start_page + chunk_pages if start_page + chunk_pages < total_pages else None
        chunk_sql = _tid_chunk_insert_sql(copy_plan, start_page, end_page)
        inserted_rows += int(await database.status(chunk_sql) or 0)
    await database.status("SET LOCAL enable_nestloop TO DEFAULT")
    return inserted_rows


async def _copy_by_location_key(database, copy_plan: _GeoCopyPlan) -> int:
    """Fallback sequential hash-join copy for callers without stage_ctid."""
    await database.status(f"ANALYZE pg_temp.{copy_plan.changes}")
    for flag in ("enable_nestloop", "enable_indexscan", "enable_bitmapscan"):
        await database.status(f"SET LOCAL {flag} = off")
    inserted_rows = int(
        await database.status(
            f"INSERT INTO {copy_plan.schema}.{copy_plan.compact} SELECT {copy_plan.select_sql} "
            f"FROM {copy_plan.schema}.{copy_plan.stage} s JOIN pg_temp.{copy_plan.changes} c USING (location_key)"
        )
        or 0
    )
    for flag in ("enable_nestloop", "enable_indexscan", "enable_bitmapscan"):
        await database.status(f"SET LOCAL {flag} TO DEFAULT")
    return inserted_rows


async def copy_if_complete(
    database,
    schema,
    stage,
    compact,
    changes,
    *,
    pages_per_chunk: int | None = None,
) -> int | None:
    """Load an isolated unindexed heap sequentially, then validate and build the primary key."""
    columns = await database.scalar(
        """
        SELECT array_agg(column_name::text ORDER BY ordinal_position)
          FROM information_schema.columns
         WHERE table_schema = :schema AND table_name = :stage
           AND (SELECT count(*) FROM pg_indexes WHERE schemaname = :schema AND tablename = :stage) = 1
        """,
        schema=schema,
        stage=stage,
    )
    if not has_supported_address_storage_columns(columns or ()):
        return None
    changed = await database.scalar(f"SELECT count(*) FROM pg_temp.{changes}")
    if not changed or changed != await database.scalar(f"SELECT count(*) FROM {schema}.{stage}"):
        return None

    await database.status(
        f"CREATE TABLE {schema}.{compact} (LIKE {schema}.{stage} INCLUDING ALL EXCLUDING INDEXES) "
        "WITH (autovacuum_enabled = false, toast.autovacuum_enabled = false)"
    )
    replacement_by_column = {
        "geo_assurance_version": str(geo_projection.GEO_ASSURANCE_VERSION),
        "geo_evidence_source_id": "c.geo_evidence_source_id",
        "geo_identity_coherent": "c.geo_identity_coherent",
        "geo_point_coherent": "c.geo_point_coherent",
    }
    select_sql = ", ".join(replacement_by_column.get(name, f's."{name}"') for name in columns)
    copy_plan = _GeoCopyPlan(schema=schema, stage=stage, compact=compact, changes=changes, select_sql=select_sql)
    if await _has_stage_ctid(database, changes):
        inserted = await _copy_by_tid_ranges(database, copy_plan, pages_per_chunk=pages_per_chunk)
    else:
        inserted = await _copy_by_location_key(database, copy_plan)
    if inserted != changed:
        raise RuntimeError("Geo assurance copy did not cover the full stage")
    # Building the PK after bulk heap load rejects duplicates while avoiding random B-tree writes.
    await database.status(f"ALTER TABLE {schema}.{compact} ADD PRIMARY KEY (location_key)")
    return inserted


async def replace_stage(database, schema, stage, compact):
    """Switch only the private candidate, inside the projection and receipt transaction."""
    await database.status(f"LOCK TABLE {schema}.{stage} IN ACCESS EXCLUSIVE MODE NOWAIT")
    await database.status(f"DROP TABLE {schema}.{stage} RESTRICT")
    await database.status(f"ALTER TABLE {schema}.{compact} RENAME TO {stage}")


_DEFAULT_PARALLEL_GEO_MIN_PAGES = 8_192
_DEFAULT_PARALLEL_GEO_WORKERS = 8
_GEO_WORKER_LOCK_TIMEOUT = "30s"


@dataclass
class ParallelGeoRewriteCleanup:
    """Tracks committed scratch and compact relations for post-transaction cleanup."""

    compact_table: str | None = None
    is_compact_created: bool = False
    temp_tables: list[str] = field(default_factory=list)
    is_committed: bool = False


@dataclass(frozen=True)
class _ParallelGeoPlan:
    db_schema: str
    stage_table: str
    compact_table: str
    ev_table: str
    anchor_table: str
    snap_id: str
    dependency_bindings: Any


@dataclass(frozen=True)
class GeoProjectionRequest:
    """Parameters for running parallel or single-connection geo assurance projection."""

    db_schema: str
    stage_table: str
    is_rewrite: bool
    can_parallel_geo: bool
    is_forced: bool
    binding_options: dict[str, Any]
    dependency_bindings: Any


def _geo_int_env(name: str, default: int, *, minimum: int = 1, maximum: int = 1_000_000) -> int:
    raw = os.getenv(name, "").strip()
    if not raw:
        return default
    try:
        return max(minimum, min(maximum, int(raw)))
    except ValueError:
        return default


async def cleanup_parallel_geo_rewrite(
    database: Any,
    db_schema: str,
    cleanup: ParallelGeoRewriteCleanup,
) -> None:
    """Drop helper tables and any uncommitted compact stage outside the coordinator transaction."""
    tables = list(cleanup.temp_tables)
    if cleanup.is_compact_created and cleanup.compact_table and not cleanup.is_committed:
        tables.append(cleanup.compact_table)
    if not tables:
        return
    scoring._validate_identifier(db_schema, "schema")

    async def _drop_all() -> None:
        async with database.acquire_driver() as raw_conn:
            for table_name in tables:
                scoring._validate_identifier(table_name, "table")
                await raw_conn.execute(f"DROP TABLE IF EXISTS {db_schema}.{table_name}")

    await drain_operation(_drop_all(), preserve_cancellation=True)


def _parallel_evidence_table_sql(plan: _ParallelGeoPlan) -> str:
    evidence_select = geo_projection.projection_evidence_select_sql(
        plan.db_schema, dependency_bindings=plan.dependency_bindings
    )
    return (
        f"CREATE UNLOGGED TABLE {plan.db_schema}.{plan.ev_table} "
        "WITH (autovacuum_enabled = false, toast.autovacuum_enabled = false) AS "
        f"{evidence_select}"
    )


def _parallel_anchors_table_sql(plan: _ParallelGeoPlan) -> str:
    anchors_select = geo_projection.projection_nppes_anchors_select_sql(
        plan.db_schema,
        plan.stage_table,
        evidence_relation=f"{plan.db_schema}.{plan.ev_table}",
    )
    return (
        f"CREATE UNLOGGED TABLE {plan.db_schema}.{plan.anchor_table} "
        "WITH (autovacuum_enabled = false, toast.autovacuum_enabled = false) AS "
        f"{anchors_select}"
    )


def _direct_geo_insert_sql(
    plan: _ParallelGeoPlan,
    columns: list[str],
    *,
    ctid_predicate: str | None,
) -> str:
    identity_joins_sql, identity_predicate_sql, point_join_sql = _geo_projection_reference_sql(
        plan.db_schema, dependency_bindings=plan.dependency_bindings
    )
    evidence_source_id_sql = geo_projection.evidence_source_id_case_sql(
        nppes_condition_sql="(target.address_source_mask & 1) <> 0 AND (evidence.source_bits & 1) <> 0",
        mrf_condition_sql="(evidence.source_bits & 2) <> 0",
        cms_condition_sql=(
            "(target.address_source_mask & 4) <> 0 AND (evidence.source_bits & 4) <> 0 AND anchor.npi IS NOT NULL"
        ),
    )
    replacement_by_column = {
        "geo_assurance_version": str(geo_projection.GEO_ASSURANCE_VERSION),
        "geo_evidence_source_id": evidence_source_id_sql,
        "geo_identity_coherent": f"COALESCE({identity_predicate_sql}, FALSE)",
        "geo_point_coherent": "(projection_zcta.zcta5ce IS NOT NULL)",
    }
    select_sql = ", ".join(replacement_by_column.get(name, f'target."{name}"') for name in columns)
    where_sql = f"WHERE {ctid_predicate}" if ctid_predicate else ""
    return f"""
    INSERT INTO {plan.db_schema}.{plan.compact_table}
    SELECT {select_sql}
      FROM {plan.db_schema}.{plan.stage_table} AS target
      {identity_joins_sql}
      {point_join_sql}
      LEFT JOIN LATERAL (
          SELECT ev.source_bits
            FROM {plan.db_schema}.{plan.ev_table} AS ev
           WHERE ev.npi = target.npi
             AND ev.address_key = target.address_key
           LIMIT 1
      ) AS evidence ON TRUE
      LEFT JOIN LATERAL (
          SELECT anc.npi
            FROM {plan.db_schema}.{plan.anchor_table} AS anc
           WHERE anc.npi = target.npi
             AND anc.premise_key = target.premise_key
           LIMIT 1
      ) AS anchor ON TRUE
      {where_sql}
    """


async def _build_indexed_geo_helper(
    database: Any,
    db_schema: str,
    table_name: str,
    create_sql: str,
    index_sql: str,
    *,
    snap_id: str | None,
    cleanup: ParallelGeoRewriteCleanup,
) -> None:
    async with database.acquire_driver() as raw_conn:
        tx_kwargs = {"isolation": "repeatable_read"} if snap_id is not None else {}
        async with raw_conn.transaction(**tx_kwargs):
            if snap_id is not None:
                await raw_conn.execute(f"SET TRANSACTION SNAPSHOT '{snap_id}'")
            await raw_conn.execute(f"SET LOCAL lock_timeout = '{_GEO_WORKER_LOCK_TIMEOUT}'")
            await raw_conn.execute("SET LOCAL max_parallel_workers_per_gather = 8")
            await raw_conn.execute("SET LOCAL work_mem = '512MB'")
            await raw_conn.execute("SET LOCAL synchronous_commit = off")
            await raw_conn.execute("SET LOCAL jit = off")
            await raw_conn.execute(create_sql)
        cleanup.temp_tables.append(table_name)
        async with raw_conn.transaction():
            await raw_conn.execute(f"SET LOCAL lock_timeout = '{_GEO_WORKER_LOCK_TIMEOUT}'")
            await raw_conn.execute("SET LOCAL maintenance_work_mem = '4GB'")
            await raw_conn.execute("SET LOCAL max_parallel_maintenance_workers = 4")
            await raw_conn.execute("SET LOCAL synchronous_commit = off")
            await raw_conn.execute(index_sql)
        await raw_conn.execute(f"VACUUM ANALYZE {db_schema}.{table_name}")


async def _prepare_parallel_geo_helpers(
    database: Any,
    plan: _ParallelGeoPlan,
    cleanup: ParallelGeoRewriteCleanup,
) -> None:
    async with database.acquire_driver() as raw_conn:
        async with raw_conn.transaction():
            await raw_conn.execute(f"SET LOCAL lock_timeout = '{_GEO_WORKER_LOCK_TIMEOUT}'")
            await raw_conn.execute(
                f"CREATE TABLE {plan.db_schema}.{plan.compact_table} (LIKE {plan.db_schema}.{plan.stage_table} "
                "INCLUDING ALL EXCLUDING INDEXES) "
                "WITH (autovacuum_enabled = false, toast.autovacuum_enabled = false)"
            )
        cleanup.compact_table = plan.compact_table
        cleanup.is_compact_created = True
    await _build_indexed_geo_helper(
        database,
        plan.db_schema,
        plan.ev_table,
        _parallel_evidence_table_sql(plan),
        f"CREATE UNIQUE INDEX ON {plan.db_schema}.{plan.ev_table} (npi, address_key) INCLUDE (source_bits)",
        snap_id=plan.snap_id,
        cleanup=cleanup,
    )
    await _build_indexed_geo_helper(
        database,
        plan.db_schema,
        plan.anchor_table,
        _parallel_anchors_table_sql(plan),
        f"CREATE UNIQUE INDEX ON {plan.db_schema}.{plan.anchor_table} (npi, premise_key)",
        snap_id=None,
        cleanup=cleanup,
    )


async def _run_parallel_geo_copy_worker(
    database: Any,
    insert_sql: str,
    worker_snap_id: str,
    semaphore: asyncio.Semaphore,
) -> int:
    async with semaphore:
        async with database.acquire_driver() as raw_conn:
            async with raw_conn.transaction(isolation="repeatable_read"):
                await raw_conn.execute(f"SET TRANSACTION SNAPSHOT '{worker_snap_id}'")
                await raw_conn.execute(f"SET LOCAL lock_timeout = '{_GEO_WORKER_LOCK_TIMEOUT}'")
                await raw_conn.execute("SET LOCAL max_parallel_workers_per_gather = 0")
                await raw_conn.execute("SET LOCAL work_mem = '512MB'")
                await raw_conn.execute("SET LOCAL enable_mergejoin = off")
                await raw_conn.execute("SET LOCAL synchronous_commit = off")
                await raw_conn.execute("SET LOCAL jit = off")
                status = await raw_conn.execute(insert_sql)
                return parallel_io.parse_insert_count(status)


async def _finalize_and_validate_compact_geo(
    database: Any,
    db_schema: str,
    compact_table: str,
    stage_rows: int,
) -> tuple[int, int]:
    valid_source_ids = ", ".join(str(source_id) for source_id in geo_projection.GEO_EVIDENCE_SOURCE_IDS)
    async with database.acquire_driver() as raw_conn:
        async with raw_conn.transaction():
            await raw_conn.execute(f"SET LOCAL lock_timeout = '{_GEO_WORKER_LOCK_TIMEOUT}'")
            await raw_conn.execute("SET LOCAL maintenance_work_mem = '4GB'")
            await raw_conn.execute("SET LOCAL max_parallel_maintenance_workers = 4")
            await raw_conn.execute("SET LOCAL synchronous_commit = on")
            await raw_conn.execute(f"ALTER TABLE {db_schema}.{compact_table} ADD PRIMARY KEY (location_key)")
        async with raw_conn.transaction():
            await raw_conn.execute(f"SET LOCAL lock_timeout = '{_GEO_WORKER_LOCK_TIMEOUT}'")
            await raw_conn.execute("SET LOCAL max_parallel_workers_per_gather = 8")
            await raw_conn.execute("SET LOCAL jit = off")
            counts_row = await raw_conn.fetchrow(
                f"""
                SELECT COUNT(*)::bigint AS total_rows,
                       COUNT(*) FILTER (
                           WHERE geo_assurance_version IS DISTINCT FROM {geo_projection.GEO_ASSURANCE_VERSION}
                              OR geo_evidence_source_id IS NULL
                              OR geo_evidence_source_id NOT IN ({valid_source_ids})
                              OR geo_identity_coherent IS NULL
                              OR geo_point_coherent IS NULL
                       )::bigint AS invalid_rows
                  FROM {db_schema}.{compact_table}
                """
            )
    projected_rows = int(counts_row["total_rows"] or 0)
    invalid_rows = int(counts_row["invalid_rows"] or 0)
    if invalid_rows:
        raise RuntimeError(f"{invalid_rows} staged rows have incomplete geo assurance")
    if projected_rows != stage_rows:
        raise RuntimeError("Geo assurance replacement row count changed")
    return projected_rows, invalid_rows


async def _gather_and_drain(coroutines):
    """Run worker coroutines concurrently, draining all sibling tasks before raising any error."""
    tasks = [asyncio.create_task(coro) for coro in coroutines]
    try:
        return await asyncio.gather(*tasks)
    except BaseException:
        for task in tasks:
            if not task.done() and not task.cancelling():
                task.cancel()

        async def _drain() -> None:
            await asyncio.gather(*tasks, return_exceptions=True)

        await drain_operation(_drain(), preserve_cancellation=True)
        raise


async def _export_validated_snapshot(database: Any) -> str:
    # Caller holds an active transaction; keep it alive while parallel geo-rewrite workers run.
    await database.status(parallel_io._DISABLE_COORDINATOR_TIMEOUTS_SQL)
    snap_id = str(await database.scalar("SELECT pg_export_snapshot()") or "")
    if not parallel_io._SNAPSHOT_ID_RE.fullmatch(snap_id):
        raise RuntimeError(f"Unexpected PostgreSQL snapshot id: {snap_id!r}")
    return snap_id


async def _probe_parallel_geo_eligibility(
    database: Any,
    db_schema: str,
    stage_table: str,
) -> tuple[list[str], int, str, int] | None:
    """Verify fresh-stage single-index shape, heap size, and unprojected state."""
    columns = await database.scalar(
        """
        SELECT array_agg(column_name::text ORDER BY ordinal_position)
          FROM information_schema.columns
         WHERE table_schema = :schema AND table_name = :stage
           AND (SELECT count(*) FROM pg_indexes WHERE schemaname = :schema AND tablename = :stage) = 1
        """,
        schema=db_schema,
        stage=stage_table,
    )
    if not has_supported_address_storage_columns(columns or ()):
        return None
    min_pages = _geo_int_env("HLTHPRT_ENTITY_ADDRESS_GEO_REWRITE_PARALLEL_MIN_PAGES", _DEFAULT_PARALLEL_GEO_MIN_PAGES)
    total_pages = int(
        await database.scalar(
            """
            SELECT CASE WHEN c.relkind = 'r'
                        THEN GREATEST(0, pg_relation_size(c.oid) / current_setting('block_size')::bigint)
                        ELSE 0 END
              FROM pg_catalog.pg_class AS c
              JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
             WHERE n.nspname = :schema AND c.relname = :stage
            """,
            schema=db_schema,
            stage=stage_table,
        )
        or 0
    )
    if total_pages < min_pages:
        return None
    snap_id = await _export_validated_snapshot(database)
    async with database.acquire_driver() as raw_conn:
        async with raw_conn.transaction(isolation="repeatable_read"):
            await raw_conn.execute(f"SET TRANSACTION SNAPSHOT '{snap_id}'")
            await raw_conn.execute(f"SET LOCAL lock_timeout = '{_GEO_WORKER_LOCK_TIMEOUT}'")
            await raw_conn.execute("SET LOCAL max_parallel_workers_per_gather = 8")
            await raw_conn.execute("SET LOCAL jit = off")
            counts = await raw_conn.fetchrow(
                f"""
                SELECT COUNT(*)::bigint AS total_rows,
                       COUNT(*) FILTER (
                           WHERE geo_assurance_version IS NOT NULL
                              OR geo_evidence_source_id IS NOT NULL
                              OR geo_identity_coherent IS NOT NULL
                              OR geo_point_coherent IS NOT NULL
                       )::bigint AS existing_projected
                  FROM {db_schema}.{stage_table}
                """
            )
    stage_rows = int(counts["total_rows"] or 0)
    if stage_rows == 0 or int(counts["existing_projected"] or 0) > 0:
        return None
    return list(columns), total_pages, snap_id, stage_rows


async def project_geo_assurance_parallel(
    database: Any,
    db_schema: str,
    stage_table: str,
    *,
    dependency_bindings,
    cleanup: ParallelGeoRewriteCleanup,
) -> tuple[int, int, int, str] | None:
    """Classify and copy a fresh unprojected stage in parallel directly into durable compact storage."""
    if getattr(database, "engine", None) is None or not callable(getattr(database, "acquire_driver", None)):
        return None
    requested_workers = _geo_int_env(
        "HLTHPRT_ENTITY_ADDRESS_GEO_REWRITE_WORKERS", _DEFAULT_PARALLEL_GEO_WORKERS, minimum=1, maximum=16
    )
    available_workers = min(
        parallel_io._pool_worker_budget(database, requested_workers),
        parallel_io._available_pool_connections(database),
    )
    if available_workers < 1:
        return None
    scoring._validate_identifier(db_schema, "schema")
    scoring._validate_identifier(stage_table, "stage_table")
    probed = await _probe_parallel_geo_eligibility(database, db_schema, stage_table)
    if probed is None:
        return None
    columns, total_pages, snap_id, stage_rows = probed
    suffix = uuid4().hex[:12]
    plan = _ParallelGeoPlan(
        db_schema,
        stage_table,
        f"geo_cmp_{suffix}",
        f"geo_ev_{suffix}",
        f"geo_anc_{suffix}",
        snap_id,
        dependency_bindings,
    )
    await _prepare_parallel_geo_helpers(database, plan, cleanup)
    worker_snap_id = await _export_validated_snapshot(database)
    worker_count = max(1, min(available_workers, total_pages))
    semaphore = asyncio.Semaphore(worker_count)
    worker_counts = await _gather_and_drain(
        [
            _run_parallel_geo_copy_worker(
                database,
                _direct_geo_insert_sql(plan, columns, ctid_predicate=parallel_io.ctid_predicate_sql("target", sp, ep)),
                worker_snap_id,
                semaphore,
            )
            for sp, ep in parallel_io.ctid_page_ranges(total_pages, worker_count)
        ]
    )
    if sum(worker_counts) != stage_rows:
        raise RuntimeError("Geo assurance copy did not cover the full stage")
    projected_rows, invalid_rows = await _finalize_and_validate_compact_geo(
        database, db_schema, plan.compact_table, stage_rows
    )
    return projected_rows, projected_rows, invalid_rows, plan.compact_table


async def execute_geo_projection_or_parallel(
    native: Any,
    request: GeoProjectionRequest,
    cleanup: ParallelGeoRewriteCleanup,
) -> tuple[int, int, int, str, bool]:
    """Run parallel fresh-stage geo rewrite when eligible, otherwise run single-connection projection."""
    parallel_result = (
        await project_geo_assurance_parallel(
            native.db,
            request.db_schema,
            request.stage_table,
            dependency_bindings=request.dependency_bindings,
            cleanup=cleanup,
        )
        if request.is_rewrite and request.can_parallel_geo
        else None
    )
    if parallel_result is not None:
        return (*parallel_result, True)
    changed_rows, projected_table = await native._apply_geo_assurance_projection(
        request.db_schema,
        request.stage_table,
        rewrite=request.is_rewrite,
        force=request.is_forced,
        **request.binding_options,
    )
    projected_rows = int(
        await native.preparation_admission.read_scalar(
            native.db, f"SELECT COUNT(*) FROM {request.db_schema}.{projected_table};"
        )
        or 0
    )
    invalid_rows = await native._validate_geo_assurance_projection(request.db_schema, projected_table)
    return changed_rows, projected_rows, invalid_rows, projected_table, False

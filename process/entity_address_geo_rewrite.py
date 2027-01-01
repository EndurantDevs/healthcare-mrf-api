# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Write a fully reclassified private address stage directly into its durable heap."""

from __future__ import annotations

import asyncio
import re
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Any
from uuid import uuid4

from db.models.entity_address_unified import EntityAddressUnified, has_supported_address_storage_columns
from process import address_corroboration_deferred_apply as deferred_apply
from process import address_corroboration_parallel_io as parallel_io
from process import address_corroboration_scoring as scoring
from process import entity_address_post_stage_fast as post_stage_fast
from process.entity_address_cutover_contract import preserve_transaction_sql_settings
from process.registry.factory import lazy_module_proxy
from process.uhc_flex_practitioner_async_safety import drain_operation

geo_projection = lazy_module_proxy("api.ptg2_geo_projection")


def _geo_projection_reference_sql(db_schema: str, *, dependency_bindings=None) -> tuple[str, str, str]:
    """Build the exact legacy identity predicate and point join for projection."""
    from api.ptg2_geo_policy import (
        provider_address_identity_coherence_sql,
        provider_address_identity_reference_joins_sql,
        provider_address_point_coherence_sql,
        provider_address_point_reference_join_sql,
    )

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


def _sql_literal(value: str) -> str:
    return "'" + str(value).replace("'", "''") + "'"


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
    inserted_rows = 0
    if _has_real_pg_database(database):
        async with preserve_transaction_sql_settings(database, ["enable_nestloop"], _sql_literal):
            await database.status("SET LOCAL enable_nestloop = off")
            for start_page in range(0, total_pages, chunk_pages):
                end_page = start_page + chunk_pages if start_page + chunk_pages < total_pages else None
                chunk_sql = _tid_chunk_insert_sql(copy_plan, start_page, end_page)
                inserted_rows += int(await database.status(chunk_sql) or 0)
    else:
        await database.status("SET LOCAL enable_nestloop = off")
        for start_page in range(0, total_pages, chunk_pages):
            end_page = start_page + chunk_pages if start_page + chunk_pages < total_pages else None
            chunk_sql = _tid_chunk_insert_sql(copy_plan, start_page, end_page)
            inserted_rows += int(await database.status(chunk_sql) or 0)
        await database.status("SET LOCAL enable_nestloop TO DEFAULT")
    return inserted_rows


async def _copy_by_location_key(database, copy_plan: _GeoCopyPlan) -> int:
    """Fallback sequential hash-join copy for callers without stage_ctid."""
    await database.status(f"ANALYZE pg_temp.{copy_plan.changes}")
    flags = ("enable_nestloop", "enable_indexscan", "enable_bitmapscan")
    insert_sql = (
        f"INSERT INTO {copy_plan.schema}.{copy_plan.compact} SELECT {copy_plan.select_sql} "
        f"FROM {copy_plan.schema}.{copy_plan.stage} s JOIN pg_temp.{copy_plan.changes} c USING (location_key)"
    )
    if _has_real_pg_database(database):
        async with preserve_transaction_sql_settings(database, flags, _sql_literal):
            for flag in flags:
                await database.status(f"SET LOCAL {flag} = off")
            return int(await database.status(insert_sql) or 0)
    for flag in flags:
        await database.status(f"SET LOCAL {flag} = off")
    inserted_rows = int(await database.status(insert_sql) or 0)
    for flag in flags:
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
_TID_UPDATE_LOCK_TIMEOUT = "5s"
_TID_UPDATE_SETTINGS: tuple[tuple[str, str], ...] = (
    ("max_parallel_workers_per_gather", "0"),
    ("enable_nestloop", "on"),
    ("enable_tidscan", "on"),
    ("enable_hashjoin", "off"),
    ("enable_mergejoin", "off"),
)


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
    distinct_points_table: str
    point_table: str
    snap_id: str
    dependency_bindings: Any
    deferred_score_table: str | None = None
    enforce_virtual_only: bool = False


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
    use_ordered_tid: bool = False
    allow_tid_lock: bool = True
    deferred_score_table: str | None = None
    enforce_virtual_only: bool = False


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


def _parallel_distinct_points_table_sql(plan: _ParallelGeoPlan) -> str:
    return (
        f"CREATE UNLOGGED TABLE {plan.db_schema}.{plan.distinct_points_table} "
        "WITH (autovacuum_enabled = false, toast.autovacuum_enabled = false) AS "
        "SELECT DISTINCT BTRIM(zip5)::varchar AS zip5, lat, long "
        f"FROM {plan.db_schema}.{plan.stage_table} "
        "WHERE zip5 IS NOT NULL "
        "AND lat IS NOT NULL "
        "AND long IS NOT NULL "
        "AND lat::double precision BETWEEN -90.0 AND 90.0 "
        "AND long::double precision BETWEEN -180.0 AND 180.0"
    )


def _parallel_point_coherence_table_sql(plan: _ParallelGeoPlan) -> str:
    from api.ptg2_geo_policy import (
        provider_address_point_coherence_sql,
        provider_address_point_reference_join_sql,
    )

    point_join_sql = provider_address_point_reference_join_sql(
        "pts",
        zcta_alias="projection_zcta",
        schema_name=plan.db_schema,
        dependency_bindings=plan.dependency_bindings,
    )
    point_predicate_sql = provider_address_point_coherence_sql(
        "pts",
        use_projection=False,
        zcta_alias="projection_zcta",
    )
    return (
        f"CREATE UNLOGGED TABLE {plan.db_schema}.{plan.point_table} "
        "WITH (autovacuum_enabled = false, toast.autovacuum_enabled = false) AS "
        "SELECT DISTINCT pts.zip5, pts.lat, pts.long "
        f"FROM {plan.db_schema}.{plan.distinct_points_table} AS pts "
        f"{point_join_sql} "
        f"WHERE {point_predicate_sql}"
    )


def _direct_geo_select_columns_sql(
    plan: _ParallelGeoPlan,
    columns: list[str],
    identity_predicate_sql: str,
    evidence_source_id_sql: str,
    *,
    column_types: dict[str, str] | None = None,
) -> str:
    replacement_by_column = {
        "geo_assurance_version": f"({geo_projection.GEO_ASSURANCE_VERSION})::smallint",
        "geo_evidence_source_id": f"({evidence_source_id_sql})::smallint",
        "geo_identity_coherent": f"COALESCE({identity_predicate_sql}, FALSE)::boolean",
        "geo_point_coherent": "(point_ok.ok IS NOT NULL)::boolean",
    }
    apply_virtual = plan.enforce_virtual_only and "is_telehealth_only" in columns
    projections: list[str] = []
    for name in columns:
        col_type = column_types.get(name) if column_types else None
        if name in replacement_by_column:
            expr = replacement_by_column[name]
            projections.append(f'({expr})::{col_type} AS "{name}"' if col_type else f'{expr} AS "{name}"')
        elif plan.deferred_score_table and name in parallel_io._SCORED_UPDATE_COLUMN_SET:
            if apply_virtual and name in parallel_io._VIRTUAL_ONLY_SCORE_DEFAULTS:
                expr = (
                    f"CASE WHEN COALESCE(target.is_telehealth_only, false) "
                    f"THEN {parallel_io._VIRTUAL_ONLY_SCORE_DEFAULTS[name]} "
                    f'WHEN cs.location_key IS NOT NULL THEN cs."{name}" ELSE target."{name}" END'
                )
            else:
                expr = f'CASE WHEN cs.location_key IS NOT NULL THEN cs."{name}" ELSE target."{name}" END'
            projections.append(f'({expr})::{col_type} AS "{name}"' if col_type else f'{expr} AS "{name}"')
        else:
            projections.append(f'target."{name}"')
    return ", ".join(projections)


def _direct_geo_select_sql(
    plan: _ParallelGeoPlan,
    columns: list[str],
    *,
    ctid_predicate: str | None = None,
    column_types: dict[str, str] | None = None,
) -> str:
    identity_joins_sql, identity_predicate_sql, _point_join_sql = _geo_projection_reference_sql(
        plan.db_schema, dependency_bindings=plan.dependency_bindings
    )
    evidence_source_id_sql = geo_projection.evidence_source_id_case_sql(
        nppes_condition_sql="(target.address_source_mask & 1) <> 0 AND (evidence.source_bits & 1) <> 0",
        mrf_condition_sql="(evidence.source_bits & 2) <> 0",
        cms_condition_sql=(
            "(target.address_source_mask & 4) <> 0 AND (evidence.source_bits & 4) <> 0 AND anchor.npi IS NOT NULL"
        ),
    )
    select_sql = _direct_geo_select_columns_sql(
        plan, columns, identity_predicate_sql, evidence_source_id_sql, column_types=column_types
    )
    score_join_sql = (
        f"LEFT JOIN {plan.db_schema}.{plan.deferred_score_table} AS cs ON cs.location_key = target.location_key"
        if plan.deferred_score_table
        else ""
    )
    where_sql = f"WHERE {ctid_predicate}" if ctid_predicate else ""
    return f"""
    SELECT {select_sql}
      FROM {plan.db_schema}.{plan.stage_table} AS target
      {score_join_sql}
      {identity_joins_sql}
      LEFT JOIN LATERAL (
          SELECT 1 AS ok
            FROM {plan.db_schema}.{plan.point_table} AS pt
           WHERE pt.zip5 = BTRIM(target.zip5)
             AND pt.lat = target.lat
             AND pt.long = target.long
           LIMIT 1
      ) AS point_ok ON (target.zip5 IS NOT NULL AND target.lat IS NOT NULL AND target.long IS NOT NULL)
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


def _direct_geo_insert_sql(
    plan: _ParallelGeoPlan,
    columns: list[str],
    *,
    ctid_predicate: str | None,
) -> str:
    select_stmt = _direct_geo_select_sql(plan, columns, ctid_predicate=ctid_predicate)
    return f"INSERT INTO {plan.db_schema}.{plan.compact_table}\n{select_stmt}"


async def _build_indexed_geo_helper(
    database: Any,
    db_schema: str,
    table_name: str,
    create_sql: str,
    index_sql: str | None,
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
        if index_sql is not None:
            async with raw_conn.transaction():
                await raw_conn.execute(f"SET LOCAL lock_timeout = '{_GEO_WORKER_LOCK_TIMEOUT}'")
                await raw_conn.execute("SET LOCAL maintenance_work_mem = '4GB'")
                await raw_conn.execute("SET LOCAL max_parallel_maintenance_workers = 4")
                await raw_conn.execute("SET LOCAL synchronous_commit = off")
                await raw_conn.execute(index_sql)
            await raw_conn.execute(f"VACUUM ANALYZE {db_schema}.{table_name}")
        else:
            await raw_conn.execute(f"ANALYZE {db_schema}.{table_name}")


async def _prepare_parallel_geo_helpers(
    database: Any,
    plan: _ParallelGeoPlan,
    cleanup: ParallelGeoRewriteCleanup,
    *,
    create_compact: bool = True,
) -> None:
    if create_compact:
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
    await _build_indexed_geo_helper(
        database,
        plan.db_schema,
        plan.distinct_points_table,
        _parallel_distinct_points_table_sql(plan),
        None,
        snap_id=plan.snap_id,
        cleanup=cleanup,
    )
    await _build_indexed_geo_helper(
        database,
        plan.db_schema,
        plan.point_table,
        _parallel_point_coherence_table_sql(plan),
        f"CREATE UNIQUE INDEX ON {plan.db_schema}.{plan.point_table} (zip5, lat, long)",
        snap_id=None,
        cleanup=cleanup,
    )
    async with database.acquire_driver() as drop_conn:
        await drop_conn.execute(f"DROP TABLE IF EXISTS {plan.db_schema}.{plan.distinct_points_table}")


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


async def _fetch_stage_column_types(database: Any, db_schema: str, stage_table: str) -> dict[str, str]:
    rows = await database.all(
        """
        SELECT a.attname::text, pg_catalog.format_type(a.atttypid, a.atttypmod)
          FROM pg_catalog.pg_attribute AS a
          JOIN pg_catalog.pg_class AS c ON c.oid = a.attrelid
          JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
         WHERE n.nspname = :schema AND c.relname = :stage
           AND a.attnum > 0 AND NOT a.attisdropped
        """,
        schema=db_schema,
        stage=stage_table,
    )
    return {str(row[0]): str(row[1]) for row in rows}


async def _produce_geo_copy_stream(
    database: Any,
    select_sql: str,
    worker_snap_id: str,
    queue: asyncio.Queue[bytes | BaseException | None],
) -> None:
    try:
        async with database.acquire_driver() as reader_conn:
            async with reader_conn.transaction(isolation="repeatable_read", readonly=True):
                await reader_conn.execute(f"SET TRANSACTION SNAPSHOT '{worker_snap_id}'")
                await reader_conn.execute(f"SET LOCAL lock_timeout = '{_GEO_WORKER_LOCK_TIMEOUT}'")
                await reader_conn.execute("SET LOCAL max_parallel_workers_per_gather = 8")
                await reader_conn.execute("SET LOCAL work_mem = '512MB'")
                await reader_conn.execute("SET LOCAL enable_mergejoin = off")
                await reader_conn.execute("SET LOCAL jit = off")
                await reader_conn.copy_from_query(select_sql, output=queue.put, format="binary")
    except Exception as exc:
        await queue.put(exc)
        raise
    await queue.put(None)


async def _iter_geo_copy_chunks(queue: asyncio.Queue[bytes | BaseException | None]):
    while True:
        item = await queue.get()
        if item is None:
            return
        if isinstance(item, BaseException):
            raise item
        yield item


async def _copy_geo_stage_frozen(
    database: Any,
    plan: _ParallelGeoPlan,
    columns: list[str],
    worker_snap_id: str,
    cleanup: ParallelGeoRewriteCleanup,
) -> int:
    """Stream parallel-projected rows into a fresh LOGGED heap via binary COPY FREEZE (0 hint-bit WAL)."""
    column_types = await _fetch_stage_column_types(database, plan.db_schema, plan.stage_table)
    select_sql = _direct_geo_select_sql(plan, columns, column_types=column_types)
    queue: asyncio.Queue[bytes | BaseException | None] = asyncio.Queue(maxsize=16)
    producer_task = asyncio.create_task(_produce_geo_copy_stream(database, select_sql, worker_snap_id, queue))
    try:
        async with database.acquire_driver() as writer_conn:
            async with writer_conn.transaction():
                await writer_conn.execute(f"SET LOCAL lock_timeout = '{_GEO_WORKER_LOCK_TIMEOUT}'")
                await writer_conn.execute("SET LOCAL synchronous_commit = off")
                await writer_conn.execute(
                    f"CREATE TABLE {plan.db_schema}.{plan.compact_table} (LIKE {plan.db_schema}.{plan.stage_table} "
                    "INCLUDING ALL EXCLUDING INDEXES) "
                    "WITH (autovacuum_enabled = false, toast.autovacuum_enabled = false)"
                )
                status = await writer_conn.copy_to_table(
                    plan.compact_table,
                    schema_name=plan.db_schema,
                    columns=columns,
                    source=_iter_geo_copy_chunks(queue),
                    format="binary",
                    freeze=True,
                )
        await producer_task
        cleanup.compact_table = plan.compact_table
        cleanup.is_compact_created = True
        return parallel_io.parse_copy_count(status)
    except BaseException:
        if not producer_task.done():
            producer_task.cancel()
        while not queue.empty():
            queue.get_nowait()
        await drain_operation(asyncio.gather(producer_task, return_exceptions=True), preserve_cancellation=True)
        raise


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
            await raw_conn.execute("SET LOCAL maintenance_work_mem = '6GB'")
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
    min_pages = max(1, min(1_000_000, _DEFAULT_PARALLEL_GEO_MIN_PAGES))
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


async def _execute_parallel_geo_copy(
    database: Any,
    plan: _ParallelGeoPlan,
    columns: list[str],
    *,
    total_pages: int,
    available_workers: int,
    cleanup: ParallelGeoRewriteCleanup,
) -> int:
    use_frozen_copy = available_workers >= 2
    await _prepare_parallel_geo_helpers(database, plan, cleanup, create_compact=not use_frozen_copy)
    worker_snap_id = await _export_validated_snapshot(database)
    if use_frozen_copy:
        return await _copy_geo_stage_frozen(database, plan, columns, worker_snap_id, cleanup)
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
    return sum(worker_counts)


async def project_geo_assurance_parallel(
    database: Any,
    db_schema: str,
    stage_table: str,
    *,
    dependency_bindings,
    cleanup: ParallelGeoRewriteCleanup,
    deferred_score_table: str | None = None,
    enforce_virtual_only: bool = False,
) -> tuple[int, int, int, str] | None:
    """Classify and copy a fresh unprojected stage directly into frozen durable compact storage."""
    if getattr(database, "engine", None) is None or not callable(getattr(database, "acquire_driver", None)):
        return None
    available_workers = min(
        parallel_io._pool_worker_budget(database, max(1, min(16, _DEFAULT_PARALLEL_GEO_WORKERS))),
        parallel_io._available_pool_connections(database),
    )
    if available_workers < 1:
        return None
    scoring._validate_identifier(db_schema, "schema")
    scoring._validate_identifier(stage_table, "stage_table")
    if deferred_score_table:
        scoring._validate_identifier(deferred_score_table, "deferred_score_table")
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
        f"geo_dpt_{suffix}",
        f"geo_pt_{suffix}",
        snap_id,
        dependency_bindings,
        deferred_score_table=deferred_score_table,
        enforce_virtual_only=enforce_virtual_only,
    )
    if deferred_score_table:
        cleanup.temp_tables.append(deferred_score_table)
    copied_rows = await _execute_parallel_geo_copy(
        database, plan, columns, total_pages=total_pages, available_workers=available_workers, cleanup=cleanup
    )
    if copied_rows != stage_rows:
        raise RuntimeError("Geo assurance copy did not cover the full stage")
    projected_rows, invalid_rows = await _finalize_and_validate_compact_geo(
        database, db_schema, plan.compact_table, stage_rows
    )
    return projected_rows, projected_rows, invalid_rows, plan.compact_table


def _has_real_pg_database(database: Any) -> bool:
    """Return True when database is a live PostgreSQL facade without monkeypatched methods."""
    return (
        getattr(database, "engine", None) is not None
        and callable(getattr(database, "first", None))
        and not post_stage_fast._has_monkeypatched_db_methods(database)
    )


async def _is_private_ordinary_heap(database: Any, db_schema: str, stage_table: str) -> bool:
    """Confirm stage_table is a standalone, non-partition, uninherited ordinary heap in db_schema."""
    return bool(
        await database.scalar(
            """
            SELECT EXISTS (
                SELECT 1
                  FROM pg_catalog.pg_class AS c
                  JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
                 WHERE n.nspname = :db_schema
                   AND c.relname = :stage_table
                   AND c.relkind = 'r'
                   AND NOT c.relhassubclass
                   AND NOT c.relispartition
                   AND NOT EXISTS (
                       SELECT 1
                         FROM pg_catalog.pg_attribute AS a
                        WHERE a.attrelid = c.oid
                          AND a.attnum > 0
                          AND NOT a.attisdropped
                          AND a.attinhcount > 0
                   )
            )
            """,
            db_schema=db_schema,
            stage_table=stage_table,
        )
    )


async def has_locked_tid_geo_update(native: Any, db_schema: str, stage_table: str) -> bool:
    """Acquire SHARE ROW EXCLUSIVE first, then verify standalone heap and PK under that lock."""
    if (
        native.preparation_admission._ADMISSION.get() is not None
        or not _has_real_pg_database(native.db)
        or stage_table == EntityAddressUnified.__main_table__
    ):
        return False
    scoring._validate_identifier(db_schema, "schema")
    scoring._validate_identifier(stage_table, "stage_table")
    has_ordinary_table = bool(
        await native.db.scalar(
            """
            SELECT EXISTS (
                SELECT 1
                  FROM pg_catalog.pg_class AS c
                  JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
                 WHERE n.nspname = :db_schema
                   AND c.relname = :stage_table
                   AND c.relkind = 'r'
            )
            """,
            db_schema=db_schema,
            stage_table=stage_table,
        )
    )
    if not has_ordinary_table:
        return False
    async with preserve_transaction_sql_settings(native.db, ["lock_timeout"], native._sql_literal):
        await native.db.status(f"SET LOCAL lock_timeout = '{_TID_UPDATE_LOCK_TIMEOUT}';")
        await native.db.status(f"LOCK TABLE {db_schema}.{stage_table} IN SHARE ROW EXCLUSIVE MODE;")
    if not await _is_private_ordinary_heap(native.db, db_schema, stage_table):
        return False
    return bool(await native._is_location_primary_key_validated(db_schema, stage_table))


async def is_rewrite_fallback_tid_eligible(native: Any, db_schema: str, stage_table: str) -> bool:
    """Enforce the same standalone heap and admission invariants on sparse rewrite fallback."""
    if (
        native.preparation_admission._ADMISSION.get() is not None
        or not _has_real_pg_database(native.db)
        or stage_table == EntityAddressUnified.__main_table__
    ):
        return False
    return await _is_private_ordinary_heap(
        native.db, db_schema, stage_table
    ) and await native._is_location_primary_key_validated(db_schema, stage_table)


def ordered_tid_geo_update_sql(db_schema: str, stage_table: str, changes_table: str) -> str:
    """Update changed stage rows by locked ctid while keeping location_key as logical guard."""
    scoring._validate_identifier(db_schema, "schema")
    scoring._validate_identifier(stage_table, "stage_table")
    scoring._validate_identifier(changes_table, "changes_table")
    return f"""
    UPDATE ONLY {db_schema}.{stage_table} AS target
       SET geo_evidence_source_id = projection.geo_evidence_source_id,
           geo_identity_coherent = projection.geo_identity_coherent,
           geo_point_coherent = projection.geo_point_coherent,
           geo_assurance_version = {geo_projection.GEO_ASSURANCE_VERSION}
      FROM pg_temp.{changes_table} AS projection
     WHERE target.ctid = projection.stage_ctid
       AND target.location_key = projection.location_key;
    """


def _row_mapping(row: Any) -> Any:
    """Return a dict-like mapping for either a SQLAlchemy Row or a plain dict."""
    if row is None:
        return {}
    return row._mapping if hasattr(row, "_mapping") else row


async def apply_ordered_tid_geo_update(
    native: Any,
    db_schema: str,
    stage_table: str,
    changes_table: str,
) -> int:
    """Apply ordered stage_ctid updates via Tid Scan and fail closed on any cardinality drift."""
    scoring._validate_identifier(db_schema, "schema")
    scoring._validate_identifier(stage_table, "stage_table")
    scoring._validate_identifier(changes_table, "changes_table")
    change_counts_by_field = _row_mapping(
        await native.preparation_admission.read_first(
            native.db,
            f"SELECT COUNT(*)::bigint AS total_rows, COUNT(DISTINCT stage_ctid)::bigint AS distinct_ctids "
            f"FROM pg_temp.{changes_table};",
        )
    )
    expected_rows = int(change_counts_by_field.get("total_rows") or 0)
    distinct_ctids = int(change_counts_by_field.get("distinct_ctids") or 0)
    if distinct_ctids != expected_rows:
        raise RuntimeError(
            f"Geo assurance ordered TID changes contain duplicate stage_ctid rows: "
            f"total={expected_rows} distinct={distinct_ctids}"
        )
    if expected_rows == 0:
        return 0
    await native.db.status(f"ANALYZE pg_temp.{changes_table};")
    setting_names = [setting_name for setting_name, _setting_value in _TID_UPDATE_SETTINGS]
    async with preserve_transaction_sql_settings(native.db, setting_names, native._sql_literal):
        for setting_name, setting_value in _TID_UPDATE_SETTINGS:
            await native.db.status(f"SET LOCAL {setting_name} = {native._sql_literal(setting_value)};")
        updated_rowcount_raw = await native.db.status(ordered_tid_geo_update_sql(db_schema, stage_table, changes_table))
    updated_rows = native._coerce_rowcount(updated_rowcount_raw)
    if updated_rows is None or updated_rows < 0 or updated_rows != expected_rows:
        raise RuntimeError(
            "Geo assurance ordered TID update count mismatch: "
            f"expected={expected_rows} updated={updated_rowcount_raw!r}"
        )
    return int(updated_rows)


def _is_default_geo_validator(native: Any) -> bool:
    """Allow single-scan combined validation only when the standard validator is unpatched."""
    validator = getattr(native, "_validate_geo_assurance_projection", None)
    return (
        getattr(validator, "__module__", None) == "process.entity_address_unified"
        and getattr(validator, "__name__", None) == "_validate_geo_assurance_projection"
    )


async def _count_and_validate_geo_stage(native: Any, db_schema: str, projected_table: str) -> tuple[int, int]:
    """Combine total-row count and completeness check into one scan on real PostgreSQL."""
    if _has_real_pg_database(native.db) and _is_default_geo_validator(native):
        valid_source_ids = ", ".join(str(source_id) for source_id in geo_projection.GEO_EVIDENCE_SOURCE_IDS)
        stage_counts_by_field = _row_mapping(
            await native.preparation_admission.read_first(
                native.db,
                f"""
                SELECT COUNT(*)::bigint AS total_rows,
                       COUNT(*) FILTER (
                           WHERE geo_assurance_version IS DISTINCT FROM {geo_projection.GEO_ASSURANCE_VERSION}
                              OR geo_evidence_source_id IS NULL
                              OR geo_evidence_source_id NOT IN ({valid_source_ids})
                              OR geo_identity_coherent IS NULL
                              OR geo_point_coherent IS NULL
                       )::bigint AS invalid_rows
                  FROM {db_schema}.{projected_table};
                """,
            )
        )
        projected_rows = int(stage_counts_by_field.get("total_rows") or 0)
        invalid_rows = int(stage_counts_by_field.get("invalid_rows") or 0)
        if invalid_rows:
            raise RuntimeError(f"{invalid_rows} staged rows have incomplete geo assurance")
        return projected_rows, invalid_rows
    projected_rows = int(
        await native.preparation_admission.read_scalar(
            native.db, f"SELECT COUNT(*) FROM {db_schema}.{projected_table};"
        )
        or 0
    )
    invalid_rows = await native._validate_geo_assurance_projection(db_schema, projected_table)
    return projected_rows, invalid_rows


def resolve_geo_projection_bindings(native: Any, db_schema: str, dependency_bindings, *, record_candidate: bool):
    """Resolve and validate geo projection dependency bindings before entering the projection transaction."""
    named_bindings = native.prepared_doctors._named_prepared_geo_bindings(db_schema, dependency_bindings)
    if named_bindings is not None and record_candidate and native.candidate_preparation.current() is not None:
        raise RuntimeError("entity_address_named_geo_global_state_unsupported")
    resolved = (
        named_bindings
        if named_bindings is not None
        else (
            geo_projection.validate_projection_dependency_bindings(db_schema, dependency_bindings)
            if dependency_bindings is not None
            else None
        )
    )
    return named_bindings, resolved, ({} if resolved is None else {"dependency_bindings": resolved})


async def record_geo_projection_receipt(
    native: Any,
    request: GeoProjectionRequest,
    projection_outcome: tuple[int, int, int, str, bool],
    *,
    record_candidate: bool,
    context: dict | None,
    applied_settings: set[str] | None = None,
) -> int:
    """Swap rewritten stage if needed, write candidate geo receipt, and enforce durable commit."""
    changed_rows, projected_rows, _invalid_rows, projected_table, used_parallel = projection_outcome
    if projected_table != request.stage_table:
        if projected_rows != changed_rows:
            raise RuntimeError("Geo assurance replacement row count changed")
        await replace_stage(native.db, request.db_schema, request.stage_table, projected_table)
    candidate_sql = native.prepared_doctors._geo_assurance_candidate_receipt_sql(
        request.db_schema,
        request.stage_table,
        projected_rows,
        request.binding_options,
        record_candidate=record_candidate,
    )
    candidate_geo_version = await native.preparation_admission.read_scalar(native.db, candidate_sql)
    if candidate_geo_version is None:
        raise RuntimeError("geo assurance stage disappeared before receipt")
    if used_parallel or record_candidate or bool((context or {}).get("partial_replacement_logged")):
        await native.db.status("SET LOCAL synchronous_commit = on;")
        if applied_settings is not None:
            applied_settings.add("synchronous_commit")
    return int(candidate_geo_version)


def _preserved_bound_geo_setting_names(native: Any) -> list[str]:
    names = [setting_name for setting_name, _setting_value in native._entity_address_sql_settings()]
    for extra_name in ("lock_timeout", "statement_timeout", "synchronous_commit"):
        if extra_name not in names:
            names.append(extra_name)
    return names


@asynccontextmanager
async def borrowed_geo_settings_scope(native: Any, *, has_outer_transaction: bool):
    """Preserve applied caller SQL settings across a borrowed outer transaction during geo projection."""
    applied_setting_names: set[str] = set()
    if has_outer_transaction and _has_real_pg_database(native.db):
        async with preserve_transaction_sql_settings(
            native.db,
            _preserved_bound_geo_setting_names(native),
            native._sql_literal,
            applied_setting_names=applied_setting_names,
        ):
            yield applied_setting_names
        return
    yield applied_setting_names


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
            deferred_score_table=request.deferred_score_table,
            enforce_virtual_only=request.enforce_virtual_only,
        )
        if request.is_rewrite and request.can_parallel_geo
        else None
    )
    if parallel_result is not None:
        return (*parallel_result, True)
    if request.deferred_score_table:
        await deferred_apply.apply_deferred_score_table(
            native.db,
            request.db_schema,
            request.stage_table,
            request.deferred_score_table,
            enforce_virtual_only=request.enforce_virtual_only,
            cleanup_temp_tables=cleanup.temp_tables,
        )
    use_ordered_tid = request.use_ordered_tid or (
        request.allow_tid_lock
        and not request.is_rewrite
        and await has_locked_tid_geo_update(native, request.db_schema, request.stage_table)
    )
    changed_rows, projected_table = await native._apply_geo_assurance_projection(
        request.db_schema,
        request.stage_table,
        rewrite=request.is_rewrite,
        force=request.is_forced,
        use_ordered_tid=use_ordered_tid,
        **request.binding_options,
    )
    projected_rows, invalid_rows = await _count_and_validate_geo_stage(native, request.db_schema, projected_table)
    return changed_rows, projected_rows, invalid_rows, projected_table, False

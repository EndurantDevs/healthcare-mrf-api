# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Compose a partial address replacement from affected and retained rows."""

from __future__ import annotations

import asyncio
import logging
import os
import re
import time
from dataclasses import dataclass
from functools import partial
from typing import Any

import asyncpg

from db.models.entity_address_unified import EntityAddressUnified
from process import address_corroboration_parallel_io as parallel_io
from process import entity_address_geo_rewrite as geo_rewrite
from process import entity_address_post_stage_fast as post_stage_fast
from process import entity_address_result_generation as result_generation
from process import entity_address_scratch_cleanup as scratch_cleanup
from process import provider_directory_generic_source_policy as source_policy
from process.uhc_flex_practitioner_async_safety import drain_operation

LOGGER = logging.getLogger(__name__)

_DEFAULT_COPY_WORKERS = 4
_MAX_COPY_WORKERS = 6
_DEFAULT_MIN_PAGES = 16_384
_BYTES_PER_AFFECTED_KEY_EST = 130
_ONE_GIB = 1024**3
_ADMITTED_MAX_HASH_BYTES = 512 * 1024**2
_MAX_SINGLE_WORKER_HASH_BYTES = 2 * _ONE_GIB
_MAX_TOTAL_HASH_BYTES = 6 * _ONE_GIB
_HASH_WORK_MEM = "512MB"
_COORDINATOR_LOCK_TIMEOUT = "30s"
_WORKER_LOCK_TIMEOUT = "30s"
_LOWER_IDENT_RE = re.compile(r"^[a-z_][a-z0-9_]{0,62}$")
_STAGE_APPEND_SETTINGS: tuple[tuple[str, str], ...] = (
    ("max_parallel_workers_per_gather", "0"),
    ("synchronous_commit", "off"),
    ("jit", "off"),
)


@dataclass(frozen=True)
class UnaffectedCopyPlan:
    """Planner guard and concurrency plan for copying unaffected live rows."""

    mode: str
    worker_limit: int
    statement_settings: tuple[tuple[str, str], ...]


@dataclass(frozen=True)
class LiveGenerationToken:
    """Logical live generation identity covering local publishes and tracked snapshot adoptions."""

    local_lineage_id: str
    local_generation: int
    origin_lineage_id: str | None
    origin_generation: int | None
    published_at: str | None


@dataclass(frozen=True)
class ReplacementComposeRequest:
    """Inputs for composing a partial replacement heap from live and staged rows."""

    db_schema: str
    live_table: str
    stage_table: str
    replacement_stage_table: str
    affected_location_table: str
    affected_live_locations: int
    has_live_logits: bool
    has_stage_logits: bool
    expected_live_generation: LiveGenerationToken | None = None


@dataclass(frozen=True)
class _OperatorSqlLimits:
    temp_file_limit: str | None
    statement_timeout: str | None


@dataclass(frozen=True)
class _CoordinatorSnapshot:
    snapshot_id: str
    live_pages: int
    stage_pages: int
    expected_stage_rows: int
    has_affected_index: bool


@dataclass(frozen=True)
class _ParallelComposeResult:
    unaffected_rows: int
    stage_rows: int
    mode: str
    workers: int
    unaffected_elapsed: float
    stage_elapsed: float


def address_copy_columns(*, include_payer_logits: bool = False) -> list[str]:
    """Keep the public address projection and carry optional score evidence when present."""
    columns = list(EntityAddressUnified.__table__.columns.keys())
    if include_payer_logits:
        columns.append("payer_positive_logits")
    return columns


def create_replacement_stage_sql(
    db_schema: str,
    *,
    replacement_stage_table: str,
    stage_table: str,
    logged: bool = False,
) -> str:
    """Create a heap with the selected stage column layout before composing a replacement."""
    table_kind = "TABLE" if logged else "UNLOGGED TABLE"
    return f"""
    CREATE {table_kind} {db_schema}.{replacement_stage_table}
    (LIKE {db_schema}.{stage_table} INCLUDING DEFAULTS);
    """


def should_use_logged_replacement_stage(native: Any, context: dict) -> bool:
    """Create a permanent partial replacement heap directly on ordinary publishable runs."""
    return (
        bool(context.get("publish_requested", True))
        and native.candidate_preparation.current() is None
        and native.preparation_admission._ADMISSION.get() is None
        and native.preparation_admission.ordinary_preparation.current() is None
    )


def copy_unaffected_rows_by_location_sql(
    db_schema: str,
    *,
    live_table: str,
    target_stage_table: str,
    affected_location_table: str,
    include_payer_logits: bool = False,
    ctid_predicate: str | None = None,
) -> str:
    """Copy live offices outside the refreshed location set into the replacement."""
    columns = address_copy_columns(include_payer_logits=include_payer_logits)
    column_list = ", ".join(columns)
    select_list = ", ".join(f"live.{column}" for column in columns)
    ctid_clause = f"\n       AND {ctid_predicate}" if ctid_predicate else ""
    return f"""
    INSERT INTO {db_schema}.{target_stage_table} ({column_list})
    SELECT {select_list}
      FROM {db_schema}.{live_table} AS live
      LEFT JOIN {db_schema}.{affected_location_table} AS affected
        ON affected.location_key = live.location_key
     WHERE affected.location_key IS NULL{ctid_clause};
    """


def copy_stage_entity_rows_sql(
    db_schema: str,
    *,
    source_stage_table: str,
    target_stage_table: str,
    include_payer_logits: bool = False,
    ctid_predicate: str | None = None,
) -> str:
    """Append the refreshed addresses and their available score evidence to the replacement."""
    columns = address_copy_columns(include_payer_logits=include_payer_logits)
    column_list = ", ".join(columns)
    select_list = ", ".join(f"stage.{column}" for column in columns)
    where_clause = f"\n     WHERE {ctid_predicate}" if ctid_predicate else ""
    return f"""
    INSERT INTO {db_schema}.{target_stage_table} ({column_list})
    SELECT {select_list}
      FROM {db_schema}.{source_stage_table} AS stage{where_clause};
    """


def _read_int_env(name: str, default: int, *, minimum: int, maximum: int) -> int:
    raw = os.getenv(name, "").strip()
    if not raw:
        return default
    try:
        return max(minimum, min(maximum, int(raw)))
    except ValueError:
        return default


def _operator_sql_limits(native: Any) -> _OperatorSqlLimits:
    """Read configured operator temp-file and statement-timeout limits for parallel sessions."""
    env_setting = getattr(native, "_env_sql_setting", None)
    if not callable(env_setting):
        return _OperatorSqlLimits(temp_file_limit=None, statement_timeout=None)
    temp_limit = env_setting(
        "HLTHPRT_ENTITY_ADDRESS_UNIFIED_TEMP_FILE_LIMIT",
        getattr(native, "DEFAULT_SQL_TEMP_FILE_LIMIT", None),
    )
    stmt_timeout = env_setting(
        "HLTHPRT_ENTITY_ADDRESS_UNIFIED_STATEMENT_TIMEOUT",
        getattr(native, "DEFAULT_SQL_STATEMENT_TIMEOUT", None),
    )
    return _OperatorSqlLimits(temp_file_limit=temp_limit, statement_timeout=stmt_timeout)


def build_unaffected_copy_plan(
    affected_live_locations: int,
    *,
    requested_workers: int,
    is_admitted: bool,
    is_parallel_worker: bool,
    has_affected_index: bool = True,
) -> UnaffectedCopyPlan:
    """Select Hash Anti Join or index-probed Nested Loop Anti Join guards with bounded hash RAM."""
    bounded_requested = max(1, min(_MAX_COPY_WORKERS, int(requested_workers)))
    est_hash_bytes = max(1, int(affected_live_locations or 0)) * _BYTES_PER_AFFECTED_KEY_EST
    max_hash_bytes = _ADMITTED_MAX_HASH_BYTES if is_admitted else _MAX_SINGLE_WORKER_HASH_BYTES
    use_hash_mode = est_hash_bytes <= max_hash_bytes or not has_affected_index
    if use_hash_mode:
        hash_mult = "2" if est_hash_bytes <= _ONE_GIB else "4"
        worker_ceiling_bytes = _ONE_GIB if hash_mult == "2" else 2 * _ONE_GIB
        worker_limit = max(1, min(bounded_requested, _MAX_TOTAL_HASH_BYTES // worker_ceiling_bytes))
        settings: list[tuple[str, str]] = [
            ("enable_hashjoin", "on"),
            ("enable_mergejoin", "off"),
            ("enable_nestloop", "off"),
            ("enable_tidscan", "on"),
            ("enable_seqscan", "on"),
        ]
        if not is_admitted:
            settings.extend((("work_mem", _HASH_WORK_MEM), ("hash_mem_multiplier", hash_mult)))
        mode = "hash"
    else:
        worker_limit = bounded_requested
        settings = [
            ("enable_mergejoin", "off"),
            ("enable_hashjoin", "off"),
            ("enable_nestloop", "on"),
            ("enable_memoize", "off"),
            ("enable_tidscan", "on"),
            ("enable_seqscan", "on"),
        ]
        mode = "nestloop"
    if is_parallel_worker:
        settings.extend(_STAGE_APPEND_SETTINGS)
    return UnaffectedCopyPlan(mode=mode, worker_limit=worker_limit, statement_settings=tuple(settings))


def _can_use_parallel_copy(native: Any) -> bool:
    """Allow isolated parallel replacement workers only on ordinary unpinned builds."""
    has_active_policy = (
        source_policy._FACTORY.get() is not None
        or source_policy._PUBLISHER.get() is not None
        or source_policy._OWNER.get() is not None
    )
    return (
        post_stage_fast._can_use_fast_post_stage(native)
        and parallel_io._can_use_parallel_pool(native.db)
        and not native.candidate_preparation.has_source_query()
        and not has_active_policy
    )


def _validate_request_identifiers(request: ReplacementComposeRequest) -> None:
    """Require canonical lowercase SQL identifiers so quoted and unquoted refs always match."""
    for label, ident in (
        ("schema", request.db_schema),
        ("live_table", request.live_table),
        ("stage_table", request.stage_table),
        ("replacement_stage_table", request.replacement_stage_table),
        ("affected_location_table", request.affected_location_table),
    ):
        if not isinstance(ident, str) or not _LOWER_IDENT_RE.fullmatch(ident):
            raise ValueError(f"Invalid lowercase replacement {label} identifier: {ident!r}")


def _validate_ctid_ranges(ranges: list[tuple[int | None, int | None]]) -> None:
    """Verify page ranges form a strictly monotonic, exhaustive, disjoint partition of [0, +inf)."""
    if not ranges:
        raise RuntimeError("Replacement copy ctid ranges cannot be empty")
    if ranges[0][0] is not None or ranges[-1][1] is not None:
        raise RuntimeError(f"Replacement copy ctid ranges are not unbounded at ends: {ranges!r}")
    prev_boundary = 0
    for index in range(len(ranges) - 1):
        current_end = ranges[index][1]
        next_start = ranges[index + 1][0]
        if current_end is None or next_start is None or current_end != next_start or current_end <= prev_boundary:
            raise RuntimeError(f"Replacement copy ctid ranges are not strictly monotonic: {ranges!r}")
        prev_boundary = current_end


def _live_generation_select_sql(db_schema: str) -> str:
    return (
        "SELECT local_lineage_id::text AS local_lineage_id, "
        "local_generation, "
        "origin_lineage_id::text AS origin_lineage_id, "
        "origin_generation, "
        "to_char(published_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"') AS published_at "
        f'FROM "{db_schema}"."{result_generation.TABLE_NAME}" '
        "WHERE singleton IS TRUE"
    )


def _token_from_row(row: Any) -> LiveGenerationToken | None:
    if row is None:
        return None
    return LiveGenerationToken(
        local_lineage_id=str(row[0]),
        local_generation=int(row[1]),
        origin_lineage_id=None if row[2] is None else str(row[2]),
        origin_generation=None if row[3] is None else int(row[3]),
        published_at=None if row[4] is None else str(row[4]),
    )


async def read_live_generation_token(database: Any, db_schema: str) -> LiveGenerationToken | None:
    """Read logical generation identity covering local publishes and tracked snapshot adoptions."""
    if not isinstance(db_schema, str) or not _LOWER_IDENT_RE.fullmatch(db_schema):
        raise ValueError(f"Invalid lowercase schema identifier: {db_schema!r}")
    gen_table = f"{db_schema}.{result_generation.TABLE_NAME}"
    if not await database.scalar("SELECT to_regclass(:rel) IS NOT NULL", rel=gen_table):
        return None
    return _token_from_row(await database.first(_live_generation_select_sql(db_schema)))


async def _read_live_generation_token_raw(raw_conn: Any, db_schema: str) -> LiveGenerationToken | None:
    """Read logical generation identity on a raw driver connection inside a pinned snapshot."""
    gen_table = f"{db_schema}.{result_generation.TABLE_NAME}"
    if not await raw_conn.fetchval("SELECT to_regclass($1) IS NOT NULL", gen_table):
        return None
    return _token_from_row(await raw_conn.fetchrow(_live_generation_select_sql(db_schema)))


async def _ordinary_heap_page_count(raw_conn: Any, db_schema: str, table_name: str) -> int | None:
    """Return page count for an uninherited ordinary heap, or None if not eligible."""
    row = await raw_conn.fetchrow(
        """
        SELECT c.relkind::text AS relkind,
               c.relhassubclass AS has_children,
               GREATEST(0, pg_relation_size(c.oid) / current_setting('block_size')::bigint) AS pages
          FROM pg_catalog.pg_class AS c
          JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
         WHERE n.nspname = $1 AND c.relname = $2
        """,
        db_schema,
        table_name,
    )
    if row is None or row["relkind"] != "r" or bool(row["has_children"]):
        return None
    return int(row["pages"] or 0)


_AFFECTED_INDEX_QUERY = """
SELECT EXISTS (
    SELECT 1
      FROM pg_catalog.pg_index AS idx
      JOIN pg_catalog.pg_class AS tbl ON tbl.oid = idx.indrelid
      JOIN pg_catalog.pg_namespace AS ns ON ns.oid = tbl.relnamespace
      JOIN pg_catalog.pg_class AS ic ON ic.oid = idx.indexrelid
      JOIN pg_catalog.pg_am AS am ON am.oid = ic.relam
      JOIN pg_catalog.pg_attribute AS att
        ON att.attrelid = tbl.oid
       AND att.attnum = idx.indkey[0]
     WHERE ns.nspname = $1
       AND tbl.relname = $2
       AND idx.indisvalid
       AND idx.indisready
       AND idx.indpred IS NULL
       AND am.amname = 'btree'
       AND att.attname = 'location_key'
)
"""


async def _has_location_key_btree_index_raw(raw_conn: Any, db_schema: str, table_name: str) -> bool:
    """Return True when table_name has a valid, ready, non-partial leading-location_key B-tree index."""
    return bool(await raw_conn.fetchval(_AFFECTED_INDEX_QUERY, db_schema, table_name))


async def _has_location_key_btree_index_db(database: Any, db_schema: str, table_name: str) -> bool:
    """Return True when table_name has a valid leading-location_key B-tree index via Database."""
    query = _AFFECTED_INDEX_QUERY.replace("$1", ":schema_name").replace("$2", ":table_name")
    return bool(await database.scalar(query, schema_name=db_schema, table_name=table_name))


async def _apply_worker_settings(
    raw_conn: Any,
    statement_settings: tuple[tuple[str, str], ...],
    limits: _OperatorSqlLimits,
) -> None:
    """Apply transaction-local lock, timeout, planner, and best-effort temp-file settings."""
    await raw_conn.execute(f"SET LOCAL lock_timeout = '{_WORKER_LOCK_TIMEOUT}'")
    if limits.statement_timeout is not None:
        await raw_conn.execute("SELECT pg_catalog.set_config('statement_timeout', $1, true)", limits.statement_timeout)
    if limits.temp_file_limit is not None:
        try:
            async with raw_conn.transaction():
                await raw_conn.execute(
                    "SELECT pg_catalog.set_config('temp_file_limit', $1, true)", limits.temp_file_limit
                )
        except asyncpg.InsufficientPrivilegeError:
            LOGGER.debug("Skipping temp_file_limit=%s on unprivileged replacement copy role", limits.temp_file_limit)
    for setting_name, setting_value in statement_settings:
        await raw_conn.execute("SELECT pg_catalog.set_config($1, $2, true)", setting_name, setting_value)


async def _run_snapshot_insert_worker(
    database: Any,
    insert_sql: str,
    snapshot_id: str,
    statement_settings: tuple[tuple[str, str], ...],
    semaphore: asyncio.Semaphore,
    limits: _OperatorSqlLimits = _OperatorSqlLimits(None, None),
) -> int:
    """Execute one snapshot-bound ctid shard INSERT on a dedicated worker connection."""
    async with semaphore:
        async with database.acquire_driver() as raw_conn:
            async with raw_conn.transaction(isolation="repeatable_read"):
                await raw_conn.execute(f"SET TRANSACTION SNAPSHOT '{snapshot_id}'")
                await _apply_worker_settings(raw_conn, statement_settings, limits)
                return parallel_io.parse_insert_count(await raw_conn.execute(insert_sql))


async def _run_parallel_sharded_inserts(
    database: Any,
    *,
    sql_statements: list[str],
    snapshot_id: str,
    statement_settings: tuple[tuple[str, str], ...],
    limits: _OperatorSqlLimits,
) -> tuple[int, float]:
    """Run all ctid shard INSERTs concurrently and drain siblings before propagating errors."""
    started = time.monotonic()
    semaphore = asyncio.Semaphore(max(1, len(sql_statements)))
    counts = await geo_rewrite._gather_and_drain(
        [
            _run_snapshot_insert_worker(database, sql, snapshot_id, statement_settings, semaphore, limits)
            for sql in sql_statements
        ]
    )
    if len(counts) != len(sql_statements):
        raise RuntimeError(f"Replacement copy worker count mismatch: expected={len(sql_statements)} got={len(counts)}")
    return sum(int(count) for count in counts), time.monotonic() - started


def _build_sharded_unaffected_sqls(
    request: ReplacementComposeRequest,
    live_pages: int,
    worker_count: int,
) -> list[str]:
    """Build contiguous half-open ctid INSERT statements for unaffected live rows."""
    live_ranges = parallel_io.ctid_page_ranges(live_pages, worker_count)
    _validate_ctid_ranges(live_ranges)
    return [
        copy_unaffected_rows_by_location_sql(
            request.db_schema,
            live_table=request.live_table,
            target_stage_table=request.replacement_stage_table,
            affected_location_table=request.affected_location_table,
            include_payer_logits=request.has_live_logits,
            ctid_predicate=parallel_io.ctid_predicate_sql("live", start_page, end_page),
        )
        for start_page, end_page in live_ranges
    ]


def _build_sharded_stage_sqls(
    request: ReplacementComposeRequest,
    stage_pages: int,
    worker_count: int,
) -> list[str]:
    """Build contiguous half-open ctid INSERT statements for affected staged rows."""
    stage_ranges = parallel_io.ctid_page_ranges(stage_pages, worker_count)
    _validate_ctid_ranges(stage_ranges)
    return [
        copy_stage_entity_rows_sql(
            request.db_schema,
            source_stage_table=request.stage_table,
            target_stage_table=request.replacement_stage_table,
            include_payer_logits=request.has_stage_logits,
            ctid_predicate=parallel_io.ctid_predicate_sql("stage", start_page, end_page),
        )
        for start_page, end_page in stage_ranges
    ]


async def _verify_committed_replacement_count(
    database: Any,
    db_schema: str,
    replacement_stage_table: str,
    expected_rows: int,
    limits: _OperatorSqlLimits,
) -> None:
    """Verify committed replacement heap row count matches summed worker inserts."""
    async with database.acquire_driver() as raw_conn:
        async with raw_conn.transaction(readonly=True):
            await _apply_worker_settings(
                raw_conn,
                (("max_parallel_workers_per_gather", "4"), ("jit", "off")),
                limits,
            )
            actual_rows = int(
                await raw_conn.fetchval(f'SELECT COUNT(*)::bigint FROM "{db_schema}"."{replacement_stage_table}"') or 0
            )
    if actual_rows != expected_rows:
        raise RuntimeError(f"Replacement heap row count mismatch: expected={expected_rows} actual={actual_rows}")


async def _discard_partial_replacement_heap(native: Any, db_schema: str, replacement_stage_table: str) -> None:
    """Drop an incomplete replacement heap after an aborted or cancelled parallel copy."""

    async def _drop_once() -> None:
        try:
            await native.preparation_admission.drop_stage(db_schema, replacement_stage_table)
        except Exception:
            LOGGER.warning(
                "Failed to drop partial replacement stage %s.%s after parallel copy abort",
                db_schema,
                replacement_stage_table,
                exc_info=True,
            )

    await drain_operation(_drop_once(), preserve_cancellation=True)


async def _prepare_parallel_coordinator_snapshot(
    coord_conn: Any,
    request: ReplacementComposeRequest,
    *,
    min_pages: int,
) -> _CoordinatorSnapshot | None:
    """Lock relations before snapshot freeze, fence live generation, and export snapshot."""
    q_live = f'"{request.db_schema}"."{request.live_table}"'
    q_affected = f'"{request.db_schema}"."{request.affected_location_table}"'
    q_stage = f'"{request.db_schema}"."{request.stage_table}"'
    q_replacement = f'"{request.db_schema}"."{request.replacement_stage_table}"'
    # Pure SET LOCAL and LOCK TABLE precede any SELECT so ACCESS SHARE locks beat snapshot freeze.
    await parallel_io._set_coordinator_local_timeouts(coord_conn)
    await coord_conn.execute(f"SET LOCAL lock_timeout = '{_COORDINATOR_LOCK_TIMEOUT}'")
    await coord_conn.execute("SET LOCAL jit = off")
    await coord_conn.execute(f"LOCK TABLE {q_live}, {q_affected}, {q_stage}, {q_replacement} IN ACCESS SHARE MODE")
    if request.expected_live_generation is not None:
        observed_generation = await _read_live_generation_token_raw(coord_conn, request.db_schema)
        if observed_generation != request.expected_live_generation:
            raise RuntimeError(
                "entity_address_replacement_live_generation_changed:"
                f"expected={request.expected_live_generation!r}:observed={observed_generation!r}"
            )
    live_pages = await _ordinary_heap_page_count(coord_conn, request.db_schema, request.live_table)
    stage_pages = await _ordinary_heap_page_count(coord_conn, request.db_schema, request.stage_table)
    if live_pages is None or stage_pages is None or (live_pages < min_pages and stage_pages < min_pages):
        return None
    snapshot_id = str(await coord_conn.fetchval("SELECT pg_export_snapshot()") or "").strip()
    if not parallel_io._SNAPSHOT_ID_RE.fullmatch(snapshot_id):
        raise RuntimeError(f"Unexpected PostgreSQL exported snapshot id: {snapshot_id!r}")
    has_affected_index = await _has_location_key_btree_index_raw(
        coord_conn, request.db_schema, request.affected_location_table
    )
    expected_stage_rows = int(await coord_conn.fetchval(f"SELECT COUNT(*)::bigint FROM {q_stage}") or 0)
    return _CoordinatorSnapshot(snapshot_id, live_pages, stage_pages, expected_stage_rows, has_affected_index)


async def _emit_phase_start(native: Any, context: dict, run_id: str | None, phase: str, message: str) -> None:
    if run_id:
        await native._emit_sql_progress(
            context,
            run_id=run_id,
            importer="entity-address-unified",
            status="running",
            phase=phase,
            unit="rows",
            done=0,
            total=1,
            pct=90,
            message=message,
            source="entity-address-unified-sql-progress",
        )


async def _run_parallel_pass_with_timing(
    native: Any,
    sql_statements: list[str],
    snapshot_id: str,
    statement_settings: tuple[tuple[str, str], ...],
    limits: _OperatorSqlLimits,
    phase_spec: tuple[dict, str | None, str, str],
) -> tuple[int, float]:
    """Emit phase start, execute sharded inserts, and record timing immediately on pass completion."""
    context, run_id, phase, message = phase_spec
    await _emit_phase_start(native, context, run_id, phase, message)
    rowcount, elapsed = await _run_parallel_sharded_inserts(
        native.db,
        sql_statements=sql_statements,
        snapshot_id=snapshot_id,
        statement_settings=statement_settings,
        limits=limits,
    )
    native._record_phase_timing(context, phase, elapsed, rowcount)
    return rowcount, elapsed


async def _execute_coordinator_parallel_passes(
    native: Any,
    request: ReplacementComposeRequest,
    *,
    plan: UnaffectedCopyPlan,
    snapshot: _CoordinatorSnapshot,
    available_workers: int,
    min_pages: int,
    limits: _OperatorSqlLimits,
    progress_target: tuple[dict, str | None],
) -> _ParallelComposeResult:
    """Execute unaffected live copy and affected stage append under one exported snapshot."""
    context, run_id = progress_target
    effective_workers = min(available_workers, plan.worker_limit)
    live_workers = effective_workers if snapshot.live_pages >= min_pages else 1
    stage_workers = effective_workers if snapshot.stage_pages >= min_pages else 1
    live_sqls = _build_sharded_unaffected_sqls(request, snapshot.live_pages, live_workers)
    stage_sqls = _build_sharded_stage_sqls(request, snapshot.stage_pages, stage_workers)
    unaffected_rows, unaffected_elapsed = await _run_parallel_pass_with_timing(
        native,
        live_sqls,
        snapshot.snapshot_id,
        plan.statement_settings,
        limits,
        (
            context,
            run_id,
            "entity-address-unified copying unaffected live rows",
            "copying unaffected live rows into replacement stage",
        ),
    )
    stage_rows, stage_elapsed = await _run_parallel_pass_with_timing(
        native,
        stage_sqls,
        snapshot.snapshot_id,
        _STAGE_APPEND_SETTINGS,
        limits,
        (
            context,
            run_id,
            "entity-address-unified copying affected stage rows",
            "copying affected Provider Directory rows into replacement stage",
        ),
    )
    if stage_rows != snapshot.expected_stage_rows:
        raise RuntimeError(
            f"Replacement affected stage count mismatch: expected={snapshot.expected_stage_rows} copied={stage_rows}"
        )
    return _ParallelComposeResult(
        unaffected_rows=unaffected_rows,
        stage_rows=stage_rows,
        mode=f"parallel_ctid_{plan.mode}",
        workers=max(len(live_sqls), len(stage_sqls)),
        unaffected_elapsed=unaffected_elapsed,
        stage_elapsed=stage_elapsed,
    )


async def _compose_replacement_parallel(
    native: Any,
    request: ReplacementComposeRequest,
    *,
    requested_workers: int,
    min_pages: int,
    context: dict,
    run_id: str | None,
) -> _ParallelComposeResult | None:
    """Run snapshot-pinned parallel ctid copies for unaffected live and staged rows."""
    limits = _operator_sql_limits(native)
    has_started_writes = False
    try:
        async with native.db.acquire_driver() as coord_conn:
            pool_cap = parallel_io._pool_worker_budget(native.db, requested_workers)
            spare_available = max(0, parallel_io._available_pool_connections(native.db) - 1)
            available_workers = min(requested_workers, pool_cap, spare_available)
            if available_workers < 2:
                return None
            async with coord_conn.transaction(isolation="repeatable_read", readonly=True):
                snapshot = await _prepare_parallel_coordinator_snapshot(coord_conn, request, min_pages=min_pages)
                if snapshot is None:
                    return None
                plan = build_unaffected_copy_plan(
                    request.affected_live_locations,
                    requested_workers=available_workers,
                    is_admitted=False,
                    is_parallel_worker=True,
                    has_affected_index=snapshot.has_affected_index,
                )
                if plan.worker_limit < 2:
                    return None
                has_started_writes = True
                compose_outcome = await _execute_coordinator_parallel_passes(
                    native,
                    request,
                    plan=plan,
                    snapshot=snapshot,
                    available_workers=available_workers,
                    min_pages=min_pages,
                    limits=limits,
                    progress_target=(context, run_id),
                )
        await _verify_committed_replacement_count(
            native.db,
            request.db_schema,
            request.replacement_stage_table,
            compose_outcome.unaffected_rows + compose_outcome.stage_rows,
            limits,
        )
        return compose_outcome
    except BaseException:
        if has_started_writes and scratch_cleanup.current_ledger() is None:
            await _discard_partial_replacement_heap(native, request.db_schema, request.replacement_stage_table)
        raise


async def _record_parallel_phase_progress(
    native: Any,
    context: dict,
    run_id: str | None,
    *,
    phase: str,
    message: str,
    elapsed: float,
    rowcount: int,
) -> None:
    if run_id:
        await native._emit_sql_progress(
            context,
            run_id=run_id,
            importer="entity-address-unified",
            status="running",
            phase=phase,
            unit="rows",
            done=0,
            total=1,
            pct=90,
            message=f"{message}: {rowcount:,} row(s), {native._format_seconds(elapsed)}",
            source="entity-address-unified-sql-progress",
        )


async def _record_parallel_compose_metrics(
    native: Any,
    context: dict,
    run_id: str | None,
    compose_outcome: _ParallelComposeResult,
) -> tuple[int, int]:
    """Record phase timings, progress, and mode diagnostics for parallel replacement copies."""
    await _record_parallel_phase_progress(
        native,
        context,
        run_id,
        phase="entity-address-unified copying unaffected live rows",
        message="copying unaffected live rows into replacement stage",
        elapsed=compose_outcome.unaffected_elapsed,
        rowcount=compose_outcome.unaffected_rows,
    )
    await _record_parallel_phase_progress(
        native,
        context,
        run_id,
        phase="entity-address-unified copying affected stage rows",
        message="copying affected Provider Directory rows into replacement stage",
        elapsed=compose_outcome.stage_elapsed,
        rowcount=compose_outcome.stage_rows,
    )
    context["partial_provider_directory_replacement_copy_mode"] = compose_outcome.mode
    context["partial_provider_directory_replacement_copy_workers"] = compose_outcome.workers
    return compose_outcome.unaffected_rows, compose_outcome.stage_rows


async def _verify_live_generation_unchanged(native: Any, request: ReplacementComposeRequest) -> None:
    if request.expected_live_generation is None:
        return
    observed = await read_live_generation_token(native.db, request.db_schema)
    if observed != request.expected_live_generation:
        raise RuntimeError(
            "entity_address_replacement_live_generation_changed:"
            f"expected={request.expected_live_generation!r}:observed={observed!r}"
        )


async def _resolve_sequential_copy_plan(native: Any, request: ReplacementComposeRequest) -> UnaffectedCopyPlan:
    """Resolve the sequential planner guard while checking index eligibility only for large affected sets."""
    is_admitted = native.preparation_admission._ADMISSION.get() is not None
    max_hash_bytes = _ADMITTED_MAX_HASH_BYTES if is_admitted else _MAX_SINGLE_WORKER_HASH_BYTES
    needs_index_check = max(1, int(request.affected_live_locations or 0)) * _BYTES_PER_AFFECTED_KEY_EST > max_hash_bytes
    has_affected_index = (
        await _has_location_key_btree_index_db(native.db, request.db_schema, request.affected_location_table)
        if needs_index_check
        else True
    )
    return build_unaffected_copy_plan(
        request.affected_live_locations,
        requested_workers=1,
        is_admitted=is_admitted,
        is_parallel_worker=False,
        has_affected_index=has_affected_index,
    )


async def _compose_replacement_sequential(
    native: Any,
    request: ReplacementComposeRequest,
    *,
    context: dict,
    run_id: str | None,
) -> tuple[int, int]:
    """Copy unaffected live and affected staged rows sequentially with planner guards."""
    await _verify_live_generation_unchanged(native, request)
    seq_plan = await _resolve_sequential_copy_plan(native, request)
    phase_options_by_name = dict(
        context=context, run_id=run_id, unit="rows", done=0, total=1, pct=90, emit_start=True, emit_done=True
    )
    copied_rows = int(
        await native._run_sql_phase(
            copy_unaffected_rows_by_location_sql(
                request.db_schema,
                live_table=request.live_table,
                target_stage_table=request.replacement_stage_table,
                affected_location_table=request.affected_location_table,
                include_payer_logits=request.has_live_logits,
            ),
            phase="entity-address-unified copying unaffected live rows",
            message="copying unaffected live rows into replacement stage",
            execute=partial(native.preparation_admission.tuned_status, statement_settings=seq_plan.statement_settings),
            **phase_options_by_name,
        )
        or 0
    )
    await _verify_live_generation_unchanged(native, request)
    affected_stage_rows = int(
        await native._run_sql_phase(
            copy_stage_entity_rows_sql(
                request.db_schema,
                source_stage_table=request.stage_table,
                include_payer_logits=request.has_stage_logits,
                target_stage_table=request.replacement_stage_table,
            ),
            phase="entity-address-unified copying affected stage rows",
            message="copying affected Provider Directory rows into replacement stage",
            **phase_options_by_name,
        )
        or 0
    )
    context["partial_provider_directory_replacement_copy_mode"] = f"sequential_{seq_plan.mode}"
    context["partial_provider_directory_replacement_copy_workers"] = 1
    return copied_rows, affected_stage_rows


async def compose_replacement_stage_rows(
    native: Any,
    request: ReplacementComposeRequest,
    *,
    context: dict,
    run_id: str | None = None,
) -> tuple[int, int]:
    """Copy unaffected live rows and affected stage rows into the replacement heap."""
    _validate_request_identifiers(request)
    requested_workers = _read_int_env(
        "HLTHPRT_ENTITY_ADDRESS_REPLACEMENT_COPY_WORKERS",
        _DEFAULT_COPY_WORKERS,
        minimum=1,
        maximum=_MAX_COPY_WORKERS,
    )
    min_pages = _read_int_env(
        "HLTHPRT_ENTITY_ADDRESS_REPLACEMENT_COPY_MIN_PAGES",
        _DEFAULT_MIN_PAGES,
        minimum=1,
        maximum=100_000_000,
    )
    if requested_workers >= 2 and _can_use_parallel_copy(native):
        parallel_compose = await _compose_replacement_parallel(
            native,
            request,
            requested_workers=requested_workers,
            min_pages=min_pages,
            context=context,
            run_id=run_id,
        )
        if parallel_compose is not None:
            return await _record_parallel_compose_metrics(native, context, run_id, parallel_compose)
    return await _compose_replacement_sequential(native, request, context=context, run_id=run_id)

# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Isolated logged-scratch build, parallel indexing, and atomic adoption for typed office bindings."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import time
from collections.abc import Sequence
from dataclasses import dataclass
from uuid import uuid4

import asyncpg

from process.network_address_projection import _identifier
from process.network_ctid_waves import clamped_pool_workers, is_transaction_read_only
from process.network_fhir_typed_contract import require
from process.network_fhir_typed_mapping import BINDING_COLUMNS
from process.network_phase_transactions import (
    build_settings_scope,
    can_commit_phase,
    commit_phase,
    current_worker_pool_factory,
    disable_coordinator_timeouts,
    is_phase_pinned,
    register_phase_rollback_cleanup,
    register_post_phase_cleanup,
)
from process.registry_network_import_progress import log_substep_elapsed
from process.uhc_flex_practitioner_async_safety import drain_operation

logger = logging.getLogger(__name__)

_SCRATCH_SCHEMA_PREFIX = "binding_build_scratch_"
_SCRATCH_SCHEMA_PATTERN = r"^binding_build_scratch_[0-9a-f]{32}$"
_SCRATCH_LOCK_PREFIX = "binding_build_scratch:"
_SCRATCH_MARKER_TABLE = "_binding_build_scratch_v1"
_SCRATCH_REBUILD_TABLE = "_binding_grouped_rebuild"
_SCRATCH_DELTA_TABLE = "_binding_audit_delta"
SCRATCH_EXCLUDED_LOCS_TABLE = "_binding_carry_excluded_locs"
_MAX_DELTA_AUDIT_GROUPS = 250_000
BINDING_TABLE_NAME = "provider_location_binding"
BINDING_PK_INDEX_NAME = "provider_location_binding_pkey"
BINDING_LOC_INDEX_NAME = "typed_office_location_idx"
_ALLOWED_SCRATCH_TABLES = frozenset(
    {
        _SCRATCH_MARKER_TABLE,
        BINDING_TABLE_NAME,
        _SCRATCH_REBUILD_TABLE,
        _SCRATCH_DELTA_TABLE,
        SCRATCH_EXCLUDED_LOCS_TABLE,
    }
)
_ALLOWED_SCRATCH_INDEXES = frozenset({BINDING_PK_INDEX_NAME, BINDING_LOC_INDEX_NAME})
_MAX_LOCK_ATTEMPTS = 4
_SWEEP_SCAN_LIMIT = 256
_SWEEP_MAX_DROPS = 8
# Two concurrent workers stay within the worker's 4 GiB / 8-worker parallel DDL budget.
_INDEX_WORKER_COUNT = 2
_INDEX_MAINTENANCE_WORK_MEM = "2GB"
_INDEX_MAINTENANCE_WORKERS = "4"
_BINDING_TABLE_DDL = (
    "provider_system text NOT NULL,provider_id text NOT NULL,location_id uuid NOT NULL,"
    "location_key varchar(64) NOT NULL,entity_type text NOT NULL,entity_id text NOT NULL"
)
_DELTA_TABLE_DDL = (
    "location_key varchar(64) NOT NULL,entity_type text NOT NULL,entity_id text NOT NULL,binding_rows bigint NOT NULL"
)


@dataclass(eq=False)
class PrebuiltBindingScratch:
    """Isolated logged scratch relation holding indexed provider_location_binding rows."""

    schema_name: str
    lock_key: str
    table_name: str = BINDING_TABLE_NAME
    has_deleted_rows: bool = False
    needs_analyze: bool = False
    adopted_schema: str | None = None
    is_adopted: bool = False
    is_released: bool = False
    is_unlocked: bool = False
    carried_predecessor_generation: int | None = None
    carried_predecessor_candidate_id: str | None = None
    carried_predecessor_schema: str | None = None
    has_delta_targets: bool = False
    has_untracked_writes: bool = False

    def relation_sql(self) -> str:
        """Return the schema-qualified SQL identifier for the live binding table."""
        if self.adopted_schema is not None:
            return f"{_identifier(self.adopted_schema)}.{_identifier(self.table_name)}"
        if self.is_released:
            raise RuntimeError("binding_scratch_released")
        return f"{_identifier(self.schema_name)}.{_identifier(self.table_name)}"


@dataclass(frozen=True)
class _BindingIndexJob:
    name: str
    statement: str
    is_pk_job: bool = False


class _BindingDuplicateDetected(Exception):
    """Internal sentinel raised when optimistic direct-insert PK creation hits 23505."""


def _is_open_asyncpg(connection) -> bool:
    from process.network_phase_transactions import is_open_live_asyncpg_connection

    return is_open_live_asyncpg_connection(connection)


def _is_idle_asyncpg(connection) -> bool:
    return _is_open_asyncpg(connection) and not connection.is_in_transaction()


async def _reset_aborted_transaction(connection) -> None:
    if _is_open_asyncpg(connection) and connection.is_in_transaction():
        with contextlib.suppress(Exception):
            await connection.execute("ROLLBACK")


def _is_binding_pk_duplicate(error: Exception, scratch_schema: str) -> bool:
    if not isinstance(error, asyncpg.UniqueViolationError):
        return False
    constraint_name = getattr(error, "constraint_name", None)
    if constraint_name != BINDING_PK_INDEX_NAME:
        return False
    schema_name = getattr(error, "schema_name", None)
    if schema_name not in (None, scratch_schema):
        return False
    table_name = getattr(error, "table_name", None)
    return table_name in (None, BINDING_TABLE_NAME)


async def _cap_sweep_lock_timeout(connection) -> None:
    current_timeout = await connection.fetchval("SELECT pg_catalog.current_setting('lock_timeout')")
    if current_timeout == "0":
        await connection.execute("SET LOCAL lock_timeout = '250ms'")
        return
    await connection.execute(
        "SELECT CASE WHEN pg_catalog.current_setting('lock_timeout')::interval > interval '250 milliseconds' "
        "THEN pg_catalog.set_config('lock_timeout', '250ms', true) END"
    )


def _is_known_scratch_layout(rel_rows) -> bool:
    has_marker = False
    for rel_entry in rel_rows:
        relkind = rel_entry["relkind"]
        relname = rel_entry["relname"]
        if relkind == "r":
            if (
                relname not in _ALLOWED_SCRATCH_TABLES
                or rel_entry["relpersistence"] != "p"
                or rel_entry["relispartition"] is not False
            ):
                return False
            if relname == _SCRATCH_MARKER_TABLE:
                has_marker = True
        elif relkind == "i":
            if relname not in _ALLOWED_SCRATCH_INDEXES:
                return False
        else:
            return False
    return has_marker


async def _has_dropped_orphan_binding_schema(connection, schema_name: str) -> bool:
    quoted_schema = _identifier(schema_name)
    lock_key = _SCRATCH_LOCK_PREFIX + schema_name
    try:
        async with connection.transaction(isolation="read_committed"):
            await _cap_sweep_lock_timeout(connection)
            is_locked = await connection.fetchval(
                "SELECT pg_catalog.pg_try_advisory_xact_lock(pg_catalog.hashtextextended($1, 0))", lock_key
            )
            if is_locked is not True:
                return False
            namespace_oid = await connection.fetchval(
                "SELECT oid FROM pg_catalog.pg_namespace WHERE nspname = $1", schema_name
            )
            if namespace_oid is None:
                return False
            rel_sql = (
                "SELECT relname, relkind::text AS relkind, relpersistence::text AS relpersistence, relispartition "
                "FROM pg_catalog.pg_class WHERE relnamespace = $1"
            )
            rel_rows = await connection.fetch(rel_sql, namespace_oid)
            if not _is_known_scratch_layout(rel_rows):
                return False
            table_names = sorted(rel_entry["relname"] for rel_entry in rel_rows if rel_entry["relkind"] == "r")
            for table_name in table_names:
                await connection.execute(
                    f"LOCK TABLE ONLY {quoted_schema}.{_identifier(table_name)} IN ACCESS EXCLUSIVE MODE NOWAIT"
                )
            locked_rows = await connection.fetch(rel_sql, namespace_oid)
            if not _is_known_scratch_layout(locked_rows):
                return False
            for table_name in table_names:
                await connection.execute(f"DROP TABLE {quoted_schema}.{_identifier(table_name)} RESTRICT")
            await connection.execute(f"DROP SCHEMA {quoted_schema} RESTRICT")
            return True
    except asyncpg.PostgresError, asyncpg.InterfaceError, TimeoutError, OSError:
        return False


async def sweep_orphaned_binding_build_schemas(
    connection, *, max_drops: int = _SWEEP_MAX_DROPS, deadline_seconds: float = 4.0
) -> int:
    """Drop up to max_drops abandoned binding build scratch schemas outside any transaction."""
    if max_drops <= 0 or not _is_idle_asyncpg(connection):
        return 0
    candidate_rows = await connection.fetch(
        "SELECT nspname FROM pg_catalog.pg_namespace WHERE nspname ~ $1 ORDER BY md5(nspname || $2) LIMIT $3",
        _SCRATCH_SCHEMA_PATTERN,
        uuid4().hex,
        _SWEEP_SCAN_LIMIT,
    )
    deadline = time.monotonic() + deadline_seconds
    dropped_count = 0
    skipped_count = 0
    for candidate_row in candidate_rows:
        if dropped_count >= max_drops or time.monotonic() >= deadline or not _is_idle_asyncpg(connection):
            break
        if await _has_dropped_orphan_binding_schema(connection, str(candidate_row["nspname"])):
            dropped_count += 1
        else:
            skipped_count += 1
    if dropped_count or skipped_count:
        logger.info("binding_build_scratch_sweep dropped=%d skipped=%d", dropped_count, skipped_count)
    return dropped_count


async def _drop_binding_scratch_safely(connection, schema_name: str) -> None:
    await _reset_aborted_transaction(connection)
    if not _is_idle_asyncpg(connection):
        return
    quoted_schema = _identifier(schema_name)
    with contextlib.suppress(Exception):
        async with connection.transaction(isolation="read_committed"):
            await connection.execute("SET LOCAL lock_timeout = '5s'")
            await connection.execute(f"DROP TABLE IF EXISTS {quoted_schema}.{SCRATCH_EXCLUDED_LOCS_TABLE} RESTRICT")
            await connection.execute(f"DROP TABLE IF EXISTS {quoted_schema}.{_SCRATCH_DELTA_TABLE} RESTRICT")
            await connection.execute(f"DROP TABLE IF EXISTS {quoted_schema}.{_SCRATCH_REBUILD_TABLE} RESTRICT")
            await connection.execute(f"DROP TABLE IF EXISTS {quoted_schema}.{BINDING_TABLE_NAME} RESTRICT")
            await connection.execute(f"DROP TABLE IF EXISTS {quoted_schema}.{_SCRATCH_MARKER_TABLE} RESTRICT")
            await connection.execute(f"DROP SCHEMA IF EXISTS {quoted_schema} RESTRICT")


async def _cleanup_and_unlock_binding_scratch(connection, scratch: PrebuiltBindingScratch) -> None:
    """Drop any remaining scratch schema and release its session advisory lock once absent."""
    if scratch.is_unlocked:
        return
    await _reset_aborted_transaction(connection)
    if not _is_idle_asyncpg(connection):
        logger.warning("binding_build_scratch_unlock_skipped reason=connection_not_idle")
        return
    try:
        is_absent = await connection.fetchval(
            "SELECT pg_catalog.to_regnamespace($1::text) IS NULL", _identifier(scratch.schema_name)
        )
        if is_absent is not True:
            await _drop_binding_scratch_safely(connection, scratch.schema_name)
            is_absent = await connection.fetchval(
                "SELECT pg_catalog.to_regnamespace($1::text) IS NULL", _identifier(scratch.schema_name)
            )
        if is_absent is not True:
            logger.warning("binding_build_scratch_unlock_skipped reason=schema_present")
            return
        await connection.fetchval(
            "SELECT pg_catalog.pg_advisory_unlock(pg_catalog.hashtextextended($1, 0))", scratch.lock_key
        )
        scratch.is_released = True
        scratch.is_unlocked = True
    except Exception as error:
        logger.warning("binding_build_scratch_unlock_failed error=%s", type(error).__name__)


async def _acquire_binding_scratch_lock(connection) -> PrebuiltBindingScratch | None:
    for _ in range(_MAX_LOCK_ATTEMPTS):
        schema_name = _SCRATCH_SCHEMA_PREFIX + uuid4().hex
        lock_key = _SCRATCH_LOCK_PREFIX + schema_name
        is_locked = await connection.fetchval(
            "SELECT pg_catalog.pg_try_advisory_lock(pg_catalog.hashtextextended($1, 0))", lock_key
        )
        if is_locked is True:
            scratch = PrebuiltBindingScratch(schema_name=schema_name, lock_key=lock_key)

            async def _rollback_drop() -> None:
                scratch.adopted_schema = None
                scratch.is_adopted = False
                await _drop_binding_scratch_safely(connection, scratch.schema_name)

            async def _post_phase_release() -> None:
                await _cleanup_and_unlock_binding_scratch(connection, scratch)

            register_phase_rollback_cleanup(connection, _rollback_drop)
            register_post_phase_cleanup(connection, _post_phase_release)
            return scratch
    return None


def _grouped_binding_arm_sql(relations: Sequence[str], columns: str) -> str:
    if len(relations) == 1:
        return f"SELECT {columns} FROM {relations[0]}"
    union_sql = " UNION ALL ".join(f"SELECT {columns} FROM {relation}" for relation in relations)
    return (
        "(SELECT provider_system,provider_id,location_id,"
        "CASE WHEN min(location_key)=max(location_key)"
        " AND min(entity_type)=max(entity_type)"
        " AND min(entity_id)=max(entity_id)"
        " THEN min(location_key) END AS location_key,"
        "min(entity_type) AS entity_type,min(entity_id) AS entity_id "
        f"FROM ({union_sql}) grouped_source_bindings "
        "GROUP BY provider_system,provider_id,location_id)"
    )


def grouped_bindings_insert_sql(
    target_relation: str, relation_groups: Sequence[Sequence[str]], columns: str
) -> tuple[str, bool]:
    """Build a direct-or-per-group-deduplicated INSERT SQL statement and return whether grouping is used."""
    non_empty_groups = [tuple(group) for group in relation_groups if group]
    require(bool(non_empty_groups), "binding_groups")
    has_grouped = any(len(group) > 1 for group in non_empty_groups)
    if len(non_empty_groups) == 1 and len(non_empty_groups[0]) == 1:
        return f"INSERT INTO {target_relation} ({columns}) SELECT {columns} FROM {non_empty_groups[0][0]}", False
    if len(non_empty_groups) == 1:
        from process.registry_typed_source_stage import _single_pass_bindings_insert

        return _single_pass_bindings_insert(target_relation, non_empty_groups[0], columns), True
    arm_sql = " UNION ALL ".join(_grouped_binding_arm_sql(group, columns) for group in non_empty_groups)
    return f"INSERT INTO {target_relation} ({columns}) SELECT {columns} FROM ({arm_sql}) source_bindings", has_grouped


def _binding_index_jobs(scratch_ns: str) -> tuple[_BindingIndexJob, ...]:
    target_rel = f"{scratch_ns}.{BINDING_TABLE_NAME}"
    return (
        _BindingIndexJob(
            name=BINDING_PK_INDEX_NAME,
            statement=f"CREATE UNIQUE INDEX {BINDING_PK_INDEX_NAME} ON {target_rel}(provider_system,provider_id,location_id)",
            is_pk_job=True,
        ),
        _BindingIndexJob(
            name=BINDING_LOC_INDEX_NAME,
            statement=f"CREATE INDEX {BINDING_LOC_INDEX_NAME} ON {target_rel}(location_key,provider_system,provider_id)",
            is_pk_job=False,
        ),
    )


async def _execute_binding_index_job(
    worker_conn,
    job: _BindingIndexJob,
    *,
    scratch_schema: str,
    should_allow_duplicate: bool,
    duplicate_event: asyncio.Event,
) -> None:
    try:
        async with worker_conn.transaction(isolation="read_committed"):
            await disable_coordinator_timeouts(worker_conn)
            await worker_conn.execute("SET LOCAL client_connection_check_interval = '1s'")
            await worker_conn.execute(
                "SELECT set_config('maintenance_work_mem', $1, true)", _INDEX_MAINTENANCE_WORK_MEM
            )
            await worker_conn.execute(
                "SELECT set_config('max_parallel_maintenance_workers', $1, true)", _INDEX_MAINTENANCE_WORKERS
            )
            await worker_conn.execute("SET LOCAL jit = off")
            await worker_conn.execute(job.statement)
    except Exception as error:
        if job.is_pk_job and should_allow_duplicate and _is_binding_pk_duplicate(error, scratch_schema):
            duplicate_event.set()
            raise _BindingDuplicateDetected from None
        raise


async def _run_binding_index_queue(
    pool,
    jobs: Sequence[_BindingIndexJob],
    *,
    scratch_schema: str,
    should_allow_duplicate: bool,
) -> tuple[bool, list[str]]:
    queue: asyncio.Queue[_BindingIndexJob] = asyncio.Queue()
    for job in jobs:
        queue.put_nowait(job)
    completed_jobs: list[str] = []
    duplicate_event = asyncio.Event()
    worker_count = min(clamped_pool_workers(_INDEX_WORKER_COUNT, pool), len(jobs))

    async def _worker() -> None:
        try:
            async with pool.acquire() as worker_conn:
                while True:
                    try:
                        job = queue.get_nowait()
                    except asyncio.QueueEmpty:
                        return
                    await _execute_binding_index_job(
                        worker_conn,
                        job,
                        scratch_schema=scratch_schema,
                        should_allow_duplicate=should_allow_duplicate,
                        duplicate_event=duplicate_event,
                    )
                    completed_jobs.append(job.name)
        except (
            asyncpg.QueryCanceledError,
            asyncpg.AdminShutdownError,
            asyncpg.ConnectionDoesNotExistError,
            asyncpg.InterfaceError,
            OSError,
            TimeoutError,
        ):
            current_task = asyncio.current_task()
            if duplicate_event.is_set() and current_task is not None and current_task.cancelling() > 0:
                raise asyncio.CancelledError from None
            raise

    has_duplicate = False
    failure: Exception | None = None
    try:
        async with asyncio.TaskGroup() as group:
            for _ in range(worker_count):
                group.create_task(_worker())
    except* _BindingDuplicateDetected:
        has_duplicate = True
    except* Exception as exc_group:
        failure = exc_group.exceptions[0]
        if len(exc_group.exceptions) > 1:
            logger.warning("binding_index_pool_multiple_failures count=%d", len(exc_group.exceptions))
    if failure is not None:
        raise failure
    return has_duplicate, completed_jobs


async def _build_binding_indexes_parallel(
    pool_factory, scratch_schema: str, scratch_ns: str, *, should_allow_duplicate: bool
) -> str:
    """Build primary-key and location-key btree indexes concurrently across bounded worker connections."""
    jobs = _binding_index_jobs(scratch_ns)
    started = time.monotonic()
    async with pool_factory(max_workers=_INDEX_WORKER_COUNT) as pool:
        has_duplicate, completed_jobs = await _run_binding_index_queue(
            pool,
            jobs,
            scratch_schema=scratch_schema,
            should_allow_duplicate=should_allow_duplicate,
        )
    if has_duplicate:
        log_substep_elapsed(
            "bindings_parallel_indexes",
            time.monotonic() - started,
            metrics={"duplicate_fallback": 1},
        )
        return "duplicate_fallback"
    if len(completed_jobs) != len(jobs):
        raise RuntimeError(f"Parallel binding index queue built {len(completed_jobs)} of {len(jobs)} indexes")
    log_substep_elapsed("bindings_parallel_indexes", time.monotonic() - started, metrics={"duplicate_fallback": 0})
    return "ok"


async def _rebuild_scratch_bindings_grouped(
    connection,
    scratch_ns: str,
    source_relations: Sequence[str],
    columns: str,
    *,
    is_prepopulated: bool = False,
) -> None:
    """Rebuild scratch table with exact single-pass grouping collision check after 23505."""
    from process.registry_typed_source_stage import _single_pass_bindings_insert

    target_rel = f"{scratch_ns}.{BINDING_TABLE_NAME}"
    await disable_coordinator_timeouts(connection)
    started = time.monotonic()
    if is_prepopulated:
        rebuild_rel = f"{scratch_ns}.{_SCRATCH_REBUILD_TABLE}"
        await connection.execute(f"DROP TABLE IF EXISTS {rebuild_rel} RESTRICT")
        await connection.execute(f"CREATE TABLE {rebuild_rel}({_BINDING_TABLE_DDL}) WITH (autovacuum_enabled = false)")
        insert_sql = _single_pass_bindings_insert(rebuild_rel, (target_rel,), columns)
        async with build_settings_scope(connection, extra_settings=(("hash_mem_multiplier", "4.0"),)):
            try:
                await connection.execute(insert_sql)
            except asyncpg.NotNullViolationError as error:
                if error.column_name == "location_key":
                    require(False, "office_collision")
                raise
        await connection.execute(f"DROP TABLE {target_rel} RESTRICT")
        await connection.execute(f"ALTER TABLE {rebuild_rel} RENAME TO {BINDING_TABLE_NAME}")
    else:
        await connection.execute(f"DROP TABLE {target_rel} RESTRICT")
        await connection.execute(f"CREATE TABLE {target_rel}({_BINDING_TABLE_DDL}) WITH (autovacuum_enabled = false)")
        insert_sql = _single_pass_bindings_insert(target_rel, source_relations, columns)
        async with build_settings_scope(connection, extra_settings=(("hash_mem_multiplier", "4.0"),)):
            try:
                await connection.execute(insert_sql)
            except asyncpg.NotNullViolationError as error:
                if error.column_name == "location_key":
                    require(False, "office_collision")
                raise
    log_substep_elapsed(
        "bindings_grouped_fallback", time.monotonic() - started, metrics={"sources": len(source_relations)}
    )


async def _can_use_binding_scratch(connection, source_relations: Sequence[str], *, allow_empty: bool = False) -> bool:
    if (
        (not allow_empty and not source_relations)
        or current_worker_pool_factory() is None
        or not _is_open_asyncpg(connection)
        or not can_commit_phase(connection)
        or not is_phase_pinned(connection)
        or await is_transaction_read_only(connection)
    ):
        return False
    return bool(
        await connection.fetchval(
            "SELECT pg_catalog.has_database_privilege(current_user, pg_catalog.current_database(), 'CREATE')"
        )
    )


async def acquire_empty_binding_scratch(connection) -> PrebuiltBindingScratch | None:
    """Acquire an isolated binding scratch lock ready to be created and populated inside a savepoint."""
    if not await _can_use_binding_scratch(connection, (), allow_empty=True):
        return None
    return await drain_operation(_acquire_binding_scratch_lock(connection), preserve_cancellation=True)


async def create_binding_scratch_table(connection, scratch: PrebuiltBindingScratch) -> str:
    """Create the isolated scratch schema, marker, and empty binding heap in the active transaction."""
    scratch_ns = _identifier(scratch.schema_name)
    target_rel = f"{scratch_ns}.{BINDING_TABLE_NAME}"
    await disable_coordinator_timeouts(connection)
    await connection.execute(f"CREATE SCHEMA {scratch_ns}")
    await connection.execute(f"CREATE TABLE {scratch_ns}.{_SCRATCH_MARKER_TABLE}(id boolean NOT NULL DEFAULT true)")
    await connection.execute(f"CREATE TABLE {target_rel}({_BINDING_TABLE_DDL}) WITH (autovacuum_enabled = false)")
    return target_rel


async def _insert_grouped_scratch_bindings(
    connection,
    target_rel: str,
    relation_groups: Sequence[Sequence[str]],
    columns: str,
    *,
    source_count: int,
) -> None:
    insert_sql, has_grouped = grouped_bindings_insert_sql(target_rel, relation_groups, columns)
    extra_settings = (("hash_mem_multiplier", "4.0"),) if has_grouped else ()
    insert_started = time.monotonic()
    async with build_settings_scope(connection, extra_settings=extra_settings):
        try:
            await connection.execute(insert_sql)
        except asyncpg.NotNullViolationError as error:
            if error.column_name == "location_key":
                require(False, "office_collision")
            raise
    log_substep_elapsed(
        "bindings_direct_insert",
        time.monotonic() - insert_started,
        metrics={"sources": source_count, "grouped_arms": int(has_grouped)},
    )


async def _populate_initial_scratch_bindings(
    connection,
    scratch: PrebuiltBindingScratch,
    relation_groups: Sequence[Sequence[str]],
    columns: str,
    *,
    source_count: int,
    is_prepopulated: bool,
) -> None:
    target_rel = (
        f"{_identifier(scratch.schema_name)}.{BINDING_TABLE_NAME}"
        if is_prepopulated
        else await create_binding_scratch_table(connection, scratch)
    )
    if relation_groups:
        await _insert_grouped_scratch_bindings(
            connection, target_rel, relation_groups, columns, source_count=source_count
        )


def _delta_audit_insert_sql(
    delta_rel: str,
    active_groups: Sequence[Sequence[str]],
    columns: str,
    *,
    has_duplicate: bool,
) -> str:
    if has_duplicate:
        dedup_relations = tuple(dict.fromkeys(relation for group in active_groups for relation in group))
        union_sql = " UNION ALL ".join(f"SELECT {columns} FROM {relation}" for relation in dedup_relations)
        return (
            f"INSERT INTO {delta_rel}(location_key,entity_type,entity_id,binding_rows) "
            "SELECT location_key,entity_type,entity_id,count(*)::bigint "
            "FROM (SELECT provider_system,provider_id,location_id,"
            "min(location_key)::varchar(64) AS location_key,"
            "min(entity_type) AS entity_type,min(entity_id) AS entity_id "
            f"FROM ({union_sql}) raw_delta "
            "GROUP BY provider_system,provider_id,location_id) dedup_delta "
            "GROUP BY location_key,entity_type,entity_id"
        )
    arm_sql = " UNION ALL ".join(_grouped_binding_arm_sql(group, columns) for group in active_groups)
    return (
        f"INSERT INTO {delta_rel}(location_key,entity_type,entity_id,binding_rows) "
        "SELECT location_key::varchar(64),entity_type,entity_id,count(*)::bigint "
        f"FROM ({arm_sql}) delta_src "
        "GROUP BY location_key,entity_type,entity_id"
    )


async def _stamp_delta_audit_metadata(
    connection, scratch: PrebuiltBindingScratch, delta_rel: str, delta_groups: int
) -> None:
    delta_rows = (
        0
        if delta_groups == 0
        else int(await connection.fetchval(f"SELECT COALESCE(sum(binding_rows), 0)::bigint FROM ONLY {delta_rel}") or 0)
    )
    if delta_groups > 0:
        await connection.execute(f"ANALYZE {delta_rel}")
    comment_payload = json.dumps(
        {
            "v": 1,
            "predecessor_generation": scratch.carried_predecessor_generation,
            "predecessor_candidate_id": scratch.carried_predecessor_candidate_id,
            "predecessor_schema": scratch.carried_predecessor_schema,
            "delta_target_groups": delta_groups,
            "delta_binding_rows": delta_rows,
        },
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
    )
    comment_sql = await connection.fetchval(
        "SELECT pg_catalog.format('COMMENT ON TABLE %I.%I IS %L', $1::text, $2::text, $3::text)",
        scratch.schema_name,
        _SCRATCH_DELTA_TABLE,
        comment_payload,
    )
    await connection.execute(comment_sql)
    scratch.has_delta_targets = True


async def _build_delta_audit_targets(
    connection,
    scratch: PrebuiltBindingScratch,
    scratch_ns: str,
    active_groups: Sequence[Sequence[str]],
    columns: str,
    *,
    has_duplicate: bool,
) -> None:
    """Persist compact deduplicated delta binding groups and authenticated comment metadata in scratch."""
    if (
        scratch.carried_predecessor_schema is None
        or scratch.carried_predecessor_generation is None
        or not scratch.carried_predecessor_candidate_id
        or scratch.has_untracked_writes
    ):
        return
    delta_rel = f"{scratch_ns}.{_SCRATCH_DELTA_TABLE}"
    await disable_coordinator_timeouts(connection)
    await connection.execute(f"DROP TABLE IF EXISTS {delta_rel} RESTRICT")
    await connection.execute(f"CREATE TABLE {delta_rel}({_DELTA_TABLE_DDL}) WITH (autovacuum_enabled = false)")
    delta_groups = 0
    if active_groups:
        insert_sql = _delta_audit_insert_sql(delta_rel, active_groups, columns, has_duplicate=has_duplicate)
        async with build_settings_scope(connection, extra_settings=(("hash_mem_multiplier", "4.0"),)):
            status = await connection.execute(insert_sql)
        delta_groups = int(status.rsplit(" ", 1)[-1])
    if delta_groups > _MAX_DELTA_AUDIT_GROUPS:
        await connection.execute(f"DROP TABLE {delta_rel} RESTRICT")
        scratch.has_delta_targets = False
        return
    await _stamp_delta_audit_metadata(connection, scratch, delta_rel, delta_groups)


async def _finalize_scratch_bindings(connection, scratch_ns: str, source_relations: Sequence[str]) -> None:
    target_rel = f"{scratch_ns}.{BINDING_TABLE_NAME}"
    await disable_coordinator_timeouts(connection)
    await connection.execute(f"ALTER TABLE {target_rel} ADD PRIMARY KEY USING INDEX {BINDING_PK_INDEX_NAME}")
    analyze_started = time.monotonic()
    await connection.execute(f"ANALYZE {target_rel}")
    log_substep_elapsed("bindings_analyze", time.monotonic() - analyze_started)
    for source_relation in source_relations:
        await connection.execute("TRUNCATE " + source_relation)


async def _has_duplicate_after_index_build(
    connection,
    pool_factory,
    scratch: PrebuiltBindingScratch,
    source_relations: Sequence[str],
    columns: str,
    *,
    is_prepopulated: bool,
) -> bool:
    scratch_ns = _identifier(scratch.schema_name)
    should_allow_duplicate = (len(source_relations) + int(is_prepopulated)) > 1
    outcome = await _build_binding_indexes_parallel(
        pool_factory, scratch.schema_name, scratch_ns, should_allow_duplicate=should_allow_duplicate
    )
    has_duplicate = outcome == "duplicate_fallback"
    if has_duplicate:
        await _rebuild_scratch_bindings_grouped(
            connection, scratch_ns, source_relations, columns, is_prepopulated=is_prepopulated
        )
        await commit_phase(connection)
        fallback_outcome = await _build_binding_indexes_parallel(
            pool_factory, scratch.schema_name, scratch_ns, should_allow_duplicate=False
        )
        if fallback_outcome != "ok":
            raise RuntimeError(f"Unexpected fallback binding index outcome: {fallback_outcome}")
    return has_duplicate


async def build_scratch_typed_bindings(
    connection,
    source_relations: Sequence[str],
    *,
    relation_groups: Sequence[Sequence[str]] | None = None,
    prepopulated_scratch: PrebuiltBindingScratch | None = None,
) -> PrebuiltBindingScratch | None:
    """Build indexed logged bindings in isolated scratch with parallel index workers, or return None."""
    is_prepopulated = prepopulated_scratch is not None
    if not await _can_use_binding_scratch(connection, source_relations, allow_empty=is_prepopulated):
        return None
    pool_factory = current_worker_pool_factory()
    scratch = (
        prepopulated_scratch
        if is_prepopulated
        else await drain_operation(_acquire_binding_scratch_lock(connection), preserve_cancellation=True)
    )
    if scratch is None:
        return None
    active_groups = (
        tuple(tuple(group) for group in relation_groups if group)
        if relation_groups is not None
        else tuple((relation,) for relation in source_relations)
    )
    scratch_ns = _identifier(scratch.schema_name)
    columns = ",".join(BINDING_COLUMNS)
    started = time.monotonic()
    await _populate_initial_scratch_bindings(
        connection,
        scratch,
        active_groups,
        columns,
        source_count=len(source_relations),
        is_prepopulated=is_prepopulated,
    )
    await commit_phase(connection)
    has_duplicate = await _has_duplicate_after_index_build(
        connection, pool_factory, scratch, source_relations, columns, is_prepopulated=is_prepopulated
    )
    if is_prepopulated:
        await _build_delta_audit_targets(
            connection, scratch, scratch_ns, active_groups, columns, has_duplicate=has_duplicate
        )
    await _finalize_scratch_bindings(connection, scratch_ns, source_relations)
    log_substep_elapsed(
        "bindings_consolidate",
        time.monotonic() - started,
        metrics={"sources": len(source_relations), "scratch": 1, "direct": int(not has_duplicate)},
    )
    return scratch


async def _has_frozen_copied_binding_chunks(
    connection, scratch: PrebuiltBindingScratch, next_chunk_fn, *, expected_count: int
) -> bool:
    """Copy deduplicated binding chunks into scratch with COPY FREEZE when permitted."""
    from process.network_fhir_typed_office_lookup import copy_bytes_chunks
    from process.network_phase_transactions import has_truncated_for_copy_freeze

    if expected_count <= 0:
        return False
    can_freeze = await has_truncated_for_copy_freeze(
        connection, scratch.schema_name, (BINDING_TABLE_NAME,), BINDING_COLUMNS
    )
    copy_kwargs = {"freeze": True} if can_freeze else {}
    copied_total = 0
    next_task = asyncio.create_task(asyncio.to_thread(next_chunk_fn))
    try:
        while True:
            chunk_batch = await drain_operation(next_task, preserve_cancellation=True)
            next_task = None
            if chunk_batch is None:
                break
            chunk_bytes, chunk_rows = chunk_batch
            next_task = asyncio.create_task(asyncio.to_thread(next_chunk_fn))
            status = await drain_operation(
                connection.copy_to_table(
                    BINDING_TABLE_NAME,
                    schema_name=scratch.schema_name,
                    columns=BINDING_COLUMNS,
                    source=copy_bytes_chunks(chunk_bytes),
                    format="binary",
                    **copy_kwargs,
                ),
                preserve_cancellation=True,
            )
            chunk_bytes = None
            require(status == f"COPY {chunk_rows}", "office_lookup_counts")
            copied_total += chunk_rows
    except BaseException:
        if next_task is not None:
            with contextlib.suppress(Exception):
                await drain_operation(next_task, preserve_cancellation=True)
        raise
    require(copied_total == expected_count, "office_lookup_counts")
    return can_freeze


async def build_scratch_bindings_from_chunks(
    connection,
    next_chunk_fn,
    *,
    expected_count: int,
    source_count: int,
) -> PrebuiltBindingScratch | None:
    """Stream already-deduplicated binary COPY chunks directly into scratch with COPY FREEZE and parallel indexing."""
    if not await _can_use_binding_scratch(connection, (), allow_empty=True):
        return None
    pool_factory = current_worker_pool_factory()
    scratch = await drain_operation(_acquire_binding_scratch_lock(connection), preserve_cancellation=True)
    if scratch is None:
        return None
    scratch_ns = _identifier(scratch.schema_name)
    started = time.monotonic()
    await commit_phase(connection)
    await create_binding_scratch_table(connection, scratch)
    can_freeze = await _has_frozen_copied_binding_chunks(
        connection, scratch, next_chunk_fn, expected_count=expected_count
    )
    await commit_phase(connection)
    outcome = await _build_binding_indexes_parallel(
        pool_factory, scratch.schema_name, scratch_ns, should_allow_duplicate=False
    )
    if outcome != "ok":
        raise RuntimeError(f"Unexpected pre-deduplicated binding index outcome: {outcome}")
    await _finalize_scratch_bindings(connection, scratch_ns, ())
    log_substep_elapsed(
        "bindings_consolidate",
        time.monotonic() - started,
        metrics={"sources": source_count, "scratch": 1, "direct": 1, "copy_freeze": int(can_freeze)},
    )
    return scratch


async def has_adopted_scratch_typed_bindings(connection, copy_target, matches) -> bool:
    """Atomically adopt prebuilt logged bindings into the candidate schema via SET SCHEMA."""
    scratch = getattr(matches, "binding_scratch", None)
    if scratch is None or scratch.is_adopted or scratch.is_released or scratch.has_deleted_rows:
        return False
    candidate_ns = _identifier(copy_target.schema_name)
    target_rel = f"{candidate_ns}.{BINDING_TABLE_NAME}"
    target_loc_idx = f"{candidate_ns}.{BINDING_LOC_INDEX_NAME}"
    if await connection.fetchval("SELECT to_regclass($1) IS NOT NULL", target_rel):
        return False
    if await connection.fetchval("SELECT to_regclass($1) IS NOT NULL", target_loc_idx):
        return False
    scratch_ns = _identifier(scratch.schema_name)
    has_both_indexes = await connection.fetchval(
        "SELECT to_regclass($1) IS NOT NULL AND to_regclass($2) IS NOT NULL",
        f"{scratch_ns}.{BINDING_PK_INDEX_NAME}",
        f"{scratch_ns}.{BINDING_LOC_INDEX_NAME}",
    )
    if has_both_indexes is not True:
        return False
    started = time.monotonic()
    await connection.execute(f"ALTER TABLE {scratch_ns}.{BINDING_TABLE_NAME} SET SCHEMA {candidate_ns}")
    scratch_delta_rel = f"{scratch_ns}.{_SCRATCH_DELTA_TABLE}"
    if await connection.fetchval("SELECT to_regclass($1) IS NOT NULL", scratch_delta_rel):
        target_delta_rel = f"{candidate_ns}.{_SCRATCH_DELTA_TABLE}"
        can_adopt_delta = (
            scratch.has_delta_targets
            and not scratch.has_untracked_writes
            and not await connection.fetchval("SELECT to_regclass($1) IS NOT NULL", target_delta_rel)
        )
        if can_adopt_delta:
            await connection.execute(f"ALTER TABLE {scratch_delta_rel} SET SCHEMA {candidate_ns}")
        else:
            await connection.execute(f"DROP TABLE {scratch_delta_rel} RESTRICT")
    await connection.execute(f"DROP TABLE IF EXISTS {scratch_ns}.{SCRATCH_EXCLUDED_LOCS_TABLE} RESTRICT")
    await connection.execute(f"DROP TABLE {scratch_ns}.{_SCRATCH_MARKER_TABLE} RESTRICT")
    await connection.execute(f"DROP SCHEMA {scratch_ns} RESTRICT")
    if scratch.needs_analyze:
        await connection.execute(f"ANALYZE {target_rel}")
    scratch.adopted_schema = copy_target.schema_name
    scratch.is_adopted = True
    log_substep_elapsed(
        "bindings_scratch_adopt",
        time.monotonic() - started,
        metrics={"reanalyzed": int(scratch.needs_analyze)},
    )
    return True


async def drop_binding_scratch_in_tx(connection, matches) -> None:
    """Drop an unadopted binding scratch schema inside the active transaction, or drop and unlock when idle."""
    scratch = getattr(matches, "binding_scratch", None)
    if scratch is None or scratch.is_adopted or scratch.is_released:
        return
    if _is_idle_asyncpg(connection):
        await _cleanup_and_unlock_binding_scratch(connection, scratch)
        return
    scratch_ns = _identifier(scratch.schema_name)
    await connection.execute(f"DROP TABLE IF EXISTS {scratch_ns}.{SCRATCH_EXCLUDED_LOCS_TABLE} RESTRICT")
    await connection.execute(f"DROP TABLE IF EXISTS {scratch_ns}.{_SCRATCH_DELTA_TABLE} RESTRICT")
    await connection.execute(f"DROP TABLE IF EXISTS {scratch_ns}.{_SCRATCH_REBUILD_TABLE} RESTRICT")
    await connection.execute(f"DROP TABLE IF EXISTS {scratch_ns}.{BINDING_TABLE_NAME} RESTRICT")
    await connection.execute(f"DROP TABLE IF EXISTS {scratch_ns}.{_SCRATCH_MARKER_TABLE} RESTRICT")
    await connection.execute(f"DROP SCHEMA IF EXISTS {scratch_ns} RESTRICT")
    scratch.is_released = True
